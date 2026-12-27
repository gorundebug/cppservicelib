// Transactions of storage adapters. This part does not know any store.
#pragma once

#include <any>
#include <atomic>
#include <chrono>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <utility>

#include <servicelib/dataquery/metrics.hpp>
#include <servicelib/dataquery/request_task.hpp>
#include <servicelib/runtime/query.hpp>
#include <servicelib/runtime/transaction.hpp>
#include <userver/engine/semaphore.hpp>
#include <userver/engine/task/cancel.hpp>

namespace servicelib::dataquery {

template <typename HandlerState>
struct BeginRequest final {
  MessageContext context;
  HandlerState state;
  std::exception_ptr error;
};

// One open transaction on one connection; the scope calls it sequentially.
//
// Its destructor must not return the connection to other users in an unknown
// state: that happens when an operation or the end was interrupted.
class NativeTransaction {
 public:
  struct OperationError final {
    std::exception_ptr error;
    bool usable;  // the transaction can still be committed
  };

  virtual ~NativeTransaction() = default;
  // The limit of one operation, zero for no limit.
  [[nodiscard]] virtual std::chrono::milliseconds operationTimeout() const noexcept = 0;
  // Throws the aborted, conflict, commit or outcome unknown error.
  virtual void commit() = 0;
  virtual void rollback() = 0;
  // Translates the failure of one operation. Stores differ in whether it ends
  // the transaction.
  virtual OperationError operationError(std::exception_ptr error) = 0;
};

namespace detail {

// Bounds COMMIT and ROLLBACK. They do not inherit the deadline of the call: a
// decision taken after it is still executed.
inline constexpr std::chrono::seconds kTransactionEndTimeout{5};

// One native transaction. The semaphore queues its operations and guards the
// other mutable members.
struct TransactionRoot final {
  TransactionRoot(const void* rootStore, std::string rootName, std::any rootOptions,
                  std::unique_ptr<NativeTransaction> rootNative)
      : store(rootStore),
        name(std::move(rootName)),
        options(std::move(rootOptions)),
        native(std::move(rootNative)) {}

  // The first failure is the reason; later ones only follow from it.
  void fail(std::exception_ptr error) {
    if (!failure) failure = std::move(error);
  }

  const void* store;
  std::string name;
  std::any options;
  userver::engine::CancellableSemaphore turn{1};
  std::unique_ptr<NativeTransaction> native;  // absent after the end
  std::exception_ptr failure;                 // forbids the commit
};

// The operations whose functions are running in an invocation.
struct ExecutingOperation final {
  std::shared_ptr<TransactionRoot> root;
  std::shared_ptr<ExecutingOperation> outer;
};

}  // namespace detail

// The part of a transaction owned by one call. A nested call on the same store
// has its own scope over the same native transaction.
class TransactionScope final {
 public:
  using Root = detail::TransactionRoot;

  TransactionScope(std::shared_ptr<Root> root, std::shared_ptr<TransactionScope> outer)
      : root_(std::move(root)), outer_(std::move(outer)) {}

  static std::shared_ptr<TransactionScope> current(const MessageContext& context) {
    return context.localValue(currentKey());
  }

  // The open transaction of a store in this invocation.
  static std::shared_ptr<TransactionScope> find(const MessageContext& context, const void* store) {
    auto scope = current(context);
    while (scope && scope->root_->store != store) scope = scope->outer_;
    return scope;
  }

  // The innermost transaction, which selects the connection of a Statement.
  static std::shared_ptr<TransactionScope> require(const MessageContext& context,
                                                   const QueryStreamIdentity& statement,
                                                   IRuntimeEnvironment& environment) {
    if (auto scope = current(context)) return scope;
    const auto runtime = environment.getRuntimeConfigSnapshot();
    const auto config =
        runtime ? runtime->GetStreamConfigByID(static_cast<int>(statement.streamConfigId()))
                : std::nullopt;
    throw TransactionRequiredError(config ? config->GetName()
                                          : std::to_string(statement.streamConfigId()));
  }

  [[nodiscard]] static MessageContext enter(const MessageContext& context,
                                            const std::shared_ptr<TransactionScope>& scope) {
    return context.withLocalValue(currentKey(), scope);
  }

  [[nodiscard]] const std::shared_ptr<Root>& root() const noexcept { return root_; }
  [[nodiscard]] const TransactionDecided& decided() const noexcept { return decided_; }

  void checkOpen() const {
    for (const auto* scope = this; scope; scope = scope->outer_.get()) {
      if (scope->root_ == root_ && scope->decided_->load(std::memory_order_acquire)) {
        throw TransactionClosedError(root_->name);
      }
    }
  }

  // Turns a certain deadlock into an error: a function that holds the connection
  // waits for work that needs the same connection.
  void checkNotInsideOperation(const MessageContext& context) const {
    for (auto executing = context.localValue(executingKey()); executing;
         executing = executing->outer) {
      if (executing->root == root_) {
        throw std::logic_error("operation of Transaction \"" + root_->name +
                               "\" calls the same transaction before it has finished");
      }
    }
  }

  // Runs one operation on the connection. `invocation` is the context of the
  // graph, `context` of the request. The function receives the transaction and a
  // context bounded by the operation timeout; it must not deliver results.
  template <typename Function>
  void operation(const MessageContext& invocation, const MessageContext& context,
                 Function&& function) {
    checkNotInsideOperation(invocation);
    checkOpen();
    std::shared_lock lock(root_->turn, std::try_to_lock);
    if (!lock) detail::runRequestTask(context, [&] { lock.lock(); });
    checkOpen();
    if (!root_->native) {
      throw TransactionAbortedError(
          root_->name,
          std::make_exception_ptr(std::runtime_error("an interrupted operation closed the connection")));
    }
    auto executing = std::make_shared<detail::ExecutingOperation>(
        detail::ExecutingOperation{root_, invocation.localValue(executingKey())});
    const auto timeout = root_->native->operationTimeout();
    auto bounded = context.withLocalValue(executingKey(), std::move(executing));
    if (timeout > std::chrono::milliseconds::zero()) {
      const auto limit = std::chrono::steady_clock::now() + timeout;
      if (!bounded.deadline() || limit < *bounded.deadline()) {
        bounded = std::move(bounded).withDeadline(limit);
      }
    }
    try {
      detail::runRequestTask(bounded, [&] { function(*root_->native, bounded); });
    } catch (const std::exception&) {
      userver::engine::TaskCancellationBlocker blocker;
      auto failed = root_->native->operationError(std::current_exception());
      if (!failed.usable) root_->fail(failed.error);
      std::rethrow_exception(std::move(failed.error));
    } catch (...) {
      userver::engine::TaskCancellationBlocker blocker;
      root_->native.reset();
      root_->fail(std::make_exception_ptr(std::runtime_error("an operation was interrupted")));
      throw;
    }
  }

  // Refuses later operations and waits for the one that is executing.
  [[nodiscard]] std::shared_lock<userver::engine::CancellableSemaphore> seal() {
    decided_->store(true, std::memory_order_release);
    return std::shared_lock(root_->turn);
  }

 private:
  static const ContextKey<TransactionScope>& currentKey() {
    static const ContextKey<TransactionScope> key;
    return key;
  }
  static const ContextKey<detail::ExecutingOperation>& executingKey() {
    static const ContextKey<detail::ExecutingOperation> key;
    return key;
  }

  std::shared_ptr<Root> root_;
  std::shared_ptr<TransactionScope> outer_;
  TransactionDecided decided_ = std::make_shared<std::atomic<bool>>(false);
};

// Framework access for one Transaction call.
class TransactionContext final {
 public:
  TransactionContext(const std::string& name, IServiceEnvironment& environment)
      : name_(name), environment_(environment) {}
  [[nodiscard]] const std::string& transaction() const noexcept { return name_; }
  [[nodiscard]] IServiceEnvironment& environment() const noexcept { return environment_; }
  [[nodiscard]] log::Logger& logger() const { return environment_.getLogger(); }

 private:
  const std::string& name_;
  IServiceEnvironment& environment_;
};

// Opens a transaction of a store around a body and ends it.
//
// Handler, the endpoint function, supplies State and
//   BeginRequest<State> beginRequest(MessageContext, TransactionContext&, const T&, Options&);
//   void endRequest(MessageContext, TransactionContext&, TransactionOutcome, std::exception_ptr, State*);
// beginRequest runs before the transaction opens. It may change the options,
// return a context with a deadline, or refuse by an error; then nothing is
// started and endRequest is not called. endRequest runs after the end, before
// the call returns.
//
// Store, implemented by a storage adapter, supplies Options and
//   const void* identity() const;  // the same for all endpoints sharing one pool
//   Options options(const config::QueryEndpointConfig&) const;  // read for every call
//   void checkJoin(const Options& outer, const Options& inner) const;  // refuses by an exception
//   std::unique_ptr<NativeTransaction> begin(const std::string& transaction, const Options&);
template <typename T, typename Handler, typename Store>
class TransactionEndpoint final : public ITransactionEndpoint<T> {
 public:
  using State = typename std::remove_reference_t<Handler>::State;
  using Options = typename Store::Options;

  TransactionEndpoint(ITransactionStream<T>& stream, Handler handler, Store store)
      : stream_(stream),
        handler_(std::forward<Handler>(handler)),
        store_(std::move(store)),
        metrics_(stream.environment(), stream.endpointId()) {}

  void runTransaction(MessageContext context, Payload<T> value,
                      ITransactionBody<T>& body) override {
    EndpointMetrics::Request observation(metrics_);
    try {
      run(context, std::move(value), body);
    } catch (const std::exception&) {
      observation.outcome(std::current_exception(), context.cancelled());
      throw;
    } catch (...) {
      observation.outcome(std::current_exception(), true);
      throw;
    }
  }

 private:
  struct Ending final {
    TransactionOutcome outcome;
    std::exception_ptr error;
  };

  [[nodiscard]] const std::string& name() const noexcept { return stream_.transactionName(); }

  void run(const MessageContext& invocation, Payload<T> value, ITransactionBody<T>& body) {
    TransactionContext tc(name(), stream_.environment());
    std::optional<BeginRequest<State>> begun;
    Options options{};
    try {
      options = readOptions();
      begun.emplace(handler_.beginRequest(invocation, tc, value.get(), options));
      if (begun->error) std::rethrow_exception(begun->error);
    } catch (const std::exception&) {
      throw TransactionNotStartedError(name(), std::current_exception());
    }
    Ending ending;
    try {
      ending = call(invocation, begun->context, std::move(options), std::move(value), body);
    } catch (...) {
      // Only the cancellation of the task is not a std::exception. It must be
      // rethrown from this scope.
      userver::engine::TaskCancellationBlocker blocker;
      handler_.endRequest(begun->context, tc, TransactionOutcome::kRolledBack,
                          std::current_exception(), &begun->state);
      throw;
    }
    {
      userver::engine::TaskCancellationBlocker blocker;
      handler_.endRequest(begun->context, tc, ending.outcome, ending.error, &begun->state);
    }
    if (ending.error) std::rethrow_exception(ending.error);
  }

  Options readOptions() const {
    const auto runtime = stream_.environment().getRuntimeConfigSnapshot();
    const auto endpoint =
        runtime ? runtime->GetEndpointConfigByID(stream_.endpointId()) : std::nullopt;
    const auto* query = endpoint ? endpoint->template As<config::QueryEndpointConfig>() : nullptr;
    if (!query || query->queryOperation != "Transaction")
      throw std::invalid_argument("the transaction endpoint is not configured");
    if (!query->enabled) throw std::runtime_error("endpoint \"" + query->name + "\" is disabled");
    return store_.options(*query);
  }

  // `invocation` carries the enclosing transactions; a handler may return
  // another context.
  std::shared_ptr<TransactionScope> open(const MessageContext& invocation,
                                         const MessageContext& context, Options options,
                                         bool& joined) {
    const auto outer = TransactionScope::find(invocation, store_.identity());
    joined = static_cast<bool>(outer);
    if (outer) {
      outer->checkNotInsideOperation(invocation);
      outer->checkOpen();
      const auto* current = std::any_cast<Options>(&outer->root()->options);
      if (!current) throw std::logic_error("the enclosing transaction has other options");
      store_.checkJoin(*current, options);
      return std::make_shared<TransactionScope>(outer->root(),
                                                TransactionScope::current(invocation));
    }
    std::unique_ptr<NativeTransaction> native;
    detail::runRequestTask(context, [&] { native = store_.begin(name(), options); });
    return std::make_shared<TransactionScope>(
        std::make_shared<detail::TransactionRoot>(store_.identity(), name(), std::move(options),
                                                  std::move(native)),
        TransactionScope::current(invocation));
  }

  Ending call(const MessageContext& invocation, const MessageContext& context, Options options,
              Payload<T> value, ITransactionBody<T>& body) {
    std::shared_ptr<TransactionScope> scope;
    bool joined{};
    try {
      scope = open(invocation, context, std::move(options), joined);
    } catch (const std::exception&) {
      return {TransactionOutcome::kFailed,
              std::make_exception_ptr(
                  TransactionNotStartedError(name(), std::current_exception()))};
    }
    TransactionDecision decision;
    try {
      decision = body.run(TransactionScope::enter(context, scope), context, std::move(value),
                          scope->decided());
    } catch (const std::exception&) {
      finish(context, *scope, joined, TransactionDecision::kRollback);
      return {TransactionOutcome::kRolledBack, std::current_exception()};
    } catch (...) {
      finish(context, *scope, joined, TransactionDecision::kRollback);
      throw;
    }
    auto ending = finish(context, *scope, joined, decision);
    if (decision == TransactionDecision::kContinue && !ending.error) {
      ending.error = std::make_exception_ptr(OperationCancelledError(
          "Transaction \"" + name() + "\" ended without a decision and was rolled back"));
    }
    return ending;
  }

  Ending finish(const MessageContext& context, TransactionScope& scope, bool joined,
                TransactionDecision decision) {
    userver::engine::TaskCancellationBlocker blocker;
    const auto lock = scope.seal();
    auto& root = *scope.root();
    const bool commit = decision == TransactionDecision::kCommit;
    if (joined) {
      if (!commit) {
        root.fail(std::make_exception_ptr(
            std::runtime_error("nested Transaction \"" + name() + "\" was rolled back")));
        return {TransactionOutcome::kRolledBack, {}};
      }
      if (root.failure) return aborted(root);
      return {TransactionOutcome::kJoined, {}};
    }
    const auto native = std::move(root.native);
    if (commit && !root.failure) return this->commit(*native);
    if (native) rollback(context, *native);
    return commit ? aborted(root) : Ending{TransactionOutcome::kRolledBack, {}};
  }

  Ending aborted(const detail::TransactionRoot& root) const {
    return {TransactionOutcome::kFailed,
            std::make_exception_ptr(TransactionAbortedError(name(), root.failure))};
  }

  Ending commit(NativeTransaction& native) const {
    try {
      detail::runRequestTask(MessageContext{}, [&] { native.commit(); },
                             detail::kTransactionEndTimeout);
      return {TransactionOutcome::kCommitted, {}};
    } catch (const TransactionOutcomeUnknownError&) {
      return {TransactionOutcome::kUnknown, std::current_exception()};
    } catch (const TransactionError&) {
      return {TransactionOutcome::kFailed, std::current_exception()};
    } catch (const std::exception&) {
      return {TransactionOutcome::kUnknown,
              std::make_exception_ptr(
                  TransactionOutcomeUnknownError(name(), std::current_exception()))};
    }
  }

  void rollback(const MessageContext& context, NativeTransaction& native) const {
    try {
      detail::runRequestTask(MessageContext{}, [&] { native.rollback(); },
                             detail::kTransactionEndTimeout);
    } catch (const std::exception& error) {
      // The connection does not return to the pool, so the store rolls back by itself.
      stream_.environment().getLogger().warn(
          "Transaction rollback was not confirmed",
          {log::Field::Str("transaction", name()),
           log::Field::Str("streamId", std::string(context.streamId())),
           log::Field::Str("error", error.what())});
    }
  }

  ITransactionStream<T>& stream_;
  Handler handler_;
  Store store_;
  EndpointMetrics metrics_;
};

}  // namespace servicelib::dataquery
