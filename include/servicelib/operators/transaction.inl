// A callable graph that runs inside a transaction of its endpoint.
#pragma once

#include <atomic>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>

#include <userver/engine/deadline.hpp>
#include <userver/engine/mutex.hpp>
#include <userver/engine/single_use_event.hpp>
#include <userver/engine/task/cancel.hpp>

#include <servicelib/operators/callable.inl>
#include <servicelib/runtime/config/stream_types.hpp>
#include <servicelib/runtime/transaction.hpp>

namespace servicelib {
namespace detail {

template <typename R>
class TransactionCall final {
 public:
  TransactionCall(MessageContext caller, std::shared_ptr<TransactionCollector<R>> collector,
                  TransactionDecided decided)
      : caller_(std::move(caller)), collector_(std::move(collector)), decided_(std::move(decided)) {}

  // Ends the waiting. Until then a running body can still bring a result.
  void wake() noexcept {
    if (!awake_.exchange(true, std::memory_order_acq_rel)) done_.Send();
  }

  void finish() noexcept {
    decided_->store(true, std::memory_order_release);
    wake();
  }

  // Calls the collector even after the deadline: the application decides.
  void deliver(const R& value) {
    if (decided_->load(std::memory_order_acquire)) return;
    std::lock_guard lock(callbackMutex_);
    if (decided_->load(std::memory_order_acquire)) return;
    try {
      decision_ = collector_->out(*caller_, value);
    } catch (...) {
      error_ = std::current_exception();
      finish();
      return;
    }
    if (decision_ != TransactionDecision::kContinue) finish();
  }

  [[nodiscard]] TransactionDecision wait() {
    const auto& deadline = caller_->deadline();
    if (deadline) {
      static_cast<void>(
          done_.WaitUntil(userver::engine::Deadline::FromTimePoint(*deadline)));
    } else {
      done_.Wait();
    }
    finish();
    // A collector that has already started still decides.
    userver::engine::TaskCancellationBlocker cancellationBlocker;
    std::lock_guard lock(callbackMutex_);
    if (error_) std::rethrow_exception(error_);
    return decision_;
  }

  void close() noexcept {
    finish();
    userver::engine::TaskCancellationBlocker cancellationBlocker;
    std::lock_guard lock(callbackMutex_);
    collector_.reset();
    caller_.reset();
    error_ = {};
  }

 private:
  userver::engine::Mutex callbackMutex_;
  userver::engine::SingleUseEvent done_;
  std::atomic<bool> awake_{false};
  std::optional<MessageContext> caller_;
  std::shared_ptr<TransactionCollector<R>> collector_;
  TransactionDecided decided_;
  std::exception_ptr error_;
  TransactionDecision decision_{TransactionDecision::kContinue};
};

}  // namespace detail

template <typename T, typename R, typename Context>
class TransactionStream final
    : public CallableStream<T, R, Context, detail::TransactionCall<R>>,
      public ITransaction<T, R>,
      public ITransactionStream<T> {
  using Call = detail::TransactionCall<R>;
  using Base = CallableStream<T, R, Context, Call>;

  class Body final : public ITransactionBody<T> {
   public:
    Body(TransactionStream& stream, std::shared_ptr<TransactionCollector<R>> collector)
        : stream_(stream), collector_(std::move(collector)) {}

    TransactionDecision run(MessageContext context, const MessageContext& caller,
                            Payload<T> value, const TransactionDecided& decided) override {
      auto call = std::make_shared<Call>(caller, collector_, decided);
      struct Cleanup final {
        std::shared_ptr<Call> call;
        ~Cleanup() { call->close(); }
      } cleanup{call};
      const detail::ContextStop stop(caller, [call] { call->wake(); });
      stream_.invoke(context, std::move(value), call, "stream.transaction");
      return call->wait();
    }

   private:
    TransactionStream& stream_;
    std::shared_ptr<TransactionCollector<R>> collector_;
  };

 public:
  using Base::consume;

  static std::shared_ptr<TransactionStream> make(
      const config::TransactionStreamConfig& config, IRuntimeEnvironment& environment) {
    auto entry = std::shared_ptr<TransactionStream>(new TransactionStream(config, environment));
    environment.registerStream(entry);
    return entry;
  }
  ~TransactionStream() override = default;

  void consume(MessageContext context, Payload<T> value,
               std::shared_ptr<TransactionCollector<R>> collector) override {
    if (!collector) throw std::invalid_argument("Transaction collector is null");
    this->checkBuilt();
    if (!endpoint_) throw StreamException("Transaction endpoint must be configured");
    [[maybe_unused]] auto invocation = this->context().beginInputInvocation();
    Body body(*this, std::move(collector));
    endpoint_->runTransaction(std::move(context), std::move(value), body);
  }

  void setTransactionEndpoint(std::shared_ptr<ITransactionEndpoint<T>> endpoint) override {
    if (!endpoint) throw std::invalid_argument("Transaction endpoint is null");
    if (endpoint_) throw StreamException("Transaction endpoint is already set");
    endpoint_ = std::move(endpoint);
  }

  [[nodiscard]] IRuntimeEnvironment& environment() const override { return *this->getEnv(); }
  [[nodiscard]] int endpointId() const noexcept override { return endpointId_; }
  [[nodiscard]] const std::string& transactionName() const noexcept override {
    return this->getName();
  }

 private:
  TransactionStream(const config::TransactionStreamConfig& config, IRuntimeEnvironment& environment)
      : Base("Transaction", config, environment), endpointId_(config.idEndpoint) {}

  int endpointId_;
  std::shared_ptr<ITransactionEndpoint<T>> endpoint_;
};

template <typename T, typename R, typename Context>
std::shared_ptr<TransactionStream<T, R, Context>> makeTransaction(
    const config::TransactionStreamConfig& config, IRuntimeEnvironment& environment) {
  return TransactionStream<T, R, Context>::make(config, environment);
}

}  // namespace servicelib
