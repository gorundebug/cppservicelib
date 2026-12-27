// Transactions of one userver PostgreSQL cluster.
#pragma once

#include <algorithm>
#include <chrono>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <typeinfo>
#include <utility>

#include <servicelib/dataquery/transaction.hpp>
#include <servicelib/runtime/config/query.hpp>
#include <userver/storages/postgres/cluster.hpp>
#include <userver/storages/postgres/cluster_types.hpp>
#include <userver/storages/postgres/exceptions.hpp>
#include <userver/storages/postgres/result_set.hpp>
#include <userver/storages/postgres/sql_state.hpp>
#include <userver/engine/sleep.hpp>
#include <userver/storages/postgres/transaction.hpp>

namespace servicelib::dataquery::postgres {

// Read from the endpoint for every call; beginRequest may change them.
struct TransactionOptions final {
  // The native client always names a level: without one it is Read Committed,
  // also when the database has another default.
  std::optional<config::TransactionIsolationLevel> isolationLevel;
  bool readOnly{};
};

namespace detail {
namespace pg = userver::storages::postgres;

// The answer of the server; none when it gave no answer.
inline std::optional<pg::SqlState> sqlState(const std::exception& error) {
  if (const auto* server = dynamic_cast<const pg::ServerRuntimeError*>(&error))
    return server->GetSqlState();
  if (const auto* server = dynamic_cast<const pg::ServerLogicError*>(&error))
    return server->GetSqlState();
  if (const auto* server = dynamic_cast<const pg::ServerConnectionError*>(&error))
    return server->GetSqlState();
  return std::nullopt;
}

inline bool isConflict(std::optional<pg::SqlState> state) {
  return state == pg::SqlState::kSerializationFailure || state == pg::SqlState::kDeadlockDetected;
}

// No answer, a connection failure or a server that is shutting down.
inline bool isConnectionLost(std::optional<pg::SqlState> state) {
  if (!state) return true;
  switch (*state) {
    case pg::SqlState::kAdminShutdown:
    case pg::SqlState::kCrashShutdown:
    case pg::SqlState::kCannotConnectNow:
    case pg::SqlState::kDatabaseDropped:
      return true;
    default:
      return pg::GetSqlStateClass(*state) == pg::SqlStateClass::kConnectionException;
  }
}

// The scope of a transaction and the task of a Query bound the work by
// themselves. Without these limits the client would apply its own default of
// less than a second, also to COMMIT.
inline pg::CommandControl limits(std::chrono::milliseconds operationTimeout) {
  const std::chrono::milliseconds limit =
      operationTimeout > std::chrono::milliseconds::zero()
          ? std::max<std::chrono::milliseconds>(operationTimeout,
                                                dataquery::detail::kTransactionEndTimeout)
          : std::chrono::milliseconds{std::chrono::hours{24}};
  // The client warns about equal limits.
  return {limit + std::chrono::seconds{1}, limit};
}

// Begins on a connection that answers. The client sends BEGIN without waiting
// for the answer, so a connection that died in the pool would fail the first
// operation of the application. SELECT 1 finds it while nothing has run yet.
//
// After connection errors the pool limits new connections and forgets a waiting
// caller, so a long wait consists of several attempts.
inline pg::Transaction beginAlive(pg::Cluster& cluster, const pg::TransactionOptions& options,
                                  std::chrono::milliseconds operationTimeout) {
  using Clock = std::chrono::steady_clock;
  constexpr auto kAttempt = dataquery::detail::kTransactionEndTimeout;
  const auto started = Clock::now();
  for (std::chrono::milliseconds pause{0};; ++pause) {
    const auto attempt = Clock::now();
    std::optional<pg::Transaction> transaction;
    bool begun = false;
    try {
      dataquery::detail::runRequestTask(MessageContext{}, [&] {
        // A read-only transaction would otherwise prefer a replica.
        auto candidate =
            cluster.Begin(pg::ClusterHostType::kMaster, options, limits(operationTimeout));
        begun = true;
        candidate.Execute("SELECT 1");
        transaction.emplace(std::move(candidate));
      }, kAttempt);
      return std::move(*transaction);
    } catch (const std::exception& error) {
      const auto now = Clock::now();
      const bool waited = now - attempt >= kAttempt;
      const bool dead = begun && isConnectionLost(sqlState(error)) && now - started < kAttempt;
      const bool expired = operationTimeout > std::chrono::milliseconds::zero() &&
                           now - started >= operationTimeout;
      if ((!waited && !dead) || expired || userver::engine::current_task::ShouldCancel()) throw;
    }
    // Each attempt removes a dead connection. The pause grows in case the server
    // accepts connections and drops them.
    userver::engine::InterruptibleSleepFor(pause);
  }
}

class PostgreSQLTransaction final : public NativeTransaction {
 public:
  PostgreSQLTransaction(std::string name, pg::Transaction transaction,
                        std::chrono::milliseconds operationTimeout)
      : name_(std::move(name)),
        transaction_(std::move(transaction)),
        operationTimeout_(operationTimeout) {}

  [[nodiscard]] pg::Transaction& native() noexcept { return transaction_; }

  [[nodiscard]] std::chrono::milliseconds operationTimeout() const noexcept override {
    return operationTimeout_;
  }

  // The native pool never reuses a connection with an unread answer: it cancels
  // the statement and rolls back, or closes the connection.
  void commit() override {
    try {
      transaction_.Commit();
    } catch (const pg::NotInTransaction&) {
      throw TransactionOutcomeUnknownError(
          name_, std::make_exception_ptr(std::runtime_error(
                     "an operation ended the transaction with its own SQL")));
    } catch (const std::exception& error) {
      const auto cause = std::current_exception();
      const auto state = sqlState(error);
      if (isAlreadyFailed(error)) throw TransactionAbortedError(name_, cause);
      if (isConflict(state)) throw TransactionConflictError(name_, cause);
      // 40003: the server itself does not know the completion.
      if (isConnectionLost(state) || state == pg::SqlState::kStatementCompletionUnknown)
        throw TransactionOutcomeUnknownError(name_, cause);
      throw TransactionCommitError(name_, cause);
    }
  }

  void rollback() override { transaction_.Rollback(); }

  OperationError operationError(std::exception_ptr cause) override {
    try {
      std::rethrow_exception(cause);
    } catch (const std::exception& error) {
      if (isConflict(sqlState(error)))
        cause = std::make_exception_ptr(TransactionConflictError(name_, cause));
    }
    // The server refuses this in a failed transaction, the client while an
    // interrupted statement is running.
    try {
      dataquery::detail::runRequestTask(
          MessageContext{}, [&] { transaction_.Execute("SELECT 1"); },
          dataquery::detail::kTransactionEndTimeout);
      return {std::move(cause), true};
    } catch (const std::exception&) {
      return {std::move(cause), false};
    }
  }

 private:
  // The client rolls back instead of a COMMIT that the server would turn into a
  // silent ROLLBACK. It has no separate type for this; an unrecognized text is
  // reported as an unknown outcome.
  static bool isAlreadyFailed(const std::exception& error) {
    return typeid(error) == typeid(pg::RuntimeError) &&
           std::string_view(error.what()).find("already failed") != std::string_view::npos;
  }

  std::string name_;
  pg::Transaction transaction_;
  std::chrono::milliseconds operationTimeout_;
};

inline pg::Transaction& connection(NativeTransaction& native) {
  auto* transaction = dynamic_cast<PostgreSQLTransaction*>(&native);
  if (!transaction)
    throw std::logic_error("the operation does not belong to the store of the transaction");
  return transaction->native();
}

class TransactionStore final {
 public:
  using Options = TransactionOptions;

  TransactionStore(pg::ClusterPtr cluster, std::chrono::milliseconds operationTimeout)
      : cluster_(std::move(cluster)), operationTimeout_(operationTimeout) {
    if (!cluster_) throw std::invalid_argument("Transaction PostgreSQL cluster is missing");
    if (operationTimeout_ < std::chrono::milliseconds::zero())
      throw std::invalid_argument("Transaction operation timeout cannot be negative");
  }

  [[nodiscard]] const void* identity() const noexcept { return cluster_.get(); }

  [[nodiscard]] Options options(const config::QueryEndpointConfig& config) const {
    return {config.isolationLevel, config.readOnly};
  }

  void checkJoin(const Options& outer, const Options& inner) const {
    const auto current = outer.isolationLevel.value_or(config::TransactionIsolationLevel::kReadCommitted);
    if (inner.isolationLevel && *inner.isolationLevel > current)
      throw std::invalid_argument(
          "isolation level is stricter than that of the enclosing transaction");
  }

  [[nodiscard]] std::unique_ptr<NativeTransaction> begin(const std::string& transaction,
                                                         const Options& options) {
    return std::make_unique<PostgreSQLTransaction>(
        transaction, beginAlive(*cluster_, nativeOptions(options), operationTimeout_),
        operationTimeout_);
  }

 private:
  static pg::TransactionOptions nativeOptions(const Options& options) {
    auto level = pg::IsolationLevel::kReadCommitted;
    switch (options.isolationLevel.value_or(config::TransactionIsolationLevel::kReadCommitted)) {
      case config::TransactionIsolationLevel::kReadCommitted:
        break;
      case config::TransactionIsolationLevel::kRepeatableRead:
        level = pg::IsolationLevel::kRepeatableRead;
        break;
      case config::TransactionIsolationLevel::kSerializable:
        level = pg::IsolationLevel::kSerializable;
        break;
    }
    return {level, options.readOnly ? pg::TransactionOptions::kReadOnly
                                    : pg::TransactionOptions::kReadWrite};
  }

  pg::ClusterPtr cluster_;
  std::chrono::milliseconds operationTimeout_;
};

}  // namespace detail

// Binds a Transaction to the pool of its connector. The operation timeout
// applies to each operation, not to the whole call; return a context with a
// deadline from beginRequest for that.
template <typename T, typename Handler>
void makeTransactionEndpoint(ITransactionStream<T>& stream,
                             userver::storages::postgres::ClusterPtr cluster, Handler&& handler,
                             std::chrono::milliseconds operationTimeout =
                                 std::chrono::milliseconds::zero()) {
  stream.setTransactionEndpoint(
      std::make_shared<TransactionEndpoint<T, Handler, detail::TransactionStore>>(
          stream, std::forward<Handler>(handler),
          detail::TransactionStore(std::move(cluster), operationTimeout)));
}

}  // namespace servicelib::dataquery::postgres
