#pragma once

#include <cstdint>
#include <stdexcept>
#include <utility>

#include <servicelib/dataquery/endpoint.hpp>
#include <servicelib/dataquery/postgres/transaction.hpp>
#include <userver/storages/postgres/cluster.hpp>
#include <userver/storages/postgres/portal.hpp>
#include <userver/storages/postgres/transaction.hpp>

namespace servicelib::dataquery::postgres {
namespace detail {
inline void checkContext(const MessageContext& context) {
  if (context.cancelled()) throw OperationCancelledError("Query cancelled");
  userver::engine::current_task::CancellationPoint();
}

// Keep rollback ahead of EndRequest, including cancellation and mapper failure.
// Transaction's native destructor returns the connection to its owning pool.
class Rollback final {
 public:
  explicit Rollback(userver::storages::postgres::Transaction& transaction)
      : transaction_(transaction) {}
  Rollback(const Rollback&) = delete;
  Rollback& operator=(const Rollback&) = delete;
  ~Rollback() {
    if (committed_) return;
    userver::engine::TaskCancellationBlocker blocker;
    try { transaction_.Rollback(); } catch (const std::exception&) {}
  }
  void committed() noexcept { committed_ = true; }
 private:
  userver::storages::postgres::Transaction& transaction_;
  bool committed_{false};
};

// The task of the request ends at its deadline or operation timeout and cancels
// the statement, so the client applies no shorter limit of its own.
inline userver::storages::postgres::Transaction begin(
    userver::storages::postgres::Cluster& cluster) {
  return beginAlive(cluster, userver::storages::postgres::Transaction::RW,
                    std::chrono::milliseconds::zero());
}

inline void requirePortals() {
  if (!userver::storages::postgres::Portal::IsSupportedByDriver()) {
    throw std::invalid_argument("Query Rows requires native userver PostgreSQL portal support");
  }
}

template <typename Query, typename Context, typename State, typename Handler>
void fetchRows(userver::storages::postgres::Transaction& transaction, std::uint32_t fetchSize,
               const MessageContext& context, Context& sc, State& state, Query& query,
               Handler& handler) {
  auto portal = query(transaction);
  while (!portal.Done()) {
    checkContext(context);
    const auto rows = portal.Fetch(fetchSize);
    for (const auto& row : rows) {
      checkContext(context);
      handler.handleRow(context, sc, state, row);
    }
  }
}

template <typename Context, typename State, typename T, typename Handler>
void rowsInTransaction(NativeTransaction& native, std::uint32_t fetchSize,
                       const MessageContext& context, Context& sc, State& state, const T& input,
                       Handler& handler) {
  checkContext(context);
  auto query = handler.buildQuery(context, sc, state, input);
  fetchRows(connection(native), fetchSize, context, sc, state, query, handler);
}

template <typename Context, typename State, typename T, typename Handler>
void executeInTransaction(NativeTransaction& native, const MessageContext& context, Context& sc,
                          State& state, const T& input, Handler& handler) {
  checkContext(context);
  auto query = handler.buildQuery(context, sc, state, input);
  const auto result = query(connection(native));
  checkContext(context);
  handler.handleResult(context, sc, state, result);
}
}  // namespace detail

// buildQuery(context, sc, state, input) returns a callable taking Transaction&.
// It uses native MakePortal(query, typedArgs...) so no parameter types are
// erased, SQL is not interpolated, and application query construction stays code.
class Rows final {
 public:
  Rows(userver::storages::postgres::ClusterPtr cluster, std::uint32_t fetchSize)
      : cluster_(std::move(cluster)), fetchSize_(fetchSize) {
    if (!cluster_) throw std::invalid_argument("Query PostgreSQL cluster is missing");
    if (!fetchSize_) throw std::invalid_argument("Query fetch size must be positive");
    detail::requirePortals();
  }

  // An open transaction of this cluster is joined.
  template <typename Stream>
  std::shared_ptr<TransactionScope> transaction(const MessageContext& invocation, Stream&) const {
    return TransactionScope::find(invocation, cluster_.get());
  }

  template <typename Context, typename State, typename T, typename Handler>
  void execute(NativeTransaction& native, const MessageContext& context, Context& sc, State& state,
               const T& input, Handler& handler) {
    detail::rowsInTransaction(native, fetchSize_, context, sc, state, input, handler);
  }

  template <typename State, typename T, typename Handler, typename R, typename E>
  void execute(MessageContext context, StreamContext<T, R, E>& sc, State& state, const T& input,
               Handler& handler) {
    detail::checkContext(context);
    auto query = handler.buildQuery(context, sc, state, input);
    // Rows describes the result shape, not whether the SQL mutates data:
    // DML RETURNING uses the same bounded portal path as SELECT.
    auto transaction = detail::begin(*cluster_);
    detail::Rollback rollback(transaction);
    detail::fetchRows(transaction, fetchSize_, context, sc, state, query, handler);
    detail::checkContext(context);
    transaction.Commit();
    rollback.committed();
  }
 private:
  userver::storages::postgres::ClusterPtr cluster_;
  std::uint32_t fetchSize_;
};

// The callable returned by buildQuery uses native Transaction::Execute and
// returns ResultSet. Commit precedes mapping; mapper failure never retries SQL.
class Execute final {
 public:
  explicit Execute(userver::storages::postgres::ClusterPtr cluster)
      : cluster_(std::move(cluster)) {
    if (!cluster_) throw std::invalid_argument("Query PostgreSQL cluster is missing");
  }

  // An open transaction of this cluster is joined.
  template <typename Stream>
  std::shared_ptr<TransactionScope> transaction(const MessageContext& invocation, Stream&) const {
    return TransactionScope::find(invocation, cluster_.get());
  }

  template <typename Context, typename State, typename T, typename Handler>
  void execute(NativeTransaction& native, const MessageContext& context, Context& sc, State& state,
               const T& input, Handler& handler) {
    detail::executeInTransaction(native, context, sc, state, input, handler);
  }

  template <typename State, typename T, typename Handler, typename R, typename E>
  void execute(MessageContext context, StreamContext<T, R, E>& sc, State& state, const T& input,
               Handler& handler) {
    detail::checkContext(context);
    auto query = handler.buildQuery(context, sc, state, input);
    auto result = [&] {
      auto transaction = detail::begin(*cluster_);
      detail::Rollback rollback(transaction);
      auto result = query(transaction);
      detail::checkContext(context);
      transaction.Commit();
      rollback.committed();
      return result;
    }();
    handler.handleResult(context, sc, state, result);
  }
 private:
  userver::storages::postgres::ClusterPtr cluster_;
};

// The operations of a Statement use the connection of the innermost open
// transaction. They have the same handlers as Rows and Execute.
class RowsStatement final {
 public:
  explicit RowsStatement(std::uint32_t fetchSize = 256) : fetchSize_(fetchSize) {
    if (!fetchSize_) throw std::invalid_argument("Statement fetch size must be positive");
    detail::requirePortals();
  }

  template <typename Stream>
  std::shared_ptr<TransactionScope> transaction(const MessageContext& invocation,
                                                Stream& stream) const {
    return TransactionScope::require(invocation, stream, stream.environment());
  }

  template <typename Context, typename State, typename T, typename Handler>
  void execute(NativeTransaction& native, const MessageContext& context, Context& sc, State& state,
               const T& input, Handler& handler) {
    detail::rowsInTransaction(native, fetchSize_, context, sc, state, input, handler);
  }

 private:
  std::uint32_t fetchSize_;
};

class ExecuteStatement final {
 public:
  template <typename Stream>
  std::shared_ptr<TransactionScope> transaction(const MessageContext& invocation,
                                                Stream& stream) const {
    return TransactionScope::require(invocation, stream, stream.environment());
  }

  template <typename Context, typename State, typename T, typename Handler>
  void execute(NativeTransaction& native, const MessageContext& context, Context& sc, State& state,
               const T& input, Handler& handler) {
    detail::executeInTransaction(native, context, sc, state, input, handler);
  }
};
}  // namespace servicelib::dataquery::postgres
