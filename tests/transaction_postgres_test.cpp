// The PostgreSQL adapter against a disposable server: make test-postgresql.
#include "transaction_test.hpp"

#include <atomic>
#include <cstdlib>
#include <string_view>

#include <servicelib/dataquery/postgres/operations.hpp>
#include <userver/storages/postgres/cluster.hpp>
#include <userver/storages/postgres/io/integral_types.hpp>
#include <userver/storages/postgres/utest/cluster_local.hpp>

namespace {
using namespace transaction_test;
namespace pg = userver::storages::postgres;
using dataquery::postgres::TransactionOptions;
using Values = std::vector<int>;
using Endings = std::vector<Ended>;
using Function = EndpointFunction<TransactionOptions>;

constexpr std::string_view kInsert = "INSERT INTO items VALUES ($1)";

// Emits the first column of every row, or the number of affected rows.
struct Sql final : Plain {
  explicit Sql(std::string_view value, bool fails = false) : sql(value), refuse(fails) {}
  std::string sql;
  bool refuse;

  auto buildQuery(MessageContext, auto&, State&, const int& value) {
    return [this, value](pg::Transaction& transaction) {
      return sql.find("$1") == std::string::npos ? transaction.Execute(pg::Query{sql})
                                                 : transaction.Execute(pg::Query{sql}, value);
    };
  }
  void handleResult(MessageContext context, auto& sc, State&, const pg::ResultSet& result) {
    if (refuse) throw std::runtime_error("application");
    sc.collect(std::move(context), static_cast<int>(result.RowsAffected()));
  }
};

struct SqlRows final : Plain {
  explicit SqlRows(std::string_view value, bool fails = false) : sql(value), refuse(fails) {}
  std::string sql;
  bool refuse;

  auto buildQuery(MessageContext, auto&, State&, const int&) {
    return [this](pg::Transaction& transaction) { return transaction.MakePortal(pg::Query{sql}); };
  }
  void handleRow(MessageContext context, auto& sc, State&, const pg::Row& row) {
    if (refuse) throw std::runtime_error("application");
    sc.collect(std::move(context), row[0].template As<int>());
  }
};

const pg::CommandControl kAdmin{10s, 9s};

class Database final {
 public:
  explicit Database(const std::vector<Definition>& definitions = {{.name = "Save"}},
                    std::size_t size = 1, std::chrono::milliseconds timeout = 0ms)
      : graph(definitions),
        size_(size),
        timeout_(timeout),
        local_(settings(size)),
        localAdmin_(settings(2)) {
    const auto* disposable = std::getenv("SA_QUERY_DISPOSABLE");
    if (!disposable || std::string_view(disposable) != "1")
      throw std::runtime_error("the test needs a disposable server");
    cluster = local_.GetCluster();
    admin_ = localAdmin_.GetCluster();
    admin("DROP TABLE IF EXISTS items");
    admin("CREATE TABLE items (value int PRIMARY KEY)");
  }

  void admin(const std::string& sql) {
    admin_->Execute(pg::ClusterHostType::kMaster, kAdmin, pg::Query{sql});
  }
  int number(const std::string& sql) {
    return admin_->Execute(pg::ClusterHostType::kMaster, kAdmin, pg::Query{sql})
        .AsSingleRow<int>();
  }
  Values items() {
    return admin_
        ->Execute(pg::ClusterHostType::kMaster, kAdmin, "SELECT value FROM items ORDER BY value")
        .AsContainer<Values>();
  }
  void terminate(int pid) {
    number("SELECT pg_terminate_backend(" + std::to_string(pid) + ")::int");
    userver::engine::SleepFor(50ms);
  }

  StepPtr execute(std::string_view sql, bool refuse = false) {
    return graph.statement(Sql(sql, refuse), dataquery::postgres::ExecuteStatement{});
  }
  StepPtr write() { return execute(kInsert); }
  StepPtr rows(std::string_view sql, bool refuse = false, Then then = {}) {
    return graph.statement(SqlRows(sql, refuse), dataquery::postgres::RowsStatement{},
                           std::move(then));
  }
  std::shared_ptr<Recorded<Ended>> bind(const TransactionPtr& entry, Function function = {}) {
    auto ended = function.ended;
    dataquery::postgres::makeTransactionEndpoint<int>(*entry, cluster, std::move(function),
                                                      timeout_);
    return ended;
  }

  // A body that runs the steps in order with the given values.
  TransactionPtr sequence(std::vector<std::pair<StepPtr, int>> steps) {
    return graph.transaction(
        "Save", [steps = std::move(steps)](const auto& context, int value, const Out& out) {
          for (const auto& [step, input] : steps) step->run(context, input);
          out(context, value);
        });
  }

  // Every connection is usable again and no transaction is left open.
  void checkClean() {
    graph.join();
    {
      std::vector<pg::Transaction> open;
      for (std::size_t index = 0; index < size_; ++index) {
        open.push_back(acquire());
        EXPECT_EQ(open.back().Execute("SELECT 1").AsSingleRow<int>(), 1);
      }
      for (auto& transaction : open) transaction.Rollback();
    }
    for (int attempt = 0;; ++attempt) {
      if (number("SELECT count(*)::int FROM pg_stat_activity "
                 "WHERE state LIKE 'idle in transaction%'") == 0)
        break;
      ASSERT_LT(attempt, 50) << "a transaction was left open";
      userver::engine::SleepFor(50ms);
    }
  }

  Graph graph;
  pg::ClusterPtr cluster;

 private:
  static pg::ClusterSettings settings(std::size_t size) {
    auto result = pg::utest::MakeDefaultClusterSettings();
    result.pool_settings = {1, size, size * 4};
    return result;
  }

  // After connection errors the pool limits new connections.
  pg::Transaction acquire() {
    for (int attempt = 0;; ++attempt) {
      try {
        return cluster->Begin({}, pg::CommandControl{500ms, 400ms});
      } catch (const pg::PoolError&) {
        if (attempt == 40) throw;
      }
    }
  }

  std::size_t size_;
  std::chrono::milliseconds timeout_;
  // Its default command limits, two seconds and 500 ms, are less than a test needs.
  pg::utest::ClusterLocal local_;
  pg::utest::ClusterLocal localAdmin_;
  pg::ClusterPtr admin_;
};

pg::SqlState stateOf(const Error& error) {
  try {
    std::rethrow_exception(error);
  } catch (const std::exception& failure) {
    return dataquery::postgres::detail::sqlState(failure).value_or(pg::SqlState::kUnknownState);
  }
}

UTEST(TransactionPostgres, Decisions) {
  for (const auto decision : {kCommit, kRollback}) {
    Database database;
    auto first = database.write(), second = database.write();
    auto save = database.sequence({{first, 1}, {second, 2}});
    auto ended = database.bind(save);
    EXPECT_FALSE(call(save, collect([&](MessageContext, int) {
      EXPECT_EQ(database.items(), Values{}) << "not committed yet";
      return decision;
    })));
    EXPECT_EQ(database.items(), decision == kCommit ? (Values{1, 2}) : Values{});
    EXPECT_EQ(first->values(), Values{1});
    EXPECT_EQ(second->values(), Values{1});
    EXPECT_EQ(ended->all(), (Endings{{decision == kCommit ? Outcome::kCommitted
                                                          : Outcome::kRolledBack, ""}}));
    database.checkClean();
  }
}

UTEST(TransactionPostgres, FailedStatementForbidsTheCommit) {
  Database database;
  auto write = database.write();
  auto save = database.sequence({{write, 1}, {write, 1}, {write, 2}});
  auto ended = database.bind(save);
  const auto error = call(save, kCommit);
  ASSERT_EQ(kind(error), "aborted") << text(error);
  // The first failure with its type, not the refusals that follow it.
  EXPECT_EQ(stateOf(causeOf(error)), pg::SqlState::kUniqueViolation);
  EXPECT_EQ(write->errors().size(), 2);
  EXPECT_EQ(ended->all(), (Endings{{Outcome::kFailed, "aborted"}}));
  EXPECT_FALSE(call(save, kRollback));
  EXPECT_EQ(database.items(), Values{});
  database.checkClean();
}

UTEST(TransactionPostgres, ApplicationErrorLeavesTheTransactionUsable) {
  Database database;
  auto refused = database.execute(kInsert, true);
  // Most of the result is still in the portal when the function fails.
  auto unread = database.rows("SELECT generate_series(1, 100000)", true);
  auto write = database.write();
  auto save = database.sequence({{refused, 1}, {unread, 0}, {write, 2}});
  database.bind(save);
  EXPECT_FALSE(call(save, kCommit));
  EXPECT_EQ(database.items(), (Values{1, 2}));
  ASSERT_EQ(refused->errors().size(), 1);
  EXPECT_EQ(text(refused->errors()[0]), "application");
  EXPECT_EQ(unread->errors().size(), 1);
  EXPECT_TRUE(write->errors().empty());
  database.checkClean();
}

UTEST(TransactionPostgres, RowsAreReadBeforeTheNextStatementRuns) {
  Database database;
  auto write = database.write();
  auto read = database.rows("SELECT * FROM generate_series(1, 600)", false,
                            [&](const auto& context, int value) { write->run(context, value); });
  auto save = database.sequence({{read, 0}});
  database.bind(save);
  EXPECT_FALSE(call(save, kCommit));
  EXPECT_EQ(database.items().size(), 600);
  EXPECT_TRUE(read->errors().empty() && write->errors().empty());
  database.checkClean();
}

UTEST_MT(TransactionPostgres, ParallelBranchesShareTheConnection, 4) {
  Database database;
  auto write = database.write();
  auto save = database.graph.transaction("Save", [&](const auto& context, int, const Out& out) {
    for (int number = 0; number < 8; ++number) {
      database.graph.spawn([&, context, number] {
        write->run(context, number);
        out(context, number);
      });
    }
  });
  database.bind(save);
  std::vector<TransactionDecision> decisions(8, kContinue);
  decisions.back() = kCommit;
  EXPECT_FALSE(call(save, decide(decisions)));
  EXPECT_EQ(database.items(), (Values{0, 1, 2, 3, 4, 5, 6, 7}));
  EXPECT_TRUE(write->errors().empty());
  database.checkClean();
}

UTEST(TransactionPostgres, QueriesOfTheSameConnectorJoin) {
  Database database;
  auto execute =
      database.graph.query(Sql(kInsert), dataquery::postgres::Execute(database.cluster));
  auto rows = database.graph.query(SqlRows("SELECT value FROM items"),
                                   dataquery::postgres::Rows(database.cluster, 32));
  auto save = database.sequence({{execute, 1}, {rows, 0}});
  database.bind(save);
  EXPECT_FALSE(call(save, kRollback));
  EXPECT_EQ(rows->values(), Values{1});
  EXPECT_EQ(database.items(), Values{});
  execute->run({}, 5);
  EXPECT_EQ(database.items(), Values{5});
  EXPECT_TRUE(execute->errors().empty());
  database.checkClean();
}

UTEST(QueryPostgres, ReplacesConnectionsThatDiedInThePool) {
  constexpr std::size_t kSize = 3;
  Database database({{.name = "Save"}}, kSize);
  auto write =
      database.graph.query(Sql(kInsert), dataquery::postgres::Execute(database.cluster));
  auto rows = database.graph.query(SqlRows("SELECT value FROM items ORDER BY value"),
                                   dataquery::postgres::Rows(database.cluster, 32));
  Values pids;
  {
    std::vector<pg::Transaction> open;
    for (std::size_t index = 0; index < kSize; ++index) {
      open.push_back(database.cluster->Begin({}, kAdmin));
      pids.push_back(open.back().Execute("SELECT pg_backend_pid()").AsSingleRow<int>());
    }
    for (auto& transaction : open) transaction.Rollback();
  }
  for (const auto pid : pids) database.terminate(pid);
  const auto started = std::chrono::steady_clock::now();
  write->run({}, 1);
  for (std::size_t index = 0; index < kSize; ++index) rows->run({}, 0);
  EXPECT_LT(std::chrono::steady_clock::now() - started, 2s);
  EXPECT_TRUE(write->errors().empty());
  EXPECT_TRUE(rows->errors().empty());
  EXPECT_EQ(rows->values(), (Values{1, 1, 1}));
  EXPECT_EQ(database.items(), Values{1});
}

// The default limits of the native pool are two seconds and 500 ms.
UTEST(QueryPostgres, OnlyTheOperationTimeoutLimitsAStatement) {
  Database database;
  auto slow = database.graph.query(Sql("SELECT pg_sleep(3)"),
                                   dataquery::postgres::Execute(database.cluster));
  auto rows = database.graph.query(SqlRows("SELECT 1 FROM pg_sleep(3)"),
                                   dataquery::postgres::Rows(database.cluster, 32));
  slow->run({}, 0);
  rows->run({}, 0);
  EXPECT_TRUE(slow->errors().empty());
  EXPECT_EQ(rows->values(), Values{1});
  const auto started = std::chrono::steady_clock::now();
  slow->run(within({}, 300ms), 0);
  EXPECT_LT(std::chrono::steady_clock::now() - started, 2s);
  EXPECT_EQ(slow->errors().size(), 1);
  database.checkClean();
}

UTEST(TransactionPostgres, NestedCalls) {
  for (const auto decision : {kCommit, kRollback}) {
    Database database({{.name = "Inner"},
                       {.name = "Strict", .level = Level::kSerializable},
                       {.name = "Outer"}});
    auto write = database.write();
    auto inner =
        database.graph.transaction("Inner", [&](const auto& context, int value, const Out& out) {
          write->run(context, 2);
          out(context, value);
        });
    auto ended = database.bind(inner);
    auto strict = database.graph.transaction(
        "Strict", [](const auto&, int, const Out&) { ADD_FAILURE() << "must not run"; });
    database.bind(strict);
    auto outer =
        database.graph.transaction("Outer", [&](const auto& context, int value, const Out& out) {
          write->run(context, 1);
          const auto refused = call(strict, decide({kCommit}), context);
          EXPECT_EQ(kind(refused), "not started");
          EXPECT_NE(text(refused).find("stricter"), std::string::npos);
          EXPECT_FALSE(call(inner, decide({decision}), context));
          out(context, value);
        });
    database.bind(outer);
    const auto error = call(outer, kCommit);
    if (decision == kCommit) {
      EXPECT_FALSE(error) << text(error);
      EXPECT_EQ(database.items(), (Values{1, 2}));
      EXPECT_EQ(ended->all(), (Endings{{Outcome::kJoined, ""}}));
    } else {
      EXPECT_EQ(kind(error), "aborted");
      EXPECT_EQ(database.items(), Values{});
    }
    database.checkClean();
  }
}

UTEST(TransactionPostgres, Options) {
  constexpr std::string_view kOptions =
      "SELECT CASE current_setting('transaction_isolation') WHEN 'read committed' THEN 10 "
      "WHEN 'repeatable read' THEN 20 ELSE 30 END "
      "+ CASE current_setting('transaction_read_only') WHEN 'on' THEN 1 ELSE 0 END";
  struct Case final {
    std::optional<Level> level;
    bool readOnly;
    bool change;
    int expected;
  };
  for (const auto& item : {Case{{}, false, false, 10}, Case{Level::kRepeatableRead, true, false, 21},
                           Case{{}, false, true, 30}}) {
    Database database({{.name = "Save", .level = item.level, .readOnly = item.readOnly}});
    auto seen = database.rows(kOptions);
    auto save = database.sequence({{seen, 0}});
    Function function;
    if (item.change)
      function.change = [](TransactionOptions& options) {
        options.isolationLevel = Level::kSerializable;
      };
    database.bind(save, function);
    EXPECT_FALSE(call(save, kCommit));
    EXPECT_EQ(seen->values(), Values{item.expected});
    database.checkClean();
  }
}

UTEST_MT(TransactionPostgres, SerializableConflict, 2) {
  Database database({{.name = "Save", .level = Level::kSerializable}}, 2);
  auto count = database.rows("SELECT count(*)::int FROM items");
  auto write = database.write();
  std::atomic<int> arrived{};
  auto save =
      database.graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
        count->run(context, 0);
        ++arrived;
        while (arrived < 2) userver::engine::SleepFor(1ms);
        write->run(context, value);
        out(context, value);
      });
  database.bind(save);
  const auto start = [&](int value) {
    return userver::engine::AsyncNoTracing(
        [&, value] { return call(save, decide({kCommit}), {}, value); });
  };
  auto first = start(1), second = start(2);
  const auto one = first.Get(), two = second.Get();
  ASSERT_NE(static_cast<bool>(one), static_cast<bool>(two)) << "exactly one conflicts";
  const auto error = one ? one : two;
  // The server reports it from the commit, or from the write before it.
  EXPECT_TRUE(kind(error) == "conflict" || kind(causeOf(error)) == "conflict") << text(error);
  EXPECT_EQ(database.items().size(), 1);
  database.checkClean();
}

UTEST(TransactionPostgres, CommitIsRejectedOrLost) {
  const std::vector<std::pair<std::string, Ended>> cases{
      {"RAISE EXCEPTION 'rejected';", {Outcome::kFailed, "commit failed"}},
      {"RAISE EXCEPTION 'conflict' USING ERRCODE = '40001';", {Outcome::kFailed, "conflict"}},
      {"PERFORM pg_terminate_backend(pg_backend_pid()); PERFORM pg_sleep(1);",
       {Outcome::kUnknown, "unknown"}},
      // No answer within the time of a commit.
      {"PERFORM pg_sleep(8);", {Outcome::kUnknown, "unknown"}}};
  for (const auto& [action, expected] : cases) {
    Database database;
    database.admin("CREATE OR REPLACE FUNCTION at_commit() RETURNS trigger LANGUAGE plpgsql AS $$ "
                   "BEGIN " + action + " RETURN NULL; END $$");
    database.admin("CREATE CONSTRAINT TRIGGER last AFTER INSERT ON items DEFERRABLE INITIALLY "
                   "DEFERRED FOR EACH ROW EXECUTE FUNCTION at_commit()");
    auto write = database.write();
    auto save = database.sequence({{write, 1}});
    auto ended = database.bind(save);
    const auto error = call(save, kCommit);
    EXPECT_EQ(kind(error), expected.error) << action << text(error);
    EXPECT_TRUE(causeOf(error));
    EXPECT_EQ(ended->all(), Endings{expected});
    database.checkClean();
    if (expected.outcome == Outcome::kFailed) {
      EXPECT_EQ(database.items(), Values{});
    }
    database.admin("DROP TRIGGER last ON items");
    database.admin("DELETE FROM items");
    EXPECT_FALSE(call(save, kCommit)) << action;
    EXPECT_EQ(database.items(), Values{1}) << "the pool still works";
    database.checkClean();
  }
}

UTEST(TransactionPostgres, ConnectionLostInTheBodyAndStaleInThePool) {
  Database database;
  auto pid = database.rows("SELECT pg_backend_pid()");
  auto write = database.write();
  bool kill = true;
  auto save =
      database.graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
        pid->run(context, 0);
        write->run(context, 1);
        if (kill) {
          database.terminate(pid->values().back());
          write->run(context, 2);
        }
        out(context, value);
      });
  database.bind(save);
  EXPECT_EQ(kind(call(save, kCommit)), "aborted");
  EXPECT_EQ(database.items(), Values{});
  kill = false;
  EXPECT_FALSE(call(save, kCommit));
  database.admin("DELETE FROM items");
  // The idle connection dies in the pool; nothing has run on it.
  database.terminate(pid->values().back());
  // The check after BEGIN notices it and takes another one.
  EXPECT_FALSE(call(save, kCommit));
  EXPECT_EQ(database.items(), Values{1});
  database.checkClean();
}

UTEST(TransactionPostgres, ConnectionLostWhileNothingRunsMakesTheCommitUnknown) {
  Database database;
  auto pid = database.rows("SELECT pg_backend_pid()");
  auto save = database.sequence({{pid, 0}});
  database.bind(save);
  const auto error = call(save, collect([&](MessageContext, int) {
    database.terminate(pid->values()[0]);
    return kCommit;
  }));
  EXPECT_EQ(kind(error), "unknown") << text(error);
  database.checkClean();
}

UTEST(TransactionPostgres, ConnectionLostDuringAStatement) {
  Database database;
  auto statement = database.execute("SELECT pg_terminate_backend(pg_backend_pid()), pg_sleep(1)");
  auto save = database.sequence({{statement, 0}});
  database.bind(save);
  EXPECT_EQ(kind(call(save, kCommit)), "aborted");
  EXPECT_EQ(statement->errors().size(), 1);
  database.checkClean();
}

UTEST(TransactionPostgres, DeadlineBetweenStatements) {
  for (const auto decision : {kCommit, kRollback, kContinue}) {
    Database database;
    auto write = database.write();
    auto save =
        database.graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
          write->run(context, 1);
          userver::engine::SleepFor(350ms);
          out(context, value);
        });
    Function function;
    function.timeout = 300ms;
    database.bind(save, function);
    EXPECT_EQ(kind(call(save, decision)), decision == kContinue ? "cancelled" : "");
    EXPECT_EQ(database.items(), decision == kCommit ? Values{1} : Values{});
    database.checkClean();
  }
}

UTEST(TransactionPostgres, StatementIsInterrupted) {
  for (const bool operation : {true, false}) {
    Database database({{.name = "Save"}}, 1, operation ? 200ms : 0ms);
    auto slow = database.execute("SELECT pg_sleep(3)");
    auto save = database.sequence({{slow, 0}});
    Function function;
    if (!operation) function.timeout = 200ms;
    database.bind(save, function);
    const auto started = std::chrono::steady_clock::now();
    const auto error = call(save, kCommit);
    EXPECT_EQ(kind(error), "aborted") << text(error);
    EXPECT_LT(std::chrono::steady_clock::now() - started, 2s);
    EXPECT_EQ(slow->errors().size(), 1);
    EXPECT_FALSE(call(save, kRollback));
    database.checkClean();
  }
}

// The limits of the connector apply, not the native default of the pool.
UTEST(TransactionPostgres, SlowStatementAndCommitWithinTheLimits) {
  Database database;
  database.admin("CREATE OR REPLACE FUNCTION at_commit() RETURNS trigger LANGUAGE plpgsql AS $$ "
                 "BEGIN PERFORM pg_sleep(1); RETURN NULL; END $$");
  database.admin("CREATE CONSTRAINT TRIGGER last AFTER INSERT ON items DEFERRABLE INITIALLY "
                 "DEFERRED FOR EACH ROW EXECUTE FUNCTION at_commit()");
  auto slow = database.execute("SELECT pg_sleep(1)");
  auto write = database.write();
  auto save = database.sequence({{slow, 0}, {write, 1}});
  database.bind(save);
  const auto error = call(save, kCommit);
  EXPECT_FALSE(error) << text(error);
  EXPECT_EQ(database.items(), Values{1});
  database.checkClean();
}

UTEST(TransactionPostgres, OwnSqlCannotEndTheTransactionUnnoticed) {
  Database database;
  auto save = database.sequence({{database.write(), 1}, {database.execute("COMMIT"), 0}});
  database.bind(save);
  const auto error = call(save, kCommit);
  EXPECT_EQ(kind(error), "unknown");
  EXPECT_NE(text(error).find("own SQL"), std::string::npos) << text(error);
  database.checkClean();
}

UTEST_MT(TransactionPostgres, CancelledTaskAndWaitingForThePool, 2) {
  Database database;
  auto write = database.write();
  auto slow = database.execute("SELECT pg_sleep(1)");
  auto save = database.sequence({{write, 1}, {slow, 0}});
  database.bind(save);
  auto cancelled = userver::engine::AsyncNoTracing([&] { return call(save, kCommit); });
  userver::engine::SleepFor(200ms);
  cancelled.RequestCancel();
  EXPECT_ANY_THROW({
    if (cancelled.Get()) throw std::runtime_error("reported");
  });
  EXPECT_EQ(database.items(), Values{});
  // The lock of the cancelled call is gone, so the same key can be written.
  const auto error = call(save, collect([&](MessageContext context, int) {
    // The only connection is busy: waiting for it ends with the deadline.
    EXPECT_EQ(kind(call(save, decide({kCommit}), within(context, 100ms))), "not started");
    return kCommit;
  }));
  EXPECT_FALSE(error) << text(error);
  EXPECT_EQ(database.items(), Values{1});
  database.checkClean();
}
}  // namespace
