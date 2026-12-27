// Transactions on a store that behaves differently from PostgreSQL.
#include "transaction_test.hpp"

#include <atomic>
#include <stop_token>

namespace {
using namespace transaction_test;
using Values = std::vector<int>;
using Log = std::vector<std::string>;
using Endings = std::vector<Ended>;
using Kinds = std::vector<std::string>;

struct Failure final : std::runtime_error {
  Failure() : std::runtime_error("no") {}
};

struct State final {
  Recorded<int> written;
  Recorded<std::string> log;
  Error commitError;
  std::chrono::milliseconds commitTime{};
  std::chrono::milliseconds operationTimeout{};
  bool beginFails{};
  bool failedOperationAborts{};
  std::atomic<int> open{}, begun{}, running{};
};

class Native final : public dataquery::NativeTransaction {
 public:
  explicit Native(std::shared_ptr<State> state) : state_(std::move(state)) {}
  ~Native() override { end("closed"); }

  std::chrono::milliseconds operationTimeout() const noexcept override {
    return state_->operationTimeout;
  }
  void commit() override {
    if (state_->commitTime > 0ms) {
      userver::engine::InterruptibleSleepFor(state_->commitTime);
      userver::engine::current_task::CancellationPoint();
    }
    end("commit");
    if (state_->commitError) std::rethrow_exception(std::exchange(state_->commitError, {}));
    for (int value : work) state_->written.add(value);
  }
  void rollback() override { end("rollback"); }
  OperationError operationError(Error error) override {
    return {std::move(error), !state_->failedOperationAborts};
  }

  std::vector<int> work;

 private:
  void end(const std::string& how) {
    if (std::exchange(ended_, true)) return;
    state_->log.add(how);
    --state_->open;
  }
  std::shared_ptr<State> state_;
  bool ended_{};
};

using Action = std::function<void(const MessageContext&, int)>;

// A plain Query joins, or writes by itself.
struct Write final {
  std::shared_ptr<State> state;
  Action action;
  bool query{};

  template <typename Stream>
  std::shared_ptr<dataquery::TransactionScope> transaction(const MessageContext& invocation,
                                                           Stream& stream) const {
    if (query) return dataquery::TransactionScope::find(invocation, state.get());
    return dataquery::TransactionScope::require(invocation, stream, stream.environment());
  }
  void execute(dataquery::NativeTransaction& native, const MessageContext& context, auto& sc, int&,
               const int& value, Plain&) {
    EXPECT_EQ(state->running++, 0);
    struct Finished final {
      std::atomic<int>& running;
      ~Finished() { --running; }
    } finished{state->running};
    userver::engine::Yield();
    if (action) action(context, value);
    dynamic_cast<Native&>(native).work.push_back(value);
    sc.collect(context, value);
  }
  void execute(const MessageContext& context, auto& sc, int&, const int& value, Plain&) {
    state->written.add(value);
    sc.collect(context, value);
  }
};

struct Store final {
  using Options = std::optional<Level>;
  using Function = EndpointFunction<Options>;
  std::shared_ptr<State> state = std::make_shared<State>();

  const void* identity() const { return state.get(); }
  Options options(const config::QueryEndpointConfig& config) const { return config.isolationLevel; }
  void checkJoin(const Options& outer, const Options& inner) const {
    if (inner > outer) throw std::runtime_error("stricter");
  }
  std::unique_ptr<dataquery::NativeTransaction> begin(const std::string&, const Options&) {
    if (state->beginFails) throw std::runtime_error("no connection");
    ++state->begun;
    ++state->open;
    return std::make_unique<Native>(state);
  }

  StepPtr write(Graph& graph, Action action = {}, Then then = {}, Plain handler = {}) const {
    return graph.statement(handler, Write{state, std::move(action)}, std::move(then));
  }
  StepPtr query(Graph& graph) const { return graph.query(Plain{}, Write{state, {}, true}); }

  std::shared_ptr<Recorded<Ended>> bind(const TransactionPtr& entry, Function function = {}) const {
    auto ended = function.ended;
    entry->setTransactionEndpoint(
        std::make_shared<dataquery::TransactionEndpoint<int, Function, Store>>(
            *entry, std::move(function), *this));
    return ended;
  }
  Values written() const { return state->written.all(); }
  Log log() const { return state->log.all(); }
  int open() const { return state->open.load(); }
};

Kinds kinds(const StepPtr& step) {
  Kinds result;
  for (const auto& error : step->errors()) result.push_back(kind(error));
  return result;
}

UTEST(Transaction, DecisionIsExecutedBeforeTheCallReturns) {
  for (const auto decision : {kCommit, kRollback}) {
    Store store;
    Graph graph;
    auto write = store.write(graph);
    auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
      write->run(context, 1);
      write->run(context, 2);
      out(context, value);
    });
    auto ended = store.bind(save);
    EXPECT_FALSE(call(save, collect([&](MessageContext context, int value) {
      EXPECT_EQ(value, 7);
      // The collector runs outside the transaction and only decides.
      EXPECT_FALSE(dataquery::TransactionScope::current(context));
      EXPECT_TRUE(store.log().empty());
      return decision;
    })));
    EXPECT_EQ(store.written(), decision == kCommit ? (Values{1, 2}) : Values{});
    EXPECT_EQ(store.open(), 0);
    EXPECT_EQ(write->values(), (Values{1, 2}));
    EXPECT_EQ(ended->all(), (Endings{{decision == kCommit ? Outcome::kCommitted
                                                          : Outcome::kRolledBack, ""}}));
  }
}

UTEST(Transaction, FailedOperationLeavesThroughTheErrorOutput) {
  for (const bool aborts : {false, true}) {
    Store store;
    store.state->failedOperationAborts = aborts;
    Graph graph;
    auto good = store.write(graph);
    auto bad = store.write(graph, [](const auto&, int) { throw Failure(); });
    auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
      good->run(context, 1);
      bad->run(context, 2);
      bad->run(context, 3);
      out(context, value);
    });
    auto ended = store.bind(save);
    const auto error = call(save, kCommit);
    ASSERT_EQ(bad->errors().size(), 2);
    EXPECT_EQ(text(bad->errors()[0]), "no");
    if (aborts) {
      EXPECT_EQ(kind(error), "aborted");
      EXPECT_THROW(std::rethrow_exception(causeOf(error)), Failure);
      EXPECT_EQ(text(error), "Transaction \"Save\": transaction aborted: no");
      EXPECT_EQ(ended->all(), (Endings{{Outcome::kFailed, "aborted"}}));
      EXPECT_EQ(store.written(), Values{});
    } else {
      EXPECT_FALSE(error);
      EXPECT_EQ(store.written(), Values{1});
    }
    EXPECT_EQ(store.open(), 0);
  }
}

UTEST(Transaction, NextOperationRunsInsideTheEmission) {
  Store store;
  Graph graph;
  auto second = store.write(graph);
  auto first = store.write(graph, {}, [&](const auto& context, int value) {
    second->run(context, value + 1);
  });
  auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
    first->run(context, 1);
    out(context, value);
  });
  store.bind(save);
  EXPECT_FALSE(call(save, kCommit));
  EXPECT_EQ(store.written(), (Values{1, 2}));
}

UTEST(Transaction, ApplicationDecidesAfterTheContextHasEnded) {
  for (const bool deadline : {true, false}) {
    for (const auto decision : {kCommit, kRollback, kContinue}) {
      Store store;
      Graph graph;
      std::stop_source caller;
      auto write = store.write(graph);
      auto late = store.write(graph);
      auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
        write->run(context, 1);
        if (!deadline) caller.request_stop();
        userver::engine::SleepFor(80ms);
        late->run(context, 2);
        out(context, value);
      });
      Store::Function function;
      if (deadline) function.timeout = 50ms;
      store.bind(save, function);
      auto collector = decide({decision});
      const auto error =
          call(save, collector, MessageContext{}.withExternalCancellation(caller.get_token()));
      EXPECT_EQ(kind(error), decision == kContinue ? "cancelled" : "");
      EXPECT_EQ(late->errors().size(), 1);
      EXPECT_EQ(collector->seen.all(), Values{7});
      EXPECT_EQ(store.written(), decision == kCommit ? Values{1} : Values{});
      EXPECT_EQ(store.open(), 0);
    }
  }
}

UTEST(Transaction, NoResultRollsBackWhenTheContextEnds) {
  for (const bool deadline : {true, false}) {
    Store store;
    Graph graph;
    std::stop_source caller;
    auto save = graph.transaction("Save", [&](const auto&, int, const Out&) {
      if (deadline) return;
      graph.spawn([&] {
        userver::engine::SleepFor(20ms);
        caller.request_stop();
      });
    });
    auto ended = store.bind(save);
    auto context = MessageContext{}.withExternalCancellation(caller.get_token());
    if (deadline) context = within(context, 20ms);
    EXPECT_EQ(kind(call(save, decide({kCommit}), context)), "cancelled");
    EXPECT_EQ(store.log(), Log{"rollback"});
    EXPECT_EQ(store.open(), 0);
    EXPECT_EQ(ended->all(), (Endings{{Outcome::kRolledBack, "cancelled"}}));
  }
}

UTEST(Transaction, OperationIsInterruptedByItsTimeoutNotTheCall) {
  Store store;
  store.state->operationTimeout = 20ms;
  Graph graph;
  auto slow = store.write(graph, [](const auto& context, int) {
    EXPECT_TRUE(context.deadline());
    userver::engine::InterruptibleSleepFor(30s);
    userver::engine::current_task::CancellationPoint();
  });
  auto write = store.write(graph);
  auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
    slow->run(context, 1);
    write->run(context, 2);
    out(context, value);
  });
  store.bind(save);
  EXPECT_FALSE(call(save, kCommit));
  EXPECT_EQ(slow->errors().size(), 1);
  EXPECT_EQ(store.written(), Values{2});
}

UTEST_MT(Transaction, ParallelBranchesAreQueued, 4) {
  Store store;
  Graph graph;
  auto write = store.write(graph);
  auto save = graph.transaction("Save", [&](const auto& context, int, const Out& out) {
    for (int number = 0; number < 8; ++number) {
      graph.spawn([&write, context, &out, number] {
        write->run(context, number);
        out(context, number);
      });
    }
  });
  store.bind(save);
  std::vector<TransactionDecision> decisions(8, kContinue);
  decisions.back() = kCommit;
  EXPECT_FALSE(call(save, decide(decisions)));
  auto written = store.written();
  std::sort(written.begin(), written.end());
  EXPECT_EQ(written, (Values{0, 1, 2, 3, 4, 5, 6, 7}));
  EXPECT_TRUE(write->errors().empty());
}

UTEST_MT(Transaction, ResultsAfterTheDecisionAreDroppedAndCallbacksDoNotOverlap, 4) {
  Store store;
  Graph graph;
  auto save = graph.transaction("Save", [&](const auto& context, int, const Out& out) {
    for (int number = 0; number < 3; ++number)
      graph.spawn([context, &out, number] { out(context, number); });
  });
  store.bind(save);
  std::atomic<int> calls{}, running{};
  EXPECT_FALSE(call(save, collect([&](MessageContext, int) {
    EXPECT_EQ(running++, 0);
    userver::engine::SleepFor(5ms);
    --running;
    return ++calls == 2 ? kCommit : kContinue;
  })));
  graph.join();
  EXPECT_EQ(calls.load(), 2);
}

UTEST(Transaction, LateOperationsAreRefused) {
  Store store;
  Graph graph;
  auto write = store.write(graph);
  auto query = store.query(graph);
  std::optional<MessageContext> kept;
  Out keptOut;
  auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
    kept = context;
    keptOut = out;
    out(context, value);
  });
  store.bind(save);
  auto collector = decide({kCommit});
  EXPECT_FALSE(call(save, collector));
  write->run(*kept, 1);
  query->run(*kept, 2);
  keptOut(*kept, 99);
  EXPECT_EQ(kinds(write), Kinds{"closed"});
  EXPECT_EQ(kinds(query), Kinds{"closed"});
  EXPECT_EQ(store.written(), Values{});
  EXPECT_EQ(collector->seen.all(), Values{7});
}

UTEST(Transaction, StatementNeedsATransactionAndAQueryJoinsOne) {
  Store store;
  Graph graph;
  auto write = store.write(graph);
  auto query = store.query(graph);
  auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
    write->run(context, 1);
    query->run(context, 2);
    out(context, value);
  });
  store.bind(save);
  EXPECT_FALSE(call(save, kRollback));
  EXPECT_EQ(store.written(), Values{});
  EXPECT_FALSE(call(save, kCommit));
  write->run({}, 9);
  ASSERT_EQ(kinds(write), Kinds{"required"});
  EXPECT_EQ(text(write->errors()[0]), "Statement \"Write\" runs only inside a Transaction");
  query->run({}, 3);
  EXPECT_EQ(store.written(), (Values{1, 2, 3}));
}

UTEST(Transaction, NestedCallJoins) {
  for (const auto decision : {kCommit, kRollback}) {
    Store store;
    Graph graph({{.name = "Inner"}, {.name = "Outer"}});
    auto write = store.write(graph);
    auto inner = graph.transaction("Inner", [&](const auto& context, int value, const Out& out) {
      write->run(context, 2);
      out(context, value);
    });
    auto ended = store.bind(inner);
    auto outer = graph.transaction("Outer", [&](const auto& context, int value, const Out& out) {
      write->run(context, 1);
      EXPECT_FALSE(call(inner, decide({decision}), context));
      EXPECT_TRUE(store.log().empty());
      write->run(context, 3);
      out(context, value);
    });
    store.bind(outer);
    const auto error = call(outer, kCommit);
    if (decision == kCommit) {
      EXPECT_FALSE(error);
      EXPECT_EQ(store.written(), (Values{1, 2, 3}));
      EXPECT_EQ(ended->all(), (Endings{{Outcome::kJoined, ""}}));
    } else {
      EXPECT_EQ(kind(error), "aborted");
      EXPECT_NE(text(error).find("\"Inner\" was rolled back"), std::string::npos) << text(error);
      EXPECT_EQ(ended->all(), (Endings{{Outcome::kRolledBack, ""}}));
      EXPECT_EQ(store.written(), Values{});
    }
    EXPECT_EQ(store.state->begun.load(), 1);
  }
}

UTEST(Transaction, StricterNestedCallIsRefusedAndAnotherStoreIsSeparate) {
  Store store, other;
  Graph graph({{.name = "Strict", .level = Level::kSerializable},
               {.name = "Separate"},
               {.name = "Outer"}});
  auto write = store.write(graph);
  auto separateWrite = other.write(graph);
  auto strict = graph.transaction(
      "Strict", [](const auto&, int, const Out&) { ADD_FAILURE() << "must not run"; });
  store.bind(strict);
  auto separate = graph.transaction("Separate", [&](const auto& context, int value, const Out& out) {
    separateWrite->run(context, 1);
    out(context, value);
  });
  other.bind(separate);
  auto outer = graph.transaction("Outer", [&](const auto& context, int value, const Out& out) {
    const auto refused = call(strict, decide({kCommit}), context);
    EXPECT_EQ(kind(refused), "not started");
    EXPECT_NE(text(refused).find("stricter"), std::string::npos);
    EXPECT_FALSE(call(separate, decide({kCommit}), context));
    write->run(context, 2);
    out(context, value);
  });
  store.bind(outer);
  EXPECT_FALSE(call(outer, kRollback));
  EXPECT_EQ(store.written(), Values{});
  EXPECT_EQ(other.written(), Values{1});
  EXPECT_EQ(store.open() + other.open(), 0);
}

UTEST(Transaction, CommitErrorsKeepTheirMeaning) {
  const auto cause = std::make_exception_ptr(Failure());
  const std::vector<std::pair<Error, Ended>> cases{
      {std::make_exception_ptr(TransactionConflictError("Save", cause)),
       {Outcome::kFailed, "conflict"}},
      {std::make_exception_ptr(TransactionCommitError("Save", cause)),
       {Outcome::kFailed, "commit failed"}},
      {std::make_exception_ptr(TransactionOutcomeUnknownError("Save", cause)),
       {Outcome::kUnknown, "unknown"}},
      {cause, {Outcome::kUnknown, "unknown"}}};
  for (const auto& [commitError, expected] : cases) {
    Store store;
    store.state->commitError = commitError;
    Graph graph;
    auto save = graph.transaction(
        "Save", [](const auto& context, int value, const Out& out) { out(context, value); });
    auto ended = store.bind(save);
    const auto error = call(save, kCommit);
    EXPECT_EQ(kind(error), expected.error);
    EXPECT_THROW(std::rethrow_exception(causeOf(error)), Failure);
    EXPECT_EQ(ended->all(), Endings{expected});
  }
}

UTEST(Transaction, UnconfirmedCommitIsUnknownAndClosesTheConnection) {
  Store store;
  store.state->commitTime = 60s;
  Graph graph;
  auto save = graph.transaction(
      "Save", [](const auto& context, int value, const Out& out) { out(context, value); });
  auto ended = store.bind(save);
  EXPECT_EQ(kind(call(save, kCommit)), "unknown");
  EXPECT_EQ(store.log(), Log{"closed"});
  EXPECT_EQ(store.open(), 0);
  EXPECT_EQ(ended->all(), (Endings{{Outcome::kUnknown, "unknown"}}));
}

UTEST(Transaction, NotStarted) {
  for (const std::string reason : {"refused", "store", "disabled", "cancelled"}) {
    Store store;
    store.state->beginFails = reason == "store";
    Graph graph({{.name = "Save", .enabled = reason != "disabled"}});
    auto save = graph.transaction(
        "Save", [](const auto&, int, const Out&) { ADD_FAILURE() << "must not run"; });
    Store::Function function;
    function.refuse = reason == "refused";
    auto ended = store.bind(save, function);
    std::stop_source caller;
    if (reason == "cancelled") caller.request_stop();
    const auto error = call(save, decide({kCommit}),
                            MessageContext{}.withExternalCancellation(caller.get_token()));
    EXPECT_EQ(kind(error), "not started") << reason;
    EXPECT_TRUE(causeOf(error)) << reason;
    EXPECT_EQ(store.open(), 0);
    EXPECT_EQ(ended->all().size(), reason == "store" || reason == "cancelled" ? 1 : 0) << reason;
  }
}

UTEST(Transaction, ExceptionRollsBackAndReachesTheCaller) {
  for (const std::string place : {"body", "behind", "collector"}) {
    Store store;
    Graph graph;
    const auto fail = [&](std::string_view where) {
      if (place == where) throw Failure();
    };
    auto write = store.write(graph, {}, [&](const auto&, int) { fail("behind"); });
    auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
      write->run(context, 1);
      fail("body");
      out(context, value);
    });
    auto ended = store.bind(save);
    const auto error = call(save, collect([&](MessageContext, int) {
      fail("collector");
      return kCommit;
    }));
    ASSERT_TRUE(error) << place;
    EXPECT_THROW(std::rethrow_exception(error), Failure);
    EXPECT_TRUE(write->errors().empty()) << "the graph behind an operation did not fail it";
    EXPECT_EQ(store.log(), Log{"rollback"});
    EXPECT_EQ(ended->all(), (Endings{{Outcome::kRolledBack, "other"}}));
    EXPECT_EQ(store.written(), Values{});
  }
}

UTEST(Transaction, CollectorThatThrowsOnAnotherTaskEndsTheCall) {
  Store store;
  Graph graph;
  auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
    graph.spawn([context, value, &out] { out(context, value); });
  });
  store.bind(save);
  const auto error =
      call(save, collect([](MessageContext, int) -> TransactionDecision { throw Failure(); }));
  ASSERT_TRUE(error);
  EXPECT_THROW(std::rethrow_exception(error), Failure);
  EXPECT_EQ(store.log(), Log{"rollback"});
}

// Cancelling the task of the caller must not leave a connection behind.
UTEST_MT(Transaction, CancelledTaskReleasesTheConnection, 2) {
  for (const std::string place : {"operation", "waiting", "commit"}) {
    Store store;
    if (place == "commit") store.state->commitTime = 200ms;
    Graph graph;
    userver::engine::SingleConsumerEvent entered;
    auto write = store.write(graph, [&](const auto&, int) {
      if (place != "operation") return;
      entered.Send();
      userver::engine::InterruptibleSleepFor(30s);
      userver::engine::current_task::CancellationPoint();
    });
    auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
      write->run(context, 1);
      if (place == "waiting") entered.Send();
      if (place == "commit") out(context, value);
    });
    auto ended = store.bind(save);
    auto caller = userver::engine::AsyncNoTracing([&] {
      return call(save, collect([&](MessageContext, int) {
        entered.Send();
        return kCommit;
      }));
    });
    ASSERT_TRUE(entered.WaitForEventFor(userver::utest::kMaxTestWaitTime));
    if (place == "commit") userver::engine::SleepFor(50ms);
    caller.RequestCancel();
    caller.WaitFor(userver::utest::kMaxTestWaitTime);
    ASSERT_TRUE(caller.IsFinished()) << place;
    EXPECT_EQ(store.open(), 0) << place;
    EXPECT_EQ(ended->all().size(), 1) << place;
    // A decision that was taken is executed.
    EXPECT_EQ(store.log(), Log{place == "commit" ? "commit" : "rollback"}) << place;
    EXPECT_EQ(store.written(), place == "commit" ? Values{1} : Values{}) << place;
  }
}

UTEST(Transaction, OperationCannotWaitForItsOwnConnection) {
  Store store;
  Graph graph({{.name = "Save"}, {.name = "Inner"}});
  auto other = store.write(graph);
  auto inner = graph.transaction(
      "Inner", [](const auto&, int, const Out&) { ADD_FAILURE() << "must not run"; });
  store.bind(inner);
  auto write = store.write(graph, [&](const auto& context, int value) {
    other->run(context, value);
    EXPECT_EQ(kind(call(inner, decide({kCommit}), context)), "not started");
  });
  auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
    write->run(context, 1);
    out(context, value);
  });
  store.bind(save);
  EXPECT_FALSE(call(save, kCommit));
  ASSERT_EQ(other->errors().size(), 1);
  EXPECT_NE(text(other->errors()[0]).find("before it has finished"), std::string::npos);
  EXPECT_EQ(store.written(), Values{1});
}

UTEST(Transaction, ReplacedContextDoesNotLoseTheTransaction) {
  Store store;
  Graph graph;
  auto write = store.write(graph, {}, {}, Plain{.detached = true});
  auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
    write->run(context, 1);
    out(context, value);
  });
  store.bind(save);
  EXPECT_FALSE(call(save, kRollback));
  EXPECT_EQ(write->values(), Values{1});
  EXPECT_TRUE(write->errors().empty());
  EXPECT_EQ(store.written(), Values{});
}

UTEST(Transaction, Metrics) {
  Store store;
  Graph graph;
  auto write = store.write(graph);
  auto save = graph.transaction("Save", [&](const auto& context, int value, const Out& out) {
    write->run(context, 1);
    out(context, value);
  });
  store.bind(save);
  EXPECT_FALSE(call(save, kCommit));
  write->run({}, 1);
  auto& metrics = graph.environment.metrics;
  EXPECT_EQ(metrics.counter("dataquery_endpoint.requests_total",
                            {{"connector", "database"}, {"endpoint", "Save options"},
                             {"operation", "Transaction"}}).count(), 1);
  metrics::Labels labels{{"statement", "Write"}, {"operation", "Execute"}};
  EXPECT_EQ(metrics.counter("dataquery_statement.requests_total", labels).count(), 2);
  EXPECT_EQ(metrics.counter("dataquery_statement.results_total", labels).count(), 1);
  labels["outcome"] = "error";
  EXPECT_EQ(metrics.counter("dataquery_statement.failures_total", labels).count(), 1);
}

// The Statement operator itself, connected the way a generated graph does it.
UTEST(Transaction, StatementStreamInAGraph) {
  Store store;
  Graph graph;
  auto& environment = graph.environment;
  auto save = makeTransaction<int, int, Environment>(
      environment.config.entries[0], environment);
  using Consumer = dataquery::Endpoint<int, int, Error, Plain, Write>;
  std::shared_ptr<Consumer> consumer;
  auto& statement = save->statement(
      environment.config.steps[0], StreamType<int>{}, StreamType<Error>{},
      make_function([&](MessageContext context, const int& value) {
        consumer->consume(std::move(context), Payload<int>::make(value));
      }, "statement-test"));
  consumer = std::make_shared<Consumer>(statement, Plain{}, Write{store.state, {}});
  save->setSource(statement);
  store.bind(save);
  auto collector = decide({kCommit});
  EXPECT_FALSE(call(save, collector));
  EXPECT_EQ(store.written(), Values{7});
  EXPECT_EQ(collector->seen.all(), Values{7});
}
}  // namespace
