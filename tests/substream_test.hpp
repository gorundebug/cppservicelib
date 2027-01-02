#pragma once

#include <atomic>
#include <stdexcept>
#include <stop_token>
#include <thread>

#include <userver/engine/sleep.hpp>
#include <userver/utils/async.hpp>

namespace {

using TestSubStream = servicelib::SubStream<
    int, int, OperatorApp::TStreamExecutionEnvironment>;

template <typename Function>
std::shared_ptr<TestSubStream> subStreamForTest(int id, Function function) {
  auto& app = operatorApp();
  servicelib::config::SubStreamConfig config;
  config.id = id;
  config.idSource = id + 1;
  config.name = "substream-" + std::to_string(id);
  auto entry = servicelib::makeSubStream<
      int, int, OperatorApp::TStreamExecutionEnvironment>(config, app);
  servicelib::config::MapStreamConfig result;
  result.id = id + 1;
  result.idSource = id;
  result.name = config.name + "-result";
  auto& source = entry->map(
      result, servicelib::StreamType<int>{},
      servicelib::make_function(std::move(function), "substream-test"));
  entry->setSource(source);
  return entry;
}

template <typename Function>
auto subStreamCollector(Function function) {
  return std::make_shared<servicelib::SubStreamCollectorFunc<int>>(
      std::move(function));
}

auto subStreamForLateResultTest(
    int id, servicelib::MessageContext& savedContext,
    userver::engine::SingleConsumerEvent& entered) {
  auto& app = operatorApp();
  servicelib::config::SubStreamConfig config;
  config.id = id;
  config.idSource = id + 1;
  config.name = "substream-" + std::to_string(id);
  auto entry = servicelib::makeSubStream<
      int, int, OperatorApp::TStreamExecutionEnvironment>(config, app);
  servicelib::config::InputStreamConfig resultConfig;
  resultConfig.id = id + 1;
  resultConfig.name = config.name + "-late-result";
  auto source = servicelib::makeInputStream<
      int, int, int, OperatorApp::TStreamExecutionEnvironment>(
      resultConfig, nullptr, app);
  servicelib::config::MapStreamConfig bodyConfig;
  bodyConfig.id = id + 2;
  bodyConfig.idSource = id;
  bodyConfig.name = config.name + "-body";
  entry->map(bodyConfig, servicelib::StreamType<int>{},
             servicelib::make_function(
                 [&savedContext, &entered](auto context, auto&, int, auto&&) {
                   savedContext = std::move(context);
                   entered.Send();
                 },
                 "substream-late-result-test"));
  entry->setSource(*source);
  return std::make_pair(std::move(entry), std::move(source));
}

}  // namespace

TEST(SubStream, TypedContextKeysSurviveClonesButAreNotTransportIds) {
  servicelib::ContextKey<int> first;
  servicelib::ContextKey<int> second;
  const auto parent = servicelib::MessageContext{}.withStreamId("same");
  const auto bound = parent.withLocalValue(first, std::make_shared<int>(17));
  const auto child = bound.withPriority(5).withSampling(true).withStreamId("changed");
  ASSERT_TRUE(child.localValue(first));
  EXPECT_EQ(*child.localValue(first), 17);
  EXPECT_FALSE(child.localValue(second));
  EXPECT_FALSE(parent.localValue(first));
  EXPECT_FALSE(servicelib::MessageContext{}.withStreamId("same").localValue(first));
}

UTEST(SubStream, CollectorDecidesCompletionAndDropsLaterValues) {
  auto entry = subStreamForTest(500, [](auto context, auto&, int value, auto&& out) {
    out.out(context, value);
    out.out(context, value + 1);
    out.out(context, value + 2);
  });
  std::vector<int> values;
  entry->consume({}, servicelib::Payload<int>::make(10),
                 subStreamCollector([&](auto, int value) {
                   values.push_back(value);
                   return values.size() == 2;
                 }));
  EXPECT_EQ(values, (std::vector<int>{10, 11}));
}

UTEST(SubStream, HundredConcurrentCallsWithSameParentAreIsolated) {
  auto entry = subStreamForTest(510, [](auto context, auto&, int value, auto&& out) {
    userver::engine::SleepFor(std::chrono::milliseconds(1));
    out.out(context, value * 2);
  });
  const auto parent = servicelib::MessageContext{}.withStreamId("shared-parent");
  using Task = decltype(userver::utils::Async("substream", [] {}));
  std::vector<Task> tasks;
  for (int i = 0; i < 100; ++i) {
    tasks.push_back(userver::utils::Async("substream", [entry, parent, i] {
      int received = -1;
      entry->consume(parent, servicelib::Payload<int>::make(i),
                     subStreamCollector([&](auto context, int value) {
                       EXPECT_EQ(context.streamId(), parent.streamId());
                       received = value;
                       return true;
                     }));
      EXPECT_EQ(received, i * 2);
    }));
  }
  for (auto& task : tasks) task.Get();
}

UTEST(SubStream, RecursiveBusinessCallRestoresOuterContext) {
  std::weak_ptr<servicelib::ISubStream<int, int>> recursive;
  auto entry = subStreamForTest(520, [&recursive](auto context, auto&, int value, auto&& out) {
    if (value < 0) {
      recursive.lock()->consume(
          context, servicelib::Payload<int>::make(-value),
          subStreamCollector([&out](auto outerContext, int result) {
            out.out(outerContext, result + 1);
            return true;
          }));
    } else {
      out.out(context, value * 2);
    }
  });
  recursive = entry;
  int received = -1;
  entry->consume({}, servicelib::Payload<int>::make(-7),
                 subStreamCollector([&](auto, int value) {
                   received = value;
                   return true;
                 }));
  EXPECT_EQ(received, 15);
}

UTEST(SubStream, CollectorMayInvokeSameSubStream) {
  auto entry = subStreamForTest(530, [](auto context, auto&, int value, auto&& out) {
    out.out(context, value * 2);
  });
  int received = -1;
  entry->consume({}, servicelib::Payload<int>::make(3),
                 subStreamCollector([&](auto context, int value) {
                   entry->consume(context, servicelib::Payload<int>::make(value),
                                  subStreamCollector([&](auto, int nested) {
                                    received = nested;
                                    return true;
                                  }));
                   return true;
                 }));
  EXPECT_EQ(received, 12);
}

UTEST(SubStream, CancelledCallDropsRetainedLateResultAndReleasesCollector) {
  servicelib::MessageContext savedContext;
  userver::engine::SingleConsumerEvent entered;
  auto [entry, source] = subStreamForLateResultTest(540, savedContext, entered);
  std::stop_source stop;
  std::atomic<int> called{0};
  auto collector = subStreamCollector([&](auto, int) {
    ++called;
    return true;
  });
  std::weak_ptr<servicelib::SubStreamCollector<int>> weak = collector;
  auto task = userver::utils::Async("substream-cancel", [entry, &stop, collector] {
    entry->consume(servicelib::MessageContext{}.withStopToken(stop.get_token()),
                   servicelib::Payload<int>::make(1), collector);
  });
  collector.reset();
  ASSERT_TRUE(entered.WaitForEventFor(userver::utest::kMaxTestWaitTime));
  stop.request_stop();
  EXPECT_THROW(task.Get(), std::runtime_error);
  task = {};
  EXPECT_TRUE(weak.expired());
  source->consume(savedContext, servicelib::Payload<int>::make(1));
  EXPECT_EQ(called.load(), 0);
}

UTEST(SubStream, DeadlineAndExternalCancellationEndWaiting) {
  auto entry = subStreamForTest(550, [](auto, auto&, int, auto&&) {});
  auto collector = subStreamCollector([](auto, int) { return false; });
  EXPECT_THROW(
      entry->consume(servicelib::MessageContext{}.withDeadline(
                         std::chrono::steady_clock::now() + std::chrono::milliseconds(5)),
                     servicelib::Payload<int>::make(1), collector),
      std::runtime_error);
  std::stop_source stop;
  stop.request_stop();
  EXPECT_THROW(
      entry->consume(servicelib::MessageContext{}.withExternalCancellation(stop.get_token()),
                     servicelib::Payload<int>::make(1), collector),
      std::runtime_error);
}

UTEST(SubStream, CollectorFailureReturnsToCaller) {
  auto entry = subStreamForTest(560, [](auto context, auto&, int value, auto&& out) {
    out.out(context, value);
  });
  EXPECT_THROW(entry->consume({}, servicelib::Payload<int>::make(1),
                             subStreamCollector([](auto, int) -> bool {
                               throw std::logic_error("collector failed");
                             })),
               std::logic_error);
}

UTEST(SubStream, CancellationDrainsAnActiveCollector) {
  for (const bool completed : {false, true}) {
  SCOPED_TRACE(completed);
  userver::engine::SingleConsumerEvent entered;
  userver::engine::SingleConsumerEvent release;
  std::atomic<bool> returned{false};
  auto call = std::make_shared<servicelib::detail::SubStreamCall<int>>(
      servicelib::MessageContext{}, subStreamCollector([&](auto, int) {
        entered.Send();
        EXPECT_TRUE(release.WaitForEventFor(userver::utest::kMaxTestWaitTime));
        return completed;
      }));
  auto delivery = userver::utils::Async("substream-delivery", [call] { call->deliver(1); });
  ASSERT_TRUE(entered.WaitForEventFor(userver::utest::kMaxTestWaitTime));
  call->cancel();
  auto waiter = userver::utils::Async("substream-close", [call, &returned, completed] {
    if (completed) {
      EXPECT_NO_THROW(call->wait({}));
    } else {
      EXPECT_THROW(call->wait({}), std::runtime_error);
    }
    call->close();
    returned = true;
  });
  userver::engine::SleepFor(std::chrono::milliseconds(5));
  EXPECT_FALSE(returned.load());
  release.Send();
  delivery.Get();
  waiter.Get();
  EXPECT_TRUE(returned.load());
  }
}

UTEST(SubStream, CollectorCompletionWinsItsOwnCancellation) {
  for (const bool completed : {false, true}) {
    SCOPED_TRACE(completed);
    auto entry = subStreamForTest(completed ? 590 : 580, [](auto context, auto&, int value, auto&& out) {
      out.out(context, value);
    });
    std::stop_source stop;
    int called = 0;
    auto consume = [&] {
      entry->consume(servicelib::MessageContext{}.withStopToken(stop.get_token()),
                     servicelib::Payload<int>::make(1),
                     subStreamCollector([&](auto, int) {
                       ++called;
                       stop.request_stop();
                       return completed;
                     }));
    };
    if (completed) {
      EXPECT_NO_THROW(consume());
    } else {
      EXPECT_THROW(consume(), std::runtime_error);
    }
    EXPECT_EQ(called, 1);
  }
}

UTEST(SubStream, TaskCancellationReleasesCallbackAndDropsLateValues) {
  servicelib::MessageContext savedContext;
  userver::engine::SingleConsumerEvent entered;
  auto [entry, source] = subStreamForLateResultTest(570, savedContext, entered);
  std::atomic<int> called{0};
  auto task = userver::utils::Async("substream-task-cancel", [entry, &called] {
    entry->consume({}, servicelib::Payload<int>::make(1),
                   subStreamCollector([&](auto, int) {
                     ++called;
                     return true;
                   }));
  });
  ASSERT_TRUE(entered.WaitForEventFor(userver::utest::kMaxTestWaitTime));
  task.RequestCancel();
  EXPECT_ANY_THROW(task.Get());
  source->consume(savedContext, servicelib::Payload<int>::make(1));
  EXPECT_EQ(called.load(), 0);
}

UTEST_MT(SubStream, DeferredResultAndCollectorProgressOnOneWorker, 1) {
  servicelib::MessageContext savedContext;
  userver::engine::SingleConsumerEvent entered;
  userver::engine::SingleConsumerEvent collectorEntered;
  userver::engine::SingleConsumerEvent releaseCollector;
  auto [entry, source] = subStreamForLateResultTest(610, savedContext, entered);
  const auto worker = std::this_thread::get_id();
  const auto context = servicelib::MessageContext{}
                           .withStreamId("one-worker-call")
                           .withDeadline(std::chrono::steady_clock::now() +
                                         std::chrono::seconds(5));
  std::atomic<bool> returned{false};
  int received = -1;
  auto call = userver::utils::Async("deferred-substream-call", [&] {
    EXPECT_EQ(std::this_thread::get_id(), worker);
    entry->consume(context, servicelib::Payload<int>::make(7),
                   subStreamCollector([&](auto resultContext, int value) {
                     EXPECT_EQ(std::this_thread::get_id(), worker);
                     EXPECT_EQ(resultContext.streamId(), "one-worker-call");
                     collectorEntered.Send();
                     EXPECT_TRUE(releaseCollector.WaitForEventFor(
                         userver::utest::kMaxTestWaitTime));
                     received = value;
                     return true;
                   }));
    returned.store(true);
  });
  ASSERT_TRUE(entered.WaitForEventFor(userver::utest::kMaxTestWaitTime));
  EXPECT_FALSE(returned.load());
  auto delivery = userver::utils::Async("deferred-substream-result", [&] {
    EXPECT_EQ(std::this_thread::get_id(), worker);
    source->consume(savedContext, servicelib::Payload<int>::make(42));
  });
  const bool collectorStarted = collectorEntered.WaitForEventFor(
      userver::utest::kMaxTestWaitTime);
  EXPECT_TRUE(collectorStarted);
  EXPECT_FALSE(returned.load());
  releaseCollector.Send();
  delivery.Get();
  call.Get();
  EXPECT_TRUE(returned.load());
  EXPECT_EQ(received, 42);
}

TEST(Operators, DirectAsyncMetadataKeepsNestedCallsInline) {
  auto& app = operatorApp();
  for (const bool async : {false, true}) {
    SCOPED_TRACE(async);
    std::vector<int> order;
    const auto worker = std::this_thread::get_id();
    servicelib::DirectCaller<int>* caller = nullptr;
    auto input = inputStream<int>(app, async ? 632 : 630, "inline-call-input");
    auto& sink = input->sink(
        sinkConfig(async ? 633 : 631, "inline-call-output"),
        servicelib::StreamType<int>{},
        servicelib::make_function(
            [&](servicelib::MessageContext context, const int& value) {
              EXPECT_EQ(std::this_thread::get_id(), worker);
              EXPECT_EQ(context.streamId(), "inline-nested-call");
              order.push_back(value);
              if (value == 1) {
                caller->consume(context, servicelib::Payload<int>::make(2));
              }
              order.push_back(-value);
            },
            "inline-call-test"));
    servicelib::DirectCaller<int> direct{sink, callerParams()};
    caller = &direct;
    direct.consume(
        servicelib::MessageContext{}.withStreamId("inline-nested-call"),
        servicelib::Payload<int>::make(1));
    EXPECT_EQ(order, (std::vector<int>{1, 2, -2, -1}));

    EXPECT_EQ(direct.statistics().count(), 2);
  }
}

namespace {
struct GroupResults {
  servicelib::CallResult<int> first;
  servicelib::CallResult<int> second;
};

struct GroupFunction {
  bool stopEarly{};
  GroupResults outcome;
  bool done(servicelib::MessageContext, const int&, const GroupResults& results) const {
    return stopEarly && results.first.ok();
  }
  template <typename Output>
  void results(servicelib::MessageContext context, const int& value,
               const GroupResults& results, Output&& out) {
    EXPECT_FALSE(context.deadline());
    outcome = results;
    out.out(context, value);
  }
};

struct GroupHandle final : servicelib::ISubStreamHandle<int, int> {
  std::shared_ptr<TestSubStream> target;
  servicelib::config::SubStreamConfig config;
  explicit GroupHandle(std::shared_ptr<TestSubStream> entry) : target(std::move(entry)) {
    config.id = static_cast<int>(target->getConfigId());
    config.name = target->getName();
  }
  const servicelib::config::SubStreamConfig& getConfig() const override { return config; }
  void consume(servicelib::MessageContext context, servicelib::Payload<int> value,
               std::shared_ptr<servicelib::SubStreamCollector<int>> collector) override {
    target->consume(std::move(context), std::move(value), std::move(collector));
  }
};
}  // namespace

UTEST(CallGroup, SequentialParallelResultsAndEarlyStop) {
  auto& app = operatorApp();
  const auto echo = [](auto context, auto&, int value, auto&& out) {
    out.out(context, value);
    out.out(context, -1);
  };
  for (int iteration = 0; iteration < 3; ++iteration) {
    const int base = 900 + 10 * iteration;
    const bool stop = iteration == 1;
    const bool parallel = iteration == 2;
    std::shared_ptr<servicelib::ISubStreamHandle<int, int>> a = std::make_shared<GroupHandle>(subStreamForTest(base, echo));
    std::shared_ptr<servicelib::ISubStreamHandle<int, int>> b = std::make_shared<GroupHandle>(subStreamForTest(base + 2, echo));
    servicelib::config::SubStreamConfig entryConfig;
    entryConfig.id = base + 4; entryConfig.name = "group-entry";
    auto entry = servicelib::makeSubStream<int, int, OperatorApp::TStreamExecutionEnvironment>(entryConfig, app);
    servicelib::config::CallGroupStreamConfig cfg;
    cfg.id = base + 5; cfg.name = "group"; cfg.callMode = parallel ? "Parallel" : "Sequential"; cfg.timeout = 1000; cfg.stopEarly = stop;
    GroupFunction function{stop, {}};
    auto& group = entry->callGroup(cfg, servicelib::StreamType<int>{}, std::ref(function), std::vector{
      servicelib::makeGroupCall<int, GroupResults>(a, [](auto, const int& value) { return value; }, &GroupResults::first),
      parallel ? servicelib::makeGroupCall<int, GroupResults>(b, [](auto, const int& value) { return value + 1; }, &GroupResults::second)
               : servicelib::makeOrderedGroupCall<int, GroupResults>(b, [](auto, const int& value, const GroupResults& done) { return value + *done.first.value; }, &GroupResults::second)
    });
    entry->setSource(group);
    entry->consume({}, servicelib::Payload<int>::make(5), subStreamCollector([](auto, int value) { EXPECT_EQ(value, 5); return true; }));
    ASSERT_TRUE(function.outcome.first.ok());
    EXPECT_EQ(function.outcome.first.value, 5);
    if (stop) {
      ASSERT_TRUE(function.outcome.second.err);
      try { std::rethrow_exception(function.outcome.second.err); }
      catch (const servicelib::CallError& error) { EXPECT_EQ(error.kind, servicelib::CallErrorKind::NotStarted); }
    } else {
      EXPECT_TRUE(function.outcome.second.ok());
      EXPECT_EQ(function.outcome.second.value, parallel ? 6 : 10);
    }
  }
}

UTEST(CallGroup, RunningCallReportsWhyTheGroupEnded) {
  auto& app = operatorApp();
  // Later than the start of the other call, so that stopping finds it running.
  const auto echo = [](auto context, auto&, int value, auto&& out) {
    userver::engine::SleepFor(std::chrono::milliseconds(10));
    out.out(context, value);
  };
  const auto silent = [](auto, auto&, int, auto&&) { userver::engine::SleepFor(std::chrono::milliseconds(10)); };
  for (int iteration = 0; iteration < 4; ++iteration) {
    const int base = 940 + 10 * iteration;
    const bool stop = iteration % 2 == 1;
    const bool parallel = iteration >= 2;
    std::shared_ptr<servicelib::ISubStreamHandle<int, int>> a = std::make_shared<GroupHandle>(subStreamForTest(base, echo));
    std::shared_ptr<servicelib::ISubStreamHandle<int, int>> b = std::make_shared<GroupHandle>(subStreamForTest(base + 2, silent));
    servicelib::config::SubStreamConfig entryConfig;
    entryConfig.id = base + 4; entryConfig.name = "group-entry";
    auto entry = servicelib::makeSubStream<int, int, OperatorApp::TStreamExecutionEnvironment>(entryConfig, app);
    servicelib::config::CallGroupStreamConfig cfg;
    cfg.id = base + 5; cfg.name = "group"; cfg.callMode = parallel ? "Parallel" : "Sequential"; cfg.timeout = 50; cfg.stopEarly = stop;
    GroupFunction function{stop, {}};
    auto& group = entry->callGroup(cfg, servicelib::StreamType<int>{}, std::ref(function), std::vector{
      servicelib::makeGroupCall<int, GroupResults>(a, [](auto, const int& value) { return value; }, &GroupResults::first),
      servicelib::makeGroupCall<int, GroupResults>(b, [](auto, const int& value) { return value; }, &GroupResults::second)
    });
    entry->setSource(group);
    entry->consume({}, servicelib::Payload<int>::make(5), subStreamCollector([](auto, int) { return true; }));
    EXPECT_TRUE(function.outcome.first.ok());
    ASSERT_TRUE(function.outcome.second.err);
    const auto expected = !stop ? servicelib::CallErrorKind::DeadlineExceeded
        : parallel ? servicelib::CallErrorKind::Stopped : servicelib::CallErrorKind::NotStarted;
    try { std::rethrow_exception(function.outcome.second.err); }
    catch (const servicelib::CallError& error) { EXPECT_EQ(error.kind, expected) << iteration; }
    catch (const std::exception& error) { ADD_FAILURE() << iteration << ": not a CallError: " << error.what(); }
  }
}
