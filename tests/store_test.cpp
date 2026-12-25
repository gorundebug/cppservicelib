#include <any>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

#include <userver/engine/single_consumer_event.hpp>
#include <userver/engine/task/single_threaded_task_processors_pool.hpp>
#include <userver/engine/sleep.hpp>
#include <userver/engine/task/task_with_result.hpp>
#include <userver/utest/utest.hpp>
#include <userver/utils/async.hpp>

#include <servicelib/runtime/environment/environment.hpp>
#include <servicelib/runtime/store/hashmap.hpp>
#include <servicelib/runtime/serde/serdeimpl.hpp>
#include <servicelib/runtime/store/rotatingmap.hpp>
#include <servicelib/runtime/testlog/testlog.hpp>
#include <servicelib/runtime/testmetrics/testmetrics.hpp>

namespace {

using namespace std::chrono_literals;

constexpr char kServiceName[] = "store-test-service";
constexpr char kJoinStoreName[] = "test-join-store";

class TestConfig final : public servicelib::config::IConfig {
 public:
  std::vector<const servicelib::config::ServiceConfig*> GetServices()
      const override {
    return {};
  }
  std::vector<servicelib::config::StreamConfigRef> GetStreams() const override {
    return {};
  }
  std::vector<servicelib::config::DataConnectorConfigRef> GetDataConnectors()
      const override {
    return {};
  }
  std::vector<servicelib::config::EndpointConfigRef> GetEndpoints()
      const override {
    return {};
  }
  std::vector<const servicelib::config::PoolConfig*> GetPools() const override {
    return {};
  }
  std::vector<const servicelib::config::LinkConfig*> GetLinks() const override {
    return {};
  }
  std::vector<const servicelib::config::ModuleConfig*> GetModules()
      const override {
    return {};
  }
  std::vector<const servicelib::config::TypeConfig*> GetTypes() const override {
    return {};
  }
};

class TestEnvironment final : public servicelib::IRuntimeEnvironment {
 public:
  TestEnvironment() : runtime_config_(config_) {
    service_config_.name = kServiceName;
  }

  servicelib::pool::ITaskPool* getTaskPool(const std::string&) override { return nullptr; }
  servicelib::pool::IPriorityTaskPool* getPriorityTaskPool(const std::string&) override { return nullptr; }
  std::shared_ptr<const servicelib::config::RuntimeConfig>
  getRuntimeConfigSnapshot() const override {
    return std::make_shared<const servicelib::config::RuntimeConfig>(
        runtime_config_);
  }
  std::shared_ptr<const servicelib::config::ServiceConfig>
  getServiceConfigSnapshot() const {
    return std::make_shared<const servicelib::config::ServiceConfig>(
        service_config_);
  }
  const std::string& getServiceName() const noexcept override { return service_config_.name; }
  servicelib::log::Logger& getLogger() override { return log_; }
  servicelib::metrics::Metrics& getMetrics() override { return metrics_; }
  servicelib::tracing::Tracing* getTracing() override { return nullptr; }

  servicelib::testmetrics::TestMetrics& metrics() { return metrics_; }

 private:
  TestConfig config_;
  servicelib::config::RuntimeConfig runtime_config_;
  servicelib::config::ServiceConfig service_config_;
  servicelib::testlog::TestLog log_;
  servicelib::testmetrics::TestMetrics metrics_;
};

template <typename Storage>
class StopStorageOnExit final {
 public:
  explicit StopStorageOnExit(Storage& storage) : storage_(storage) {}
  ~StopStorageOnExit() { storage_.stop(servicelib::Context{}); }

  StopStorageOnExit(const StopStorageOnExit&) = delete;
  StopStorageOnExit& operator=(const StopStorageOnExit&) = delete;

 private:
  Storage& storage_;
};

servicelib::metrics::Labels JoinLabels() {
  return {{"name", kJoinStoreName}, {"service", kServiceName}};
}

servicelib::store::JoinStorageConfig JoinConfig(
    std::chrono::steady_clock::duration ttl = std::chrono::hours(1), bool renew_ttl = false) {
  return {.name = kJoinStoreName, .ttl = ttl, .renewTtl = renew_ttl};
}

UTEST(RotatingMap, BasicOperationsAndLifecycle) {
  using Map = servicelib::store::RotatingMap<std::string, int>;

  EXPECT_THROW(Map(0ms), std::invalid_argument);
  Map map{1h};

  map.set("one", 1);
  ASSERT_TRUE(map.get("one").has_value());
  EXPECT_EQ(*map.get("one"), 1);
  EXPECT_EQ(map.size(), 1);
  EXPECT_THROW(map.set("one", 2), servicelib::store::DuplicateKeyError);
  EXPECT_FALSE(map.get("missing").has_value());

  ASSERT_TRUE(map.pop("one").has_value());
  EXPECT_FALSE(map.pop("one").has_value());
  EXPECT_EQ(map.size(), 0);

  map.start(servicelib::Context{});
  EXPECT_THROW(map.start(servicelib::Context{}),
               servicelib::store::StoreAlreadyStartedError);
  map.stop(servicelib::Context{});
  map.stop(servicelib::Context{});

  // Go's lifecycle only controls the rotation timer; map operations remain
  // available after stop.
  map.set("after-stop", 7);
  EXPECT_EQ(*map.get("after-stop"), 7);
}

UTEST(RotatingMap, RotationPreservesBothGenerations) {
  servicelib::store::RotatingMap<std::string, int> map{25ms, 0};
  map.set("before", 1);
  map.start(servicelib::Context{});
  StopStorageOnExit stop_guard{map};

  userver::engine::SleepFor(60ms);
  EXPECT_EQ(*map.get("before"), 1);
  EXPECT_THROW(map.set("before", 2), servicelib::store::DuplicateKeyError);

  map.set("after", 2);
  EXPECT_EQ(map.size(), 2);
  EXPECT_EQ(*map.get("before"), 1);
  EXPECT_EQ(*map.get("after"), 2);
  EXPECT_EQ(*map.pop("before"), 1);
  EXPECT_EQ(*map.pop("after"), 2);
  EXPECT_EQ(map.size(), 0);
}

UTEST(HashMapJoinStorage, RejectsNonPositiveTtlAtInitialization) {
  TestEnvironment environment;
  using Storage = servicelib::store::HashMapJoinStorage<std::string>;
  EXPECT_THROW(Storage(environment, JoinConfig(0ms)), std::invalid_argument);
  EXPECT_THROW(Storage(environment, JoinConfig(-1ms)), std::invalid_argument);
}

UTEST(HashMapJoinStorage, LifecycleAggregationAndMetrics) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig()};

  EXPECT_THROW(storage.joinValue(servicelib::Context{}, "key", 0, 1,
                                 [](auto&, std::exception_ptr) { return false; }),
               servicelib::store::StoreNotStartedError);
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};
  EXPECT_THROW(storage.start(servicelib::Context{}),
               servicelib::store::StoreAlreadyStartedError);

  std::atomic<int> callbacks{0};
  const auto callback = [&](servicelib::store::JoinValues& values, std::exception_ptr) {
    callbacks.fetch_add(1, std::memory_order_relaxed);
    if (values.size() < 2 || values[0].empty() || values[1].empty()) {
      return false;
    }
    EXPECT_EQ(std::any_cast<int>(values[0][0]), 42);
    EXPECT_EQ(std::any_cast<std::string>(values[1][0]), "value");
    return true;
  };

  storage.joinValue(servicelib::Context{}, "key", 0, 42, callback);
  EXPECT_EQ(storage.size(), 1);
  storage.joinValue(servicelib::Context{}, "key", 1, std::string{"value"},
                    callback);

  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 2);
  EXPECT_EQ(storage.size(), 0);
  EXPECT_EQ(environment.metrics()
                .gauge("hashmap_join_storage.count", JoinLabels())
                .value(),
            0);

  storage.stop(servicelib::Context{});
  EXPECT_THROW(storage.joinValue(servicelib::Context{}, "key", 0, 1, callback),
               servicelib::store::StoreStoppedError);
}

UTEST(HashMapJoinStorage, ConcurrentSameKeySerializesCallbacks) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig()};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  constexpr std::size_t kTasks = 64;
  std::atomic<std::size_t> callbacks{0};
  std::atomic<std::size_t> largest_batch{0};
  const auto callback = [&](servicelib::store::JoinValues& values, std::exception_ptr) {
    callbacks.fetch_add(1, std::memory_order_relaxed);
    const std::size_t size = values[0].size();
    std::size_t observed = largest_batch.load(std::memory_order_relaxed);
    while (observed < size && !largest_batch.compare_exchange_weak(
                                  observed, size, std::memory_order_relaxed)) {
    }
    return false;
  };

  std::vector<userver::engine::TaskWithResult<void>> tasks;
  tasks.reserve(kTasks);
  for (std::size_t i = 0; i < kTasks; ++i) {
    tasks.push_back(userver::utils::Async("join-store-test", [&, i] {
      storage.joinValue(servicelib::Context{}, "shared", 0, i, callback);
    }));
  }
  for (auto& task : tasks) {
    task.Get();
  }

  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), kTasks);
  EXPECT_EQ(largest_batch.load(std::memory_order_relaxed), kTasks);
  EXPECT_EQ(storage.size(), 1);
  EXPECT_EQ(environment.metrics()
                .gauge("hashmap_join_storage.count", JoinLabels())
                .value(),
            1);
}

UTEST(HashMapJoinStorage, TtlExpiryRemovesItemExactlyOnce) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig(50ms)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> callbacks{0};
  userver::engine::SingleConsumerEvent expired;
  const auto callback = [&](servicelib::store::JoinValues&, std::exception_ptr) {
    if (callbacks.fetch_add(1, std::memory_order_acq_rel) == 1) {
      expired.Send();
    }
    return false;
  };

  storage.joinValue(servicelib::Context{}, "key", 0, 1, callback);
  ASSERT_TRUE(expired.WaitForEventFor(userver::utest::kMaxTestWaitTime));
  userver::engine::SleepFor(30ms);

  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 2);
  EXPECT_EQ(storage.size(), 0);
  EXPECT_EQ(environment.metrics()
                .counter("hashmap_join_storage.evictions_total", JoinLabels())
                .count(),
            1);
  EXPECT_EQ(environment.metrics()
                .gauge("hashmap_join_storage.count", JoinLabels())
                .value(),
            0);
}

UTEST(HashMapJoinStorage, ContextDeadlineOverridesConfiguredTtl) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig(1h)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> callbacks{0};
  userver::engine::SingleConsumerEvent expired;
  const auto callback = [&](servicelib::store::JoinValues&, std::exception_ptr) {
    if (callbacks.fetch_add(1, std::memory_order_acq_rel) == 1) {
      expired.Send();
    }
    return false;
  };

  storage.joinValue(servicelib::Context{}.withDeadline(
                        std::chrono::steady_clock::now() + 50ms),
                    "key", 0, 1, callback);

  ASSERT_TRUE(expired.WaitForEventFor(userver::utest::kMaxTestWaitTime));
  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 2);
  EXPECT_EQ(storage.size(), 0);
}

UTEST(HashMapJoinStorage, ExpiredContextIsEvaluatedImmediatelyLikeGo) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig(1h)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> callbacks{0};
  storage.joinValue(
      servicelib::Context{}.withDeadline(std::chrono::steady_clock::now() - 1s),
      "key", 0, 1, [&](servicelib::store::JoinValues&, std::exception_ptr) {
        callbacks.fetch_add(1, std::memory_order_relaxed);
        return true;
      });

  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 1);
  EXPECT_EQ(storage.size(), 0);
}

UTEST(HashMapJoinStorage, ExplicitCancellationExpiresItem) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig(1h)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> callbacks{0};
  userver::engine::SingleConsumerEvent expired;
  const auto callback = [&](servicelib::store::JoinValues&, std::exception_ptr) {
    if (callbacks.fetch_add(1, std::memory_order_acq_rel) == 1) {
      expired.Send();
    }
    return false;
  };

  std::stop_source source;
  storage.joinValue(servicelib::Context{}
                        .withDeadline(std::chrono::steady_clock::now() + 1h)
                        .withStopToken(source.get_token()),
                    "key", 0, 1, callback);
  source.request_stop();

  ASSERT_TRUE(expired.WaitForEventFor(userver::utest::kMaxTestWaitTime));
  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 2);
  EXPECT_EQ(storage.size(), 0);
  EXPECT_EQ(environment.metrics()
                .counter("hashmap_join_storage.evictions_total", JoinLabels())
                .count(),
            1);
}

UTEST(HashMapJoinStorage, RenewTtlInvalidatesOldTimer) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{
      environment, JoinConfig(120ms, true)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> callbacks{0};
  userver::engine::SingleConsumerEvent expired;
  const auto callback = [&](servicelib::store::JoinValues&, std::exception_ptr) {
    if (callbacks.fetch_add(1, std::memory_order_acq_rel) == 2) {
      expired.Send();
    }
    return false;
  };

  storage.joinValue(servicelib::Context{}, "key", 0, 1, callback);
  userver::engine::SleepFor(80ms);
  storage.joinValue(servicelib::Context{}, "key", 1, 2, callback);

  userver::engine::SleepFor(70ms);
  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 2);
  EXPECT_EQ(storage.size(), 1);

  ASSERT_TRUE(expired.WaitForEventFor(userver::utest::kMaxTestWaitTime));
  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 3);
  EXPECT_EQ(storage.size(), 0);
  EXPECT_EQ(environment.metrics()
                .counter("hashmap_join_storage.evictions_total", JoinLabels())
                .count(),
            1);
}

// Later values of a renewed group update its TTL. Expiry stays with the context
// and the callback of the first value, as in Go.
UTEST(HashMapJoinStorage, RenewalKeepsFirstContextAndCallback) {
  for (const bool external : {false, true}) {
    SCOPED_TRACE(external);
    TestEnvironment environment;
    servicelib::store::HashMapJoinStorage<std::string> storage{
        environment, JoinConfig(1h, true)};
    storage.start(servicelib::Context{});
    StopStorageOnExit stop_guard{storage};

    std::atomic<int> firstCalls{0};
    std::atomic<int> secondCalls{0};
    userver::engine::SingleConsumerEvent expired;
    const auto counting = [&expired](std::atomic<int>& calls) {
      return [&expired, &calls](servicelib::store::JoinValues&,
                                std::exception_ptr) {
        if (calls.fetch_add(1) == 1) expired.Send();
        return false;
      };
    };
    const auto deadline = std::chrono::steady_clock::now() + 1h;
    const auto bounded = servicelib::Context{}.withDeadline(deadline);
    std::stop_source first;
    storage.joinValue(external ? bounded.withExternalCancellation(first.get_token())
                                 : bounded.withStopToken(first.get_token()), "key", 0, 1,
                      counting(firstCalls));
    storage.joinValue(servicelib::Context{}.withDeadline(deadline), "key", 1, 2,
                      counting(secondCalls));

    first.request_stop();
    ASSERT_TRUE(expired.WaitForEventFor(userver::utest::kMaxTestWaitTime));
    EXPECT_EQ(firstCalls.load(), 2);
    EXPECT_EQ(secondCalls.load(), 1);
  }
}

UTEST(HashMapJoinStorage, RenewalWithConfiguredTtlKeepsFirstCallback) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{
      environment, JoinConfig(50ms, true)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> firstCalls{0};
  std::atomic<int> secondCalls{0};
  userver::engine::SingleConsumerEvent expired;
  const auto counting = [&expired](std::atomic<int>& calls) {
    return [&expired, &calls](servicelib::store::JoinValues&,
                              std::exception_ptr) {
      if (calls.fetch_add(1) == 1) expired.Send();
      return false;
    };
  };
  storage.joinValue(servicelib::Context{}, "key", 0, 1,
                    counting(firstCalls));
  storage.joinValue(servicelib::Context{}, "key", 1, 2,
                    counting(secondCalls));

  ASSERT_TRUE(expired.WaitForEventFor(userver::utest::kMaxTestWaitTime));
  EXPECT_EQ(firstCalls.load(), 2);
  EXPECT_EQ(secondCalls.load(), 1);
}

UTEST(HashMapJoinStorage, DeadlineOfLaterValueDoesNotEndRenewedGroup) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{
      environment, JoinConfig(1h, true)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> calls{0};
  const auto callback = [&](servicelib::store::JoinValues&,
                            std::exception_ptr) {
    calls.fetch_add(1);
    return false;
  };
  const auto now = std::chrono::steady_clock::now();
  storage.joinValue(servicelib::Context{}.withDeadline(now + 1h), "key", 0, 1,
                    callback);
  storage.joinValue(servicelib::Context{}.withDeadline(now + 30ms), "key", 1, 2,
                    callback);

  userver::engine::SleepFor(100ms);
  EXPECT_EQ(calls.load(), 2);
  EXPECT_EQ(storage.size(), 1);
}

// Transports cancel the request context when the request is complete. Without
// a deadline that must not end a group which waits for other requests.
UTEST(HashMapJoinStorage, CancellationWithoutDeadlineKeepsConfiguredTtl) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig(1h)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> calls{0};
  const auto callback = [&](servicelib::store::JoinValues&,
                            std::exception_ptr) {
    calls.fetch_add(1);
    return false;
  };
  std::stop_source request;
  storage.joinValue(servicelib::Context{}
                        .withStopToken(request.get_token())
                        .withExternalCancellation(request.get_token()), "key", 0, 1,
                    callback);

  request.request_stop();
  userver::engine::SleepFor(50ms);
  EXPECT_EQ(calls.load(), 1);
  EXPECT_EQ(storage.size(), 1);
}


#if defined(SERVICELIB_JOIN_ROCKSDB) || defined(SERVICELIB_JOIN_AEROSPIKE)
void exerciseNativeJoin(servicelib::api::JoinStorageType kind) {
  TestEnvironment environment;
  auto config = JoinConfig(30s);
  const auto root = std::filesystem::temp_directory_path() / servicelib::store::newJoinPayloadId();
  servicelib::config::JoinStorageGroup group;
  if (kind == servicelib::api::JoinStorageType::kRocksDB) {
    group.rocksdb = servicelib::config::RocksDBJoinStorageConfig{root.string()};
  } else {
    group.aerospike = servicelib::config::AerospikeJoinStorageConfig{
        std::getenv("JOIN_TEST_AEROSPIKE"), "test", "service_architect_join", "", "", 2000};
  }
  auto codec = std::make_shared<servicelib::serde::StringSerde>();
  config.serializers = {codec, codec, codec};
  auto blockingPool = userver::engine::SingleThreadedTaskProcessorsPool::MakeForTests(1);
  config.blocking = &blockingPool.At(0);
  using Storage = servicelib::store::KeyedJoinStorage<std::string>;
  std::vector<std::vector<std::string>> observed;
  const auto callback = [&](servicelib::store::JoinValues& values, std::exception_ptr error)  {
    if (error) std::rethrow_exception(error);
    observed.clear();
    for (const auto& group : values) {
      std::vector<std::string> decoded;
      for (const auto& value : group) decoded.push_back(std::any_cast<std::string>(value));
      observed.push_back(std::move(decoded));
    }
    return observed.size() == 3 && !observed[0].empty() && !observed[1].empty() && !observed[2].empty();
  };
  {
    Storage storage{environment, config, group};
    storage.start(servicelib::Context{});
    StopStorageOnExit cleanup{storage};
    storage.joinValue(servicelib::Context{}, "order", 0, std::string("first"), callback);
    storage.joinValue(servicelib::Context{}, "order", 2, std::string("third"), callback);
    EXPECT_EQ(observed, (std::vector<std::vector<std::string>>{{"first"}, {}, {"third"}}));
    storage.joinValue(servicelib::Context{}, "order", 1, std::string("second"), callback);
    EXPECT_EQ(observed, (std::vector<std::vector<std::string>>{{"first"}, {"second"}, {"third"}}));
    storage.joinValue(servicelib::Context{}, "restart", 0, std::string("old"), callback);
  }
  {
    Storage storage{environment, config, group};
    storage.start(servicelib::Context{});
    StopStorageOnExit cleanup{storage};
    storage.joinValue(servicelib::Context{}, "restart", 1, std::string("new"), callback);
    EXPECT_EQ(observed, (std::vector<std::vector<std::string>>{{}, {"new"}}));
  }
  std::filesystem::remove(root);
}
#endif

#ifdef SERVICELIB_JOIN_ROCKSDB
UTEST(NativeJoinStorage, RocksDB) {
  exerciseNativeJoin(servicelib::api::JoinStorageType::kRocksDB);
}
#endif
#ifdef SERVICELIB_JOIN_AEROSPIKE
UTEST(NativeJoinStorage, Aerospike) {
  if (!std::getenv("JOIN_TEST_AEROSPIKE")) GTEST_SKIP() << "Set JOIN_TEST_AEROSPIKE";
  exerciseNativeJoin(servicelib::api::JoinStorageType::kAerospike);
}
#endif

}  // namespace
