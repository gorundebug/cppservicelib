// What a unit test needs to call a business function without a running service:
// an environment, a stream, a collector, and SubStreams and Transactions that
// answer at once.
//
// testhttpsource, testgrpcsource, testhttpsink and testgrpcsink do the same for
// handlers of endpoints.
#pragma once

#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include <userver/engine/mutex.hpp>

#include <servicelib/runtime/common.hpp>
#include <servicelib/runtime/config/config.hpp>
#include <servicelib/runtime/environment/environment.hpp>
#include <servicelib/runtime/environment/tracing/tracing.hpp>
#include <servicelib/runtime/testlog/testlog.hpp>
#include <servicelib/runtime/testmetrics/testmetrics.hpp>
#include <servicelib/runtime/transaction.hpp>
#include <servicelib/transformation/streams.hpp>

namespace servicelib::teststreams {

// Stands for a graph: returns the results for one value. Without an answer the
// waiting side fails at once, as if the graph had not answered in time.
template <typename T, typename R>
using Graph = std::function<std::vector<R>(const T&)>;

// The text of an error, for the message of a failed assertion.
[[nodiscard]] inline std::string describe(const std::exception_ptr& error) {
  return error ? tracing::ExceptionMessage(error) : std::string{"no error"};
}

// Environment for makers and handlers under test.
class TestEnvironment final : public IRuntimeEnvironment {
 public:
  ~TestEnvironment() override {
    closeConfigListeners();
    if (reloaded_) config::RuntimeConfigRegistry::Publish(nullptr);
  }

  testlog::TestLog& getLogger() override { return logger_; }
  testmetrics::TestMetrics& getMetrics() override { return metrics_; }
  tracing::Tracing* getTracing() override { return nullptr; }

  std::shared_ptr<const config::ServiceConfig> getServiceConfigSnapshot()
      const override {
    return nullptr;
  }
  std::shared_ptr<const config::RuntimeConfig> getRuntimeConfigSnapshot()
      const override {
    return config::RuntimeConfigRegistry::Snapshot();
  }
  pool::ITaskPool* getTaskPool(const std::string&) override { return nullptr; }
  pool::IPriorityTaskPool* getPriorityTaskPool(const std::string&) override {
    return nullptr;
  }

  // Delivers a changed configuration to the registered listeners, like the
  // runtime: a rejected configuration throws and is not applied.
  template <typename Config>
  void reload(std::shared_ptr<const Config> changed) {
    struct Snapshot final {
      explicit Snapshot(std::shared_ptr<const Config> value)
          : config(std::move(value)), runtime(*config) {}
      std::shared_ptr<const Config> config;
      servicelib::config::RuntimeConfig runtime;
    };
    const auto snapshot = std::make_shared<const Snapshot>(std::move(changed));
    servicelib::config::RuntimeConfigRegistry::Publish(
        std::shared_ptr<const servicelib::config::RuntimeConfig>(
            snapshot, &snapshot->runtime));
    reloaded_ = true;
  }

 private:
  bool reloaded_{false};
  testlog::TestLog logger_;
  testmetrics::TestMetrics metrics_;
};

// A stream that only knows its environment.
class TestStream final : public StreamBase {
 public:
  explicit TestStream(TestEnvironment& environment) {
    setId(1);
    setConfigId(1);
    setName("test");
    setEnv(&environment);
  }
  ~TestStream() override = default;

 private:
  [[noreturn]] static void noTopology() {
    throw std::logic_error("a test stream has no topology");
  }
  size_t buildTopology(StreamBuilderContext&, size_t, std::vector<size_t>*,
                       bool) override {
    noTopology();
  }
  void verifyTopology(StreamVerifyContext&) const override { noTopology(); }
  void printTopology(TopologyPrinter&,
                     std::unordered_set<size_t>&) const override {
    noTopology();
  }
};

// A collector that keeps the values.
template <typename T>
class Collected final {
 public:
  void out(MessageContext, T value) { push(std::move(value)); }

  void push(T value) {
    std::lock_guard lock(mutex_);
    values_.push_back(std::move(value));
  }

  [[nodiscard]] std::vector<T> values() const {
    std::lock_guard lock(mutex_);
    return values_;
  }

 private:
  mutable userver::engine::Mutex mutex_;
  std::vector<T> values_;
};

namespace detail {

// What an operation that gets no answer ends with.
[[noreturn]] inline void noAnswer() {
  throw OperationCancelledError("the graph of the test gave no answer");
}

}  // namespace detail

// A SubStream whose graph is the given function.
template <typename T, typename R>
class TestSubStream final : public ISubStream<T, R> {
 public:
  explicit TestSubStream(Graph<T, R> graph) : graph_(std::move(graph)) {}

  void consume(MessageContext context, Payload<T> value,
               std::shared_ptr<SubStreamCollector<R>> collector) override {
    for (const auto& result : graph_(value.get())) {
      if (collector->out(context, result)) return;
    }
    detail::noAnswer();
  }

 private:
  Graph<T, R> graph_;
};

// A Transaction whose graph is the given function. It works like
// TestSubStream.
template <typename T, typename R>
class TestTransaction final : public ITransaction<T, R> {
 public:
  explicit TestTransaction(Graph<T, R> graph) : graph_(std::move(graph)) {}

  void consume(MessageContext context, Payload<T> value,
               std::shared_ptr<TransactionCollector<R>> collector) override {
    for (const auto& result : graph_(value.get())) {
      const auto decision = collector->out(context, result);
      if (decision != TransactionDecision::kContinue) {
        decisions_.push(decision);
        return;
      }
    }
    decisions_.push(TransactionDecision::kContinue);
    detail::noAnswer();
  }

  // How the calls ended. kContinue means that the collector decided nothing
  // and the transaction was rolled back.
  [[nodiscard]] std::vector<TransactionDecision> decisions() const {
    return decisions_.values();
  }

 private:
  Graph<T, R> graph_;
  Collected<TransactionDecision> decisions_;
};

}  // namespace servicelib::teststreams
