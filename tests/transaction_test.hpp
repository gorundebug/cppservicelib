// One graph for the transactions of any store. The body of a transaction is one
// function that runs operations by itself.
#pragma once

#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <servicelib/dataquery/endpoint.hpp>
#include <servicelib/dataquery/transaction.hpp>
#include <servicelib/runtime/testmetrics/testmetrics.hpp>
#include <servicelib/transformation/streams.hpp>
#include <userver/engine/async.hpp>
#include <userver/engine/mutex.hpp>
#include <userver/engine/sleep.hpp>
#include <userver/engine/task/task_with_result.hpp>
#include <userver/utest/utest.hpp>

namespace transaction_test {
using namespace servicelib;
using namespace std::chrono_literals;
using enum TransactionDecision;
using Outcome = TransactionOutcome;
using Level = config::TransactionIsolationLevel;
using Error = std::exception_ptr;

inline std::string kind(const Error& error) {
  if (!error) return "";
  try {
    std::rethrow_exception(error);
  } catch (const TransactionNotStartedError&) {
    return "not started";
  } catch (const TransactionAbortedError&) {
    return "aborted";
  } catch (const TransactionConflictError&) {
    return "conflict";
  } catch (const TransactionCommitError&) {
    return "commit failed";
  } catch (const TransactionOutcomeUnknownError&) {
    return "unknown";
  } catch (const TransactionClosedError&) {
    return "closed";
  } catch (const TransactionRequiredError&) {
    return "required";
  } catch (const OperationCancelledError&) {
    return "cancelled";
  } catch (...) {
    return "other";
  }
}

inline std::string text(const Error& error) {
  try {
    if (error) std::rethrow_exception(error);
  } catch (const std::exception& failure) {
    return failure.what();
  }
  return {};
}

inline Error causeOf(const Error& error) {
  try {
    if (error) std::rethrow_exception(error);
  } catch (const TransactionError& failure) {
    return failure.cause();
  } catch (...) {
  }
  return {};
}

template <typename Function>
Error failureOf(Function&& function) {
  try {
    function();
  } catch (const std::exception&) {
    return std::current_exception();
  }
  return {};
}

inline MessageContext within(const MessageContext& context, std::chrono::milliseconds limit) {
  return MessageContext(context).withDeadline(std::chrono::steady_clock::now() + limit);
}

// Values written by concurrent tasks.
template <typename T>
class Recorded final {
 public:
  void add(T value) {
    std::lock_guard lock(mutex_);
    values_.push_back(std::move(value));
  }
  [[nodiscard]] std::vector<T> all() const {
    std::lock_guard lock(mutex_);
    return values_;
  }

 private:
  mutable userver::engine::Mutex mutex_;
  std::vector<T> values_;
};

struct Definition final {
  std::string name;
  std::optional<Level> level{};
  bool readOnly{};
  bool enabled{true};
};

inline const std::vector<std::string> kSteps{"Write", "Second", "Third", "Read", "Slow", "Other"};

struct Config final : config::IConfig {
  explicit Config(const std::vector<Definition>& definitions) {
    int id = 1;
    for (const auto& definition : definitions) {
      config::TransactionStreamConfig entry;
      entry.id = id;
      entry.name = definition.name;
      entry.idSource = id + 1;
      entry.idEndpoint = id;
      entries.push_back(entry);
      config::MapStreamConfig result;
      result.id = id + 1;
      result.name = definition.name + " result";
      result.idSource = id;
      results.push_back(result);
      config::QueryEndpointConfig endpoint;
      endpoint.id = id;
      endpoint.name = definition.name + " options";
      endpoint.idDataConnector = 1;
      endpoint.enabled = definition.enabled;
      endpoint.queryOperation = "Transaction";
      endpoint.isolationLevel = definition.level;
      endpoint.readOnly = definition.readOnly;
      endpoints.push_back(endpoint);
      id += 2;
    }
    for (std::size_t index = 0; index < kSteps.size(); ++index) {
      config::StatementStreamConfig step;
      step.id = 100 + static_cast<int>(index);
      step.name = kSteps[index];
      step.queryOperation = "Execute";
      steps.push_back(step);
    }
    config::QueryEndpointConfig query;
    query.id = 99;
    query.name = "Plain";
    query.idDataConnector = 1;
    query.queryOperation = "Execute";
    endpoints.push_back(query);
  }

  std::vector<config::TransactionStreamConfig> entries;
  std::vector<config::MapStreamConfig> results;
  std::vector<config::StatementStreamConfig> steps;
  std::vector<config::QueryEndpointConfig> endpoints;
  config::PostgreSQLUserverDataConnectorConfig connector{
      .id = 1, .name = "database", .connectionString = "postgresql://localhost/test"};

  std::vector<const config::ServiceConfig*> GetServices() const override { return {}; }
  std::vector<config::StreamConfigRef> GetStreams() const override {
    std::vector<config::StreamConfigRef> all(entries.begin(), entries.end());
    all.insert(all.end(), results.begin(), results.end());
    all.insert(all.end(), steps.begin(), steps.end());
    return all;
  }
  std::vector<config::DataConnectorConfigRef> GetDataConnectors() const override {
    return {connector};
  }
  std::vector<config::EndpointConfigRef> GetEndpoints() const override {
    return {endpoints.begin(), endpoints.end()};
  }
  std::vector<const config::PoolConfig*> GetPools() const override { return {}; }
  std::vector<const config::LinkConfig*> GetLinks() const override { return {}; }
  std::vector<const config::ModuleConfig*> GetModules() const override { return {}; }
  std::vector<const config::TypeConfig*> GetTypes() const override { return {}; }
};

struct Types final {
  template <typename>
  struct DataType {};
};

class Environment final : public StreamExecutionEnvironment<Environment, Types> {
 public:
  explicit Environment(const std::vector<Definition>& definitions)
      : config(definitions), snapshot(std::make_shared<config::RuntimeConfig>(config)) {}

  std::shared_ptr<const config::RuntimeConfig> getRuntimeConfigSnapshot() const override {
    return snapshot;
  }
  metrics::Metrics& getMetrics() override { return metrics; }

  Config config;
  std::shared_ptr<const config::RuntimeConfig> snapshot;
  testmetrics::TestMetrics metrics;
};

using Then = std::function<void(const MessageContext&, int)>;

// A connected Statement or Query with everything it has emitted.
class Step final : public QueryEndpointStream<int, int, Error> {
 public:
  Step(Environment& environment, std::size_t id, int endpoint, Then then)
      : environment_(environment), id_(id), endpoint_(endpoint), then_(std::move(then)) {}

  void run(const MessageContext& context, int value) {
    consumer(context, Payload<int>::make(value));
  }
  [[nodiscard]] std::vector<int> values() const { return values_.all(); }
  [[nodiscard]] std::vector<Error> errors() const { return errors_.all(); }

  [[nodiscard]] IRuntimeEnvironment& environment() const override { return environment_; }
  [[nodiscard]] int endpointId() const noexcept override { return endpoint_; }
  [[nodiscard]] std::size_t streamConfigId() const noexcept override { return id_; }
  void collectResult(MessageContext context, Payload<int> value) override {
    values_.add(value.get());
    if (then_) then_(context, value.get());
  }
  void collectError(MessageContext, Payload<Error> error) override { errors_.add(error.get()); }

  std::function<void(MessageContext, Payload<int>)> consumer;

 private:
  Environment& environment_;
  std::size_t id_;
  int endpoint_;
  Then then_;
  Recorded<int> values_;
  Recorded<Error> errors_;
};
using StepPtr = std::shared_ptr<Step>;

// Reports a failed operation through the error output.
struct Plain {
  using State = int;
  using Context = dataquery::StreamContext<int, int, Error>;
  bool detached{};  // beginRequest returns a context without the values of the invocation

  dataquery::BeginRequest<State> beginRequest(MessageContext context, Context&) {
    return {detached ? MessageContext{} : std::move(context), 0, {}};
  }
  void endRequest(MessageContext context, Context& sc, const Error& error, State*) {
    if (error) sc.collectError(std::move(context), error);
  }
};

struct Ended final {
  Outcome outcome;
  std::string error;
  bool operator==(const Ended&) const = default;
};
inline void PrintTo(const Ended& ended, std::ostream* out) {
  *out << static_cast<int>(ended.outcome) << " " << ended.error;
}

// The endpoint function: records how every call ended.
template <typename Options>
struct EndpointFunction final {
  using State = std::string;
  bool refuse{};
  std::optional<std::chrono::milliseconds> timeout{};
  std::function<void(Options&)> change{};
  std::shared_ptr<Recorded<Ended>> ended = std::make_shared<Recorded<Ended>>();

  dataquery::BeginRequest<State> beginRequest(MessageContext context,
                                              dataquery::TransactionContext&, const int&,
                                              Options& options) {
    if (refuse) return {context, {}, std::make_exception_ptr(std::runtime_error("refused"))};
    if (timeout) context = within(context, *timeout);
    if (change) change(options);
    return {std::move(context), "state", {}};
  }
  void endRequest(MessageContext, dataquery::TransactionContext& tc, Outcome outcome,
                  const Error& error, State* state) {
    EXPECT_EQ(*state, "state");
    EXPECT_FALSE(tc.transaction().empty());
    ended->add({outcome, kind(error)});
  }
};

using Transaction = TransactionStream<int, int, Environment>;
using TransactionPtr = std::shared_ptr<Transaction>;
using Out = std::function<void(const MessageContext&, int)>;
using Body = std::function<void(const MessageContext&, int, const Out&)>;

// Transactions, statements and queries by name in one environment.
class Graph final {
 public:
  explicit Graph(const std::vector<Definition>& definitions = {{.name = "Save"}})
      : environment(definitions) {}
  ~Graph() { join(); }

  // Runs work of a body on another task, like a link with a pool.
  void spawn(std::function<void()> work) {
    std::lock_guard lock(mutex_);
    tasks_.push_back(userver::engine::AsyncNoTracing(std::move(work)));
  }
  void join() {
    std::vector<userver::engine::TaskWithResult<void>> tasks;
    {
      std::lock_guard lock(mutex_);
      tasks.swap(tasks_);
    }
    for (auto& task : tasks) task.Get();
  }

  // Builds everything except the endpoint. The result stream is an Input so
  // that it can also emit after the body has returned.
  TransactionPtr transaction(const std::string& name, Body body) {
    for (std::size_t index = 0; index < environment.config.entries.size(); ++index) {
      const auto& entry = environment.config.entries[index];
      if (entry.name != name) continue;
      auto transaction =
          makeTransaction<int, int, Environment>(entry, environment);
      config::InputStreamConfig resultConfig;
      resultConfig.id = entry.id + 1;
      resultConfig.name = name + " result";
      auto result = makeInputStream<int, int, int, Environment>(
          resultConfig, nullptr, environment);
      config::MapStreamConfig bodyConfig;
      bodyConfig.id = 1000 + entry.id;
      bodyConfig.name = name + " body";
      Out out = [result](const MessageContext& context, int value) {
        result->consume(context, Payload<int>::make(value));
      };
      transaction->map(bodyConfig, StreamType<int>{},
                       make_function(
                           [body = std::move(body), out = std::move(out)](
                               MessageContext context, StreamBase&, const int& value, auto&&) {
                             body(context, value, out);
                           },
                           "transaction-test"));
      transaction->setSource(*result);
      results_.push_back(std::move(result));
      return transaction;
    }
    throw std::invalid_argument("unknown transaction " + name);
  }

  // `bind` connects the store. The statements are named Write, Second, ...
  template <typename Handler, typename Operation>
  StepPtr statement(Handler handler, Operation operation, Then then = {}) {
    return step(0, std::move(handler), std::move(operation), std::move(then));
  }
  template <typename Handler, typename Operation>
  StepPtr query(Handler handler, Operation operation) {
    return step(99, std::move(handler), std::move(operation), {});
  }

  Environment environment;

 private:
  template <typename Handler, typename Operation>
  StepPtr step(int endpointId, Handler handler, Operation operation, Then then) {
    auto result = std::make_shared<Step>(environment, 100 + next_++, endpointId, std::move(then));
    using Endpoint = dataquery::Endpoint<int, int, Error, Handler, Operation>;
    auto endpoint =
        std::make_shared<Endpoint>(*result, std::move(handler), std::move(operation));
    result->consumer = [endpoint](MessageContext context, Payload<int> value) {
      endpoint->consume(std::move(context), std::move(value));
    };
    return result;
  }

  std::size_t next_{};
  std::vector<std::shared_ptr<void>> results_;
  userver::engine::Mutex mutex_;
  std::vector<userver::engine::TaskWithResult<void>> tasks_;
};

// Answers results in order; the last decision repeats.
class Decide final : public TransactionCollector<int> {
 public:
  explicit Decide(std::vector<TransactionDecision> decisions) : decisions_(std::move(decisions)) {}
  TransactionDecision out(MessageContext, const int& value) override {
    seen.add(value);
    return decisions_[std::min(seen.all().size(), decisions_.size()) - 1];
  }
  Recorded<int> seen;

 private:
  std::vector<TransactionDecision> decisions_;
};

inline std::shared_ptr<Decide> decide(std::vector<TransactionDecision> decisions) {
  return std::make_shared<Decide>(std::move(decisions));
}

inline Error call(const TransactionPtr& entry, std::shared_ptr<TransactionCollector<int>> collector,
                  MessageContext context = {}, int value = 7) {
  return failureOf(
      [&] { entry->consume(std::move(context), Payload<int>::make(value), std::move(collector)); });
}
inline Error call(const TransactionPtr& entry, TransactionDecision decision) {
  return call(entry, decide({decision}));
}

inline std::shared_ptr<TransactionCollector<int>> collect(
    TransactionCollectorFunc<int>::Function function) {
  return std::make_shared<TransactionCollectorFunc<int>>(std::move(function));
}

}  // namespace transaction_test
