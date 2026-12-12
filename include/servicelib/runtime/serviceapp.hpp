/*
 * Service-wide lifecycle registry.
 * Go analog: runtime.ServiceApp.
 */
#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <exception>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <userver/engine/async.hpp>
#include <userver/engine/deadline.hpp>
#include <userver/engine/future_status.hpp>
#include <userver/engine/task/cancel.hpp>
#include <userver/engine/task/task_with_result.hpp>
#include <userver/engine/wait_all_checked.hpp>

#include <servicelib/runtime/context.hpp>
#include <servicelib/runtime/detail/context_wait.hpp>
#include <servicelib/runtime/environment.hpp>
#include <servicelib/runtime/pool/delaypool.hpp>
#include <servicelib/runtime/pool/prioritytaskpool.hpp>
#include <servicelib/runtime/pool/taskpool.hpp>

namespace servicelib {

enum class ServiceComponentKind : std::size_t {
  kDataSource,
  kDataSink,
  kStorage,
  kDelayPool,
  kTaskPool,
  kPriorityTaskPool,
  kComponent,
  kCount,
};

// Owns registered runtime objects and applies the same lifecycle boundary as
// Go ServiceApp. Service-specific generated code constructs the graph and
// registers objects; it never starts individual endpoints or pools.
class ServiceLifecycle final {
 public:
  ServiceLifecycle() = default;
  ServiceLifecycle(const ServiceLifecycle&) = delete;
  ServiceLifecycle& operator=(const ServiceLifecycle&) = delete;

  template <typename T>
  void add(ServiceComponentKind kind, std::shared_ptr<T> component,
           metrics::Metrics* telemetryMetrics = nullptr,
           log::Logger* telemetryLogger = nullptr) {
    if (!component) {
      throw std::invalid_argument("registered service component is null");
    }
    if (state_ != State::kCreated) {
      throw std::logic_error(
          "service components must be registered before start");
    }

    auto& entries = entries_[index(kind)];
    const void* identity = component.get();
    for (const auto& entry : entries) {
      if (entry.identity == identity) {
        throw std::logic_error("service component is already registered");
      }
    }
    auto onStopTimeout = makeStopTimeoutCallback(
        kind, *component, entries.size(), telemetryMetrics, telemetryLogger);
    entries.push_back(Entry{
        .name = componentName(kind, *component, entries.size()),
        .identity = identity,
        .owner = component,
        .start = [component](
                     Context context) { component->start(std::move(context)); },
        .stop = [component](
                    Context context) { component->stop(std::move(context)); },
        .onStopTimeout = std::move(onStopTimeout)});
  }

  // Choose startGraph OR start once per lifecycle, then stop either mode.
  void startGraph(Context context) { startImpl(std::move(context), false); }
  void start(Context context) { startImpl(std::move(context), true); }

 private:
  void startImpl(Context context, bool admission) {
    const auto transition = transition_.acquire(context);
    if (state_ != State::kCreated) {
      throw std::logic_error("service lifecycle is already started");
    }

    state_ = State::kStarting;
    try {
      for (const auto kind : kStartOrder) {
        if (!admission && kind == ServiceComponentKind::kDataSource) continue;
        for (auto& entry : entries_[index(kind)]) {
          entry.started = true;
          started_.push_back(&entry);
          entry.start(context);
        }
      }
      state_ = State::kRunning;
    } catch (...) {
      const auto error = std::current_exception();
      state_ = State::kStopping;
      rollbackPending_ = true;
      try {
        stopStarted(context);
      } catch (...) {
        // Keep the original startup error and all incomplete cleanup state.
      }
      std::rethrow_exception(error);
    }
  }

 public:
  void stop(Context context,
            log::Logger& logger = log::NoopLogger::instance()) {
    stopBeforeGraphDrain(context, logger);
    stopAfterGraphDrain(context, logger);
  }

  void stopBeforeGraphDrain(
      Context context, log::Logger& logger = log::NoopLogger::instance()) {
    const auto transition = transition_.acquire(context);
    if (state_ == State::kCreated) {
      state_ = State::kStopped;
      clear();
      return;
    }
    if (state_ == State::kStopped) return;
    if (rollbackPending_) {
      stopStarted(context);
      return;
    }
    if (beforeGraphDrained_) return;
    if (state_ != State::kRunning && state_ != State::kStopping) {
      throw std::logic_error("service lifecycle transition is in progress");
    }

    state_ = State::kStopping;
    // Close and drain every root producer before touching the graph
    // executors. A source that was accepted before shutdown may still enqueue
    // work into a task pool while its stop() is draining.
    std::vector<Entry*> admission;
    appendReverse(admission,
                  entries_[index(ServiceComponentKind::kDataSource)]);
    appendReverse(admission,
                  entries_[index(ServiceComponentKind::kComponent)]);
    stopPhase(context, logger, admission);

    // Pools and timers are graph-work producers. Drain them completely before
    // StreamExecutionEnvironment checks the input/parallel counters; otherwise
    // a pool task may create a ParallelCall after the counter was observed at
    // zero.
    std::vector<Entry*> executors;
    appendReverse(executors,
                  entries_[index(ServiceComponentKind::kPriorityTaskPool)]);
    appendReverse(executors,
                  entries_[index(ServiceComponentKind::kTaskPool)]);
    appendReverse(executors,
                  entries_[index(ServiceComponentKind::kDelayPool)]);
    appendReverse(executors, entries_[index(ServiceComponentKind::kStorage)]);
    stopPhase(context, logger, executors);
    beforeGraphDrained_ = true;
  }

  void stopAfterGraphDrain(
      Context context, log::Logger& logger = log::NoopLogger::instance()) {
    const auto transition = transition_.acquire(context);
    if (state_ == State::kStopped) return;
    if (state_ != State::kStopping || !beforeGraphDrained_) {
      throw std::logic_error(
          "service lifecycle graph drain phase has not started");
    }
    std::vector<Entry*> sinks;
    appendReverse(sinks, entries_[index(ServiceComponentKind::kDataSink)]);
    stopPhase(context, logger, sinks);

    state_ = State::kStopped;
    clear();
  }

  bool isStopped() const noexcept { return state_ == State::kStopped; }

 private:
  enum class State { kCreated, kStarting, kRunning, kStopping, kStopped };

  struct StopOperation final {
    userver::engine::Mutex mutex;
    userver::engine::ConditionVariable changed;
    bool done{};
    std::exception_ptr error;
    userver::engine::TaskWithResult<void> task;
  };

  struct Entry final {
    std::string name;
    const void* identity{};
    std::shared_ptr<void> owner;
    std::function<void(Context)> start;
    std::function<void(Context)> stop;
    std::function<void()> onStopTimeout;
    bool started{};
    std::shared_ptr<StopOperation> stopping{};
  };

  static constexpr std::size_t index(ServiceComponentKind kind) noexcept {
    return static_cast<std::size_t>(kind);
  }

  static constexpr std::string_view kindName(
      ServiceComponentKind kind) noexcept {
    switch (kind) {
      case ServiceComponentKind::kDataSource:
        return "datasource";
      case ServiceComponentKind::kDataSink:
        return "datasink";
      case ServiceComponentKind::kStorage:
        return "storage";
      case ServiceComponentKind::kDelayPool:
        return "delay_pool";
      case ServiceComponentKind::kTaskPool:
        return "task_pool";
      case ServiceComponentKind::kPriorityTaskPool:
        return "priority_task_pool";
      case ServiceComponentKind::kComponent:
        return "component";
      case ServiceComponentKind::kCount:
        break;
    }
    return "unknown";
  }

  template <typename T>
  static std::string componentName(ServiceComponentKind kind,
                                   const T& component, std::size_t index) {
    const auto prefix = std::string(kindName(kind)) + ":";
    if constexpr (requires { component.getName(); }) {
      return prefix + std::string(component.getName());
    } else if constexpr (requires { component.id(); }) {
      return prefix + std::to_string(component.id());
    } else {
      return prefix + std::to_string(index);
    }
  }

  template <typename T>
  static std::string connectorName(const T& component, std::size_t index) {
    if constexpr (requires { component.getName(); }) {
      return std::string(component.getName());
    } else if constexpr (requires { component.config().name; }) {
      return std::string(component.config().name);
    } else if constexpr (requires { component.id(); }) {
      return std::to_string(component.id());
    } else {
      return std::to_string(index);
    }
  }

  template <typename T>
  static std::function<void()> makeStopTimeoutCallback(
      ServiceComponentKind kind, const T& component, std::size_t index,
      metrics::Metrics* telemetryMetrics, log::Logger* telemetryLogger) {
    if (!telemetryMetrics || !telemetryLogger ||
        (kind != ServiceComponentKind::kDataSource &&
         kind != ServiceComponentKind::kDataSink)) {
      return {};
    }

    const bool isSource = kind == ServiceComponentKind::kDataSource;
    auto connector = connectorName(component, index);
    auto scope = telemetryMetrics->scope(
        isSource ? "datasource_connector" : "datasink_connector",
        {{"connector", connector}});
    auto counter = scope->counter(
        "events_total",
        isSource ? "Total number of events in data source connector"
                 : "Total number of events in data sink connector",
        {{"event", "stop_timeout"}});
    auto sharedCounter =
        std::shared_ptr<metrics::Int64Counter>(std::move(counter));

    return [isSource, connector = std::move(connector), telemetryLogger,
            counter = std::move(sharedCounter)]() noexcept {
      try {
        telemetryLogger->warn(isSource ? "data source stopped by timeout"
                                       : "data sink stopped by timeout",
                              {log::Field::Str("name", connector)});
      } catch (...) {
        // Telemetry must never interrupt lifecycle cleanup.
      }
      try {
        counter->inc();
      } catch (...) {
        // Telemetry must never interrupt lifecycle cleanup.
      }
    };
  }

  static void appendReverse(std::vector<Entry*>& target,
                            std::vector<Entry>& entries) {
    for (auto it = entries.rbegin(); it != entries.rend(); ++it) {
      target.push_back(&*it);
    }
  }

  static void logFailure(log::Logger& logger, std::string_view message,
                         const Entry& entry,
                         std::string_view error = {}) noexcept {
    try {
      if (error.empty()) {
        logger.warn(message, {log::Field::Str("resource", entry.name)});
      } else {
        logger.warn(message, {log::Field::Str("resource", entry.name),
                              log::Field::Err(error)});
      }
    } catch (...) {
      // Telemetry must never interrupt lifecycle cleanup.
    }
  }

  static void stopPhase(Context context, log::Logger& logger,
                        const std::vector<Entry*>& entries) {
    userver::engine::TaskCancellationBlocker blocker;
    for (auto* entry : entries) {
      if (!entry->started || entry->stopping) continue;
      auto operation = std::make_shared<StopOperation>();
      auto stop = entry->stop;
      auto owner = entry->owner;
      operation->task = userver::engine::AsyncNoTracing(
          [operation, stop = std::move(stop), owner = std::move(owner), context] {
            static_cast<void>(owner);
            std::exception_ptr error;
            try { stop(context); } catch (...) { error = std::current_exception(); }
            userver::engine::TaskCancellationBlocker completionBlocker;
            std::unique_lock<userver::engine::Mutex> lock(operation->mutex);
            operation->error = error;
            operation->done = true;
            operation->changed.NotifyAll();
          });
      entry->stopping = std::move(operation);
    }

    std::exception_ptr failure;
    for (auto* entry : entries) {
      if (!entry->started) continue;
      const auto operation = entry->stopping;
      std::unique_lock<userver::engine::Mutex> lock(operation->mutex);
      if (!detail::WaitWithContext(operation->changed, lock, context,
                                   [&] { return operation->done; })) {
        if (entry->onStopTimeout) entry->onStopTimeout();
        else logFailure(logger, "service shutdown operation timed out", *entry);
        if (!failure) failure = std::make_exception_ptr(
            std::runtime_error("service shutdown operation cancelled or expired: " + entry->name));
        continue;
      }
      const auto error = operation->error;
      lock.unlock();
      operation->task.Get();
      entry->stopping.reset();
      if (!error) {
        entry->started = false;
        continue;
      }
      if (!failure) failure = error;
      try {
        std::rethrow_exception(error);
      } catch (const std::exception& ex) {
        logFailure(logger, "service shutdown operation failed", *entry, ex.what());
      } catch (...) {
        logFailure(logger, "service shutdown operation failed", *entry, "unknown exception");
      }
    }
    if (failure) std::rethrow_exception(failure);
  }

  void stopStarted(Context context) {
    // Roll back in reverse start order. If an owner is still active, its
    // dependencies must remain alive for the next cleanup attempt.
    for (auto it = started_.rbegin(); it != started_.rend(); ++it) {
      stopPhase(context, log::NoopLogger::instance(), {*it});
    }
    rollbackPending_ = false;
    state_ = State::kStopped;
    clear();
  }

  void clear() noexcept {
    started_.clear();
    for (auto& entries : entries_) entries.clear();
  }

  inline static constexpr std::array kStartOrder{
      ServiceComponentKind::kStorage,
      ServiceComponentKind::kDelayPool,
      ServiceComponentKind::kTaskPool,
      ServiceComponentKind::kPriorityTaskPool,
      ServiceComponentKind::kComponent,
      ServiceComponentKind::kDataSink,
      ServiceComponentKind::kDataSource};

  // Stop admission first. Sinks stop last so already accepted source work can
  // still flush results, matching Go ServiceApp's two-phase shutdown.
  inline static constexpr std::array kStopOrder{
      ServiceComponentKind::kDataSource,       ServiceComponentKind::kComponent,
      ServiceComponentKind::kPriorityTaskPool, ServiceComponentKind::kTaskPool,
      ServiceComponentKind::kDelayPool,        ServiceComponentKind::kStorage,
      ServiceComponentKind::kDataSink};

  std::array<std::vector<Entry>,
             static_cast<std::size_t>(ServiceComponentKind::kCount)>
      entries_;
  std::vector<Entry*> started_;
  detail::ContextGate transition_;
  std::atomic<State> state_{State::kCreated};
  bool rollbackPending_{};
  bool beforeGraphDrained_{};
};

// The stream execution environment contains only graph/runtime mechanics.
// ServiceApp adds the service-wide ownership and lifecycle boundary represented
// by runtime.ServiceApp in Go. Generated services derive from this class.
template <typename TService, typename TDataTypeFactory>
class ServiceApp
    : public ServiceExecutionEnvironment<TService, TDataTypeFactory>,
      public status::Provider {
 public:
  using ExecutionEnvironment =
      servicelib::ServiceExecutionEnvironment<TService, TDataTypeFactory>;

  pool::ITaskPool* getTaskPool(const std::string& name) override {
    ensureConfiguredPools();
    const auto found = taskPools_.find(name);
    return found == taskPools_.end() ? nullptr : found->second.get();
  }

  pool::IPriorityTaskPool* getPriorityTaskPool(
      const std::string& name) override {
    ensureConfiguredPools();
    const auto found = priorityTaskPools_.find(name);
    return found == priorityTaskPools_.end() ? nullptr : found->second.get();
  }

  void delay(Context context, pool::IDelayPool::Duration duration,
             std::function<void()> task) override {
    if (!delayPool_) {
      throw std::logic_error("service delay pool is not registered");
    }
    delayPool_->delay(std::move(context), duration, std::move(task));
  }

  template <typename T>
  void registerDataSource(std::shared_ptr<T> source) {
    lifecycle_.add(ServiceComponentKind::kDataSource, std::move(source),
                   &this->getMetrics(), &this->getLogger());
  }

  template <typename T>
  void registerDataSink(std::shared_ptr<T> sink) {
    lifecycle_.add(ServiceComponentKind::kDataSink, std::move(sink),
                   &this->getMetrics(), &this->getLogger());
  }

  template <typename T>
  void registerStorage(std::shared_ptr<T> storage) {
    lifecycle_.add(ServiceComponentKind::kStorage, std::move(storage));
  }

  void registerDelayPool(std::shared_ptr<pool::IDelayPool> pool) {
    if (delayPool_) throw std::logic_error("delay pool is already registered");
    delayPool_ = pool;
    lifecycle_.add(ServiceComponentKind::kDelayPool, std::move(pool));
  }

  void registerTaskPool(std::shared_ptr<pool::ITaskPool> pool) {
    if (!pool) throw std::invalid_argument("task pool is null");
    const auto name = pool->getName();
    if (!taskPools_.emplace(name, pool).second) {
      throw std::logic_error("duplicate task pool: " + name);
    }
    lifecycle_.add(ServiceComponentKind::kTaskPool, std::move(pool));
  }

  void registerPriorityTaskPool(std::shared_ptr<pool::IPriorityTaskPool> pool) {
    if (!pool) throw std::invalid_argument("priority task pool is null");
    const auto name = pool->getName();
    if (!priorityTaskPools_.emplace(name, pool).second) {
      throw std::logic_error("duplicate priority task pool: " + name);
    }
    lifecycle_.add(ServiceComponentKind::kPriorityTaskPool, std::move(pool));
  }

  template <typename T>
  void addComponent(std::shared_ptr<T> component) {
    lifecycle_.add(ServiceComponentKind::kComponent, std::move(component));
  }

  // Choose startGraph OR start once per lifecycle, then stop either mode.
  void startGraph(Context context) { startImpl(std::move(context), false); }
  void start(Context context) { startImpl(std::move(context), true); }

 private:
  void startImpl(Context context, bool admission) {
    const auto transition = transition_.acquire(context);
    if (lifecyclePending_) throw std::logic_error("service lifecycle is already active");
    lifecyclePending_ = true;
    try {
      ensureConfiguredPools();
      this->startExecutionRuntime();
      status::Registry::Register(*this);
      if (admission) lifecycle_.start(context);
      else lifecycle_.startGraph(context);
      running_ = true;
    } catch (...) {
      const auto error = std::current_exception();
      running_ = false;
      status::Registry::Unregister(*this);
      try {
        lifecycle_.stop(context, this->getLogger());
        if (this->stopExecutionRuntime(context)) {
          releaseOwnedRuntimeObjects();
          lifecyclePending_ = false;
        }
      } catch (...) {
        // Retain incomplete cleanup and preserve the original start error.
      }
      std::rethrow_exception(error);
    }
  }

 public:
  void stop(Context context) {
    this->closeConfigListeners();
    if (const auto service = this->getServiceConfigSnapshot();
        service && service->shutdownTimeout > 0) {
      context = context.bounded(std::chrono::milliseconds{service->shutdownTimeout});
    }
    const auto transition = transition_.acquire(context);
    if (!lifecyclePending_) return;
    running_ = false;
    status::Registry::Unregister(*this);
    lifecycle_.stopBeforeGraphDrain(context, this->getLogger());
    if (!this->drainExecutionRuntime(context)) {
      throw std::runtime_error("service graph shutdown cancelled or expired");
    }
    lifecycle_.stopAfterGraphDrain(context, this->getLogger());
    this->releaseExecutionRuntime();
    releaseOwnedRuntimeObjects();
    lifecyclePending_ = false;
  }

  bool isRunning() const noexcept { return running_.load(); }
  bool isStopped() const noexcept { return !lifecyclePending_.load(); }

  std::string networkDataJson() const override {
    return this->makeStatusNetworkDataJson();
  }

  std::string graphYaml() const override { return this->makeStatusGraphYaml(); }

 protected:
  ServiceApp() = default;
  ~ServiceApp() = default;

 private:
  void ensureConfiguredPools() {
    if (!delayPool_) {
      registerDelayPool(
          std::shared_ptr<pool::IDelayPool>(pool::makeDelayPool(*this)));
    }

    const auto runtimeConfig = this->getRuntimeConfigSnapshot();
    if (!runtimeConfig) {
      throw std::logic_error("runtime config is not published");
    }

    const auto ensureCallSemantics =
        [this](const config::CallSemanticsGroup& semantics) {
          if (semantics.taskPool.has_value()) {
            const auto& name = semantics.taskPool->poolName;
            if (name.empty()) {
              throw std::invalid_argument(
                  "task pool call semantics requires poolName");
            }
            if (!taskPools_.contains(name)) {
              registerTaskPool(std::shared_ptr<pool::ITaskPool>(
                  pool::makeTaskPool(name, *this)));
            }
          }

          if (semantics.priorityTaskPool.has_value()) {
            const auto& name = semantics.priorityTaskPool->poolName;
            if (name.empty()) {
              throw std::invalid_argument(
                  "priority task pool call semantics requires poolName");
            }
            if (!priorityTaskPools_.contains(name)) {
              registerPriorityTaskPool(std::shared_ptr<pool::IPriorityTaskPool>(
                  pool::makePriorityTaskPool(name, *this)));
            }
          }
        };

    if (const auto service = this->getServiceConfigSnapshot();
        service && service->defaultCallSemantics.has_value()) {
      ensureCallSemantics(*service->defaultCallSemantics);
    }
    for (const auto* link : runtimeConfig->GetConfig().GetLinks()) {
      if (link && link->callSemantics.has_value()) {
        ensureCallSemantics(*link->callSemantics);
      }
    }
  }

  void releaseOwnedRuntimeObjects() noexcept {
    delayPool_.reset();
    taskPools_.clear();
    priorityTaskPools_.clear();
  }

  ServiceLifecycle lifecycle_;
  std::shared_ptr<pool::IDelayPool> delayPool_;
  std::unordered_map<std::string, std::shared_ptr<pool::ITaskPool>> taskPools_;
  std::unordered_map<std::string, std::shared_ptr<pool::IPriorityTaskPool>>
      priorityTaskPools_;
  detail::ContextGate transition_;
  std::atomic<bool> running_{false};
  std::atomic<bool> lifecyclePending_{false};
};

}  // namespace servicelib
