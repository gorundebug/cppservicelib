/*
 * Copyright (c) 2026 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 * Licensed under the MIT License. See the
 * [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */
#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <vector>
#include <string>
#include <string_view>
#include <stdexcept>
#include <system_error>
#include <unordered_map>
#include <utility>

#include <userver/engine/async.hpp>
#include <userver/engine/task/cancel.hpp>
#include <userver/engine/mutex.hpp>
#include <userver/engine/condition_variable.hpp>
#include <userver/engine/single_consumer_event.hpp>

#include <servicelib/runtime/context.hpp>
#include <servicelib/runtime/environment/environment.hpp>
#include <servicelib/runtime/payload.hpp>
#include <servicelib/runtime/schedule.hpp>
#include <servicelib/datasource/cron/context.hpp>

namespace servicelib {
template <typename T, typename R, typename E, typename Context>
class InputStream;
}

namespace servicelib::datasource::cron {

namespace detail {

inline MessageContext OccurrenceContext(const Context& owner) {
  auto context = MessageContext{}.withStopToken(owner.stopToken())
                     .withDeadline(owner.deadline())
                     .withSampling(owner.samplingEnabled());
  for (const auto& token : owner.externalStopTokens()) {
    context = std::move(context).withExternalCancellation(token);
  }
  return context;
}

inline bool WaitForDrain(const Context& context,
                         userver::engine::Mutex& mutex,
                         userver::engine::ConditionVariable& drained,
                         const std::size_t& active) {
  {
    std::unique_lock lock(mutex);
    if (active == 0) return true;
    if (context.cancelled()) return false;
  }

  // stop_callback may run on an ordinary thread. Only signal a thread-safe
  // event there; acquire the coroutine mutex in a userver task instead.
  userver::engine::SingleConsumerEvent cancellation;
  using Callback = std::stop_callback<std::function<void()>>;
  std::vector<std::unique_ptr<Callback>> callbacks;
  callbacks.reserve(1 + context.externalStopTokens().size());
  const auto subscribe = [&](std::stop_token token) {
    if (token.stop_possible()) {
      callbacks.push_back(std::make_unique<Callback>(token, [&cancellation] {
        cancellation.Send();
      }));
    }
  };
  subscribe(context.stopToken());
  for (const auto& token : context.externalStopTokens()) subscribe(token);
  std::optional<userver::engine::TaskWithResult<void>> notifier;
  if (!callbacks.empty()) {
    notifier.emplace(userver::engine::AsyncNoTracing([&] {
      if (cancellation.WaitForEvent()) {
        std::lock_guard lock(mutex);
        drained.NotifyAll();
      }
    }));
  }

  std::unique_lock lock(mutex);
  const auto ready = [&] { return active == 0 || context.cancelled(); };
  if (context.deadline()) {
    static_cast<void>(drained.WaitUntil(lock, *context.deadline(), ready));
  } else {
    static_cast<void>(drained.Wait(lock, ready));
  }
  const bool completed = active == 0;
  // Do not join the notifier while holding the mutex it may be acquiring.
  lock.unlock();
  if (notifier) notifier->SyncCancel();
  return completed;
}

class ResultWaiter final {
 public:
  enum class Completion { kCompleted, kMissing, kDuplicate };

  struct Pending final {
    std::atomic<bool> done{false};
    userver::engine::SingleConsumerEvent completed;
  };

  std::shared_ptr<Pending> begin(const std::string& streamId) {
    if (streamId.empty()) throw std::invalid_argument("cron activation has no stream ID");
    auto pending = std::make_shared<Pending>();
    std::lock_guard lock(mutex_);
    if (!pending_.emplace(streamId, pending).second) {
      throw std::logic_error("duplicate active cron stream ID: " + streamId);
    }
    return pending;
  }

  Completion complete(std::string_view streamId) {
    std::shared_ptr<Pending> pending;
    {
      std::lock_guard lock(mutex_);
      const auto found = pending_.find(std::string{streamId});
      if (found == pending_.end()) return Completion::kMissing;
      pending = found->second;
    }
    if (pending->done.exchange(true, std::memory_order_acq_rel)) {
      return Completion::kDuplicate;
    }
    pending->completed.Send();
    return Completion::kCompleted;
  }

  void wait(const std::string& streamId,
            const std::shared_ptr<Pending>& pending,
            const Context* context = nullptr) {
    using Callback = std::stop_callback<std::function<void()>>;
    std::vector<std::unique_ptr<Callback>> callbacks;
    if (context) {
      const auto subscribe = [&](std::stop_token token) {
        if (token.stop_possible()) {
          callbacks.push_back(std::make_unique<Callback>(token, [pending] {
            pending->completed.Send();
          }));
        }
      };
      subscribe(context->stopToken());
      for (const auto& token : context->externalStopTokens()) subscribe(token);
    }
    if (!pending->done.load(std::memory_order_acquire)) {
      if (context && context->deadline()) {
        static_cast<void>(pending->completed.WaitForEventUntil(
            userver::engine::Deadline::FromTimePoint(*context->deadline())));
      } else {
        static_cast<void>(pending->completed.WaitForEvent());
      }
    }
    if (!pending->done.load(std::memory_order_acquire)) {
      erase(streamId, pending);
      throw std::system_error(std::make_error_code(std::errc::operation_canceled),
                              "cron result wait cancelled or expired");
    }
    erase(streamId, pending);
  }

  void cancel(const std::string& streamId,
              const std::shared_ptr<Pending>& pending) noexcept {
    erase(streamId, pending);
  }

 private:
  void erase(const std::string& streamId,
             const std::shared_ptr<Pending>& pending) noexcept {
    std::lock_guard lock(mutex_);
    const auto found = pending_.find(streamId);
    if (found != pending_.end() && found->second == pending) pending_.erase(found);
  }

  userver::engine::Mutex mutex_;
  std::unordered_map<std::string, std::shared_ptr<Pending>> pending_;
};


}  // namespace detail

// Converts the portable five-field UTC expression to libcron's six-field
// syntax. libcron remains the parser and occurrence evaluator.
std::string ToLibcronExpression(const std::string& expression);

class Endpoint final {
 public:
  using Output = std::function<void(MessageContext, Payload<ScheduleTrigger>)>;

  template <typename T, typename R, typename E, typename ExecutionContext,
            typename Function>
  static std::shared_ptr<Endpoint> make(IServiceEnvironment& environment,
                                        InputStream<T, R, E, ExecutionContext>& input,
                                        Function& function) {
    using InputStreamType = InputStream<T, R, E, ExecutionContext>;
    const bool hasResult = input.getResultStream() != nullptr;
    auto waiter = std::make_shared<detail::ResultWaiter>();
    auto endpoint = std::shared_ptr<Endpoint>(new Endpoint(
        environment, input.getEndpointId(), hasResult, waiter,
        [input = &input, function = &function, waiter, hasResult, &environment](
            MessageContext context, Payload<ScheduleTrigger> trigger) {
          std::atomic<bool> accepting{true};
          StreamContext<InputStreamType, T, R, E> sc(
              *input, environment,
              [input, &accepting](MessageContext work, Payload<T> value) {
                if (accepting.load()) input->consume(std::move(work), std::move(value));
              },
              [input, &accepting](MessageContext work, Payload<E> value) {
                if (accepting.load()) input->getErrorStream().emit(std::move(work), std::move(value));
              });
          // As with other source endpoints, a rejected Begin owns its partial cleanup.
          auto begun = function->beginRequest(context, sc);
          context = begun.context;
          const std::string streamId{context.streamId()};
          std::shared_ptr<detail::ResultWaiter::Pending> pending;
          std::exception_ptr failure;
          try {
            if (context.cancelled()) throw std::system_error(
                std::make_error_code(std::errc::operation_canceled), "cron request cancelled");
            if (hasResult) pending = waiter->begin(streamId);
            function->consumeMessage(context, sc, begun.state, trigger.get());
            if (pending) waiter->wait(streamId, pending, &context);
          } catch (...) {
            if (pending) waiter->cancel(streamId, pending);
            failure = std::current_exception();
          }
          accepting.store(false);
          userver::engine::TaskCancellationBlocker cancellationBlocker;
          function->endRequest(context, sc, failure, begun.state);
          if (failure) std::rethrow_exception(failure);
        }));
    if (hasResult) {
      input.setResultConsumer(
          [endpoint = std::weak_ptr<Endpoint>{endpoint}](MessageContext context,
                                                         Payload<R>) {
            if (auto locked = endpoint.lock()) {
              locked->completeResult(context.streamId());
            }
          });
    }
    return endpoint;
  }

  Endpoint(const Endpoint&) = delete;
  Endpoint& operator=(const Endpoint&) = delete;
  ~Endpoint();

  [[nodiscard]] int id() const noexcept;
  [[nodiscard]] const std::string& name() const noexcept;

 private:
  friend class LibcronDataSource;
  struct Impl;

  Endpoint(IServiceEnvironment& environment, int endpointId, bool hasResult,
           std::shared_ptr<detail::ResultWaiter> waiter, Output output);
  void completeResult(std::string_view streamId) noexcept;

  std::unique_ptr<Impl> impl_;
};

class LibcronDataSource final {
 public:
  static std::shared_ptr<LibcronDataSource> make(
      IServiceEnvironment& environment, int connectorId);

  LibcronDataSource(const LibcronDataSource&) = delete;
  LibcronDataSource& operator=(const LibcronDataSource&) = delete;
  ~LibcronDataSource();

  void addEndpoint(std::shared_ptr<Endpoint> endpoint);
  void start(Context context);
  void stop(Context context);

  [[nodiscard]] int id() const noexcept;
  [[nodiscard]] const std::string& getName() const noexcept;

 private:
  struct Impl;

  LibcronDataSource(IServiceEnvironment& environment, int connectorId);

  std::unique_ptr<Impl> impl_;
};

}  // namespace servicelib::datasource::cron
