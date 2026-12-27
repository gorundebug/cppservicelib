// Service-local callable graph. Results use the existing source stream.
#pragma once

#include <atomic>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>

#include <userver/engine/deadline.hpp>
#include <userver/engine/mutex.hpp>
#include <userver/engine/single_use_event.hpp>
#include <userver/engine/task/cancel.hpp>

#include <servicelib/operators/callable.inl>
#include <servicelib/runtime/common.hpp>
#include <servicelib/runtime/config/stream_types.hpp>
#include <servicelib/runtime/stream_tracing.hpp>

namespace servicelib {
namespace detail {

template <typename R>
class SubStreamCall final {
 public:
  SubStreamCall(MessageContext context,
                std::shared_ptr<SubStreamCollector<R>> collector)
      : context_(std::move(context)), collector_(std::move(collector)) {}

  void cancel() noexcept {
    if (!closed_.exchange(true, std::memory_order_acq_rel)) done_.Send();
  }

  void deliver(const R& value) {
    if (closed_.load(std::memory_order_acquire)) return;
    std::lock_guard lock(callbackMutex_);
    if (closed_.load(std::memory_order_acquire)) return;
    if (context_->cancelled()) {
      cancel();
      return;
    }
    try {
      if (collector_->out(*context_, value)) {
        // Cancellation stops new deliveries, not an admitted successful callback.
        completed_ = true;
        if (!closed_.exchange(true, std::memory_order_acq_rel)) done_.Send();
      }
    } catch (...) {
      error_ = std::current_exception();
      cancel();
    }
  }

  void wait(const Deadline& deadline) {
    if (deadline) {
      static_cast<void>(done_.WaitUntil(
          userver::engine::Deadline::FromTimePoint(*deadline)));
    } else {
      done_.Wait();
    }
    // On timeout, close before waiting for an in-flight collector.
    cancel();
    userver::engine::TaskCancellationBlocker cancellationBlocker;
    std::lock_guard lock(callbackMutex_);
    if (error_) std::rethrow_exception(error_);
    if (!completed_) throw OperationCancelledError("SubStream invocation cancelled");
  }

  void close() noexcept {
    cancel();
    // Cancellation must not interrupt draining an already running callback.
    userver::engine::TaskCancellationBlocker cancellationBlocker;
    std::lock_guard lock(callbackMutex_);
    collector_.reset();
    context_.reset();
    error_ = {};
  }

 private:
  std::atomic<bool> closed_{false};
  userver::engine::Mutex callbackMutex_;
  userver::engine::SingleUseEvent done_;
  std::optional<MessageContext> context_;
  std::shared_ptr<SubStreamCollector<R>> collector_;
  std::exception_ptr error_;
  bool completed_{false};
};

}  // namespace detail

template <typename T, typename R, typename Context>
class SubStream final : public CallableStream<T, R, Context, detail::SubStreamCall<R>>,
                        public ISubStream<T, R> {
  using Call = detail::SubStreamCall<R>;
  using Base = CallableStream<T, R, Context, Call>;

 public:
  using Base::consume;

  static std::shared_ptr<SubStream> make(
      const config::SubStreamConfig& config, IRuntimeEnvironment& environment) {
    auto entry = std::shared_ptr<SubStream>(new SubStream(config, environment));
    environment.registerStream(entry);
    return entry;
  }
  ~SubStream() override = default;

  void consume(MessageContext context, Payload<T> value,
               std::shared_ptr<SubStreamCollector<R>> collector) override {
    if (!collector) throw std::invalid_argument("SubStream collector is null");
    this->checkBuilt();
    if (context.cancelled()) throw OperationCancelledError("SubStream invocation cancelled");
    [[maybe_unused]] auto invocation = this->context().beginInputInvocation();
    auto call = std::make_shared<Call>(context, std::move(collector));
    struct Cleanup final {
      std::shared_ptr<Call> call;
      ~Cleanup() { call->close(); }
    } cleanup{call};
    const detail::ContextStop stop(context, [call] { call->cancel(); });
    this->invoke(context, std::move(value), call, "stream.substream");
    call->wait(context.deadline());
  }

 private:
  SubStream(const config::SubStreamConfig& config, IRuntimeEnvironment& environment)
      : Base("SubStream", config, environment) {}
};

template <typename T, typename R, typename Context>
std::shared_ptr<SubStream<T, R, Context>> makeSubStream(
    const config::SubStreamConfig& config, IRuntimeEnvironment& environment) {
  return SubStream<T, R, Context>::make(config, environment);
}

}  // namespace servicelib
