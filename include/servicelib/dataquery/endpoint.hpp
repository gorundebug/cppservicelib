#pragma once

#include <exception>
#include <servicelib/dataquery/metrics.hpp>
#include <functional>
#include <optional>
#include <utility>
#include <type_traits>
#include <servicelib/runtime/query.hpp>
#include <servicelib/runtime/datasink.hpp>
#include <servicelib/dataquery/request_task.hpp>
#include <userver/engine/task/cancel.hpp>

namespace servicelib::dataquery {

// SDK-owned framework access for one Query invocation. Reuse the common
// result/error context; retain the actual Query boundary, never a fake Sink.
// A callback may borrow this context only through EndRequest. Emitted graph work
// has its own received invocation context and may continue asynchronously.
template <typename T, typename R, typename E = std::exception_ptr>
class StreamContext final : public SinkStreamContext<T, R, E> {
 public:
  using Base = SinkStreamContext<T, R, E>;
  StreamContext(QueryEndpointStream<T, R, E>& stream,
                typename Base::ResultOutput result, typename Base::ErrorOutput error)
      : Base(std::move(result), std::move(error)), stream_(stream) {}
  StreamContext(const StreamContext&) = delete;
  StreamContext& operator=(const StreamContext&) = delete;
  [[nodiscard]] QueryEndpointStream<T, R, E>& stream() const noexcept { return stream_; }
  [[nodiscard]] IServiceEnvironment& environment() const { return stream_.environment(); }
  [[nodiscard]] log::Logger& logger() const { return environment().getLogger(); }
 private:
  QueryEndpointStream<T, R, E>& stream_;
};

template <typename HandlerState>
struct BeginRequest final {
  MessageContext context;
  HandlerState state;
  std::exception_ptr error;
};

// Handler supplies State, beginRequest and endRequest. Operation executes native
// I/O and closes its cursor/body before returning, including when it throws.
// End runs only after successful beginRequest; failed begin owns partial cleanup.
// StreamContext is supplied in every callback; no completion is emitted automatically.
template <typename T, typename R, typename E, typename Handler, typename Operation>
class Endpoint final {
 public:
  using State = typename std::remove_reference_t<Handler>::State;
  Endpoint(QueryEndpointStream<T, R, E>& stream, Handler handler, Operation operation,
           std::chrono::milliseconds operationTimeout = std::chrono::milliseconds::zero())
      : stream_(stream), handler_(std::forward<Handler>(handler)), operation_(std::move(operation)), metrics_(stream.environment(), stream.endpointId()),
        operationTimeout_(operationTimeout) {
    if (operationTimeout_ < std::chrono::milliseconds::zero())
      throw std::invalid_argument("Query timeout cannot be negative");
  }

  void consume(MessageContext context, Payload<T> payload) {
    EndpointMetrics::Request observation(metrics_);
    // Native deadlines/cancellation bound IO, not the queued graph lifetime.
    const auto invocation = context;
    StreamContext<T, R, E> sc(stream_, [this, emit = stream_.resultOutput(), invocation](MessageContext, Payload<R> result) {
          metrics_.result();
          emit(invocation, std::move(result));
        },
        [emit = stream_.errorOutput(), invocation](MessageContext, Payload<E> error) {
          emit(invocation, std::move(error));
        });
    std::optional<BeginRequest<State>> begun;
    std::exception_ptr error;
    bool began = false;
    try {
      begun.emplace(handler_.beginRequest(context, sc));
      context = begun->context;
      error = begun->error;
      if (!error) {
        began = true;
        if (context.cancelled()) throw OperationCancelledError("Query cancelled");
        detail::runRequestTask(context, [&] {
          operation_.execute(context, sc, begun->state, payload.get(), handler_);
        }, operationTimeout_);
      }
    } catch (const std::exception&) {
      error = std::current_exception();
    } catch (...) {
      // userver cancellation uses a non-std exception that must be rethrown
      // from this catch scope. Finalize first without swallowing cancellation.
      observation.outcome(std::current_exception(), true);
      userver::engine::TaskCancellationBlocker cancellationBlocker;
      if (began) handler_.endRequest(context, sc, std::current_exception(), &begun->state);
      throw;
    }
    observation.outcome(error, context.cancelled());
    userver::engine::TaskCancellationBlocker cancellationBlocker;
    if (began) handler_.endRequest(context, sc, error, &begun->state);
  }
 private:
  QueryEndpointStream<T, R, E>& stream_;
  Handler handler_;
  Operation operation_;
  EndpointMetrics metrics_;
  std::chrono::milliseconds operationTimeout_;
};

}  // namespace servicelib::dataquery
