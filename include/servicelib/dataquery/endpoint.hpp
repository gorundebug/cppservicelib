#pragma once

#include <exception>
#include <servicelib/dataquery/metrics.hpp>
#include <functional>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>
#include <servicelib/runtime/query.hpp>
#include <servicelib/runtime/datasink.hpp>
#include <servicelib/dataquery/request_task.hpp>
#include <servicelib/dataquery/transaction.hpp>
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
  [[nodiscard]] QueryStreamIdentity& stream() const noexcept { return stream_; }
  [[nodiscard]] IServiceEnvironment& environment() const { return stream_.environment(); }
  [[nodiscard]] log::Logger& logger() const { return environment().getLogger(); }
 private:
  QueryEndpointStream<T, R, E>& stream_;
};

namespace detail {

// Keeps results while the connection of a transaction is busy. Links are
// synchronous by default, so the next operation may start inside an emission.
template <typename T, typename R, typename E>
class Emissions final {
 public:
  using Context = StreamContext<T, R, E>;

  Emissions(QueryEndpointStream<T, R, E>& stream, const Context& output)
      : context_(stream, keep<R>([&output](MessageContext context, Payload<R> value) {
                   output.collect(std::move(context), std::move(value));
                 }),
                 keep<E>([&output](MessageContext context, Payload<E> value) {
                   output.collectError(std::move(context), std::move(value));
                 })) {}

  [[nodiscard]] Context& context() noexcept { return context_; }

  void deliver() {
    for (auto& emission : std::exchange(pending_, {})) emission();
  }

 private:
  template <typename Value, typename Output>
  std::function<void(MessageContext, Payload<Value>)> keep(Output output) {
    return [this, output](MessageContext context, Payload<Value> value) {
      pending_.push_back([output, context = std::move(context), value = std::move(value)]() mutable {
        output(std::move(context), std::move(value));
      });
    };
  }

  std::vector<std::function<void()>> pending_;
  Context context_;
};

}  // namespace detail

// Handler supplies State, beginRequest and endRequest. Operation executes native
// I/O and closes its cursor/body before returning, including when it throws.
// End runs only after successful beginRequest; failed begin owns partial cleanup.
// StreamContext is supplied in every callback; no completion is emitted automatically.
//
// An operation that can run inside a transaction also supplies
//   std::shared_ptr<TransactionScope> transaction(const MessageContext& invocation, stream);
//   void execute(NativeTransaction&, context, sc, state, input, handler);
// Its results then leave after the connection is free, on the task of the caller.
template <typename T, typename R, typename E, typename Handler, typename Operation>
class Endpoint final {
 public:
  using State = typename std::remove_reference_t<Handler>::State;
  Endpoint(QueryEndpointStream<T, R, E>& stream, Handler handler, Operation operation,
           std::chrono::milliseconds operationTimeout = std::chrono::milliseconds::zero())
      : stream_(stream), handler_(std::forward<Handler>(handler)), operation_(std::move(operation)), metrics_(EndpointMetrics::forStream(stream)),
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
        if constexpr (kTransactional) {
          if (const auto scope = operation_.transaction(invocation, stream_)) {
            runInTransaction(*scope, invocation, context, sc, *begun, payload.get());
          } else {
            runAlone(context, sc, *begun, payload.get());
          }
        } else {
          runAlone(context, sc, *begun, payload.get());
        }
      }
    } catch (const DeliveryFailure& failure) {
      // The graph behind the operation failed, not the operation.
      observation.outcome(failure.error, context.cancelled());
      userver::engine::TaskCancellationBlocker cancellationBlocker;
      StreamContext<T, R, E> closed(stream_, {}, {});
      handler_.endRequest(context, closed, failure.error, &begun->state);
      std::rethrow_exception(failure.error);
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
  using Context = StreamContext<T, R, E>;

  static constexpr bool kTransactional =
      requires(Operation& operation, const MessageContext& invocation,
               QueryEndpointStream<T, R, E>& stream) { operation.transaction(invocation, stream); };

  struct DeliveryFailure final {
    std::exception_ptr error;
  };

  void runAlone(const MessageContext& context, Context& sc, BeginRequest<State>& begun,
                const T& input) {
    if constexpr (requires { operation_.execute(context, sc, begun.state, input, handler_); }) {
      detail::runRequestTask(context, [&] {
        operation_.execute(context, sc, begun.state, input, handler_);
      }, operationTimeout_);
    }
  }

  void runInTransaction(TransactionScope& scope, const MessageContext& invocation,
                        const MessageContext& context, Context& sc, BeginRequest<State>& begun,
                        const T& input) {
    detail::Emissions<T, R, E> emissions(stream_, sc);
    const auto deliver = [&] {
      try {
        emissions.deliver();
      } catch (const std::exception&) {
        throw DeliveryFailure{std::current_exception()};
      }
    };
    try {
      scope.operation(invocation, context,
                      [&](NativeTransaction& native, const MessageContext& bounded) {
                        operation_.execute(native, bounded, emissions.context(), begun.state,
                                           input, handler_);
                      });
    } catch (const std::exception&) {
      deliver();
      throw;
    }
    deliver();
  }

  QueryEndpointStream<T, R, E>& stream_;
  Handler handler_;
  Operation operation_;
  EndpointMetrics metrics_;
  std::chrono::milliseconds operationTimeout_;
};

}  // namespace servicelib::dataquery
