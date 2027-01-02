// Serves gRPC calls with the handler of a gRPC source without a service. It
// calls the methods of the handler in the same order as the runtime. Use the
// function that matches the mode of the method.
#pragma once

#include <exception>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <servicelib/datasource/grpc/common.hpp>
#include <servicelib/runtime/teststreams/teststreams.hpp>

#include <userver/utils/uuid7.hpp>

namespace servicelib::testgrpcsource {

template <typename Res, typename T, typename E>
struct Result final {
  // What the client received. A unary or client-streaming call has at most one
  // response.
  std::vector<Res> responses;
  // The values that entered the graph.
  std::vector<T> collected;
  // The values of the error output.
  std::vector<E> errors;
  // The error that the client gets: what beginRequest or endRequest threw.
  std::exception_ptr error;
  // What getMessageId returned for results without a registered callback. The
  // runtime drops such results.
  std::vector<std::string> unknownMessageIds;
};

namespace detail {

template <typename Res, typename T, typename R, typename E, typename Handler,
          typename Req>
Result<Res, T, E> serve(bool streaming, Handler& handler,
                        std::vector<Req> requests,
                        teststreams::Graph<T, R> graph,
                        MessageContext context) {
  namespace grpc = servicelib::datasource::grpc;
  using State = typename std::remove_const_t<Handler>::State;
  using Request = grpc::RequestState<State, T, Res, R, E>;
  using ResultContext = grpc::ResultContext<State, T, Res, R, E>;
  using Stream = servicelib::SourceStreamContext<T, R, E>;

  Result<Res, T, E> got;
  teststreams::TestEnvironment environment;
  teststreams::TestStream input(environment);
  std::shared_ptr<Request> request;
  Stream* current = nullptr;

  // One response ends the call, a stream of responses ends with done.
  const auto answered = [&] {
    return streaming ? request->doneSent.load() : !got.responses.empty();
  };
  const auto answer = [&](MessageContext resultContext, const R& value) {
    const auto messageId =
        handler.getMessageId(resultContext, *current, request->state, value);
    std::shared_ptr<typename Request::Callback> callback;
    {
      std::lock_guard lock(request->callbacksMutex);
      const auto found = request->callbacks.find(messageId);
      if (found != request->callbacks.end()) callback = found->second;
    }
    if (!callback || !*callback) {
      got.unknownMessageIds.push_back(messageId);
      return;
    }
    if ((*callback)(resultContext, *current, request->state, value,
                    *request->sender)) {
      std::lock_guard lock(request->callbacksMutex);
      request->callbacks.erase(messageId);
    }
  };
  Stream stream(
      [&](MessageContext messageContext, Payload<T> value) {
        got.collected.push_back(value.get());
        if (!graph) return;
        for (const auto& result : graph(value.get())) {
          if (answered()) return;
          answer(messageContext, result);
        }
      },
      [&](MessageContext, Payload<E> error) {
        got.errors.push_back(error.get());
      });
  stream.bindStream(input, environment);
  current = &stream;
  const auto sender = std::make_shared<grpc::Sender<Res>>([&](Res response) {
    if (!streaming && !got.responses.empty()) {
      throw std::runtime_error("unary response sent twice");
    }
    got.responses.push_back(std::move(response));
  });

  try {
    auto begin = handler.beginRequest(std::move(context), stream);
    context = std::move(begin.context);
    if (context.streamId().empty()) {
      context = std::move(context).withStreamId(
          userver::utils::generators::GenerateUuidV7());
    }
    request = std::make_shared<Request>(context, std::move(begin.state), sender,
                                        nullptr);
  } catch (...) {
    got.error = std::current_exception();
    return got;
  }

  std::exception_ptr error;
  try {
    for (const auto& value : requests) {
      handler.consumeMessage(context, stream, request->state, value,
                             graph ? ResultContext{request} : ResultContext{},
                             *sender);
    }
    handler.eof(context, stream, request->state);
    if (graph && !answered()) throw grpc::RpcCancelledError{};
  } catch (...) {
    error = std::current_exception();
  }
  try {
    handler.endRequest(context, stream, error, request->state);
  } catch (...) {
    got.error = std::current_exception();
  }
  // Callbacks may own the ResultContext that owns them.
  request->callbacks.clear();
  // A failed call with one response never delivers it.
  if (got.error && !streaming) got.responses.clear();
  return got;
}

template <typename Res, typename T, typename R, typename E, typename Handler,
          typename Req>
Result<Res, T, E> run(bool streaming, Handler& handler,
                      std::vector<Req> requests, teststreams::Graph<T, R> graph,
                      MessageContext context) {
  return serve<Res, T, R, E>(streaming, handler, std::move(requests),
                             std::move(graph), std::move(context));
}

}  // namespace detail

// Runs a call with one request and one response. graph stands for the graph
// behind the source and runs inside stream.collect, so a callback that is
// registered after stream.collect misses its results. Without an answer the
// call ends at once, as if the graph had not answered in time. Leave graph out
// when the source expects no result.
template <typename Res, typename T, typename R, typename E, typename Handler,
          typename Req>
Result<Res, T, E> unary(Handler& handler, Req request,
                        teststreams::Graph<T, R> graph = {},
                        MessageContext context = {}) {
  return detail::run<Res, T, R, E>(false, handler,
                                   std::vector<Req>{std::move(request)},
                                   std::move(graph), std::move(context));
}

// Runs a call with one request and a stream of responses. See unary.
template <typename Res, typename T, typename R, typename E, typename Handler,
          typename Req>
Result<Res, T, E> serverStreaming(Handler& handler, Req request,
                                  teststreams::Graph<T, R> graph = {},
                                  MessageContext context = {}) {
  return detail::run<Res, T, R, E>(true, handler,
                                   std::vector<Req>{std::move(request)},
                                   std::move(graph), std::move(context));
}

// Runs a call with a stream of requests and one response. See unary.
template <typename Res, typename T, typename R, typename E, typename Handler,
          typename Req>
Result<Res, T, E> clientStreaming(Handler& handler, std::vector<Req> requests,
                                  teststreams::Graph<T, R> graph = {},
                                  MessageContext context = {}) {
  return detail::run<Res, T, R, E>(false, handler, std::move(requests),
                                   std::move(graph), std::move(context));
}

// Runs a call with streams of requests and responses. See unary.
template <typename Res, typename T, typename R, typename E, typename Handler,
          typename Req>
Result<Res, T, E> bidiStreaming(Handler& handler, std::vector<Req> requests,
                                teststreams::Graph<T, R> graph = {},
                                MessageContext context = {}) {
  return detail::run<Res, T, R, E>(true, handler, std::move(requests),
                                   std::move(graph), std::move(context));
}

}  // namespace servicelib::testgrpcsource
