// Sends values with the handler of a gRPC sink to a test server function. It
// calls the methods of the handler in the same order as the runtime. Use the
// function that matches the mode of the method. An exception of the server
// function fails the call.
#pragma once

#include <exception>
#include <functional>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

#include <servicelib/datasink/grpc/common.hpp>
#include <servicelib/runtime/teststreams/teststreams.hpp>

#include <userver/utils/uuid7.hpp>

namespace servicelib::testgrpcsink {

template <typename Req, typename R, typename E>
struct Result final {
  // What the handler sent.
  std::vector<Req> requests;
  // The values that went on into the graph.
  std::vector<R> collected;
  // The values of the error output.
  std::vector<E> errors;
  // What ended the call: the error of beginRequest or the one that endRequest
  // received.
  std::exception_ptr error;
};

namespace detail {

template <typename Req, typename Res>
using Server = std::function<std::vector<Res>(const std::vector<Req>&)>;

template <typename Req, typename Res, typename R, typename E, typename T,
          typename Handler>
Result<Req, R, E> call(bool needsDone, Handler& handler, std::vector<T> values,
                       Server<Req, Res> server, MessageContext context) {
  namespace grpc = servicelib::datasink::grpc;
  using State = typename std::remove_const_t<Handler>::State;
  Result<Req, R, E> got;
  grpc::StreamContext<T, R, E> stream(
      [&](MessageContext, Payload<R> result) {
        got.collected.push_back(result.get());
      },
      [&](MessageContext, Payload<E> error) {
        got.errors.push_back(error.get());
      });
  if (context.streamId().empty()) {
    context = std::move(context).withStreamId(
        userver::utils::generators::GenerateUuidV7());
  }
  std::optional<BeginResult<State>> begin;
  try {
    begin.emplace(handler.beginRequest(context, stream));
  } catch (...) {
    got.error = std::current_exception();
    return got;
  }
  bool done = false;
  try {
    grpc::Sender<Req> sender(
        [&](Req request) { got.requests.push_back(std::move(request)); });
    grpc::ResultContext resultContext([&]() { done = true; });
    for (const auto& value : values) {
      handler.consumeMessage(begin->context, stream, begin->state, value,
                             sender, resultContext);
    }
    if (needsDone && !done) {
      throw std::runtime_error("gRPC client stream was not completed by done");
    }
    if (!needsDone && got.requests.size() != 1) {
      throw std::runtime_error(got.requests.empty()
                                   ? "gRPC sink handler sent no request"
                                   : "gRPC sink handler sent several requests");
    }
    const auto responses = server(got.requests);
    for (const auto& response : responses) {
      handler.handleResponse(begin->context, stream, begin->state, response);
    }
  } catch (...) {
    got.error = std::current_exception();
  }
  handler.endRequest(begin->context, stream, got.error, begin->state);
  return got;
}

template <typename Req, typename Res, typename R, typename E, typename T,
          typename Handler>
Result<Req, R, E> run(bool needsDone, Handler& handler, std::vector<T> values,
                      Server<Req, Res> server, MessageContext context) {
  return call<Req, Res, R, E>(needsDone, handler, std::move(values),
                              std::move(server), std::move(context));
}

}  // namespace detail

// Runs a call with one request and one response.
template <typename Req, typename Res, typename R, typename E, typename T,
          typename Handler>
Result<Req, R, E> unary(
    Handler& handler, T value,
    std::type_identity_t<std::function<Res(const Req&)>> server,
    MessageContext context = {}) {
  return detail::run<Req, Res, R, E>(
      false, handler, std::vector<T>{std::move(value)},
      detail::Server<Req, Res>([&](const std::vector<Req>& requests) {
        return std::vector<Res>{server(requests.front())};
      }),
      std::move(context));
}

// Runs a call with one request and a stream of responses.
template <typename Req, typename Res, typename R, typename E, typename T,
          typename Handler>
Result<Req, R, E> serverStreaming(
    Handler& handler, T value,
    std::type_identity_t<std::function<std::vector<Res>(const Req&)>> server,
    MessageContext context = {}) {
  return detail::run<Req, Res, R, E>(
      false, handler, std::vector<T>{std::move(value)},
      detail::Server<Req, Res>([&](const std::vector<Req>& requests) {
        return server(requests.front());
      }),
      std::move(context));
}

// Runs a call with a stream of requests and one response. Without a call of
// done it fails at once, because the stream of requests would stay open.
template <typename Req, typename Res, typename R, typename E, typename T,
          typename Handler>
Result<Req, R, E> clientStreaming(
    Handler& handler, std::vector<T> values,
    std::type_identity_t<std::function<Res(const std::vector<Req>&)>> server,
    MessageContext context = {}) {
  return detail::run<Req, Res, R, E>(
      true, handler, std::move(values),
      detail::Server<Req, Res>([&](const std::vector<Req>& requests) {
        return std::vector<Res>{server(requests)};
      }),
      std::move(context));
}

// Runs a call with streams of requests and responses. server gets all requests
// at once. Without a call of done the call ends like clientStreaming.
template <typename Req, typename Res, typename R, typename E, typename T,
          typename Handler>
Result<Req, R, E> bidiStreaming(
    Handler& handler, std::vector<T> values,
    std::type_identity_t<detail::Server<Req, Res>> server,
    MessageContext context = {}) {
  return detail::run<Req, Res, R, E>(true, handler, std::move(values),
                                     std::move(server), std::move(context));
}

}  // namespace servicelib::testgrpcsink
