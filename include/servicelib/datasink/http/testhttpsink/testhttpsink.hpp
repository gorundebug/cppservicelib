// Sends values with the handler of an HTTP sink to a test server function. It
// calls the methods of the handler in the same order as the runtime.
#pragma once

#include <exception>
#include <functional>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <servicelib/datasink/http/userver.hpp>
#include <servicelib/runtime/teststreams/teststreams.hpp>

#include <userver/utils/uuid7.hpp>

namespace servicelib::testhttpsink {

using Request = servicelib::datasink::http::Request;
using Response = servicelib::datasink::http::Response;
// An exception means that the server cannot be reached.
using Server = std::function<Response(const Request&)>;

template <typename R, typename E>
struct Result final {
  // What the handler sent. Empty when it built no request.
  std::optional<Request> request;
  // The values that went on into the graph.
  std::vector<R> collected;
  // The values of the error output.
  std::vector<E> errors;
  // What ended the call: the error of beginRequest or the one that endRequest
  // received.
  std::exception_ptr error;
};

namespace detail {

template <typename R, typename E, typename T, typename Handler>
Result<R, E> send(Handler& handler, T value, Server server,
                  MessageContext context) {
  namespace http = servicelib::datasink::http;
  Result<R, E> got;
  http::StreamContext<T, R, E> stream(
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
  using State = typename std::remove_const_t<Handler>::State;
  std::optional<BeginResult<State>> begin;
  try {
    begin.emplace(handler.beginRequest(context, stream));
  } catch (...) {
    got.error = std::current_exception();
    return got;
  }
  try {
    http::Requester requester;
    handler.consumeMessage(begin->context, stream, begin->state, value,
                           requester);
    got.request.emplace(requester.takeRequest());
    const Response response = server(*got.request);
    handler.handleResponse(begin->context, stream, begin->state, response);
  } catch (...) {
    got.error = std::current_exception();
  }
  handler.endRequest(begin->context, stream, got.error, begin->state);
  return got;
}

}  // namespace detail

// Creates the answer of a test server.
[[nodiscard]] inline Response answer(int status, std::string body = {}) {
  return {
      static_cast<userver::clients::http::Status>(status), std::move(body), {}};
}

// Runs one call.
template <typename R, typename E, typename T, typename Handler>
Result<R, E> send(Handler& handler, T value, Server server,
                  MessageContext context = {}) {
  return detail::send<R, E>(handler, std::move(value), std::move(server),
                            std::move(context));
}

}  // namespace servicelib::testhttpsink
