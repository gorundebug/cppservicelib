// Serves HTTP requests with the handler of an HTTP source without a service. It
// calls the methods of the handler in the same order as the runtime.
#pragma once

#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <servicelib/datasource/http/userver.hpp>
#include <servicelib/runtime/teststreams/teststreams.hpp>

#include <userver/http/parser/http_request_parse_args.hpp>
#include <userver/server/http/http_method.hpp>
#include <userver/server/http/http_request_builder.hpp>
#include <userver/utils/uuid7.hpp>

namespace servicelib::testhttpsource {

using Request = std::shared_ptr<userver::server::http::HttpRequest>;

// Throws when the method is unknown.
[[nodiscard]] inline Request makeRequest(
    std::string_view method, std::string_view target, std::string body = {},
    std::vector<std::pair<std::string, std::string>> headers = {}) {
  const auto query = target.find('?');
  userver::server::http::HttpRequestBuilder builder;
  builder.SetMethod(userver::server::http::HttpMethodFromString(method))
      .SetUrl(std::string{target})
      .SetRequestPath(std::string{target.substr(0, query)})
      .SetBody(std::move(body));
  for (auto& [name, value] : headers) {
    builder.AddHeader(std::move(name), std::move(value));
  }
  if (query != std::string_view::npos) {
    userver::http::parser::ParseAndConsumeArgs(
        target.substr(query + 1), [&](std::string&& key, std::string&& value) {
          builder.AddRequestArg(std::move(key), std::move(value));
        });
  }
  return builder.Build();
}

struct Response final {
  int status{};
  std::string body;
  // The complete response, for its headers.
  Request request;

  [[nodiscard]] std::string header(std::string_view name) const {
    const auto& response = request->GetHttpResponse();
    return response.HasHeader(name) ? response.GetHeader(name) : std::string{};
  }
};

template <typename T, typename E>
struct Result final {
  // What the client received.
  Response response;
  // The values that entered the graph.
  std::vector<T> collected;
  // The values of the error output.
  std::vector<E> errors;
  // What ended the request: the error of beginRequest or the one that
  // endRequest received.
  std::exception_ptr error;
  // What getMessageId returned for results without a registered callback. The
  // runtime drops such results.
  std::vector<std::string> unknownMessageIds;
};

namespace detail {

template <typename T, typename R, typename E, typename Handler>
Result<T, E> serve(Handler& handler, Request request,
                   teststreams::Graph<T, R> graph, MessageContext context) {
  namespace http = servicelib::datasource::http;
  using Plain = std::remove_const_t<Handler>;
  using State = typename Plain::State;
  using Pending = http::PendingResult<State, typename Plain::Request,
                                      typename Plain::Response, T, R, E>;
  using ResultContext = http::ResultContext<State, typename Plain::Request,
                                            typename Plain::Response, T, R, E>;
  using Stream = servicelib::SourceStreamContext<T, R, E>;

  Result<T, E> got;
  http::HandlerData data{*request, request->GetHttpResponse(), {}};
  teststreams::TestEnvironment environment;
  teststreams::TestStream input(environment);
  std::shared_ptr<Pending> pending;
  Stream* current = nullptr;

  const auto answer = [&](MessageContext resultContext, const R& value) {
    const auto messageId =
        handler.getMessageId(resultContext, *current, pending->state, value);
    std::shared_ptr<typename Pending::Callback> callback;
    {
      std::lock_guard lock(pending->callbacksMutex);
      const auto found = pending->callbacks.find(messageId);
      if (found != pending->callbacks.end()) callback = found->second;
    }
    if (!callback || !*callback) {
      got.unknownMessageIds.push_back(messageId);
      return;
    }
    if ((*callback)(resultContext, *current, pending->state, value, data)) {
      std::lock_guard lock(pending->callbacksMutex);
      pending->callbacks.erase(messageId);
    }
  };
  Stream stream(
      [&](MessageContext messageContext, Payload<T> value) {
        got.collected.push_back(value.get());
        if (!graph) return;
        for (const auto& result : graph(value.get())) {
          if (pending->doneSent) return;
          answer(messageContext, result);
        }
      },
      [&](MessageContext, Payload<E> error) {
        got.errors.push_back(error.get());
      });
  stream.bindStream(input, environment);
  current = &stream;

  try {
    auto begin = handler.beginRequest(std::move(context), stream, data);
    context = std::move(begin.context);
    if (context.streamId().empty()) {
      context = std::move(context).withStreamId(
          userver::utils::generators::GenerateUuidV7());
    }
    pending = std::make_shared<Pending>(std::move(begin.state), data, nullptr);
  } catch (...) {
    got.error = std::current_exception();
  }
  if (pending) {
    try {
      handler.consumeMessage(context, stream, pending->state, data,
                             ResultContext{pending});
      if (graph && !pending->doneSent) throw http::HttpRequestCancelledError{};
    } catch (...) {
      got.error = std::current_exception();
    }
    // Callbacks may own the ResultContext that owns them.
    pending->callbacks.clear();
    handler.endRequest(context, stream, got.error, pending->state, data);
  }
  got.response = {static_cast<int>(request->GetHttpResponse().GetStatus()),
                  std::move(data.responseBody), request};
  return got;
}

}  // namespace detail

// Runs one request. graph stands for the graph behind the source and runs
// inside stream.collect, so a callback that is registered after stream.collect
// misses its results. Without a call of done the request ends at once, as if
// the graph had not answered in time. Leave graph out when the source expects
// no result.
template <typename T, typename R, typename E, typename Handler>
Result<T, E> serve(Handler& handler, Request request,
                   teststreams::Graph<T, R> graph = {},
                   MessageContext context = {}) {
  return detail::serve<T, R, E>(handler, std::move(request), std::move(graph),
                                std::move(context));
}

}  // namespace servicelib::testhttpsource
