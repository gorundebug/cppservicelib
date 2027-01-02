// The helpers for tests of business functions behave like the runtime.
#include <userver/utest/utest.hpp>

#include <servicelib/datasink/grpc/testgrpcsink/testgrpcsink.hpp>
#include <servicelib/datasink/http/testhttpsink/testhttpsink.hpp>
#include <servicelib/datasource/grpc/testgrpcsource/testgrpcsource.hpp>
#include <servicelib/datasource/http/testhttpsource/testhttpsource.hpp>
#include <servicelib/runtime/teststreams/teststreams.hpp>

namespace {

using servicelib::MessageContext;
using servicelib::teststreams::describe;
using Strings = std::vector<std::string>;
using Ints = std::vector<int>;

Ints doubled(const int& value) { return {value * 2}; }
Ints silent(const int&) { return {}; }

struct HttpSource final {
  using State = Ints;
  using Request = int;
  using Response = int;

  bool late{false};
  std::string messageId{"one"};

  servicelib::BeginResult<State> beginRequest(
      MessageContext context, auto&,
      servicelib::datasource::http::HandlerData& data) const {
    if (data.request.HasHeader("x-refused")) {
      data.response.SetStatus(userver::server::http::HttpStatus::kForbidden);
      throw std::runtime_error("refused");
    }
    return servicelib::BeginResult<State>{std::move(context), {}};
  }

  void consumeMessage(MessageContext context, auto& stream, State&,
                      servicelib::datasource::http::HandlerData& data,
                      auto result) const {
    EXPECT_FALSE(context.streamId().empty());
    stream.logger().info("request", {});
    const int value = std::stoi(data.request.RequestBody());
    if (value < 0) {
      stream.collectError(context, std::string{"negative"});
      throw std::runtime_error("negative");
    }
    const auto answer =
        [result](
            MessageContext, auto&, State&, const int& value,
            servicelib::datasource::http::HandlerData& data) mutable -> bool {
      data.setResponseBody(std::to_string(value));
      result.done();
      return true;
    };
    if (!late) result.setResultCallback("one", answer);
    stream.collect(context, value);
    if (late) result.setResultCallback("one", answer);
  }

  std::string getMessageId(MessageContext, auto&, State&, const int&) const {
    return messageId;
  }

  void endRequest(MessageContext, auto&, std::exception_ptr error, State&,
                  servicelib::datasource::http::HandlerData& data) const {
    if (error)
      data.response.SetStatus(
          userver::server::http::HttpStatus::kGatewayTimeout);
  }
};

UTEST(TestHttpSource, ServesARequestLikeTheRuntime) {
  namespace source = servicelib::testhttpsource;
  const auto serve =
      [](const HttpSource& handler, std::string body,
         servicelib::teststreams::Graph<int, int> graph = {},
         std::vector<std::pair<std::string, std::string>> headers = {}) {
        return source::serve<int, int, std::string>(
            handler, source::makeRequest("POST", "/", std::move(body), headers),
            std::move(graph));
      };
  const auto got = serve({}, "2", doubled);
  EXPECT_FALSE(got.error) << describe(got.error);
  EXPECT_EQ(got.collected, Ints{2});
  EXPECT_EQ(got.response.status, 200);
  EXPECT_EQ(got.response.body, "4");
  EXPECT_TRUE(got.unknownMessageIds.empty());

  const auto unanswered = serve({}, "2", silent);
  EXPECT_TRUE(unanswered.error);
  EXPECT_EQ(unanswered.response.status, 504);
  EXPECT_EQ(serve({.late = true}, "2", doubled).unknownMessageIds,
            Strings{"one"});
  EXPECT_EQ(serve({.messageId = "other"}, "2", doubled).unknownMessageIds,
            Strings{"other"});

  const auto refused = serve({}, "2", doubled, {{"X-Refused", "1"}});
  EXPECT_EQ(refused.response.status, 403);
  EXPECT_TRUE(refused.collected.empty());
  EXPECT_EQ(serve({}, "-1").errors, Strings{"negative"});
  EXPECT_FALSE(serve({}, "2").error);
}

struct GrpcSource final {
  using State = Ints;
  bool done{false};

  servicelib::BeginResult<State> beginRequest(MessageContext context,
                                              auto&) const {
    return servicelib::BeginResult<State>{std::move(context), {}};
  }
  void consumeMessage(MessageContext context, auto& stream, State& state,
                      const int& request, auto result, auto&) const {
    result.setResultCallback(std::to_string(request * 2),
                             [](MessageContext, auto&, State&, const int& value,
                                auto& sender) -> bool {
                               sender.send("r" + std::to_string(value));
                               return true;
                             });
    state.push_back(request);
    stream.collect(context, request);
    if (done) result.done();
  }
  std::string getMessageId(MessageContext, auto&, State&,
                           const int& value) const {
    return std::to_string(value);
  }
  void eof(MessageContext, auto&, State& state) const { state.push_back(0); }
  void endRequest(MessageContext, auto&, std::exception_ptr error,
                  State& state) const {
    EXPECT_EQ(state.back(), 0);
    if (error) std::rethrow_exception(error);
  }
};

UTEST(TestGrpcSource, RunsEveryMode) {
  namespace source = servicelib::testgrpcsource;
  const GrpcSource one;
  const GrpcSource many{.done = true};
  const auto unary =
      source::unary<std::string, int, int, std::string>(one, 2, doubled);
  EXPECT_FALSE(unary.error) << describe(unary.error);
  EXPECT_EQ(unary.collected, Ints{2});
  EXPECT_EQ(unary.responses, Strings{"r4"});
  const auto client =
      source::clientStreaming<std::string, int, int, std::string>(one, Ints{2},
                                                                  doubled);
  EXPECT_EQ(client.responses, Strings{"r4"});
  const auto server =
      source::serverStreaming<std::string, int, int, std::string>(many, 2,
                                                                  doubled);
  EXPECT_EQ(server.responses, Strings{"r4"});
  // The first message called done, so the graph answers only it.
  const auto bidi = source::bidiStreaming<std::string, int, int, std::string>(
      many, Ints{2, 3}, doubled);
  EXPECT_EQ(bidi.responses, Strings{"r4"});

  const auto unanswered =
      source::unary<std::string, int, int, std::string>(many, 2, silent);
  EXPECT_TRUE(unanswered.error);
  EXPECT_TRUE(unanswered.responses.empty());
  const auto noResult =
      source::unary<std::string, int, int, std::string>(one, 2);
  EXPECT_FALSE(noResult.error) << describe(noResult.error);
  EXPECT_TRUE(noResult.responses.empty());
}

struct HttpSink final {
  using State = std::monostate;
  servicelib::BeginResult<State> beginRequest(MessageContext context,
                                              auto&) const {
    return servicelib::BeginResult<State>{std::move(context), {}};
  }
  void consumeMessage(MessageContext, auto&, State&, const int& value,
                      servicelib::datasink::http::Requester& requester) const {
    requester.newRequest("PUT", "http://prices.example/items",
                         std::to_string(value));
  }
  void handleResponse(
      MessageContext context, auto& stream, State&,
      const servicelib::datasink::http::Response& response) const {
    if (response.isError()) {
      throw std::runtime_error(
          "status " + std::to_string(static_cast<int>(response.status)));
    }
    stream.collect(context, std::stoi(response.body));
  }
  void endRequest(MessageContext context, auto& stream,
                  std::exception_ptr error, State&) const {
    if (error) stream.collectError(context, describe(error));
  }
};

UTEST(TestHttpSink, SendsTheRequestOfTheHandler) {
  namespace sink = servicelib::testhttpsink;
  const HttpSink handler;
  const auto got = sink::send<int, std::string>(
      handler, 7, [](const sink::Request& request) {
        EXPECT_EQ(request.body, "7");
        return sink::answer(200, "8");
      });
  EXPECT_FALSE(got.error) << describe(got.error);
  ASSERT_TRUE(got.request);
  EXPECT_EQ(got.request->method, userver::clients::http::HttpMethod::kPut);
  EXPECT_EQ(got.collected, Ints{8});

  const auto failed = sink::send<int, std::string>(
      handler, 7, [](const auto&) { return sink::answer(503); });
  EXPECT_TRUE(failed.error);
  EXPECT_EQ(failed.errors, Strings{"status 503"});
  const auto unreachable = sink::send<int, std::string>(
      handler, 7, [](const auto&) -> sink::Response {
        throw std::runtime_error("unavailable");
      });
  EXPECT_EQ(unreachable.errors, Strings{"unavailable"});
}

struct GrpcSink final {
  using State = std::monostate;
  bool done{false};
  servicelib::BeginResult<State> beginRequest(MessageContext context,
                                              auto&) const {
    return servicelib::BeginResult<State>{std::move(context), {}};
  }
  void consumeMessage(MessageContext, auto&, State&, const int& value,
                      auto& sender, auto result) const {
    sender.send("q" + std::to_string(value));
    if (done) result.done();
  }
  void handleResponse(MessageContext context, auto& stream, State&,
                      const std::string& response) const {
    stream.collect(context, response);
  }
  void endRequest(MessageContext context, auto& stream,
                  std::exception_ptr error, State&) const {
    if (error) stream.collectError(context, describe(error));
  }
};

UTEST(TestGrpcSink, RunsEveryMode) {
  namespace sink = servicelib::testgrpcsink;
  using S = std::string;
  const GrpcSink one;
  const GrpcSink many{.done = true};
  const auto unary = sink::unary<S, S, S, S>(
      one, 1, [](const S& request) { return request + "!"; });
  EXPECT_FALSE(unary.error) << describe(unary.error);
  EXPECT_EQ(unary.requests, Strings{"q1"});
  EXPECT_EQ(unary.collected, Strings{"q1!"});
  const auto server = sink::serverStreaming<S, S, S, S>(
      one, 1, [](const S&) { return Strings{"a", "b"}; });
  EXPECT_EQ(server.collected, (Strings{"a", "b"}));
  const auto client = sink::clientStreaming<S, S, S, S>(
      many, Ints{1, 2},
      [](const Strings& all) { return all[0] + "," + all[1]; });
  EXPECT_EQ(client.collected, Strings{"q1,q2"});
  const auto bidi = sink::bidiStreaming<S, S, S, S>(
      many, Ints{1, 2}, [](const Strings& all) { return all; });
  EXPECT_EQ(bidi.collected, (Strings{"q1", "q2"}));

  const auto open = sink::clientStreaming<S, S, S, S>(
      one, Ints{1}, [](const Strings&) { return S{"never"}; });
  EXPECT_TRUE(open.error);
  EXPECT_TRUE(open.collected.empty());
  const auto failed = sink::unary<S, S, S, S>(
      one, 1, [](const S&) -> S { throw std::runtime_error("unavailable"); });
  EXPECT_EQ(failed.errors, Strings{"unavailable"});
}

UTEST(TestStreams, StubsOfDeclaredCallsAnswerLikeAGraph) {
  using servicelib::Payload;
  using servicelib::TransactionDecision;
  namespace teststreams = servicelib::teststreams;
  Ints seen;
  const auto collector =
      std::make_shared<servicelib::SubStreamCollectorFunc<int>>(
          [&seen](MessageContext, const int& value) -> bool {
            seen.push_back(value);
            return true;
          });
  teststreams::TestSubStream<int, int> subStream(doubled);
  (subStream.consume({}, Payload<int>::make(3), collector));
  EXPECT_EQ(seen, Ints{6});
  teststreams::TestSubStream<int, int> noAnswer(silent);
  EXPECT_THROW((noAnswer.consume({}, Payload<int>::make(3), collector)),
               servicelib::OperationCancelledError);

  teststreams::TestTransaction<int, int> transaction(doubled);
  const auto decide = [](TransactionDecision decision) {
    return std::make_shared<servicelib::TransactionCollectorFunc<int>>(
        [decision](MessageContext, const int&) -> TransactionDecision {
          return decision;
        });
  };
  (transaction.consume({}, Payload<int>::make(3),
                       decide(TransactionDecision::kCommit)));
  EXPECT_THROW((transaction.consume({}, Payload<int>::make(3),
                                    decide(TransactionDecision::kContinue))),
               servicelib::OperationCancelledError);
  EXPECT_EQ(transaction.decisions(),
            (std::vector{TransactionDecision::kCommit,
                         TransactionDecision::kContinue}));
}

struct EmptyConfig final : servicelib::config::IConfig {
  std::vector<const servicelib::config::ServiceConfig*> GetServices()
      const override {
    return {};
  }
  std::vector<servicelib::config::StreamConfigRef> GetStreams() const override {
    return {};
  }
  std::vector<servicelib::config::DataConnectorConfigRef> GetDataConnectors()
      const override {
    return {};
  }
  std::vector<servicelib::config::EndpointConfigRef> GetEndpoints()
      const override {
    return {};
  }
  std::vector<const servicelib::config::PoolConfig*> GetPools() const override {
    return {};
  }
  std::vector<const servicelib::config::LinkConfig*> GetLinks() const override {
    return {};
  }
  std::vector<const servicelib::config::ModuleConfig*> GetModules()
      const override {
    return {};
  }
  std::vector<const servicelib::config::TypeConfig*> GetTypes() const override {
    return {};
  }
};

UTEST(TestStreams, EnvironmentDeliversAChangedConfiguration) {
  servicelib::teststreams::TestEnvironment environment;
  const servicelib::teststreams::TestStream stream(environment);
  EXPECT_EQ(stream.getEnv(), &environment);
  int applied = 0;
  environment.registerConfigListener(
      {[](auto) { return std::optional<std::string>{}; },
       [&applied](auto) { ++applied; }});
  environment.reload(std::make_shared<const EmptyConfig>());
  EXPECT_EQ(applied, 1);
}

}  // namespace
