#pragma once

#include <servicelib/transformation/streams.hpp>

namespace http_stream_metadata_test {
class DirectContext final {
 public:
  struct InputInvocation {};
  static DirectContext& getExecutionEnvironment() {
    static DirectContext context;
    return context;
  }
  InputInvocation beginInputInvocation() const { return {}; }
  template <typename T, typename Source, typename Consumer>
  void consume(servicelib::MessageContext context, Source&,
               Consumer& consumer, servicelib::Payload<T> payload) {
    consumer.consume(std::move(context), std::move(payload));
  }
};

struct Handler final {
  using State = int;
  using Request = std::string;
  using Response = std::string;
  unsigned& callbacks;
  servicelib::IServiceEnvironment& expectedEnvironment;

  void check(auto& sc) const {
    EXPECT_EQ(sc.stream().getName(), "metadata-input");
    EXPECT_EQ(sc.stream().getConfigId(), 42U);
    EXPECT_EQ(&sc.environment(), &expectedEnvironment);
    EXPECT_EQ(&sc.logger(), &expectedEnvironment.getLogger());
    ++callbacks;
  }
  servicelib::BeginResult<State> beginRequest(
      servicelib::MessageContext context, auto& sc, auto&) {
    check(sc);
    return{std::move(context), 7};
  }
  void consumeMessage(servicelib::MessageContext, auto& sc,
                     State& state, auto& data, auto) {
    check(sc);
    EXPECT_EQ(state, 7);
    data.setResponseBody("accepted");
  }
  std::string getMessageId(
      servicelib::MessageContext, auto& sc, State&, const std::string&) {
    check(sc);
    return "result";
  }
  void endRequest(servicelib::MessageContext, auto& sc,
                 std::exception_ptr error, State& state, auto&) {
    check(sc);
    EXPECT_FALSE(error);
    EXPECT_EQ(state, 7);
  }
};

UTEST(HttpDataSource, FactorySuppliesMetadataWithoutRequestStateStorage) {
  TestEnvironment environment;
  using Input = servicelib::InputStream<std::string, std::string,
                                       std::exception_ptr, DirectContext>;
  servicelib::config::InputStreamConfig config;
  config.id = 42;
  config.idEndpoint = 1;
  config.name = "metadata-input";
  auto input = Input::make(config, nullptr, environment);
  unsigned callbacks = 0;
  auto consumer = servicelib::datasource::http::UserverEndpointConsumer<
      std::string, std::string, std::exception_ptr, DirectContext, Handler>::make(
          environment, *input, Handler{callbacks, environment});
  auto endpoint = consumer->endpoint();
  endpoint->start(servicelib::Context{});
  auto request = userver::server::http::HttpRequestBuilder{}
                     .SetMethod(userver::server::http::HttpMethod::kPost)
                     .SetRequestPath("/messages")
                     .Build();
  EXPECT_EQ(endpoint->handle(*request), "accepted");
  endpoint->stop(servicelib::Context{});
  EXPECT_EQ(callbacks, 3U);
}
}  // namespace http_stream_metadata_test
