#pragma once

#include <servicelib/transformation/streams.hpp>

// Exercise the public SDK consumer factory, not application-owned binding.
// State contains only business data; no stream/environment/context is retained.
namespace grpc_stream_metadata_test {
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
  unsigned& callbacks;
  std::function<void(servicelib::MessageContext, std::string)> reply;

  void check(auto& sc) const {
    EXPECT_EQ(sc.stream().getName(), "grpc-input");
    EXPECT_EQ(sc.stream().getConfigId(), 42U);
    EXPECT_EQ(sc.environment().getServiceConfigSnapshot()->name, "grpc-test");
    EXPECT_EQ(&sc.logger(), &sc.environment().getLogger());
    ++callbacks;
  }
  servicelib::BeginResult<State> beginRequest(servicelib::MessageContext context, auto& sc) {
    check(sc);
    return{std::move(context), 7};
  }
  void consumeMessage(servicelib::MessageContext context, auto& sc,
                            State& state, const std::string&, auto result, auto&) {
    check(sc);
    EXPECT_EQ(state, 7);
    if (reply) {
      result.setResultCallback(
          "result", [this, result](servicelib::MessageContext, auto& callbackSc,
                                  State& callbackState, const std::string& value,
                                  auto& sender) mutable {
            check(callbackSc);
            EXPECT_EQ(callbackState, 7);
            sender.send(value);
            result.done();
            return true;
          });
      reply(std::move(context), "reply");
    }
  }
  std::string getMessageId(
      servicelib::MessageContext, auto& sc, State&, const std::string&) {
    check(sc);
    return "result";
  }
  void eof(servicelib::MessageContext, auto& sc, State&) {
    check(sc);
  }
  void endRequest(servicelib::MessageContext, auto& sc,
                        std::exception_ptr error, State& state) {
    check(sc);
    EXPECT_FALSE(error);
    EXPECT_EQ(state, 7);
  }
};

UTEST(GrpcDataSource, FactorySuppliesStreamMetadataInEveryRequestCallback) {
  TestEnvironment environment;
  using Input = servicelib::InputStream<std::string, std::string,
                                       std::exception_ptr, DirectContext>;
  servicelib::config::InputStreamConfig config;
  config.id = 42;
  config.idEndpoint = 1;
  config.name = "grpc-input";
  auto input = Input::make(config, nullptr, environment);
  using Endpoint = servicelib::datasource::grpc::NoStreamingEndpoint<
      std::string, std::string, std::string, std::string, Handler>;
  unsigned callbacks = 0;
  auto consumer = servicelib::datasource::grpc::EndpointConsumer<
      Input, Endpoint, Handler>::make(environment, *input, Handler{callbacks, {}});
  auto endpoint = consumer->endpoint();
  endpoint->start(servicelib::Context{});
  endpoint->handle(servicelib::MessageContext{}, "request");
  endpoint->stop(servicelib::Context{});
  EXPECT_EQ(callbacks, 4U);  // Begin, Consume, EOF, End; no result path.
}
UTEST(GrpcDataSource, ResultCallbackReceivesSdkStreamMetadataWithoutStateStorage) {
  TestEnvironment environment;
  using Input = servicelib::InputStream<std::string, std::string,
                                       std::exception_ptr, DirectContext>;
  servicelib::config::InputStreamConfig config;
  config.id = 42;
  config.idEndpoint = 1;
  config.name = "grpc-input";
  auto input = Input::make(config, nullptr, environment);
  config.id = 43;
  auto resultInput = Input::make(config, nullptr, environment);
  input->setSource(*resultInput);
  using Endpoint = servicelib::datasource::grpc::NoStreamingEndpoint<
      std::string, std::string, std::string, std::string, Handler>;
  unsigned callbacks = 0;
  Endpoint* endpointObserver = nullptr;
  Handler handler{callbacks, [&](servicelib::MessageContext context, std::string value) {
    endpointObserver->consumeResult(
        std::move(context),
        servicelib::Payload<std::string>::make(std::move(value)));
  }};
  auto consumer = servicelib::datasource::grpc::EndpointConsumer<
      Input, Endpoint, Handler>::make(environment, *input, std::move(handler));
  auto endpoint = consumer->endpoint();
  endpointObserver = endpoint.get();
  endpoint->start(servicelib::Context{});
  const auto response = endpoint->handle(
      servicelib::MessageContext{}.withStreamId("metadata-request"), "request");
  EXPECT_EQ(response, "reply");
  endpoint->stop(servicelib::Context{});
  EXPECT_EQ(callbacks, 6U);  // Includes message-ID lookup and result callback.
}
}  // namespace grpc_stream_metadata_test
