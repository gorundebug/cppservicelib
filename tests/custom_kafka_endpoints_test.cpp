#include "test_source_stream_base.hpp"
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <mutex>
#include <stop_token>
#include <exception>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <userver/engine/single_use_event.hpp>
#include <userver/engine/sleep.hpp>
#include <userver/engine/task/current_task.hpp>
#include <userver/kafka/impl/consumer.hpp>
#include <userver/utest/utest.hpp>

#include <servicelib/datasink/kafka/userver.hpp>
#include <servicelib/datasink/localsink/custom.hpp>
#include <servicelib/datasource/kafka/userver.hpp>
#include <servicelib/datasource/localsource/custom.hpp>
#include <servicelib/runtime/environment/environment.hpp>
#include <servicelib/runtime/testlog/testlog.hpp>
#include <servicelib/runtime/testmetrics/testmetrics.hpp>
#include <servicelib/runtime/testtracing/testtracing.hpp>
#include <servicelib/transformation/streams.hpp>

#if __has_include(<librdkafka/rdkafka_mock.h>)
#include <librdkafka/rdkafka_mock.h>
#else
#include <rdkafka_mock.h>
#endif

#include "test_sink_endpoint_stream.hpp"
#include "test_propagating_tracing.hpp"

namespace {

UTEST(ResultContextLifecycle, RetirementReleasesSelfCapturesAndRejectsLateCallbacks) {
  using Pending = servicelib::datasource::localsource::PendingResult<int, int, int, int>;
  using Context = servicelib::datasource::localsource::ResultContext<int, int, int, int>;
  auto pending = std::make_shared<Pending>(0, nullptr);
  std::weak_ptr<Pending> weak = pending;
  {
    Context context(pending);
    context.setResultCallback("self", [context](auto, auto&, auto&, const auto&) {
      (void)context;
      return true;
    });
    pending->retireCallbacks();
    EXPECT_TRUE(pending->callbacks.empty());
    context.setResultCallback("late", [context](auto, auto&, auto&, const auto&) {
      (void)context;
      return true;
    });
    EXPECT_TRUE(pending->callbacks.empty());
    pending.reset();
    EXPECT_FALSE(weak.expired());
  }
  EXPECT_TRUE(weak.expired());
}

class MockKafkaCluster final {
 public:
  explicit MockKafkaCluster(int partitions) {
    char error[512]{};
    handle_ = rd_kafka_new(RD_KAFKA_PRODUCER, rd_kafka_conf_new(), error,
                           sizeof(error));
    if (!handle_) throw std::runtime_error(error);
    cluster_ = rd_kafka_mock_cluster_new(handle_, 1);
    if (!cluster_) throw std::runtime_error("failed to create mock cluster");
    const auto status =
        rd_kafka_mock_topic_create(cluster_, "events", partitions, 1);
    if (status != RD_KAFKA_RESP_ERR_NO_ERROR) {
      throw std::runtime_error(rd_kafka_err2str(status));
    }
  }

  ~MockKafkaCluster() {
    if (cluster_) rd_kafka_mock_cluster_destroy(cluster_);
    if (handle_) rd_kafka_destroy(handle_);
  }

  [[nodiscard]] std::string brokers() const {
    return rd_kafka_mock_cluster_bootstraps(cluster_);
  }

 private:
  rd_kafka_t* handle_{};
  rd_kafka_mock_cluster_t* cluster_{};
};

class TestConfig final : public servicelib::config::IConfig {
 public:
  explicit TestConfig(bool customEnabled = true) {
    customEndpoint.enabled = customEnabled;
    customEndpoint.id = 1;
    customEndpoint.name = "custom-messages";
    customEndpoint.idDataConnector = 2;
    customConnector.id = 2;
    customConnector.name = "custom";
    sinkStream.id = 101;
    sinkStream.name = "Publish Booking";
    sinkStream.pipeline = "booking";
    sinkStream.component = "Reserve Inventory";
    sinkStream.idEndpoint = 1;

    kafkaEndpoint.id = 3;
    kafkaEndpoint.name = "kafka-messages";
    kafkaEndpoint.idDataConnector = 4;
    kafkaEndpoint.enabled = true;
    kafkaEndpoint.topic = "events";
    kafkaEndpoint.partitions = 4;
    kafkaEndpoint.consumerGroup = "tests";
    kafkaConnector.id = 4;
    kafkaConnector.name = "kafka";
    kafkaConnector.brokers = "localhost:9092";
  }

  std::vector<const servicelib::config::ServiceConfig*> GetServices()
      const override {
    return {};
  }
  std::vector<servicelib::config::StreamConfigRef> GetStreams() const override {
    return {sinkStream};
  }
  std::vector<servicelib::config::DataConnectorConfigRef> GetDataConnectors()
      const override {
    return {customConnector, kafkaConnector};
  }
  std::vector<servicelib::config::EndpointConfigRef> GetEndpoints()
      const override {
    return {customEndpoint, kafkaEndpoint};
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

  servicelib::config::CustomEndpointConfig customEndpoint;
  servicelib::config::SinkStreamConfig sinkStream;
  servicelib::config::CustomDataConnectorConfig customConnector;
  servicelib::config::KafkaEndpointConfig kafkaEndpoint;
  servicelib::config::KafkaDataConnectorConfig kafkaConnector;
};

class TestEnvironment final : public servicelib::IRuntimeEnvironment {
 public:
  explicit TestEnvironment(bool customEnabled = true) : config_(customEnabled), runtimeConfig_(config_) {
    service_.name = "endpoint-test";
  }
  servicelib::pool::ITaskPool* getTaskPool(const std::string&) override {
    return nullptr;
  }
  servicelib::pool::IPriorityTaskPool* getPriorityTaskPool(
      const std::string&) override {
    return nullptr;
  }
  std::shared_ptr<const servicelib::config::RuntimeConfig>
  getRuntimeConfigSnapshot() const override {
    if (forbidRuntimeConfigReads) {
      throw std::logic_error("sink tracing reread runtime configuration");
    }
    return std::make_shared<const servicelib::config::RuntimeConfig>(
        runtimeConfig_);
  }
  std::shared_ptr<const servicelib::config::ServiceConfig>
  getServiceConfigSnapshot() const {
    serviceConfigReads_.fetch_add(1, std::memory_order_relaxed);
    return std::make_shared<const servicelib::config::ServiceConfig>(service_);
  }
  servicelib::log::Logger& getLogger() override { return log_; }
  servicelib::metrics::Metrics& getMetrics() override { return metrics_; }
  servicelib::tracing::Tracing* getTracing() override { return tracingEngine; }
  servicelib::tracing::Tracing* tracingEngine{};
  bool forbidRuntimeConfigReads{};
  TestConfig& config() noexcept { return config_; }
  [[nodiscard]] std::size_t serviceConfigReads() const noexcept {
    return serviceConfigReads_.load(std::memory_order_relaxed);
  }

 private:
  TestConfig config_;
  servicelib::config::RuntimeConfig runtimeConfig_;
  servicelib::config::ServiceConfig service_;
  servicelib::testlog::TestLog log_;
  servicelib::testmetrics::TestMetrics metrics_;
  mutable std::atomic<std::size_t> serviceConfigReads_{};
};

class OwnerContextKafkaClient final
    : public servicelib::datasource::kafka::ConsumerClient {
 public:
  Callback callback;

  void start(servicelib::Context, servicelib::datasource::kafka::RestoreCheckpoint restore, Callback value, ErrorCallback) override {
    (void)restore();
    callback = std::move(value);
  }
  void stop() noexcept override {}
};

UTEST(KafkaProducerAdapter, PreservesOwnerContext) {
  for (const bool cancelExternal : {false, true}) {
    TestEnvironment environment;
    OwnerContextKafkaClient client;
    servicelib::datasource::kafka::detail::ProducerAdapter adapter(client, environment, "kafka", "kafka-messages");
    std::stop_source primary;
    std::stop_source external;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::minutes(1);
    auto owner = servicelib::Context{}
                     .withStopToken(primary.get_token())
                     .withExternalCancellation(external.get_token())
                     .withDeadline(deadline)
                     .withSampling(true);
    std::vector<servicelib::MessageContext> observed;
    adapter.start(owner, [&](servicelib::MessageContext context, auto) {
      observed.push_back(std::move(context));
    }, [](servicelib::Context, std::exception_ptr error) { std::rethrow_exception(error); },
       []() -> std::optional<servicelib::datasource::kafka::CheckpointOffsets> { return std::nullopt; });
    ASSERT_TRUE(client.callback);
    client.callback({"key", "first", "events", 0, 1, {}, {{"x-stream-id", "first"}}});
    client.callback({"key", "second", "events", 0, 2});
    ASSERT_EQ(observed.size(), 2);
    EXPECT_EQ(observed[0].streamId(), "first");
    EXPECT_TRUE(observed[1].streamId().empty());
    for (const auto& context : observed) {
      ASSERT_TRUE(context.deadline());
      EXPECT_EQ(*context.deadline(), deadline);
      EXPECT_TRUE(context.stopToken() == primary.get_token());
      ASSERT_EQ(context.externalStopTokens().size(), 1);
      EXPECT_TRUE(context.externalStopTokens()[0] == external.get_token());
      EXPECT_TRUE(context.samplingEnabled());
      EXPECT_FALSE(context.cancelled());
    }
    (cancelExternal ? external : primary).request_stop();
    for (const auto& context : observed) EXPECT_TRUE(context.cancelled());
    adapter.stop(owner);
  }
}

UTEST(KafkaProducerAdapter, PreservesExpiredDeadline) {
  TestEnvironment environment;
  OwnerContextKafkaClient client;
  servicelib::datasource::kafka::detail::ProducerAdapter adapter(client, environment, "kafka", "kafka-messages");
  auto owner = servicelib::Context{}.withDeadline(
      std::chrono::steady_clock::now() - std::chrono::seconds(1));
  bool called = false;
  adapter.start(owner, [&](servicelib::MessageContext context, auto) {
    called = true;
    EXPECT_TRUE(context.cancelled());
    EXPECT_EQ(context.deadline(), owner.deadline());
  }, [](servicelib::Context, std::exception_ptr error) { std::rethrow_exception(error); },
     []() -> std::optional<servicelib::datasource::kafka::CheckpointOffsets> { return std::nullopt; });
  client.callback({"key", "value", "events", 0, 1});
  EXPECT_TRUE(called);
  adapter.stop(owner);
}

class OneValueProducer final
    : public servicelib::datasource::localsource::DataProducer<std::string> {
 public:
  std::atomic<int> starts{0};
  std::atomic<int> stops{0};
  void start(servicelib::Context, Consumer consumer) override {
    ++starts;
    consumer(servicelib::MessageContext{},
             servicelib::Payload<std::string>::make("input"));
  }
  void stop(servicelib::Context) override { ++stops; }
};

struct CustomSourceHandler final {
  using State = int;
  userver::engine::SingleUseEvent* done;
  std::string* observed;
  int concurrency(auto&) { return 1; }
  servicelib::BeginResult<State> beginRequest(
      servicelib::MessageContext context, auto&) {
    return {std::move(context), 1};
  }
  void consumeMessage(servicelib::MessageContext, auto&, State&,
                      const std::string& value, auto result) {
    *observed = value;
    result.done();
  }
  std::string getMessageId(servicelib::MessageContext, auto&, State&,
                           const int&) {
    return "result";
  }
  void endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) noexcept {
    EXPECT_FALSE(error);
    done->Send();
  }
};

UTEST(CustomDataSource, RunsProducerAndHandlerLifecycle) {
  TestEnvironment environment;
  OneValueProducer producer;
  userver::engine::SingleUseEvent done;
  std::string observed;
  using Endpoint =
      servicelib::datasource::localsource::Endpoint<std::string, int,
                                                    CustomSourceHandler>;
  Endpoint endpoint{
      environment,
      1,
      producer,
      CustomSourceHandler{&done, &observed},
      [](servicelib::MessageContext, servicelib::Payload<std::string>) {},
      false};
  endpoint.start(servicelib::Context{});
  done.Wait();
  endpoint.stop(servicelib::Context{});
  EXPECT_EQ(observed, "input");
}

UTEST(CustomDataSource, DisabledSourceDoesNotInvokeProducer) {
  TestEnvironment environment{false};
  OneValueProducer producer;
  userver::engine::SingleUseEvent done;
  std::string observed;
  using Endpoint =
      servicelib::datasource::localsource::Endpoint<std::string, int,
                                                    CustomSourceHandler>;
  Endpoint endpoint{
      environment,
      1,
      producer,
      CustomSourceHandler{&done, &observed},
      [](servicelib::MessageContext, servicelib::Payload<std::string>) {},
      false};
  endpoint.start(servicelib::Context{});

  endpoint.stop(servicelib::Context{});
  EXPECT_EQ(producer.starts.load(), 0);
  EXPECT_EQ(producer.stops.load(), 0);
  EXPECT_TRUE(observed.empty());
}

struct MultiResultSourceHandler final {
  using State = int;
  userver::engine::SingleUseEvent* done;
  std::atomic<int>* observed;
  int concurrency(auto&) { return 0; }
  servicelib::BeginResult<State> beginRequest(
      servicelib::MessageContext context, auto&) {
    return {std::move(context), 0};
  }
  void consumeMessage(servicelib::MessageContext context, auto& stream, State&,
                      const std::string&, auto result) {
    result.setResultCallback(
        "answer", [result, observed = observed, calls = 0](servicelib::MessageContext,
                                                auto&, State& state,
                                                const int& value) mutable {
          observed->fetch_add(value, std::memory_order_relaxed);
          EXPECT_EQ(++calls, ++state);
          if (state == 2) result.done();
          return state == 2;
        });
    stream.collect(context, std::string{"first"});
    stream.collect(std::move(context), std::string{"second"});
  }
  std::string getMessageId(servicelib::MessageContext, auto&, State&,
                           const int&) {
    return "answer";
  }
  void endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State& state) noexcept {
    EXPECT_FALSE(error);
    EXPECT_EQ(state, 2);
    done->Send();
  }
};

UTEST(CustomDataSource, SupportsMultiPushAndPersistentResultCallback) {
  TestEnvironment environment;
  OneValueProducer producer;
  userver::engine::SingleUseEvent done;
  std::atomic<int> observed{0};
  using Endpoint = servicelib::datasource::localsource::Endpoint<
      std::string, int, MultiResultSourceHandler>;
  Endpoint* endpointPtr = nullptr;
  Endpoint endpoint{
      environment,
      1,
      producer,
      MultiResultSourceHandler{&done, &observed},
      [&](servicelib::MessageContext context,
          servicelib::Payload<std::string> value) {
        endpointPtr->consumeResult(
            std::move(context), servicelib::Payload<int>::make(
                                    value.get() == "first" ? 10 : 20));
      },
      true};
  endpointPtr = &endpoint;
  endpoint.start(servicelib::Context{});
  done.Wait();
  endpoint.stop(servicelib::Context{});
  EXPECT_EQ(observed.load(std::memory_order_relaxed), 30);
}

struct CorrelatingSourceHandler final {
  using State = int;
  userver::engine::SingleUseEvent* done;
  int* observedResult;
  int concurrency(auto&) { return 0; }
  servicelib::BeginResult<State> beginRequest(
      servicelib::MessageContext context, auto&) {
    return {std::move(context), 5};
  }
  void consumeMessage(servicelib::MessageContext context, auto& stream, State&,
                      const std::string&, auto result) {
    result.setResultCallback(
        "answer", [result, observed = observedResult](
                      servicelib::MessageContext, auto&, State& state,
                      const int& value) mutable {
          *observed = state + value;
          result.done();
          return true;
        });
    stream.collect(std::move(context), std::string{"request"});
  }
  std::string getMessageId(servicelib::MessageContext, auto&, State&,
                           const int&) {
    return "answer";
  }
  void endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) noexcept {
    EXPECT_FALSE(error);
    done->Send();
  }
};

UTEST(CustomDataSource, CorrelatesPipelineResultUsingStreamContext) {
  TestEnvironment environment;
  OneValueProducer producer;
  userver::engine::SingleUseEvent done;
  int observedResult = 0;
  using Endpoint =
      servicelib::datasource::localsource::Endpoint<std::string, int,
                                                    CorrelatingSourceHandler>;
  Endpoint* endpointPtr = nullptr;
  Endpoint endpoint{environment,
                    1,
                    producer,
                    CorrelatingSourceHandler{&done, &observedResult},
                    [&](servicelib::MessageContext context,
                        servicelib::Payload<std::string> value) {
                      EXPECT_EQ(value.get(), "request");
                      endpointPtr->consumeResult(
                          std::move(context),
                          servicelib::Payload<int>::make(37));
                    },
                    true};
  endpointPtr = &endpoint;
  endpoint.start(servicelib::Context{});
  done.Wait();
  endpoint.stop(servicelib::Context{});
  EXPECT_EQ(observedResult, 42);
}

UTEST(WaitingRequests, ResultFindsItsOwnRequest) {
  TestEnvironment environment;
  auto& logger = environment.getLogger();
  servicelib::datasource::detail::WaitingRequests<std::string> waiting;
  const auto first = std::make_shared<std::string>("first");
  const auto second = std::make_shared<std::string>("second");
  // A reply from another transport knows only the stream ID.
  const auto reply = servicelib::MessageContext{}.withStreamId("shared");
  const auto firstContext = waiting.bind(reply, "shared", first);
  EXPECT_EQ(waiting.find(reply, logger, "input"), first);
  const auto secondContext = waiting.bind(reply, "shared", second);
  EXPECT_EQ(waiting.find(firstContext, logger, "input"), first);
  EXPECT_EQ(waiting.find(secondContext, logger, "input"), second);
  EXPECT_FALSE(waiting.find(reply, logger, "input"));

  waiting.remove("shared", first);
  EXPECT_FALSE(waiting.find(firstContext, logger, "input"));
  EXPECT_EQ(waiting.find(reply, logger, "input"), second);
  waiting.remove("shared", second);
  EXPECT_FALSE(waiting.find(reply, logger, "input"));
  EXPECT_EQ(second.use_count(), 1);
}

struct CustomSinkHandler final {
  using State = int;
  std::string* observed;
  servicelib::BeginResult<State> beginRequest(
      servicelib::MessageContext context, auto&) {
    return {std::move(context), 2};
  }
  void consumeMessage(servicelib::MessageContext context, auto& stream, State&,
                      const std::string& value) {
    *observed = std::string{context.streamId()} + ":" + value;
    stream.collect(context, 42);
  }
  void endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) noexcept {
    EXPECT_FALSE(error);
  }
};

UTEST(CustomDataSink, PreservesLifecycleAndCollectsResult) {
  TestEnvironment environment;
  std::string observed;
  int result = 0;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 1,
      [&](servicelib::MessageContext context, servicelib::Payload<int> value) {
        EXPECT_EQ(context.streamId(), "sid");
        result = value.get();
      }};
  servicelib::datasink::localsink::Endpoint<std::string, int, CustomSinkHandler>
      endpoint{stream, CustomSinkHandler{&observed}};
  bool callbackCalled = false;
  endpoint.setSinkCallback([&](servicelib::MessageContext,
                               const std::string& value,
                               std::exception_ptr error) {
    EXPECT_EQ(value, "value");
    EXPECT_FALSE(error);
    callbackCalled = true;
  });
  endpoint.consume(servicelib::MessageContext{}.withStreamId("sid"),
                   servicelib::Payload<std::string>::make("value"));
  EXPECT_EQ(observed, "sid:value");
  EXPECT_EQ(result, 42);
  EXPECT_TRUE(callbackCalled);
}

UTEST(CustomDataSink, UnsampledRequestDoesNotResolveTracingConfiguration) {
  TestEnvironment environment;
  std::string observed;
  TestSinkEndpointStream<std::string, int> stream{environment, 1};
  servicelib::datasink::localsink::Endpoint<std::string, int, CustomSinkHandler>
      endpoint{stream, CustomSinkHandler{&observed}};
  const auto before = environment.serviceConfigReads();
  endpoint.consume(servicelib::MessageContext{}.withStreamId("sid"),
                   servicelib::Payload<std::string>::make("value"));
  EXPECT_EQ(environment.serviceConfigReads(), before);
  EXPECT_EQ(observed, "sid:value");
}

UTEST(CustomDataSink, SampledSpansUseCachedTypedGrouping) {
  servicelib::testtracing::TestTracing tracing;
  TestEnvironment environment;
  environment.tracingEngine = &tracing;
  std::string observed;
  TestSinkEndpointStream<std::string, int> stream{environment, 1, {}, {}, 101};
  servicelib::datasink::localsink::Endpoint<std::string, int, CustomSinkHandler>
      endpoint{stream, CustomSinkHandler{&observed}};
  environment.forbidRuntimeConfigReads = true;
  endpoint.consume(servicelib::MessageContext{}.withStreamId("sid"),
                   servicelib::Payload<std::string>::make("unsampled"));
  EXPECT_TRUE(tracing.spans().empty());
  for (int call = 0; call < 2; ++call) {
    endpoint.consume(servicelib::MessageContext{}.withStreamId("sid").withSampling(true),
                     servicelib::Payload<std::string>::make("sampled"));
  }
  EXPECT_EQ(observed, "sid:sampled");
  const auto spans = tracing.spans();
  ASSERT_EQ(spans.size(), 2);
  for (const auto& span : spans) {
    EXPECT_EQ(span.name, "local.output");
    std::size_t grouping = 0;
    for (const auto& attribute : span.attributes) {
      if (attribute.key() == "stream") {
        EXPECT_EQ(std::get<std::string>(attribute.value()), "Publish Booking");
      }
      if (attribute.key() == "pipeline") {
        EXPECT_EQ(std::get<std::string>(attribute.value()), "booking");
        ++grouping;
      }
      if (attribute.key() == "component") {
        EXPECT_EQ(std::get<std::string>(attribute.value()), "Reserve Inventory");
        ++grouping;
      }
      EXPECT_NE(attribute.key(), "component_instance");
    }
    EXPECT_EQ(grouping, 2);
  }
}

class FakeKafkaProducer final
    : public servicelib::datasink::kafka::ProducerClient {
 public:
  [[nodiscard]] std::optional<std::uint32_t> partitionCount(
      const servicelib::config::KafkaDataConnectorConfig&,
      const std::string&) const override {
    return actualPartitionCount;
  }
  servicelib::datasink::kafka::DeliveryResult send(
      std::string topic, std::string key, std::string value,
      std::optional<std::uint32_t> partition) override {
    observed = topic + ":" + key + ":" + value;
    return {partition, 17, {}};
  }
  servicelib::datasink::kafka::DeliveryResult sendWithHeaders(
      std::string topic, std::string key, std::string value,
      std::optional<std::uint32_t> partition,
      const servicelib::detail::KafkaHeaders& headers) override {
    observedHeaders = headers;
    return send(std::move(topic), std::move(key), std::move(value), partition);
  }
  std::optional<std::uint32_t> actualPartitionCount;
  std::string observed;
  servicelib::detail::KafkaHeaders observedHeaders;
};

struct KafkaSinkHandler final {
  using State = int;
  std::uint32_t expectedPartitionCount{4};
  servicelib::BeginResult<State> beginRequest(
      servicelib::MessageContext context, auto&) {
    return {std::move(context), 0};
  }
  std::optional<std::uint32_t> partition(const std::string&,
                                         std::uint32_t partitionCount) {
    EXPECT_EQ(partitionCount, expectedPartitionCount);
    return partitionCount - 1;
  }
  void consumeMessage(servicelib::MessageContext, auto&, State&,
                      const std::string& value, auto& message) {
    message.key = "key";
    message.value = value;
    const auto delivery = message.sendSync();
    if (delivery.error) std::rethrow_exception(delivery.error);
    message.out(static_cast<int>(*delivery.offset));
  }
  void endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) noexcept {
    EXPECT_FALSE(error);
  }
};

UTEST(KafkaDataSink, DisabledTracingPreservesOnlyStreamCorrelation) {
  TestEnvironment environment;
  FakeKafkaProducer producer;
  producer.actualPartitionCount = 6;
  int result = 0;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int> value) {
        result = value.get();
      }};
  servicelib::datasink::kafka::Endpoint<std::string, int, KafkaSinkHandler>
      endpoint{stream, producer, KafkaSinkHandler{6}};
  endpoint.start(servicelib::Context{});
  endpoint.consume(servicelib::MessageContext{}
                       .withStreamId("incoming-stream")
                       .withSampling(true)
                       .withTrace({"0123456789abcdef0123456789abcdef",
                                   "0123456789abcdef", true, "vendor=value",
                                   "tenant=test"}),
                   servicelib::Payload<std::string>::make("payload"));
  EXPECT_EQ(producer.observedHeaders.at("x-stream-id"), "incoming-stream");
  for (const auto* name : {"traceparent", "tracestate", "baggage", "x-trace"}) {
    EXPECT_EQ(producer.observedHeaders.count(name), 0);
  }
  EXPECT_EQ(result, 17);
  endpoint.stop(servicelib::Context{});
}

UTEST(KafkaDataSink, SendsThroughAdapterAndCollectsDeliveryResult) {
  PropagatingTestTracing tracing;
  TestEnvironment environment;
  environment.tracingEngine = &tracing;
  FakeKafkaProducer producer;
  producer.actualPartitionCount = 6;
  int result = 0;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int> value) {
        result = value.get();
      }};
  servicelib::datasink::kafka::Endpoint<std::string, int, KafkaSinkHandler>
      endpoint{stream, producer, KafkaSinkHandler{6}};
  endpoint.start(servicelib::Context{});
  servicelib::tracing::SpanContext trace{
      "0123456789abcdef0123456789abcdef", "0123456789abcdef", true,
      "vendor=value", "tenant=test"};
  endpoint.consume(servicelib::MessageContext{}
                       .withStreamId("incoming-stream")
                       .withSampling(true)
                       .withTrace(std::move(trace)),
                   servicelib::Payload<std::string>::make("payload"));
  EXPECT_EQ(producer.observed, "events:key:payload");
  EXPECT_EQ(producer.observedHeaders.at("x-stream-id"), "incoming-stream");
  EXPECT_EQ(producer.observedHeaders.at("traceparent"),
            "00-0123456789abcdef0123456789abcdef-0000000000000001-01");
  EXPECT_EQ(producer.observedHeaders.at("tracestate"), "vendor=value");
  EXPECT_EQ(producer.observedHeaders.at("baggage"), "tenant=test");
  EXPECT_EQ(producer.observedHeaders.at("x-trace"), "1");
  EXPECT_EQ(result, 17);
  endpoint.stop(servicelib::Context{});
}

UTEST(KafkaContext, RestoresCanonicalPropagationHeaders) {
  const servicelib::detail::KafkaHeaders headers{
      {"x-stream-id", "stream-42"},
      {"traceparent",
       "00-0123456789abcdef0123456789abcdef-0123456789abcdef-00"},
      {"tracestate", "vendor=value"},
      {"baggage", "tenant=test"}};
  const auto context = servicelib::detail::ContextFromKafkaHeaders(headers);
  EXPECT_EQ(context.streamId(), "stream-42");
  EXPECT_FALSE(context.samplingEnabled());
  ASSERT_TRUE(context.trace().isValid());
  EXPECT_EQ(context.trace().traceId, "0123456789abcdef0123456789abcdef");
  EXPECT_EQ(context.trace().spanId, "0123456789abcdef");
  EXPECT_EQ(context.trace().traceState, "vendor=value");
  EXPECT_EQ(context.trace().baggage, "tenant=test");
}

struct SkippingKafkaSinkHandler final {
  using State = int;
  bool* partitionCalled;
  servicelib::BeginResult<State> beginRequest(
      servicelib::MessageContext context, auto&) {
    return {std::move(context), 0};
  }
  std::optional<std::uint32_t> partition(const std::string&,
                                         std::uint32_t) {
    *partitionCalled = true;
    return 0;
  }
  void consumeMessage(servicelib::MessageContext, auto&, State&,
                      const std::string&, auto& message) {
    message.skip(42);
  }
  void endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) noexcept {
    EXPECT_FALSE(error);
  }
};

UTEST(KafkaDataSink, DoesNotSelectPartitionForSkippedMessage) {
  TestEnvironment environment;
  FakeKafkaProducer producer;
  bool partitionCalled = false;
  int result = 0;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int> value) {
        result = value.get();
      }};
  servicelib::datasink::kafka::Endpoint<std::string, int,
                                        SkippingKafkaSinkHandler>
      endpoint{stream, producer, SkippingKafkaSinkHandler{&partitionCalled}};
  endpoint.start(servicelib::Context{});
  endpoint.consume(servicelib::MessageContext{},
                   servicelib::Payload<std::string>::make("payload"));
  EXPECT_FALSE(partitionCalled);
  EXPECT_EQ(result, 42);
  EXPECT_TRUE(producer.observed.empty());
  endpoint.stop(servicelib::Context{});
}

struct ThrowingPartitionKafkaSinkHandler final {
  using State = int;
  servicelib::BeginResult<State> beginRequest(
      servicelib::MessageContext context, auto&) {
    return {std::move(context), 0};
  }
  std::optional<std::uint32_t> partition(const std::string&,
                                         std::uint32_t) {
    throw std::runtime_error("partition failed");
  }
  void consumeMessage(servicelib::MessageContext, auto&, State&,
                      const std::string& value, auto& message) {
    message.key = "key";
    message.value = value;
    const auto delivery = message.sendSync();
    message.out(delivery.error ? 43 : -1);
  }
  void endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) noexcept {
    EXPECT_FALSE(error);
  }
};

UTEST(KafkaDataSink, PassesPartitionFailureAsDeliveryError) {
  TestEnvironment environment;
  FakeKafkaProducer producer;
  int result = 0;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int> value) {
        result = value.get();
      }};
  servicelib::datasink::kafka::Endpoint<std::string, int,
                                        ThrowingPartitionKafkaSinkHandler>
      endpoint{stream, producer, ThrowingPartitionKafkaSinkHandler{}};
  endpoint.start(servicelib::Context{});
  endpoint.consume(servicelib::MessageContext{},
                   servicelib::Payload<std::string>::make("payload"));
  EXPECT_EQ(result, 43);
  EXPECT_TRUE(producer.observed.empty());
  endpoint.stop(servicelib::Context{});
}

class FailingKafkaProducer final
    : public servicelib::datasink::kafka::ProducerClient {
 public:
  servicelib::datasink::kafka::DeliveryResult send(
      std::string, std::string, std::string,
      std::optional<std::uint32_t> partition) override {
    return {partition, std::nullopt,
            std::make_exception_ptr(
                std::runtime_error("Kafka delivery: broker unavailable"))};
  }
};

struct AsyncFailingKafkaSinkHandler final {
  using State = int;
  servicelib::BeginResult<State> beginRequest(
      servicelib::MessageContext context, auto&) {
    return {std::move(context), 0};
  }
  void consumeMessage(servicelib::MessageContext, auto&, State&,
                      const std::string&, auto& message) {
    message.send([](const auto& delivery) {
      return delivery.error ? 41 : 0;
    });
  }
  void endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) noexcept {
    EXPECT_FALSE(error);
  }
};

UTEST(KafkaDataSink, PassesAsyncDeliveryFailureToCallback) {
  TestEnvironment environment;
  FailingKafkaProducer producer;
  userver::engine::SingleUseEvent delivered;
  int observed = 0;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int> result) {
        observed = result.get();
        delivered.Send();
      },
      [&](servicelib::MessageContext,
          servicelib::Payload<std::exception_ptr>) { FAIL(); }};
  servicelib::datasink::kafka::Endpoint<
      std::string, int, AsyncFailingKafkaSinkHandler>
      endpoint{stream, producer, AsyncFailingKafkaSinkHandler{}};
  endpoint.start(servicelib::Context{});
  endpoint.consume(servicelib::MessageContext{},
                   servicelib::Payload<std::string>::make("payload"));
  delivered.Wait();
  endpoint.stop(servicelib::Context{});
  EXPECT_EQ(observed, 41);
}

class FakeKafkaConsumer final
    : public servicelib::datasource::kafka::ConsumerClient {
 public:
  void start(servicelib::Context, servicelib::datasource::kafka::RestoreCheckpoint restore, Callback callback, ErrorCallback) override {
    (void)restore();
    callback(servicelib::datasource::kafka::ConsumerMessage{
        "key", "payload", "events", 2, 9, [this] { committed = true; }, headers});
  }
  void stop() noexcept override {}
  std::atomic<bool> committed{false};
  servicelib::detail::KafkaHeaders headers;
};

template <typename T, typename R, typename E = std::exception_ptr>
class TestSourceInput final : public TestSourceStreamBase {
 public:
  explicit TestSourceInput(bool hasResult) : hasResult_(hasResult) {}

  int getEndpointId() const noexcept { return 3; }
  std::size_t getConfigId() const noexcept { return 30; }
  const TestSourceInput* getResultStream() const noexcept {
    return hasResult_ ? this : nullptr;
  }
  void consume(servicelib::MessageContext, servicelib::Payload<T>) {}
  void consumeError(servicelib::MessageContext, servicelib::Payload<E>) {}
  void setResultConsumer(
      std::function<void(servicelib::MessageContext, servicelib::Payload<R>)>
          consumer) {
    resultConsumer_ = std::move(consumer);
  }

 private:
  bool hasResult_;
  std::function<void(servicelib::MessageContext, servicelib::Payload<R>)>
      resultConsumer_;
};

struct KafkaSourceHandler final {
  servicelib::IServiceEnvironment& expectedEnvironment;
  servicelib::StreamBase& expectedInput;
  std::atomic<unsigned>& callbacks;
  void check(auto& stream, unsigned callback) const {
    EXPECT_EQ(&stream.stream(), &expectedInput);
    EXPECT_EQ(&stream.environment(), &expectedEnvironment);
    EXPECT_EQ(&stream.logger(), &expectedEnvironment.getLogger());
    callbacks.fetch_or(callback);
  }
  std::optional<servicelib::datasource::kafka::CheckpointOffsets> restoreCheckpoint(
      servicelib::MessageContext, auto& stream) const {
    check(stream, 2U);
    return std::nullopt;
  }
  void onError(servicelib::MessageContext context, auto& stream, std::exception_ptr error) {
    stream.collectError(std::move(context), std::move(error));
  }

  using State = int;
  userver::engine::SingleUseEvent* done;
  std::string* observed;
  int concurrency(auto& stream) { check(stream, 1U); return 1; }
  servicelib::BeginResult<State> beginRequest(
      servicelib::MessageContext context, auto& stream) {
    check(stream, 4U);
    return {std::move(context), 0};
  }
  void consumeMessage(
      servicelib::MessageContext, auto& stream, State&,
      const servicelib::datasource::kafka::ConsumerMessage& message,
      auto result) {
    check(stream, 8U);
    *observed = message.topic() + ":" + message.key() + ":" + message.value();
    message.commit();
    result.done();
  }
  std::string getMessageId(servicelib::MessageContext, auto&, State&,
                           const int&) {
    return "result";
  }
  void endRequest(servicelib::MessageContext, auto& stream, std::exception_ptr error,
                  State&) noexcept {
    check(stream, 16U);
    EXPECT_FALSE(error);
    done->Send();
  }
};

UTEST(KafkaDataSource, CopiesRecordAndExposesUserverCommit) {
  TestEnvironment environment;
  FakeKafkaConsumer consumer;
  userver::engine::SingleUseEvent done;
  std::string observed;
  TestSourceInput<std::string, int> input{false};
  std::atomic<unsigned> callbacks{0};
  auto endpoint = servicelib::datasource::kafka::Endpoint<
      std::string, int, KafkaSourceHandler>::make(
      environment, input, consumer,
      KafkaSourceHandler{environment, input, callbacks, &done, &observed});
  endpoint->start(servicelib::Context{});
  done.Wait();
  endpoint->stop(servicelib::Context{});
  EXPECT_EQ(observed, "events:key:payload");
  EXPECT_EQ(static_cast<servicelib::testmetrics::TestMetrics&>(environment.getMetrics()).counter("broker_endpoint.source_observations_total", {{"protocol", "kafka"}, {"connector", "kafka"}, {"endpoint", "kafka-messages"}, {"observation", "received"}}).count(), 1);
  EXPECT_TRUE(consumer.committed.load());
  EXPECT_EQ(callbacks.load(), 31U);
}

class CorrelatedKafkaInput final : public TestSourceStreamBase {
 public:
  int getEndpointId() const noexcept { return 3; }
  std::size_t getConfigId() const noexcept { return 0; }
  const CorrelatedKafkaInput* getResultStream() const noexcept { return this; }
  void setResultConsumer(std::function<void(servicelib::MessageContext,
                                           servicelib::Payload<int>)> callback) {
    resultConsumer = std::move(callback);
  }
  void consume(servicelib::MessageContext context, servicelib::Payload<std::string>) {
    lastContext = context;
    resultConsumer(std::move(context), servicelib::Payload<int>::make(1));
  }
  void consumeError(servicelib::MessageContext,
                    servicelib::Payload<std::exception_ptr>) {}
  servicelib::MessageContext lastContext;
  std::function<void(servicelib::MessageContext, servicelib::Payload<int>)>
      resultConsumer;
};

struct CorrelatedKafkaHandler final {
  servicelib::IServiceEnvironment& expectedEnvironment;
  servicelib::StreamBase& expectedInput;
  std::atomic<unsigned>& callbacks;
  void check(auto& stream, unsigned callback) const {
    EXPECT_EQ(&stream.stream(), &expectedInput);
    EXPECT_EQ(&stream.environment(), &expectedEnvironment);
    EXPECT_EQ(&stream.logger(), &expectedEnvironment.getLogger());
    callbacks.fetch_or(callback);
  }
  std::optional<servicelib::datasource::kafka::CheckpointOffsets> restoreCheckpoint(
      servicelib::MessageContext, auto& stream) const { check(stream, 2U); return std::nullopt; }
  void onError(servicelib::MessageContext context, auto& stream, std::exception_ptr error) {
    stream.collectError(std::move(context), std::move(error));
  }

  using State = int;
  userver::engine::SingleUseEvent* done;
  std::vector<std::string>* events;
  int concurrency(auto& stream) { check(stream, 1U); return 1; }
  servicelib::BeginResult<State> beginRequest(servicelib::MessageContext context,
                                             auto& stream) {
    check(stream, 4U);
    events->push_back("begin");
    return {std::move(context), 0};
  }
  void consumeMessage(servicelib::MessageContext context, auto& stream, State&,
                      const servicelib::datasource::kafka::ConsumerMessage& message,
                      servicelib::datasource::localsource::ResultContext<
                          State, std::string, int, std::exception_ptr> result) {
    check(stream, 8U);
    // Explicit ResultContext type verifies the native callback contract.
    result.setResultCallback("result", [this, message, result, events = events, calls = 0](
        servicelib::MessageContext, auto& callbackStream, State&, const int&) mutable {
      check(callbackStream, 64U);
      events->push_back("result" + std::to_string(++calls));
      if (calls != 2) return false;
      message.commit();
      result.done();
      return true;
    });
    stream.collect(context, std::string{"first"});
    stream.collect(std::move(context), std::string{"second"});
    events->push_back("consume");
  }
  std::string getMessageId(servicelib::MessageContext, auto& stream, State&, const int&) {
    check(stream, 32U);
    return "result";
  }
  void endRequest(servicelib::MessageContext, auto& stream, std::exception_ptr error,
                  State&) noexcept {
    check(stream, 16U);
    EXPECT_FALSE(error);
    events->push_back("end");
    done->Send();
  }
};

UTEST(KafkaDataSource, RetainsCallbackAndRejectsResultsAfterCompletion) {
  servicelib::testtracing::TestTracing tracing;
  TestEnvironment environment;
  environment.tracingEngine = &tracing;
  FakeKafkaConsumer consumer;
  consumer.headers = {{"x-trace", "1"}, {"traceparent",
      "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"}};
  userver::engine::SingleUseEvent done;
  std::vector<std::string> events;
  CorrelatedKafkaInput input;
  std::atomic<unsigned> callbacks{0};
  auto endpoint = servicelib::datasource::kafka::Endpoint<
      std::string, int, CorrelatedKafkaHandler>::make(
      environment, input, consumer, CorrelatedKafkaHandler{environment, input, callbacks, &done, &events});
  endpoint->start(servicelib::Context{});
  done.Wait();
  endpoint->stop(servicelib::Context{});
  EXPECT_TRUE(consumer.committed.load());
  EXPECT_EQ(callbacks.load(), 127U);
  input.resultConsumer(input.lastContext, servicelib::Payload<int>::make(3));
  EXPECT_EQ(events, (std::vector<std::string>{
      "begin", "result1", "result2", "consume", "end"}));
  const auto spans = tracing.spans();
  ASSERT_EQ(spans.size(), 1U);
  EXPECT_EQ(spans.front().name, "kafka.input");
  std::vector<std::string> traceEvents;
  for (const auto& event : spans.front().events) traceEvents.push_back(event.name);
  EXPECT_EQ(traceEvents, (std::vector<std::string>{
      "begin_request", "result_consumed", "done_called", "result_consumed",
      "consume_message", "done_received"}));
}

struct WaitingKafkaSourceHandler final {
  std::optional<servicelib::datasource::kafka::CheckpointOffsets> restoreCheckpoint(
      servicelib::MessageContext, auto&) const { return std::nullopt; }
  void onError(servicelib::MessageContext context, auto& stream, std::exception_ptr error) {
    stream.collectError(std::move(context), std::move(error));
  }

  using State = int;
  userver::engine::SingleUseEvent* entered;
  userver::engine::SingleUseEvent* ended;
  int concurrency(auto&) { return 1; }
  servicelib::BeginResult<State> beginRequest(
      servicelib::MessageContext context, auto&) {
    return {std::move(context), 0};
  }
  void consumeMessage(servicelib::MessageContext, auto&, State&,
                      const servicelib::datasource::kafka::ConsumerMessage&,
                      auto) {
    entered->Send();
  }
  std::string getMessageId(servicelib::MessageContext, auto&, State&,
                           const int&) {
    return "result";
  }
  void endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) noexcept {
    EXPECT_TRUE(error);
    ended->Send();
  }
};

UTEST(KafkaDataSource, StopCancelsPendingInlineMessageBeforeConsumerStop) {
  TestEnvironment environment;
  FakeKafkaConsumer consumer;
  userver::engine::SingleUseEvent entered;
  userver::engine::SingleUseEvent ended;
  TestSourceInput<std::string, int> input{true};
  auto endpoint = servicelib::datasource::kafka::Endpoint<
      std::string, int, WaitingKafkaSourceHandler>::make(
      environment, input, consumer,
      WaitingKafkaSourceHandler{&entered, &ended});
  endpoint->start(servicelib::Context{});
  entered.Wait();
  endpoint->stop(servicelib::Context{});
  ended.Wait();
}

UTEST(KafkaAdmin, DisabledEndpointDoesNotContactBroker) {
  servicelib::config::KafkaDataConnectorConfig connector;
  servicelib::config::KafkaEndpointConfig endpoint;
  endpoint.enabled = false;
  endpoint.createTopic = true;
  endpoint.topic = "must-not-be-created";

  EXPECT_NO_THROW(servicelib::detail::EnsureKafkaTopic(connector, endpoint));
}

UTEST(KafkaAdmin, CreateTopicFalseDoesNotContactBroker) {
  servicelib::config::KafkaDataConnectorConfig connector;
  servicelib::config::KafkaEndpointConfig endpoint;
  endpoint.enabled = true;
  endpoint.createTopic = false;
  endpoint.topic = "must-not-be-created";

  EXPECT_NO_THROW(servicelib::detail::EnsureKafkaTopic(connector, endpoint));
}

UTEST(KafkaAdmin, ValidatesTopicAndBrokersBeforeConnecting) {
  servicelib::config::KafkaDataConnectorConfig connector;
  servicelib::config::KafkaEndpointConfig endpoint;
  endpoint.enabled = true;
  endpoint.createTopic = true;
  EXPECT_THROW(servicelib::detail::EnsureKafkaTopic(connector, endpoint),
               std::invalid_argument);

  endpoint.topic = "events";
  EXPECT_THROW(servicelib::detail::EnsureKafkaTopic(connector, endpoint),
               std::invalid_argument);
}

UTEST(KafkaAdmin, ReadsActualPartitionCountFromBrokerMetadata) {
  MockKafkaCluster cluster{2};
  servicelib::config::KafkaDataConnectorConfig connector;
  connector.brokers = cluster.brokers();
  connector.dialTimeout = 5000;

  EXPECT_EQ(servicelib::detail::KafkaTopicPartitionCount(connector, "events"),
            2);
}

}  // namespace

#include "kafka_transaction_visibility_test.hpp"

#include "kafka_checkpoint_test.hpp"


namespace {
class FailingLaneConsumer final : public servicelib::datasource::kafka::ConsumerClient {
 public:
  userver::engine::SingleUseEvent finished;
  std::atomic<int> delivered{0};
  std::atomic<int> committed{0};
  std::exception_ptr failure;
  void start(servicelib::Context, servicelib::datasource::kafka::RestoreCheckpoint restore,
             Callback callback, ErrorCallback) override {
    (void)restore();
    try {
      for (int offset = 0; offset < 2; ++offset) {
        ++delivered;
        callback(servicelib::datasource::kafka::ConsumerMessage{
            "key", "value", "events", 0, offset, [this] { ++committed; }});
      }
    } catch (...) { failure = std::current_exception(); }
    finished.Send();
  }
  void stop() noexcept override {}
};
struct FailedRequestHandler final {
  using State = int;
  int mode;
  int* ended;
  std::stop_source* cancelled;
  std::optional<servicelib::datasource::kafka::CheckpointOffsets> restoreCheckpoint(servicelib::MessageContext, auto&) const { return std::nullopt; }
  int concurrency(auto&) { return mode == 4 ? -1 : 1; }
  void onError(servicelib::MessageContext, auto&, std::exception_ptr) {}
  servicelib::BeginResult<State> beginRequest(servicelib::MessageContext context, auto&) {
    if (mode == 0) throw std::runtime_error("begin failed");
    return {context.withExternalCancellation(cancelled->get_token()), 0};
  }
  void consumeMessage(servicelib::MessageContext, auto&, State&,
                      const servicelib::datasource::kafka::ConsumerMessage&,
                      servicelib::datasource::localsource::ResultContext<State, std::string, int, std::exception_ptr>) {
    if (mode == 1) throw std::runtime_error("consume failed");
    cancelled->request_stop();
  }
  std::string getMessageId(servicelib::MessageContext, auto&, State&, const int&) { return "result"; }
  void endRequest(servicelib::MessageContext, auto&, std::exception_ptr error, State&) noexcept {
    EXPECT_TRUE(error);
    ++*ended;
  }
};
}

UTEST(KafkaDataSource, FailedRequestStopsLaneBeforeSuccessorAndFinalizesOnce) {
  for (int mode = 0; mode < 5; ++mode) {
    TestEnvironment environment;
    FailingLaneConsumer consumer;
    TestSourceInput<std::string, int> input{mode == 3};
    int ended = 0;
    std::stop_source cancelled;
    auto endpoint = servicelib::datasource::kafka::Endpoint<std::string, int, FailedRequestHandler>::make(
        environment, input, consumer, FailedRequestHandler{mode, &ended, &cancelled});
    endpoint->start(servicelib::Context{});
    consumer.finished.Wait();
    endpoint->stop(servicelib::Context{});
    EXPECT_TRUE(consumer.failure);
    EXPECT_EQ(consumer.delivered.load(), 1);
    EXPECT_EQ(consumer.committed.load(), 0);
    EXPECT_EQ(ended, (mode == 0 || mode == 4) ? 0 : 1);
  }
}

namespace {
class HeldKafkaProducer final : public servicelib::datasink::kafka::ProducerClient {
 public:
  userver::engine::SingleUseEvent entered;
  userver::engine::SingleUseEvent released;
  bool completed = false;
  servicelib::datasink::kafka::DeliveryResult send(std::string, std::string, std::string,
      std::optional<std::uint32_t> partition) override {
    entered.Send();
    released.Wait();
    completed = true;
    return {partition, std::nullopt, {}};
  }
};
}
UTEST(KafkaDataSink, ExpiredStopDrainsOwnedDeliveryBeforeReportingOverrun) {
  using namespace std::chrono_literals;
  TestEnvironment environment;
  HeldKafkaProducer producer;
  int callbacks = 0;
  TestSinkEndpointStream<std::string, int> stream{environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int>) { ++callbacks; }};
  servicelib::datasink::kafka::Endpoint<std::string, int, AsyncFailingKafkaSinkHandler>
      endpoint{stream, producer, AsyncFailingKafkaSinkHandler{}};
  endpoint.start(servicelib::Context{});
  endpoint.consume(servicelib::MessageContext{}, servicelib::Payload<std::string>::make("owned"));
  producer.entered.Wait();
  const auto expired = servicelib::Context{}.withDeadline(std::chrono::steady_clock::now() - 1ms);
  userver::engine::SingleUseEvent stopping;
  auto task = userver::engine::AsyncNoTracing([&] {
    stopping.Send();
    EXPECT_THROW(endpoint.stop(expired), std::runtime_error);
  });
  stopping.Wait();
  userver::engine::SleepFor(1ms);
  EXPECT_FALSE(task.IsFinished());
  EXPECT_FALSE(producer.completed);
  EXPECT_EQ(callbacks, 0);
  producer.released.Send();
  task.Get();
  EXPECT_TRUE(producer.completed);
  EXPECT_EQ(callbacks, 1);
  EXPECT_NO_THROW(endpoint.stop(servicelib::Context{}));
}

#include "kafka_sink_drain_test.hpp"
