#pragma once

namespace kafka_sink_drain_test {
class Producer final : public servicelib::datasink::kafka::ProducerClient {
 public:
  userver::engine::SingleUseEvent entered;
  userver::engine::SingleUseEvent released;
  bool completed{};
  servicelib::datasink::kafka::DeliveryResult send(
      std::string, std::string, std::string,
      std::optional<std::uint32_t> partition) override {
    entered.Send();
    released.Wait();
    completed = true;
    return {partition, std::nullopt, {}};
  }
};

struct Handler final {
  using State = int;
  userver::engine::SingleUseEvent* beginEntered{};
  userver::engine::SingleUseEvent* releaseBegin{};
  std::atomic<unsigned>* probes{};
  std::string getStreamId(servicelib::MessageContext, const std::string& value) {
    return value == "probe" ? "probe" : "drain";
  }
  servicelib::BeginResult<State> beginRequest(servicelib::MessageContext context, auto&) {
    if (beginEntered && context.streamId() != "probe") {
      beginEntered->Send();
      releaseBegin->Wait();
    }
    return {std::move(context), 7};
  }
  void consumeMessage(servicelib::MessageContext, auto&, State& state,
                      const std::string& value, auto& message) {
    EXPECT_EQ(state, 7);
    if (value == "probe") {
      ++*probes;
      return;
    }
    message.send([](const auto& result) { return result.error ? -1 : 1; });
  }
  void endRequest(servicelib::MessageContext, auto&, std::exception_ptr error, State&) {
    EXPECT_FALSE(error);
  }
};

// Observe closed admission through the public consume contract, not a sleep
// or a production-only test hook. Probes never send a broker message.
bool waitForClosed(auto& endpoint, std::atomic<unsigned>& probes) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
  while (std::chrono::steady_clock::now() < deadline) {
    const auto before = probes.load();
    endpoint.consume(servicelib::MessageContext{}, servicelib::Payload<std::string>::make("probe"));
    if (probes.load() == before) return true;
    userver::engine::Yield();
  }
  return false;
}

UTEST(KafkaDataSink, ConcurrentStopsJoinDeliveryAndRejectCallbackReentry) {
  TestEnvironment environment;
  Producer producer;
  unsigned callbacks = 0;
  std::atomic<unsigned> probes{};
  bool closed = false;
  using Endpoint = servicelib::datasink::kafka::Endpoint<std::string, int, Handler>;
  Endpoint* observer = nullptr;
  TestSinkEndpointStream<std::string, int> stream{environment, 3,
      [&](servicelib::MessageContext context, servicelib::Payload<int> result) {
        EXPECT_TRUE(producer.completed);
        EXPECT_EQ(result.get(), 1);
        ++callbacks;
        if (closed) observer->consume(std::move(context), servicelib::Payload<std::string>::make("late"));
      }};
  Endpoint endpoint{stream, producer, Handler{nullptr, nullptr, &probes}};
  observer = &endpoint;
  endpoint.start(servicelib::Context{});
  endpoint.consume(servicelib::MessageContext{}, servicelib::Payload<std::string>::make("owned"));
  producer.entered.Wait();
  userver::engine::SingleUseEvent stopping;
  auto first = userver::engine::AsyncNoTracing([&] {
    stopping.Send();
    endpoint.stop(servicelib::Context{});
    EXPECT_TRUE(producer.completed);
    EXPECT_EQ(callbacks, 1U);
  });
  stopping.Wait();
  closed = waitForClosed(endpoint, probes);
  auto second = userver::engine::AsyncNoTracing([&] {
    endpoint.stop(servicelib::Context{});
    EXPECT_TRUE(producer.completed);
    EXPECT_EQ(callbacks, 1U);
  });
  producer.released.Send();
  first.Get();
  second.Get();
  EXPECT_TRUE(closed);
  EXPECT_NO_THROW(endpoint.stop(servicelib::Context{}));
  EXPECT_THROW(endpoint.start(servicelib::Context{}), std::logic_error);
  EXPECT_EQ(callbacks, 1U);
}

UTEST(KafkaDataSink, StopWaitsForAcceptedHandlerBeforeClosingTaskStorage) {
  TestEnvironment environment;
  Producer producer;
  userver::engine::SingleUseEvent beginEntered, releaseBegin, stopping;
  unsigned callbacks = 0;
  std::atomic<unsigned> probes{};
  TestSinkEndpointStream<std::string, int> stream{environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int>) { ++callbacks; }};
  servicelib::datasink::kafka::Endpoint<std::string, int, Handler> endpoint{
      stream, producer, Handler{&beginEntered, &releaseBegin, &probes}};
  endpoint.start(servicelib::Context{});
  auto consume = userver::engine::AsyncNoTracing([&] {
    endpoint.consume(servicelib::MessageContext{}, servicelib::Payload<std::string>::make("owned"));
  });
  beginEntered.Wait();
  auto stop = userver::engine::AsyncNoTracing([&] {
    stopping.Send();
    endpoint.stop(servicelib::Context{});
    EXPECT_TRUE(producer.completed);
    EXPECT_EQ(callbacks, 1U);
  });
  stopping.Wait();
  const auto closed = waitForClosed(endpoint, probes);
  releaseBegin.Send();
  producer.entered.Wait();
  producer.released.Send();
  consume.Get();
  stop.Get();
  EXPECT_TRUE(closed);
}
}  // namespace kafka_sink_drain_test
