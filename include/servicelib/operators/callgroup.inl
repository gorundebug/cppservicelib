// Part of class Stream<_Tp, _Cp, _Context> — included by stream.hpp.
  template <typename R, typename S, typename Function>
  class CallGroupImpl final : public Stream<R, StreamConsumer<R>, _Context>, public virtual StreamConsumer<_Tp> {
    using Base = Stream<R, StreamConsumer<R>, _Context>;
    using Call = GroupCall<_Tp, S>;
    using Settings = detail::CallGroupSettings;
    using State = std::atomic<std::shared_ptr<const Settings>>;
    template <typename, typename, typename> friend class Stream;
    template <typename, typename> friend class Collector;

    static constexpr bool CanStop = requires(Function& f, MessageContext ctx, const _Tp& value, const S& results) {
      { f.done(ctx, value, results) } -> std::same_as<bool>;
    };
    Function& function_;
    std::vector<Call> calls_;
    std::shared_ptr<State> settings_;

    CallGroupImpl(const config::CallGroupStreamConfig& cfg, serde::StreamSerde<_Tp>* serde,
                  IRuntimeEnvironment* env, Function& fn, std::vector<Call> calls)
        : function_(fn), calls_(std::move(calls)), settings_(std::make_shared<State>()) {
      if (calls_.empty()) throw std::invalid_argument("CallGroup has no calls");
      const bool ordered = std::any_of(calls_.begin(), calls_.end(), [](const auto& call) { return call.ordered; });
      settings_->store(std::make_shared<Settings>(detail::parseCallGroupConfig(cfg, ordered, CanStop)));
      this->setConfigIdentity(cfg);
      StreamConsumer<_Tp>::serde_ = serde;
      Base::resolveDefaultSerde();
      this->setEnv(env);
      auto& maker = env->configListenerEnvironment("stream", cfg.id, cfg.name);
      for (const auto& call : calls_) maker.registerSubStreamCall(*call.entry);
      const auto parse = [id = cfg.id, ordered](const auto& snapshot) {
        const auto stream = snapshot->GetStreamConfigByID(id);
        const auto* group = stream ? stream->template As<config::CallGroupStreamConfig>() : nullptr;
        if (!group) throw std::invalid_argument("CallGroup missing or changed type");
        return detail::parseCallGroupConfig(*group, ordered, CanStop);
      };
      maker.registerConfigListener({
        [parse](auto snapshot) -> std::optional<std::string> {
          try { (void)parse(snapshot); return std::nullopt; }
          catch (const std::exception& error) { return error.what(); }
        },
        [parse, state = settings_](auto snapshot) { state->store(std::make_shared<Settings>(parse(snapshot))); }
      });
    }

    static auto make(const config::CallGroupStreamConfig& cfg, serde::StreamSerde<_Tp>* serde,
                     IRuntimeEnvironment* env, Function& fn, std::vector<Call> calls) {
      return unique_ptr<CallGroupImpl>(new CallGroupImpl(cfg, serde, env, fn, std::move(calls)));
    }

   public:
    using Base::consume;
    void consume(MessageContext ctx, Payload<_Tp> payload) override {
      tracing::ActiveSpan activeSpan;
      if (this->getStreamTracer() && tracing::SamplingEnabled(ctx))
        activeSpan = tracing::StartStreamSpan(ctx, *this, "stream.callgroup");
      const auto settings = settings_->load();
      S results{};
      {
        detail::CallGroupContext group(ctx, settings->timeout);
        userver::engine::Mutex finishMutex;
        const auto& value = std::as_const(payload).get();
        const auto run = [&](const Call& call) -> void {
          auto write = call.run(group, value, results);
          const std::lock_guard lock(finishMutex);
          write(results);
          if constexpr (CanStop) {
            if (settings->stopEarly && !group.error() && function_.done(group.context, value, std::as_const(results))) group.stop();
          }
        };
        if (settings->sequential) {
          for (const auto& call : calls_) run(call);
        } else {
          userver::engine::TaskCancellationBlocker blocker;
          std::vector<userver::engine::TaskWithResult<void>> tasks;
          tasks.reserve(calls_.size());
          std::exception_ptr failure;
          try {
            for (const auto& call : calls_) {
              tasks.push_back(userver::engine::CriticalAsyncNoTracing([&run, member = &call] { run(*member); }));
            }
          } catch (...) {
            failure = std::current_exception();
            group.stop();
          }
          for (auto& task : tasks) {
            try { task.Get(); }
            catch (...) { if (!failure) failure = std::current_exception(); }
          }
          if (failure) std::rethrow_exception(failure);
        }
      }
      function_.results(ctx, std::as_const(payload).get(), std::as_const(results), Collector<R, CallGroupImpl>(*this));
    }

    size_t getId() const noexcept override { return Base::getId(); }
    const std::string& getName() const noexcept override { return Base::getName(); }
    bool hasConsumer() const noexcept override { return Base::hasConsumer(); }
    const StreamBase& getConsumer() const override { return Base::getConsumer(); }
    StreamBase& getConsumer() override { return Base::getConsumer(); }
    const StreamBase& getBase() const noexcept override { return Base::getBase(); }
    StreamBase& getBase() noexcept override { return Base::getBase(); }
    const std::string_view& getType() const override { return StreamBuilderContext::getType<decltype(*this)>(); }
    std::string getCode() const override { return Base::getCode(); }
    size_t buildTopology(StreamBuilderContext& ctx, size_t id, StreamBuilderContext::TIdsList* splitConsumerIds, bool skip) override {
      ctx.buildTopology(*this, id);
      if (splitConsumerIds) splitConsumerIds->emplace_back(id);
      return this->buildTopologyCommon(ctx, id, nullptr, skip);
    }
    void verifyTopology(StreamVerifyContext& ctx) const override { Base::verifyTopology(ctx); }
    void printTopology(TopologyPrinter& tp, std::unordered_set<size_t>& visited) const override { Base::printTopology(tp, visited); }

   protected:
    void produce(MessageContext ctx, R value) {
      if (this->hasConsumer()) this->context().template consume<R>(std::move(ctx), *this, *this->consumer(), Payload<R>::make(std::move(value)));
    }
  };
