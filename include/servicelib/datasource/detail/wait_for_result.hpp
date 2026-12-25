#pragma once

#include <atomic>
#include <memory>
#include <stop_token>
#include <vector>

#include <userver/engine/deadline.hpp>
#include <userver/engine/single_use_event.hpp>
#include <userver/engine/wait_any.hpp>

#include <servicelib/runtime/context.hpp>

namespace servicelib::datasource::detail {

// Waits like Go's select on the result and ctx.Done(). Returns false when the
// request context ended first.
[[nodiscard]] inline bool waitForResult(const MessageContext& context,
                                        userver::engine::SingleUseEvent& ready) {
  if (ready.IsReady()) return true;
  if (context.cancelled()) return false;

  userver::engine::SingleUseEvent cancelled;
  std::atomic<bool> cancellationSent{false};
  auto cancel = [&] {
    if (!cancellationSent.exchange(true, std::memory_order_acq_rel)) {
      cancelled.Send();
    }
  };
  std::stop_callback onStop(context.stopToken(), cancel);
  using StopCallback = std::stop_callback<decltype(cancel)>;
  std::vector<std::unique_ptr<StopCallback>> externalStops;
  externalStops.reserve(context.externalStopTokens().size());
  for (const auto& token : context.externalStopTokens()) {
    externalStops.emplace_back(std::make_unique<StopCallback>(token, cancel));
  }
  auto wait = userver::engine::MakeWaitAny(ready, cancelled);
  const auto deadline = context.deadline()
      ? userver::engine::Deadline::FromTimePoint(*context.deadline())
      : userver::engine::Deadline{};
  static_cast<void>(wait.WaitUntil(deadline));
  // Completion remains authoritative if it raced cancellation. Finalization
  // separately drains active callbacks before releasing their captures.
  return ready.IsReady();
}

}  // namespace servicelib::datasource::detail
