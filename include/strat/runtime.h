#pragma once

#include "oms/domain.h"
#include "oms/gateway.h"
#include "strat/market_feed.h"
#include "strat/metrics.h"
#include "strat/strategy.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <string>

namespace oms {
class Journal;
class Oms;
class TradeGateway;
}  // namespace oms

namespace strat {

struct RuntimeConfig {
  std::string instrument_id;
  std::uint32_t market_instrument_id{1};
  std::uint16_t source_id{0};
  std::string strategy_id{"strategy"};
  std::string owner_id{"strategy-owner"};
  std::string account_id{"strategy-account"};
  std::string run_id{"run-1"};

  oms::Instrument instrument;
  oms::RiskConfig risk;
  oms::Account account;

  oms::TimeNs idle_sleep_ns{1'000'000};
  oms::TimeNs bar_period_ns{0};
  bool feed_market{true};
  std::filesystem::path snapshot_directory;
  std::filesystem::path recovery_journal;
  bool recover{false};
  bool collect_latency{false};
  std::size_t latency_capacity{65'536};
  std::size_t order_capacity{0};
  bool retain_reports{true};
};

struct RunStats {
  std::uint64_t events{0};
  std::uint64_t filtered_events{0};
  std::uint64_t stale_events{0};
  std::uint64_t bars{0};
  std::uint64_t reports{0};
  std::uint64_t submissions{0};
  std::uint64_t orders_sent{0};
  std::uint64_t accepted_reports{0};
  std::uint64_t trade_reports{0};
  std::uint64_t rejected_reports{0};
  std::uint64_t risk_rejections{0};
  std::uint64_t gateway_failures{0};
  std::uint64_t duplicate_commands{0};
  std::uint64_t market_rejections{0};
  std::uint64_t feed_errors{0};
  std::uint64_t strategy_errors{0};
  std::uint64_t queue_errors{0};
  LatencyStats tick_to_order;
  LatencyStats on_market;
  LatencyStats on_report;
  LatencyStats order_to_report;
  LatencyStats order_to_trade;
  std::uint64_t recovery_restore_ns{0};
  std::uint64_t recovery_ready_ns{0};
  oms::TimeNs start_ns{0};
  oms::TimeNs end_ns{0};
  std::string error;
};

// Single-writer strategy host. OMS owns orders, positions and cash; the strategy
// receives a read-only view and reports after the OMS has applied them.
class Runtime {
 public:
  Runtime(RuntimeConfig config, std::unique_ptr<MarketFeed> feed, oms::TradeGateway& gateway,
          std::unique_ptr<Strategy> strategy,
          std::unique_ptr<oms::Journal> journal = {});

  ~Runtime();

  Runtime(const Runtime&) = delete;
  Runtime& operator=(const Runtime&) = delete;

  RunStats run();
  void save_snapshot();
  void stop() noexcept { stop_.store(true, std::memory_order_release); }
  oms::Result set_parameter(std::string_view name, std::int64_t value) {
    return strategy_->set_parameter(name, value);
  }

  // Apply pending OMS reports and deliver them to the strategy. Exposed for
  // embedding in an external loop or for deterministic tests.
  std::size_t pump_reports();

  const oms::Oms& oms() const noexcept { return *oms_; }
  StrategyContext& context() noexcept { return context_; }

 private:
  oms::TimeNs clock_now() const;
  oms::TimeNs event_now(const md::MarketEvent& event);
  oms::MarketSnapshot to_snapshot(const md::MarketEvent& event,
                                  const md::preprocess::L2Book* book) const;
  void record_error(std::string error, bool strategy_error = false,
                    bool queue_error = false);
  std::string runtime_error() const;
  bool check_deferred_oms_error();
  std::uint64_t config_fingerprint() const;
  void restore_snapshot();

  class EventLatencyScope {
   public:
    EventLatencyScope(Runtime& runtime, SteadyTimePoint entered);
    ~EventLatencyScope();

   private:
    Runtime& runtime_;
  };

  struct OrderLatency {
    SteadyTimePoint submitted_at{};
    bool sent{false};
    bool report_recorded{false};
    bool trade_recorded{false};
  };

  SteadyTimePoint latency_now() const;
  void invoke_on_market(const MarketView& view);
  void invoke_on_report(const oms::ExecutionReport& report);
  void record_callback(LatencyRecorder& recorder, SteadyTimePoint started);
  void observe_submit(std::string_view order_id, SteadyTimePoint submitted_at,
                      const oms::Result* result);
  void observe_send_new_return(bool accepted, SteadyTimePoint returned);
  void observe_report(const oms::ExecutionReport& report, SteadyTimePoint received);
  void begin_event(SteadyTimePoint entered);
  void finish_event();
  void reset_latency();
  void snapshot_latency();

  RuntimeConfig config_;
  SteadyTimePoint recovery_started_{};
  std::uint64_t recovery_restore_ns_{0};
  LatencyRecorder tick_to_order_recorder_;
  LatencyRecorder on_market_recorder_;
  LatencyRecorder on_report_recorder_;
  LatencyRecorder order_to_report_recorder_;
  LatencyRecorder order_to_trade_recorder_;
  std::unique_ptr<MarketFeed> feed_;
  oms::TradeGateway& gateway_;
  std::unique_ptr<Strategy> strategy_;
  std::unique_ptr<oms::TradeGateway> latency_gateway_;
  std::unique_ptr<oms::Oms> oms_;
  oms::BoundedReportQueue mirror_{65536};
  StrategyContext context_;
  std::unique_ptr<md::preprocess::TradeAggregator> bars_;
  std::int64_t last_market_sequence_{-1};
  oms::TimeNs last_event_time_{0};
  RunStats stats_;
  std::atomic<bool> stop_{false};
  mutable std::mutex error_mutex_;
  std::string error_;
  std::mutex metrics_mutex_;
  std::map<std::string, OrderLatency, std::less<>> order_latencies_;
  SteadyTimePoint event_entered_{};
  SteadyTimePoint last_order_returned_{};
  bool event_active_{false};
  bool event_has_order_{false};
};

}  // namespace strat
