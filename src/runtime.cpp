#include "strat/runtime.h"

#include "oms/journal.h"
#include "oms/oms.h"
#include "oms/risk.h"

#include <algorithm>
#include <chrono>
#include <functional>
#include <limits>
#include <map>
#include <stdexcept>
#include <thread>
#include <utility>

namespace strat {
namespace {

oms::TimeNs system_now_ns() {
  return static_cast<oms::TimeNs>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

std::uint64_t elapsed_ns(SteadyTimePoint started, SteadyTimePoint ended) {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(ended - started).count());
}

class LatencyGateway final : public oms::TradeGateway {
 public:
  using SendNewObserver = std::function<void(bool, SteadyTimePoint)>;

  LatencyGateway(oms::TradeGateway& downstream, SendNewObserver observer)
      : downstream_(downstream), observer_(std::move(observer)) {}

  bool connect() override { return downstream_.connect(); }
  void disconnect() override { downstream_.disconnect(); }
  bool connected() const override { return downstream_.connected(); }

  bool send_new(const oms::NewOrderIntent& intent) override {
    const bool accepted = downstream_.send_new(intent);
    const SteadyTimePoint returned = std::chrono::steady_clock::now();
    observer_(accepted, returned);
    return accepted;
  }

  bool send_cancel(const oms::CancelOrderIntent& intent) override {
    return downstream_.send_cancel(intent);
  }

  bool on_market(const oms::MarketSnapshot& market) override { return downstream_.on_market(market); }

  oms::OpenOrderQueryResult query_open_orders() override {
    return downstream_.query_open_orders();
  }

  void set_report_handler(ReportHandler handler) override {
    downstream_.set_report_handler(std::move(handler));
  }

 private:
  oms::TradeGateway& downstream_;
  SendNewObserver observer_;
};

}  // namespace

Runtime::Runtime(RuntimeConfig config, std::unique_ptr<MarketFeed> feed,
                 oms::TradeGateway& gateway, std::unique_ptr<Strategy> strategy,
                 std::unique_ptr<oms::Journal> journal)
    : config_(std::move(config)),
      recovery_started_(config_.recover ? std::chrono::steady_clock::now() : SteadyTimePoint{}),
      tick_to_order_recorder_(config_.latency_capacity),
      on_market_recorder_(config_.latency_capacity),
      on_report_recorder_(config_.latency_capacity),
      order_to_report_recorder_(config_.latency_capacity),
      order_to_trade_recorder_(config_.latency_capacity),
      feed_(std::move(feed)),
      gateway_(gateway),
      strategy_(std::move(strategy)) {
  if (feed_ == nullptr || strategy_ == nullptr) {
    throw std::invalid_argument("strategy engine requires a feed and a strategy");
  }
  if (config_.instrument.id.empty() || config_.run_id.empty()) {
    throw std::invalid_argument("runtime config requires instrument and run ids");
  }
  if (config_.market_instrument_id == 0) {
    throw std::invalid_argument("runtime market instrument id must be positive");
  }
  if (config_.instrument_id.empty()) {
    config_.instrument_id = config_.instrument.id;
  } else if (config_.instrument_id != config_.instrument.id) {
    throw std::invalid_argument("runtime instrument_id must match instrument.id");
  }
  if (feed_->replay() && !config_.risk.allow_replay_market) {
    throw std::invalid_argument("replay feeds require risk.allow_replay_market");
  }

  if (config_.collect_latency) {
    latency_gateway_ = std::make_unique<LatencyGateway>(
        gateway_, [this](bool accepted, SteadyTimePoint returned) {
          observe_send_new_return(accepted, returned);
        });
  }
  oms::TradeGateway& oms_gateway = latency_gateway_ == nullptr ? gateway_ : *latency_gateway_;

  std::map<std::string, oms::Instrument, std::less<>> instruments;
  instruments.emplace(config_.instrument.id, config_.instrument);
  oms::RiskEngine risk(std::move(instruments), config_.risk);
  if (config_.recover) {
    if (config_.snapshot_directory.empty()) {
      throw std::invalid_argument("recovery requires a snapshot directory");
    }
    oms_ = oms::recover_oms(std::move(risk), oms_gateway, config_.recovery_journal,
                            config_.snapshot_directory / "oms.snapshot", std::move(journal),
                            config_.account, false);
  } else {
    oms_ = std::make_unique<oms::Oms>(std::move(risk), oms_gateway, config_.account,
                                      std::move(journal));
  }
  oms_->set_retain_reports(config_.retain_reports);
  if (config_.order_capacity > 0) {
    oms_->reserve_state(config_.order_capacity, config_.order_capacity);
  }
  if (config_.bar_period_ns > 0) {
    bars_ = std::make_unique<md::preprocess::TradeAggregator>(1, config_.bar_period_ns);
  } else if (config_.bar_period_ns < 0) {
    throw std::invalid_argument("bar period must not be negative");
  }

  gateway_.set_report_handler([this](const oms::ExecutionReport& report) {
    if (config_.collect_latency) {
      observe_report(report, std::chrono::steady_clock::now());
    }
    if (!oms_->enqueue_report(report) || !mirror_.push(report)) {
      record_error("execution report queue overflow", false, true);
    }
  });
  context_.bind(oms_.get(), &config_.instrument, config_.instrument_id, config_.strategy_id,
                config_.owner_id, config_.account_id, config_.run_id);
  if (config_.collect_latency) {
    context_.set_submit_observer(
        [this](std::string_view order_id, SteadyTimePoint submitted_at, const oms::Result* result) {
          observe_submit(order_id, submitted_at, result);
        });
  }

  if (!gateway_.connected() && !gateway_.connect()) {
    throw std::runtime_error("trade gateway connect failed");
  }
  if (config_.recover) {
    restore_snapshot();
    recovery_restore_ns_ = elapsed_ns(recovery_started_, std::chrono::steady_clock::now());
  }
}

Runtime::~Runtime() { gateway_.set_report_handler({}); }

Runtime::EventLatencyScope::EventLatencyScope(Runtime& runtime, SteadyTimePoint entered)
    : runtime_(runtime) {
  runtime_.begin_event(entered);
}

Runtime::EventLatencyScope::~EventLatencyScope() { runtime_.finish_event(); }

SteadyTimePoint Runtime::latency_now() const {
  return config_.collect_latency ? std::chrono::steady_clock::now() : SteadyTimePoint{};
}

void Runtime::invoke_on_market(const MarketView& view) {
  if (!config_.collect_latency) {
    strategy_->on_market(view, context_);
    return;
  }
  const SteadyTimePoint started = std::chrono::steady_clock::now();
  try {
    strategy_->on_market(view, context_);
  } catch (...) {
    record_callback(on_market_recorder_, started);
    throw;
  }
  record_callback(on_market_recorder_, started);
}

void Runtime::invoke_on_report(const oms::ExecutionReport& report) {
  if (!config_.collect_latency) {
    strategy_->on_report(report, context_);
    return;
  }
  const SteadyTimePoint started = std::chrono::steady_clock::now();
  try {
    strategy_->on_report(report, context_);
  } catch (...) {
    record_callback(on_report_recorder_, started);
    throw;
  }
  record_callback(on_report_recorder_, started);
}

void Runtime::record_callback(LatencyRecorder& recorder, SteadyTimePoint started) {
  const SteadyTimePoint ended = std::chrono::steady_clock::now();
  std::lock_guard lock(metrics_mutex_);
  recorder.record(elapsed_ns(started, ended));
}

void Runtime::observe_submit(std::string_view order_id, SteadyTimePoint submitted_at,
                             const oms::Result* result) {
  std::lock_guard lock(metrics_mutex_);
  if (result == nullptr) {
    order_latencies_.try_emplace(std::string(order_id), OrderLatency{submitted_at});
    return;
  }
  const auto found = order_latencies_.find(order_id);
  if (found == order_latencies_.end()) {
    return;
  }
  if (result->ok() && !result->duplicate) {
    found->second.sent = true;
  } else if (!found->second.sent) {
    order_latencies_.erase(found);
  }
}

void Runtime::observe_send_new_return(bool accepted, SteadyTimePoint returned) {
  std::lock_guard lock(metrics_mutex_);
  if (event_active_) {
    last_order_returned_ = returned;
    event_has_order_ = event_has_order_ || accepted;
  }
}

void Runtime::observe_report(const oms::ExecutionReport& report, SteadyTimePoint received) {
  std::lock_guard lock(metrics_mutex_);
  const auto found = order_latencies_.find(report.order_id);
  if (found == order_latencies_.end()) {
    return;
  }
  OrderLatency& order = found->second;
  const std::uint64_t latency = elapsed_ns(order.submitted_at, received);
  if (!order.report_recorded) {
    order_to_report_recorder_.record(latency);
    order.report_recorded = true;
  }
  if (report.type == oms::ReportType::Trade && !order.trade_recorded) {
    order_to_trade_recorder_.record(latency);
    order.trade_recorded = true;
  }
  if ((order.report_recorded && order.trade_recorded) ||
      report.type == oms::ReportType::Rejected || report.type == oms::ReportType::Canceled) {
    order_latencies_.erase(found);
  }
}

void Runtime::begin_event(SteadyTimePoint entered) {
  if (!config_.collect_latency) {
    return;
  }
  std::lock_guard lock(metrics_mutex_);
  event_entered_ = entered;
  event_has_order_ = false;
  event_active_ = true;
}

void Runtime::finish_event() {
  if (!config_.collect_latency) {
    return;
  }
  std::lock_guard lock(metrics_mutex_);
  if (event_active_ && event_has_order_) {
    tick_to_order_recorder_.record(elapsed_ns(event_entered_, last_order_returned_));
  }
  event_active_ = false;
  event_has_order_ = false;
}

void Runtime::reset_latency() {
  if (!config_.collect_latency) {
    return;
  }
  std::lock_guard lock(metrics_mutex_);
  tick_to_order_recorder_.clear();
  on_market_recorder_.clear();
  on_report_recorder_.clear();
  order_to_report_recorder_.clear();
  order_to_trade_recorder_.clear();
  order_latencies_.clear();
  event_active_ = false;
  event_has_order_ = false;
}

void Runtime::snapshot_latency() {
  if (!config_.collect_latency) {
    return;
  }
  std::lock_guard lock(metrics_mutex_);
  stats_.tick_to_order = tick_to_order_recorder_.snapshot();
  stats_.on_market = on_market_recorder_.snapshot();
  stats_.on_report = on_report_recorder_.snapshot();
  stats_.order_to_report = order_to_report_recorder_.snapshot();
  stats_.order_to_trade = order_to_trade_recorder_.snapshot();
}

oms::TimeNs Runtime::clock_now() const { return system_now_ns(); }

oms::TimeNs Runtime::event_now(const md::MarketEvent& event) {
  const oms::TimeNs now = feed_->replay()
                              ? std::max({event.exchange_time_ns, event.receive_time_ns,
                                          last_event_time_, oms::TimeNs{1}})
                              : std::max(clock_now(), last_event_time_);
  last_event_time_ = now;
  return now;
}

oms::MarketSnapshot Runtime::to_snapshot(const md::MarketEvent& event,
                                         const md::preprocess::L2Book* book) const {
  oms::MarketSnapshot snapshot;
  snapshot.instrument_id = config_.instrument_id;
  snapshot.last_price = event.last_price;
  if (book != nullptr && book->bid_depth > 0 && book->ask_depth > 0) {
    snapshot.bid_price = book->bids[0].price;
    snapshot.ask_price = book->asks[0].price;
    snapshot.bid_quantity = book->bids[0].quantity;
    snapshot.ask_quantity = book->asks[0].quantity;
  } else if (event.depth > 0) {
    snapshot.bid_price = event.bid_prices[0];
    snapshot.ask_price = event.ask_prices[0];
    snapshot.bid_quantity = event.bid_quantities[0];
    snapshot.ask_quantity = event.ask_quantities[0];
  }
  snapshot.upper_limit = event.upper_limit_price;
  snapshot.lower_limit = event.lower_limit_price;
  snapshot.exchange_time_ns = event.exchange_time_ns;
  snapshot.receive_time_ns = event.receive_time_ns;
  snapshot.sequence = static_cast<std::int64_t>(event.local_sequence);
  snapshot.replay = feed_->replay();
  return snapshot;
}

void Runtime::record_error(std::string error, bool strategy_error, bool queue_error) {
  if (strategy_error) {
    ++stats_.strategy_errors;
  }
  if (queue_error) {
    ++stats_.queue_errors;
  }
  {
    std::lock_guard lock(error_mutex_);
    if (error_.empty()) {
      error_ = std::move(error);
    }
  }
  stop();
}

std::string Runtime::runtime_error() const {
  std::lock_guard lock(error_mutex_);
  return error_;
}

bool Runtime::check_deferred_oms_error() {
  const oms::Result result = oms_->take_deferred_error();
  if (result.ok()) {
    return true;
  }
  record_error(result.detail.empty() ? "OMS asynchronous apply failed" : result.detail, false,
               result.code == oms::ErrorCode::QueueFull);
  return false;
}

std::size_t Runtime::pump_reports() {
  (void)oms_->drain_reports();
  if (!check_deferred_oms_error()) {
    return 0;
  }
  std::size_t delivered = 0;
  try {
    mirror_.drain([this, &delivered](const oms::ExecutionReport& report) {
      ++stats_.reports;
      ++delivered;
      if (report.type == oms::ReportType::Accepted) {
        ++stats_.accepted_reports;
      } else if (report.type == oms::ReportType::Trade) {
        ++stats_.trade_reports;
      } else if (report.type == oms::ReportType::Rejected) {
        ++stats_.rejected_reports;
      }
      invoke_on_report(report);
      if (report.type == oms::ReportType::Trade) {
        strategy_->on_trade(report, context_);
      } else {
        strategy_->on_order(report, context_);
      }
    });
  } catch (const std::exception& error) {
    record_error(std::string("strategy report callback failed: ") + error.what(), true);
  } catch (...) {
    record_error("strategy report callback failed with an unknown exception", true);
  }
  return delivered;
}

RunStats Runtime::run() {
  stats_ = {};
  stats_.recovery_restore_ns = recovery_restore_ns_;
  reset_latency();
  {
    std::lock_guard lock(error_mutex_);
    error_.clear();
  }
  stop_.store(false, std::memory_order_release);
  stats_.start_ns = clock_now();
  context_.set_now(stats_.start_ns);
  bool initialized = false;
  bool started = false;

  try {
    strategy_->on_init(context_);
    initialized = true;
    strategy_->on_start(context_);
    started = true;
    if (config_.recover) {
      stats_.recovery_ready_ns = elapsed_ns(recovery_started_, std::chrono::steady_clock::now());
    }
  } catch (const std::exception& error) {
    record_error(std::string("strategy initialization failed: ") + error.what(), true);
  } catch (...) {
    record_error("strategy initialization failed with an unknown exception", true);
  }

  while (started && !stop_.load(std::memory_order_acquire)) {
    FeedFrame frame;
    try {
      frame = feed_->next();
    } catch (const std::exception& error) {
      ++stats_.feed_errors;
      record_error(std::string("market feed failed: ") + error.what());
      break;
    }
    if (frame.status == FeedStatus::Event && frame.event != nullptr) {
      const SteadyTimePoint entered = latency_now();
      const md::MarketEvent& event = *frame.event;
      if (event.instrument_id != config_.market_instrument_id ||
          event.source_id != config_.source_id) {
        ++stats_.filtered_events;
        continue;
      }
      if (event.local_sequence > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
        ++stats_.feed_errors;
        record_error("market sequence exceeds the OMS signed sequence range");
        break;
      }
      const auto sequence = static_cast<std::int64_t>(event.local_sequence);
      if (sequence <= last_market_sequence_) {
        ++stats_.stale_events;
        continue;
      }
      last_market_sequence_ = sequence;
      ++stats_.events;
      EventLatencyScope event_latency(*this, entered);
      const oms::TimeNs now = event_now(event);
      context_.set_now(now);

      if (config_.feed_market) {
        const oms::MarketSnapshot snapshot = to_snapshot(event, frame.book);
        const bool quoted = snapshot.last_price > 0 && snapshot.bid_price > 0 &&
                            snapshot.ask_price > 0 && snapshot.bid_price <= snapshot.ask_price &&
                            snapshot.receive_time_ns > 0;
        if (quoted) {
          if (!gateway_.on_market(snapshot)) {
            ++stats_.gateway_failures;
            record_error("trade gateway rejected a market snapshot");
            break;
          }
          const oms::Result applied = oms_->apply(snapshot);
          if (!applied.ok()) {
            ++stats_.market_rejections;
            record_error(applied.detail.empty() ? "OMS rejected a market snapshot" : applied.detail);
            break;
          }
        }
      }

      if (bars_ != nullptr && event.kind == md::EventKind::Trade) {
        const auto aggregate = bars_->apply(event);
        if (!aggregate.accepted()) {
          ++stats_.feed_errors;
          record_error("trade aggregation rejected an event with code " +
                       std::to_string(static_cast<unsigned>(aggregate.status)));
          break;
        }
        if (aggregate.has_closed_bar) {
          ++stats_.bars;
          try {
            strategy_->on_bar(aggregate.closed_bar, context_);
          } catch (const std::exception& error) {
            record_error(std::string("strategy bar callback failed: ") + error.what(), true);
            break;
          }
        }
      }

      if (stop_.load(std::memory_order_acquire)) {
        break;
      }
      try {
        const MarketView view{frame.event, frame.book, now};
        invoke_on_market(view);
      } catch (const std::exception& error) {
        record_error(std::string("strategy market callback failed: ") + error.what(), true);
        break;
      } catch (...) {
        record_error("strategy market callback failed with an unknown exception", true);
        break;
      }
      if (!pump_reports() && stop_.load(std::memory_order_acquire)) {
        break;
      }
      continue;
    }

    (void)pump_reports();
    if (frame.status == FeedStatus::End) {
      if (bars_ != nullptr) {
        md::preprocess::Bar bar;
        if (bars_->flush(config_.market_instrument_id, bar)) {
          ++stats_.bars;
          try {
            strategy_->on_bar(bar, context_);
          } catch (const std::exception& error) {
            record_error(std::string("strategy final bar callback failed: ") + error.what(), true);
          }
        }
      }
      break;
    }
    if (frame.status == FeedStatus::Error) {
      ++stats_.feed_errors;
      record_error(frame.error.empty() ? "market feed failed" : frame.error);
      break;
    }
    if (config_.idle_sleep_ns > 0) {
      std::this_thread::sleep_for(std::chrono::nanoseconds(config_.idle_sleep_ns));
    }
  }

  (void)pump_reports();
  if (started) {
    try {
      strategy_->on_stop(context_);
    } catch (const std::exception& error) {
      record_error(std::string("strategy stop callback failed: ") + error.what(), true);
    }
  }
  (void)pump_reports();
  if (initialized) {
    try {
      strategy_->on_destroy(context_);
    } catch (const std::exception& error) {
      record_error(std::string("strategy destroy callback failed: ") + error.what(), true);
    }
  }
  oms_->flush();
  if (!config_.snapshot_directory.empty() && runtime_error().empty()) {
    try {
      save_snapshot();
    } catch (const std::exception& error) {
      record_error(std::string("snapshot save failed: ") + error.what());
    }
  }

  stats_.end_ns = clock_now();
  stats_.submissions = context_.submissions();
  stats_.orders_sent = context_.orders_sent();
  stats_.risk_rejections = context_.risk_rejections();
  stats_.gateway_failures += context_.gateway_failures();
  stats_.duplicate_commands = context_.duplicate_commands();
  stats_.error = runtime_error();
  snapshot_latency();
  return stats_;
}

}  // namespace strat
