#pragma once

#include "market/event.h"
#include "market/preprocess/aggregate.h"
#include "market/preprocess/book.h"
#include "oms/domain.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace oms {
class Oms;
}

namespace strat {

// Read-only snapshot handed to a strategy for one market event. Prices are
// already normalized to the OMS price scale by the feed layer.
struct MarketView {
  const md::MarketEvent* event{nullptr};
  const md::preprocess::L2Book* book{nullptr};
  oms::TimeNs now_ns{0};

  oms::Price bid() const noexcept {
    if (book != nullptr && book->bid_depth > 0) {
      return book->bids[0].price;
    }
    if (event != nullptr && event->depth > 0) {
      return event->bid_prices[0];
    }
    return 0;
  }

  oms::Price ask() const noexcept {
    if (book != nullptr && book->ask_depth > 0) {
      return book->asks[0].price;
    }
    if (event != nullptr && event->depth > 0) {
      return event->ask_prices[0];
    }
    return 0;
  }

  oms::Price mid() const noexcept {
    const oms::Price best_bid = bid();
    const oms::Price best_ask = ask();
    return (best_bid > 0 && best_ask > 0 && best_bid <= best_ask) ? (best_bid + best_ask) / 2 : 0;
  }

  bool two_sided() const noexcept {
    const oms::Price best_bid = bid();
    const oms::Price best_ask = ask();
    return best_bid > 0 && best_ask > 0 && best_bid <= best_ask;
  }
};

struct SubmitOutcome {
  oms::Result result;
  std::string order_id;

  bool ok() const { return result.ok(); }
};

// Strategy-side access to the OMS. All identity fields are owned by the runtime,
// so a strategy cannot bypass risk or forge another strategy's ownership.
class StrategyContext {
 public:
  SubmitOutcome submit(oms::NewOrderCommand command);
  oms::Result cancel(std::string order_id);

  oms::TimeNs now_ns() const noexcept { return now_ns_; }
  const oms::Instrument* instrument() const noexcept { return instrument_; }
  std::string_view instrument_id() const noexcept { return instrument_id_; }

  const oms::OmsState& state() const;
  const oms::Order* find_order(std::string_view order_id) const;
  oms::Quantity net_position() const noexcept;

  std::uint64_t submissions() const noexcept { return submissions_; }
  std::uint64_t orders_sent() const noexcept { return orders_sent_; }
  std::uint64_t risk_rejections() const noexcept { return risk_rejections_; }
  std::uint64_t gateway_failures() const noexcept { return gateway_failures_; }
  std::uint64_t duplicate_commands() const noexcept { return duplicate_commands_; }

 private:
  friend class Runtime;

  using SubmitObserver =
      std::function<void(std::string_view, std::chrono::steady_clock::time_point,
                         const oms::Result*)>;

  void set_submit_observer(SubmitObserver observer) { submit_observer_ = std::move(observer); }

  void bind(oms::Oms* oms, const oms::Instrument* instrument, std::string instrument_id,
            std::string strategy_id, std::string owner_id, std::string account_id,
            std::string run_id) {
    oms_ = oms;
    instrument_ = instrument;
    instrument_id_ = std::move(instrument_id);
    strategy_id_ = std::move(strategy_id);
    owner_id_ = std::move(owner_id);
    account_id_ = std::move(account_id);
    run_id_ = std::move(run_id);
    prefix_ = run_id_ + ":" + strategy_id_;
  }

  void set_now(oms::TimeNs now_ns) noexcept { now_ns_ = now_ns; }
  void restore_sequence(std::uint64_t sequence) noexcept { sequence_ = sequence; }

  oms::Oms* oms_{nullptr};
  const oms::Instrument* instrument_{nullptr};
  std::string instrument_id_;
  std::string strategy_id_;
  std::string owner_id_;
  std::string account_id_;
  std::string run_id_;
  std::string prefix_;
  oms::TimeNs now_ns_{0};
  std::uint64_t sequence_{0};
  std::uint64_t submissions_{0};
  std::uint64_t orders_sent_{0};
  std::uint64_t risk_rejections_{0};
  std::uint64_t gateway_failures_{0};
  std::uint64_t duplicate_commands_{0};
  SubmitObserver submit_observer_;
};

// Every callback runs on the runtime writer thread, which also owns the OMS.
class Strategy {
 public:
  virtual ~Strategy() = default;

  virtual void on_init(StrategyContext& /*context*/) {}
  virtual void on_start(StrategyContext& /*context*/) {}
  virtual void on_market(const MarketView& /*view*/, StrategyContext& /*context*/) {}
  virtual void on_bar(const md::preprocess::Bar& /*bar*/, StrategyContext& /*context*/) {}
  virtual void on_report(const oms::ExecutionReport& /*report*/, StrategyContext& /*context*/) {}
  virtual void on_order(const oms::ExecutionReport& /*report*/, StrategyContext& /*context*/) {}
  virtual void on_trade(const oms::ExecutionReport& /*report*/, StrategyContext& /*context*/) {}
  virtual void on_stop(StrategyContext& /*context*/) {}
  virtual void on_destroy(StrategyContext& /*context*/) {}

  virtual std::vector<std::byte> capture_snapshot() const { return {}; }
  virtual void restore_snapshot(const std::vector<std::byte>& data) {
    if (!data.empty()) {
      throw std::invalid_argument("strategy does not support snapshot recovery");
    }
  }

  virtual oms::Result set_parameter(std::string_view /*name*/, std::int64_t /*value*/) {
    return {oms::ErrorCode::InvalidState, oms::RiskReason::InvalidField, false,
            "strategy does not support runtime parameters"};
  }
};

}  // namespace strat
