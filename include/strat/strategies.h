#pragma once

#include "strat/strategy.h"

#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <string>
#include <string_view>
#include <vector>

namespace strat {

// Two-sided passive quoting with an inventory cap. It reprices one side at a
// time so each market event produces at most one cancel or one new order.
struct MakerParams {
  std::string instrument_id;
  oms::Price tick{1};
  oms::Quantity quantity{1};
  oms::Price edge_ticks{0};
  oms::Quantity max_inventory{10};
};

class MakerStrategy final : public Strategy {
 public:
  explicit MakerStrategy(MakerParams params) : params_(std::move(params)) {}

  void on_market(const MarketView& view, StrategyContext& context) override;
  void on_report(const oms::ExecutionReport& report, StrategyContext& context) override;

  const std::string& buy_order() const noexcept { return buy_order_; }
  const std::string& sell_order() const noexcept { return sell_order_; }

 private:
  MakerParams params_;
  std::string buy_order_;
  std::string sell_order_;
};

// Fast/slow EMA crossover on trade prints. Holds at most one active order and
// flattens on the opposite cross.
struct MomentumParams {
  std::string instrument_id;
  oms::Price tick{1};
  oms::Quantity quantity{1};
  std::uint32_t fast_period{5};
  std::uint32_t slow_period{20};
};

class MomentumStrategy final : public Strategy {
 public:
  explicit MomentumStrategy(MomentumParams params) : params_(std::move(params)) {}

  void on_market(const MarketView& view, StrategyContext& context) override;
  void on_report(const oms::ExecutionReport& report, StrategyContext& context) override;

  std::int64_t fast_ema() const noexcept { return fast_ema_; }
  std::int64_t slow_ema() const noexcept { return slow_ema_; }

 private:
  MomentumParams params_;
  std::int64_t fast_ema_{0};
  std::int64_t slow_ema_{0};
  std::int64_t previous_fast_{0};
  std::int64_t previous_slow_{0};
  std::string active_order_;
};

// Fixed-price-level grid. Initial orders buy below and sell above the reference
// price; fills create opposite orders at the adjacent level without recentering.
struct GridParams {
  std::string instrument_id;
  oms::Price lower{0};
  oms::Price upper{0};
  oms::Price step{0};
  oms::Price tick{1};
  oms::Quantity lot{1};
  oms::Quantity quantity{1};
  oms::Quantity max_long{10};
  oms::Quantity max_short{10};
  std::size_t max_active_orders{16};
  oms::Price reference_price{0};
  bool cancel_on_stop{false};
};

class GridStrategy final : public Strategy {
 public:
  explicit GridStrategy(GridParams params);

  void on_start(StrategyContext& context) override;
  void on_market(const MarketView& view, StrategyContext& context) override;
  void on_report(const oms::ExecutionReport& report, StrategyContext& context) override;
  void on_stop(StrategyContext& context) override;
  std::vector<std::byte> capture_snapshot() const override;
  void restore_snapshot(const std::vector<std::byte>& data) override;
  oms::Result set_parameter(std::string_view name, std::int64_t value) override;

  const GridParams& params() const noexcept { return params_; }
  bool has_order(std::string_view order_id) const { return orders_.contains(order_id); }
  std::vector<std::string> orders_at(oms::Price price, oms::Side side) const;
  std::size_t active_order_count() const noexcept { return orders_.size(); }
  std::size_t pending_pair_count() const noexcept { return pending_.size(); }
  std::uint64_t risk_rejections() const noexcept { return risk_rejections_; }
  std::uint64_t gateway_rejections() const noexcept { return gateway_rejections_; }
  std::uint64_t submission_failures() const noexcept { return submission_failures_; }

 private:
  enum class SubmitStatus : std::uint8_t {
    Submitted,
    Rejected,
    CapacityBlocked,
    InventoryBlocked,
  };

  struct OrderState {
    oms::Price price;
    oms::Side side;
    oms::Quantity handled_quantity{0};
  };

  struct PairIntent {
    oms::Price price;
    oms::Side side;
    oms::Quantity quantity;
  };

  static std::string validation_error(const GridParams& params);
  void prune(StrategyContext& context);
  bool inventory_allows(oms::Side side, oms::Quantity quantity, StrategyContext& context) const;
  SubmitStatus submit_order(oms::Price price, oms::Side side, oms::Quantity quantity,
                            StrategyContext& context);
  void submit_pending(StrategyContext& context);
  void submit_initial(StrategyContext& context);
  void advance_buy() noexcept;
  void advance_sell() noexcept;

  GridParams params_;
  std::map<std::string, OrderState, std::less<>> orders_;
  std::deque<PairIntent> pending_;
  oms::Price next_buy_{0};
  oms::Price next_sell_{0};
  bool stopping_{false};
  std::uint64_t risk_rejections_{0};
  std::uint64_t gateway_rejections_{0};
  std::uint64_t submission_failures_{0};
};

}  // namespace strat
