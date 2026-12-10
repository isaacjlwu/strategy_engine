#include "strat/strategies.h"

#include <array>
#include <cstddef>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

namespace strat {
namespace {

oms::Result invalid_parameter(std::string detail) {
  return {oms::ErrorCode::RiskRejected, oms::RiskReason::InvalidField, false, std::move(detail)};
}

bool lot_aligned(oms::Quantity quantity, oms::Quantity lot) {
  return quantity >= 0 && quantity % lot == 0;
}

constexpr std::array<std::byte, 4> kSnapshotMagic{std::byte{'G'}, std::byte{'R'}, std::byte{'I'},
                                                  std::byte{'D'}};
constexpr std::uint64_t kSnapshotVersion = 1;

void append_u64(std::vector<std::byte>& output, std::uint64_t value) {
  for (unsigned int shift = 0; shift < 64; shift += 8) {
    output.push_back(static_cast<std::byte>((value >> shift) & 0xffU));
  }
}

template <typename T>
void append_integer(std::vector<std::byte>& output, T value) {
  using Unsigned = std::make_unsigned_t<T>;
  append_u64(output, static_cast<std::uint64_t>(static_cast<Unsigned>(value)));
}

void append_string(std::vector<std::byte>& output, std::string_view value) {
  append_u64(output, value.size());
  for (const char byte : value) {
    output.push_back(static_cast<std::byte>(static_cast<unsigned char>(byte)));
  }
}

class SnapshotReader {
 public:
  explicit SnapshotReader(const std::vector<std::byte>& data) : data_(data) {}

  std::uint64_t integer() {
    require(8);
    std::uint64_t value = 0;
    for (unsigned int shift = 0; shift < 64; shift += 8) {
      value |= static_cast<std::uint64_t>(std::to_integer<unsigned char>(data_[offset_++])) << shift;
    }
    return value;
  }

  template <typename T>
  T integer() {
    return static_cast<T>(integer());
  }

  std::string string() {
    const std::uint64_t size = integer();
    if (size > std::numeric_limits<std::size_t>::max()) {
      throw std::invalid_argument("grid snapshot string is too large");
    }
    require(static_cast<std::size_t>(size));
    const auto* begin = reinterpret_cast<const char*>(data_.data() + offset_);
    std::string result(begin, static_cast<std::size_t>(size));
    offset_ += static_cast<std::size_t>(size);
    return result;
  }

  void magic() {
    require(kSnapshotMagic.size());
    for (const std::byte expected : kSnapshotMagic) {
      if (data_[offset_++] != expected) {
        throw std::invalid_argument("grid snapshot magic does not match");
      }
    }
  }

  bool complete() const noexcept { return offset_ == data_.size(); }
  std::size_t remaining() const noexcept { return data_.size() - offset_; }

 private:
  void require(std::size_t size) const {
    if (size > data_.size() - offset_) {
      throw std::invalid_argument("truncated grid snapshot");
    }
  }

  const std::vector<std::byte>& data_;
  std::size_t offset_{0};
};

oms::Side read_side(SnapshotReader& reader) {
  const std::uint64_t value = reader.integer();
  if (value != static_cast<std::uint8_t>(oms::Side::Buy) &&
      value != static_cast<std::uint8_t>(oms::Side::Sell)) {
    throw std::invalid_argument("grid snapshot contains an invalid side");
  }
  return static_cast<oms::Side>(value);
}

bool grid_level(const GridParams& params, oms::Price price) {
  return price >= params.lower && price <= params.upper &&
         (price - params.lower) % params.step == 0;
}

}  // namespace

GridStrategy::GridStrategy(GridParams params) : params_(std::move(params)) {
  const std::string error = validation_error(params_);
  if (!error.empty()) {
    throw std::invalid_argument(error);
  }

  if (params_.reference_price > params_.lower) {
    const oms::Price offset = params_.reference_price - 1 - params_.lower;
    next_buy_ = params_.lower + (offset / params_.step) * params_.step;
  }
  if (params_.reference_price < params_.upper) {
    const oms::Price offset = params_.reference_price - params_.lower;
    next_sell_ = params_.lower + (offset / params_.step + 1) * params_.step;
  }
}

std::string GridStrategy::validation_error(const GridParams& params) {
  if (params.lower <= 0 || params.lower >= params.upper) {
    return "grid requires 0 < lower < upper";
  }
  if (params.step <= 0 || params.tick <= 0 || params.lot <= 0) {
    return "grid step, tick, and lot must be positive";
  }
  if (params.lower % params.tick != 0 || params.upper % params.tick != 0 ||
      params.step % params.tick != 0) {
    return "grid bounds and step must align to tick";
  }
  if ((params.upper - params.lower) % params.step != 0) {
    return "grid bounds must align to step";
  }
  if (params.reference_price < params.lower || params.reference_price > params.upper ||
      params.reference_price % params.tick != 0) {
    return "grid reference price must be inside the bounds and aligned to tick";
  }
  if (params.quantity <= 0 || params.quantity % params.lot != 0) {
    return "grid quantity must be positive and aligned to lot";
  }
  if (!lot_aligned(params.max_long, params.lot) || !lot_aligned(params.max_short, params.lot)) {
    return "grid inventory limits must be nonnegative and aligned to lot";
  }
  if (params.max_active_orders == 0) {
    return "grid max_active_orders must be positive";
  }
  return {};
}

std::vector<std::string> GridStrategy::orders_at(oms::Price price, oms::Side side) const {
  std::vector<std::string> result;
  for (const auto& [order_id, state] : orders_) {
    if (state.price == price && state.side == side) {
      result.push_back(order_id);
    }
  }
  return result;
}

void GridStrategy::prune(StrategyContext& context) {
  for (auto it = orders_.begin(); it != orders_.end();) {
    const oms::Order* order = context.find_order(it->first);
    if (order == nullptr || oms::terminal(order->status)) {
      it = orders_.erase(it);
    } else {
      ++it;
    }
  }
}

bool GridStrategy::inventory_allows(oms::Side side, oms::Quantity quantity,
                                    StrategyContext& context) const {
  __extension__ using WideInteger = __int128;
  WideInteger active_buy = 0;
  WideInteger active_sell = 0;
  for (const auto& [order_id, state] : orders_) {
    (void)state;
    const oms::Order* order = context.find_order(order_id);
    if (order == nullptr || !oms::active(order->status)) {
      continue;
    }
    const oms::Quantity leaves = order->command.quantity - order->cumulative_quantity;
    if (leaves <= 0) {
      continue;
    }
    if (order->command.side == oms::Side::Buy) {
      active_buy += leaves;
    } else {
      active_sell += leaves;
    }
  }

  const WideInteger position = context.net_position();
  if (side == oms::Side::Buy) {
    return position + active_buy + quantity <= params_.max_long;
  }
  return position - active_sell - quantity >= -static_cast<WideInteger>(params_.max_short);
}

GridStrategy::SubmitStatus GridStrategy::submit_order(oms::Price price, oms::Side side,
                                                       oms::Quantity quantity,
                                                       StrategyContext& context) {
  if (stopping_ || orders_.size() >= params_.max_active_orders) {
    return SubmitStatus::CapacityBlocked;
  }
  if (!inventory_allows(side, quantity, context)) {
    return SubmitStatus::InventoryBlocked;
  }

  oms::NewOrderCommand command;
  command.instrument_id = std::string(context.instrument_id());
  command.side = side;
  command.price = price;
  command.quantity = quantity;
  command.offset = oms::Offset::Open;
  const SubmitOutcome outcome = context.submit(std::move(command));
  if (!outcome.ok()) {
    if (outcome.result.code == oms::ErrorCode::RiskRejected) {
      ++risk_rejections_;
    } else if (outcome.result.code == oms::ErrorCode::GatewayUnavailable) {
      ++gateway_rejections_;
    } else {
      ++submission_failures_;
    }
    return SubmitStatus::Rejected;
  }

  orders_.emplace(outcome.order_id, OrderState{price, side, 0});
  return SubmitStatus::Submitted;
}

void GridStrategy::submit_pending(StrategyContext& context) {
  auto it = pending_.begin();
  while (it != pending_.end() && !stopping_) {
    const SubmitStatus status = submit_order(it->price, it->side, it->quantity, context);
    if (status == SubmitStatus::CapacityBlocked) {
      return;
    }
    if (status == SubmitStatus::InventoryBlocked) {
      ++it;
      continue;
    }
    it = pending_.erase(it);
  }
}

void GridStrategy::advance_buy() noexcept {
  if (next_buy_ == params_.lower) {
    next_buy_ = 0;
  } else {
    next_buy_ -= params_.step;
  }
}

void GridStrategy::advance_sell() noexcept {
  if (next_sell_ == params_.upper) {
    next_sell_ = 0;
  } else {
    next_sell_ += params_.step;
  }
}

void GridStrategy::submit_initial(StrategyContext& context) {
  bool attempted = true;
  while (attempted && !stopping_ && orders_.size() < params_.max_active_orders &&
         (next_buy_ != 0 || next_sell_ != 0)) {
    attempted = false;
    if (next_buy_ != 0) {
      const SubmitStatus status =
          submit_order(next_buy_, oms::Side::Buy, params_.quantity, context);
      if (status == SubmitStatus::CapacityBlocked) {
        return;
      }
      if (status != SubmitStatus::InventoryBlocked) {
        advance_buy();
        attempted = true;
      }
    }
    if (orders_.size() >= params_.max_active_orders) {
      return;
    }
    if (next_sell_ != 0) {
      const SubmitStatus status =
          submit_order(next_sell_, oms::Side::Sell, params_.quantity, context);
      if (status == SubmitStatus::CapacityBlocked) {
        return;
      }
      if (status != SubmitStatus::InventoryBlocked) {
        advance_sell();
        attempted = true;
      }
    }
  }
}

void GridStrategy::on_start(StrategyContext& context) {
  // Recovery reconciles the OMS first; forget only mappings whose live order is
  // no longer present. Persisted cursors prevent their initial intents repeating.
  prune(context);
}

void GridStrategy::on_market(const MarketView& view, StrategyContext& context) {
  if (stopping_ || !view.two_sided()) {
    return;
  }
  prune(context);
  submit_pending(context);
  submit_initial(context);
}

void GridStrategy::on_report(const oms::ExecutionReport& report, StrategyContext& context) {
  auto found = orders_.find(report.order_id);
  if (found == orders_.end()) {
    return;
  }

  if (report.type == oms::ReportType::CancelRejected) {
    return;
  }
  if (report.type == oms::ReportType::Rejected || report.type == oms::ReportType::Canceled) {
    if (report.type == oms::ReportType::Rejected) {
      ++gateway_rejections_;
    }
    orders_.erase(found);
    submit_pending(context);
    return;
  }
  if (report.type != oms::ReportType::Trade) {
    return;
  }

  const oms::Order* order = context.find_order(report.order_id);
  if (order == nullptr || report.cumulative_quantity <= found->second.handled_quantity ||
      report.cumulative_quantity > order->command.quantity) {
    return;
  }

  const oms::Quantity delta = report.cumulative_quantity - found->second.handled_quantity;
  found->second.handled_quantity = report.cumulative_quantity;
  const oms::Price price = found->second.price;
  const oms::Side side = found->second.side;
  const bool filled = report.leaves_quantity == 0;
  if (filled) {
    orders_.erase(found);
  }

  if (side == oms::Side::Buy && price < params_.upper) {
    pending_.push_back(PairIntent{price + params_.step, oms::Side::Sell, delta});
  } else if (side == oms::Side::Sell && price > params_.lower) {
    pending_.push_back(PairIntent{price - params_.step, oms::Side::Buy, delta});
  }
  submit_pending(context);
}

void GridStrategy::on_stop(StrategyContext& context) {
  if (!params_.cancel_on_stop) {
    return;
  }
  stopping_ = true;
  for (const auto& [order_id, state] : orders_) {
    (void)state;
    const oms::Order* order = context.find_order(order_id);
    if (order != nullptr && oms::active(order->status) &&
        order->status != oms::OrderStatus::PendingCancel) {
      (void)context.cancel(order_id);
    }
  }
}

std::vector<std::byte> GridStrategy::capture_snapshot() const {
  std::vector<std::byte> data;
  data.insert(data.end(), kSnapshotMagic.begin(), kSnapshotMagic.end());
  append_u64(data, kSnapshotVersion);
  append_string(data, params_.instrument_id);
  for (const oms::Price value : {params_.lower, params_.upper, params_.step, params_.tick,
                                 params_.lot, params_.quantity, params_.max_long, params_.max_short,
                                 params_.reference_price}) {
    append_integer(data, value);
  }
  append_u64(data, params_.max_active_orders);
  append_integer<std::uint8_t>(data, params_.cancel_on_stop ? 1 : 0);
  append_integer(data, next_buy_);
  append_integer(data, next_sell_);
  append_integer<std::uint8_t>(data, stopping_ ? 1 : 0);
  for (const std::uint64_t value : {risk_rejections_, gateway_rejections_, submission_failures_}) {
    append_u64(data, value);
  }
  append_u64(data, orders_.size());
  for (const auto& [order_id, state] : orders_) {
    append_string(data, order_id);
    append_integer(data, state.price);
    append_integer<std::uint8_t>(data, static_cast<std::uint8_t>(state.side));
    append_integer(data, state.handled_quantity);
  }
  append_u64(data, pending_.size());
  for (const PairIntent& intent : pending_) {
    append_integer(data, intent.price);
    append_integer<std::uint8_t>(data, static_cast<std::uint8_t>(intent.side));
    append_integer(data, intent.quantity);
  }
  return data;
}

void GridStrategy::restore_snapshot(const std::vector<std::byte>& data) {
  SnapshotReader reader(data);
  reader.magic();
  if (reader.integer() != kSnapshotVersion) {
    throw std::invalid_argument("unsupported grid snapshot version");
  }

  GridParams restored_params;
  restored_params.instrument_id = reader.string();
  restored_params.lower = reader.integer<oms::Price>();
  restored_params.upper = reader.integer<oms::Price>();
  restored_params.step = reader.integer<oms::Price>();
  restored_params.tick = reader.integer<oms::Price>();
  restored_params.lot = reader.integer<oms::Quantity>();
  restored_params.quantity = reader.integer<oms::Quantity>();
  restored_params.max_long = reader.integer<oms::Quantity>();
  restored_params.max_short = reader.integer<oms::Quantity>();
  restored_params.reference_price = reader.integer<oms::Price>();
  const std::uint64_t max_active = reader.integer();
  if (max_active > std::numeric_limits<std::size_t>::max()) {
    throw std::invalid_argument("grid snapshot active-order capacity is too large");
  }
  restored_params.max_active_orders = static_cast<std::size_t>(max_active);
  const std::uint64_t cancel_on_stop = reader.integer();
  if (cancel_on_stop > 1) {
    throw std::invalid_argument("grid snapshot contains an invalid boolean");
  }
  restored_params.cancel_on_stop = cancel_on_stop == 1;
  if (!validation_error(restored_params).empty()) {
    throw std::invalid_argument("grid snapshot contains invalid parameters");
  }

  const oms::Price restored_next_buy = reader.integer<oms::Price>();
  const oms::Price restored_next_sell = reader.integer<oms::Price>();
  const std::uint64_t stopping = reader.integer();
  if (stopping > 1 || (restored_next_buy != 0 && !grid_level(restored_params, restored_next_buy)) ||
      (restored_next_sell != 0 && !grid_level(restored_params, restored_next_sell))) {
    throw std::invalid_argument("grid snapshot contains invalid cursors");
  }
  const std::uint64_t restored_risk_rejections = reader.integer();
  const std::uint64_t restored_gateway_rejections = reader.integer();
  const std::uint64_t restored_submission_failures = reader.integer();

  const std::uint64_t order_count = reader.integer();
  if (order_count > restored_params.max_active_orders || order_count > reader.remaining()) {
    throw std::invalid_argument("grid snapshot contains an invalid order count");
  }
  decltype(orders_) restored_orders;
  for (std::uint64_t index = 0; index < order_count; ++index) {
    std::string order_id = reader.string();
    OrderState state{reader.integer<oms::Price>(), oms::Side::Buy, 0};
    state.side = read_side(reader);
    state.handled_quantity = reader.integer<oms::Quantity>();
    if (order_id.empty() || !grid_level(restored_params, state.price) ||
        state.handled_quantity < 0 || !restored_orders.emplace(order_id, state).second) {
      throw std::invalid_argument("grid snapshot contains an invalid order");
    }
  }

  const std::uint64_t pending_count = reader.integer();
  if (pending_count > reader.remaining()) {
    throw std::invalid_argument("grid snapshot contains an invalid pending count");
  }
  decltype(pending_) restored_pending;
  for (std::uint64_t index = 0; index < pending_count; ++index) {
    PairIntent intent{reader.integer<oms::Price>(), oms::Side::Buy, 0};
    intent.side = read_side(reader);
    intent.quantity = reader.integer<oms::Quantity>();
    if (!grid_level(restored_params, intent.price) || intent.quantity <= 0) {
      throw std::invalid_argument("grid snapshot contains an invalid pair intent");
    }
    restored_pending.push_back(intent);
  }
  if (!reader.complete()) {
    throw std::invalid_argument("grid snapshot contains trailing data");
  }

  params_ = std::move(restored_params);
  orders_ = std::move(restored_orders);
  pending_ = std::move(restored_pending);
  next_buy_ = restored_next_buy;
  next_sell_ = restored_next_sell;
  stopping_ = stopping == 1;
  risk_rejections_ = restored_risk_rejections;
  gateway_rejections_ = restored_gateway_rejections;
  submission_failures_ = restored_submission_failures;
}

oms::Result GridStrategy::set_parameter(std::string_view name, std::int64_t value) {
  if (name == "quantity") {
    if (value <= 0 || value % params_.lot != 0) {
      return invalid_parameter("grid quantity must be positive and aligned to lot");
    }
    params_.quantity = value;
    return {};
  }
  if (name == "max_long" || name == "max_short") {
    if (!lot_aligned(value, params_.lot)) {
      return invalid_parameter("grid inventory limits must be nonnegative and aligned to lot");
    }
    if (name == "max_long") {
      params_.max_long = value;
    } else {
      params_.max_short = value;
    }
    return {};
  }
  if (name == "max_active_orders") {
    if (value <= 0 || static_cast<std::uint64_t>(value) > std::numeric_limits<std::size_t>::max() ||
        static_cast<std::uint64_t>(value) < orders_.size()) {
      return invalid_parameter("grid max_active_orders must be positive and cover active orders");
    }
    params_.max_active_orders = static_cast<std::size_t>(value);
    return {};
  }
  return invalid_parameter("unknown or immutable grid parameter");
}

}  // namespace strat
