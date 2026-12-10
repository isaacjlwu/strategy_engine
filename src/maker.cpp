#include "strat/strategies.h"

#include <string>

namespace strat {
namespace {

bool retires(const std::string& order_id, const oms::ExecutionReport& report) {
  if (order_id.empty() || report.order_id != order_id) {
    return false;
  }
  return report.type == oms::ReportType::Canceled || report.type == oms::ReportType::Rejected ||
         (report.type == oms::ReportType::Trade && report.leaves_quantity == 0);
}

}  // namespace

void MakerStrategy::on_report(const oms::ExecutionReport& report, StrategyContext& /*context*/) {
  if (retires(buy_order_, report)) {
    buy_order_.clear();
  }
  if (retires(sell_order_, report)) {
    sell_order_.clear();
  }
}

void MakerStrategy::on_market(const MarketView& view, StrategyContext& context) {
  if (!view.two_sided() || params_.tick <= 0 || params_.quantity <= 0) {
    return;
  }
  const oms::Price best_bid = view.bid();
  const oms::Price best_ask = view.ask();
  if (best_bid <= 0 || best_ask <= 0) {
    return;
  }

  auto prune = [&context](std::string& order_id) {
    if (order_id.empty()) {
      return;
    }
    const oms::Order* order = context.find_order(order_id);
    if (order == nullptr || oms::terminal(order->status)) {
      order_id.clear();
    }
  };
  prune(buy_order_);
  prune(sell_order_);

  // quote at the touch; edge_ticks steps each side inside the spread.
  const oms::Price improve = params_.edge_ticks * params_.tick;
  oms::Price target_bid = best_bid + improve;
  oms::Price target_ask = best_ask - improve;
  if (target_bid >= best_ask) {
    target_bid = best_ask - params_.tick;
  }
  if (target_ask <= best_bid) {
    target_ask = best_bid + params_.tick;
  }
  if (target_bid <= 0 || target_ask <= target_bid) {
    return;
  }

  const oms::Quantity inventory = context.net_position();
  const bool want_buy = inventory < params_.max_inventory;
  const bool want_sell = inventory > -params_.max_inventory;
  const oms::Order* buy = buy_order_.empty() ? nullptr : context.find_order(buy_order_);
  const oms::Order* sell = sell_order_.empty() ? nullptr : context.find_order(sell_order_);

  // One cancel or one new order per event keeps the order/risk state easy to
  // audit and avoids a cancel/replace burst during fast books.
  if (!buy_order_.empty() &&
      (!want_buy || (buy != nullptr && buy->command.price != target_bid))) {
    (void)context.cancel(buy_order_);
    buy_order_.clear();
    return;
  }
  if (!sell_order_.empty() &&
      (!want_sell || (sell != nullptr && sell->command.price != target_ask))) {
    (void)context.cancel(sell_order_);
    sell_order_.clear();
    return;
  }

  if (want_buy && buy_order_.empty()) {
    oms::NewOrderCommand command;
    command.instrument_id = std::string(context.instrument_id());
    command.side = oms::Side::Buy;
    command.price = target_bid;
    command.quantity = params_.quantity;
    command.offset = oms::Offset::Open;
    const SubmitOutcome outcome = context.submit(command);
    if (outcome.ok()) {
      buy_order_ = outcome.order_id;
    }
    return;
  }
  if (want_sell && sell_order_.empty()) {
    oms::NewOrderCommand command;
    command.instrument_id = std::string(context.instrument_id());
    command.side = oms::Side::Sell;
    command.price = target_ask;
    command.quantity = params_.quantity;
    command.offset = oms::Offset::Open;
    const SubmitOutcome outcome = context.submit(command);
    if (outcome.ok()) {
      sell_order_ = outcome.order_id;
    }
  }
}

}  // namespace strat
