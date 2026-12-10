#include "strat/strategy.h"

#include "oms/oms.h"

#include <utility>

namespace strat {

const oms::OmsState& StrategyContext::state() const { return oms_->state(); }

const oms::Order* StrategyContext::find_order(std::string_view order_id) const {
  return oms_ == nullptr ? nullptr : oms_->find_order(order_id);
}

oms::Quantity StrategyContext::net_position() const noexcept {
  if (oms_ == nullptr) {
    return 0;
  }
  const auto& positions = oms_->state().account.positions;
  const auto found = positions.find(instrument_id_);
  if (found == positions.end()) {
    return 0;
  }
  return found->second.long_quantity() - found->second.short_quantity();
}

SubmitOutcome StrategyContext::submit(oms::NewOrderCommand command) {
  SubmitOutcome outcome;
  if (oms_ == nullptr) {
    outcome.result = oms::Result{oms::ErrorCode::InvalidState, oms::RiskReason::None, false,
                                 "strategy context is not bound to an OMS"};
    return outcome;
  }

  const std::uint64_t sequence = ++sequence_;
  const std::string prefix = run_id_ + ":" + strategy_id_;
  if (command.command_id.empty()) {
    command.command_id = prefix + ":c" + std::to_string(sequence);
  }
  if (command.order_id.empty()) {
    command.order_id = prefix + ":o" + std::to_string(sequence);
  }
  command.instrument_id = instrument_id_;
  command.owner_id = owner_id_;
  command.account_id = account_id_;
  command.strategy_id = strategy_id_;
  command.market_instrument_id = instrument_id_;
  command.timestamp_ns = now_ns_;

  ++submissions_;
  std::chrono::steady_clock::time_point submitted_at;
  if (submit_observer_) {
    submitted_at = std::chrono::steady_clock::now();
    submit_observer_(command.order_id, submitted_at, nullptr);
  }
  outcome.result = oms_->submit(command);
  if (submit_observer_) {
    submit_observer_(command.order_id, submitted_at, &outcome.result);
  }
  outcome.order_id = command.order_id;
  if (outcome.result.duplicate) {
    ++duplicate_commands_;
  }
  if (outcome.ok() && !outcome.result.duplicate) {
    ++orders_sent_;
  } else if (outcome.result.code == oms::ErrorCode::RiskRejected) {
    ++risk_rejections_;
  } else if (outcome.result.code == oms::ErrorCode::GatewayUnavailable) {
    ++gateway_failures_;
  }
  return outcome;
}

oms::Result StrategyContext::cancel(std::string order_id) {
  if (oms_ == nullptr) {
    return oms::Result{oms::ErrorCode::InvalidState, oms::RiskReason::None, false,
                       "strategy context is not bound to an OMS"};
  }
  oms::CancelOrderCommand command;
  command.command_id = run_id_ + ":" + strategy_id_ + ":x" + std::to_string(++sequence_);
  command.order_id = std::move(order_id);
  command.timestamp_ns = now_ns_;
  const oms::Result result = oms_->submit(command);
  if (result.duplicate) {
    ++duplicate_commands_;
  }
  return result;
}

}  // namespace strat
