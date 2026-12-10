#include "strat/market_feed.h"

#include <cstring>
#include <limits>
#include <utility>

namespace strat {
namespace {

// Rescales an integer value between two fixed-point scales. Inexact results are
// rejected instead of silently rounded, so a strategy never quotes a price the
// upstream never published.
bool rescale(std::int64_t& value, std::uint32_t from, std::uint32_t to) noexcept {
  if (value == 0 || from == to) {
    return true;
  }
  if (from == 0 || to == 0) {
    return false;
  }
  const std::int64_t multiplier = static_cast<std::int64_t>(to);
  const std::int64_t divisor = static_cast<std::int64_t>(from);
  if (value > std::numeric_limits<std::int64_t>::max() / multiplier ||
      value < std::numeric_limits<std::int64_t>::min() / multiplier) {
    return false;
  }
  const std::int64_t scaled = value * multiplier;
  if (scaled % divisor != 0) {
    return false;
  }
  value = scaled / divisor;
  return true;
}

bool normalize_event(md::MarketEvent& event, const FeedOptions& options) {
  if (event.price_scale == 0 || event.quantity_scale == 0) {
    return false;
  }
  const std::uint32_t price_scale =
      options.price_scale == 0 ? event.price_scale : options.price_scale;
  const std::uint32_t quantity_scale =
      options.quantity_scale == 0 ? event.quantity_scale : options.quantity_scale;
  const std::uint32_t source_price_scale = event.price_scale;
  const std::uint32_t source_quantity_scale = event.quantity_scale;

  bool ok = true;
  ok = rescale(event.last_price, source_price_scale, price_scale) && ok;
  ok = rescale(event.open_price, source_price_scale, price_scale) && ok;
  ok = rescale(event.high_price, source_price_scale, price_scale) && ok;
  ok = rescale(event.low_price, source_price_scale, price_scale) && ok;
  ok = rescale(event.pre_close_price, source_price_scale, price_scale) && ok;
  ok = rescale(event.upper_limit_price, source_price_scale, price_scale) && ok;
  ok = rescale(event.lower_limit_price, source_price_scale, price_scale) && ok;
  ok = rescale(event.trade_price, source_price_scale, price_scale) && ok;
  ok = rescale(event.order_price, source_price_scale, price_scale) && ok;
  for (std::size_t index = 0; index < md::kMaxDepth; ++index) {
    ok = rescale(event.bid_prices[index], source_price_scale, price_scale) && ok;
    ok = rescale(event.ask_prices[index], source_price_scale, price_scale) && ok;
    ok = rescale(event.bid_quantities[index], source_quantity_scale, quantity_scale) && ok;
    ok = rescale(event.ask_quantities[index], source_quantity_scale, quantity_scale) && ok;
  }
  for (std::size_t index = 0; index < event.queue_volumes.size(); ++index) {
    ok = rescale(event.queue_volumes[index], source_quantity_scale, quantity_scale) && ok;
  }
  ok = rescale(event.trade_quantity, source_quantity_scale, quantity_scale) && ok;
  ok = rescale(event.order_quantity, source_quantity_scale, quantity_scale) && ok;
  ok = rescale(event.total_volume, source_quantity_scale, quantity_scale) && ok;
  ok = rescale(event.open_interest, source_quantity_scale, quantity_scale) && ok;
  if (!ok) {
    return false;
  }
  event.price_scale = price_scale;
  event.quantity_scale = quantity_scale;
  return true;
}

FeedFrame error_frame(std::string message) {
  FeedFrame frame;
  frame.status = FeedStatus::Error;
  frame.error = std::move(message);
  return frame;
}

FeedFrame normalized_frame(md::MarketEvent event, const FeedOptions& options,
                           md::preprocess::BookManager& books, md::MarketEvent& current,
                           std::uint64_t& skipped) {
  if (!normalize_event(event, options)) {
    ++skipped;
    return error_frame("market event cannot be represented at the configured scale");
  }
  current = event;
  const auto update = books.apply(current);
  if (!update) {
    return error_frame("market book update failed with code " +
                       std::to_string(static_cast<unsigned>(update.error)));
  }
  FeedFrame frame;
  frame.status = FeedStatus::Event;
  frame.event = &current;
  frame.book = books.find(current.instrument_id, current.source_id);
  return frame;
}

}  // namespace

JournalFeed::JournalFeed(std::filesystem::path directory, FeedOptions options)
    : options_(options),
      reader_(std::move(directory), md::SegmentStreamKind::Normalized),
      books_(options_.book_capacity) {}

FeedFrame JournalFeed::next() {
  for (;;) {
    const md::SegmentReadResult reading = reader_.next();
    if (reading.status == md::SegmentReadStatus::Ok) {
      if (reading.frame.header.capture_kind !=
              static_cast<std::uint8_t>(md::SegmentCaptureKind::Normalized) ||
          reading.frame.payload.size() != sizeof(md::MarketEvent)) {
        ++corrupt_;
        return error_frame("normalized frame has an unexpected payload");
      }
      md::MarketEvent event{};
      std::memcpy(&event, reading.frame.payload.data(), sizeof(event));
      return normalized_frame(event, options_, books_, current_, skipped_);
    }
    if (reading.status == md::SegmentReadStatus::Empty ||
        reading.status == md::SegmentReadStatus::End) {
      FeedFrame frame;
      frame.status = FeedStatus::End;
      return frame;
    }
    if (reading.status == md::SegmentReadStatus::Incomplete) {
      ++corrupt_;
      return error_frame(reading.error.empty() ? "incomplete normalized journal tail" : reading.error);
    }
    ++corrupt_;
    return error_frame(reading.error.empty() ? "corrupt normalized frame" : reading.error);
  }
}

ShmFeed::ShmFeed(std::string name, FeedOptions options, bool replay)
    : options_(options), reader_(name), books_(options_.book_capacity), replay_(replay) {}

FeedFrame ShmFeed::next() {
  for (;;) {
    md::MarketEvent event{};
    const md::distribution::ShmReadResult reading = reader_.read(event);
    if (reading.status == md::distribution::ShmReadStatus::Overrun) {
      missed_ += reading.missed_events;
      return error_frame("shared-memory market channel overrun");
    }
    if (reading.status == md::distribution::ShmReadStatus::Ok) {
      return normalized_frame(event, options_, books_, current_, skipped_);
    }
    if (reading.status == md::distribution::ShmReadStatus::Empty) {
      FeedFrame frame;
      frame.status = replay_ ? FeedStatus::End : FeedStatus::Empty;
      return frame;
    }
    ++corrupt_;
    return error_frame("corrupt shared-memory market slot");
  }
}

SyntheticFeed::SyntheticFeed(std::vector<md::MarketEvent> events, FeedOptions options)
    : options_(options), events_(std::move(events)), books_(options_.book_capacity) {}

FeedFrame SyntheticFeed::next() {
  for (;;) {
    if (next_ >= events_.size()) {
      FeedFrame frame;
      frame.status = FeedStatus::End;
      return frame;
    }
    current_ = events_[next_++];
    return normalized_frame(current_, options_, books_, current_, skipped_);
  }
}

}  // namespace strat
