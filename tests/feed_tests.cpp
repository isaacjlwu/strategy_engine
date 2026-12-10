#include "market/distribution/shm_channel.h"
#include "market/mmap_journal.h"
#include "strat/market_feed.h"

#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <string>
#include <unistd.h>
#include <vector>

namespace {

int failures = 0;

void check(bool condition, const char* message) {
  if (!condition) {
    std::fprintf(stderr, "FAIL: %s\n", message);
    ++failures;
  }
}

md::MarketEvent quote_event(std::uint64_t sequence, std::int64_t price,
                            std::uint32_t price_scale) {
  md::MarketEvent event{};
  event.protocol = md::Protocol::Custom;
  event.kind = md::EventKind::Quote;
  event.continuity = md::Continuity::Strict;
  event.session_state = md::SessionState::Streaming;
  event.source_id = 7;
  event.instrument_id = 2;
  event.price_scale = price_scale;
  event.quantity_scale = 1;
  event.local_sequence = sequence;
  event.exchange_time_ns = static_cast<std::int64_t>(sequence) * 1'000;
  event.receive_time_ns = event.exchange_time_ns + 10;
  event.last_price = price;
  event.depth = 2;
  event.bid_prices[0] = price - 1;
  event.bid_prices[1] = price - 2;
  event.ask_prices[0] = price + 1;
  event.ask_prices[1] = price + 2;
  event.bid_quantities[0] = 5;
  event.bid_quantities[1] = 6;
  event.ask_quantities[0] = 7;
  event.ask_quantities[1] = 8;
  event.upper_limit_price = price * 2;
  event.lower_limit_price = 1;
  return event;
}

void test_synthetic_rescale() {
  strat::FeedOptions options;
  options.price_scale = 10'000;
  std::vector<md::MarketEvent> events;
  events.push_back(quote_event(1, 12'345, 100));
  strat::SyntheticFeed feed(std::move(events), options);

  const strat::FeedFrame frame = feed.next();
  check(frame.status == strat::FeedStatus::Event, "synthetic event is delivered");
  check(frame.event != nullptr, "synthetic event pointer is set");
  if (frame.event != nullptr) {
    check(frame.event->last_price == 1'234'500, "price is rescaled to the target scale");
    check(frame.event->price_scale == 10'000, "event carries the normalized scale");
    check(frame.event->bid_prices[0] == 1'234'400, "book level is rescaled");
  }
  check(frame.book != nullptr, "book is built from the event");
  if (frame.book != nullptr) {
    check(frame.book->bids[0].price == 1'234'400, "book top uses normalized prices");
  }
  check(feed.next().status == strat::FeedStatus::End, "synthetic feed ends");
}

void test_inexact_scale_is_rejected() {
  strat::FeedOptions options;
  options.price_scale = 100;
  std::vector<md::MarketEvent> events;
  events.push_back(quote_event(1, 12'345, 10'000));
  strat::SyntheticFeed feed(std::move(events), options);

  check(feed.next().status == strat::FeedStatus::Error, "inexact rescale fails closed");
  check(feed.skipped() == 1, "rejected event is counted");
}

void test_journal_replay() {
  const std::filesystem::path directory =
      std::filesystem::temp_directory_path() /
      ("strat_feed_journal_" + std::to_string(static_cast<long>(::getpid())));
  std::filesystem::remove_all(directory);

  md::SegmentJournalOptions options;
  options.directory = directory;
  options.segment_bytes = md::kMmapSegmentMinBytes;
  {
    md::SegmentJournalWriter writer(options, md::SegmentStreamKind::Normalized, 7, 2);
    check(writer.ok(), "journal writer opens");
    check(writer.append_normalized(quote_event(1, 1'000, 1)), "first frame appended");
    check(writer.append_normalized(quote_event(2, 1'001, 1)), "second frame appended");
    check(writer.flush(), "journal flush succeeds");
    writer.close();
  }

  strat::JournalFeed feed(directory);
  const strat::FeedFrame first = feed.next();
  check(first.status == strat::FeedStatus::Event, "journal replays the first event");
  check(first.event != nullptr && first.event->last_price == 1'000, "first event price");
  const strat::FeedFrame second = feed.next();
  check(second.status == strat::FeedStatus::Event, "journal replays the second event");
  check(second.event != nullptr && second.event->last_price == 1'001, "second event price");
  check(feed.next().status == strat::FeedStatus::End, "journal feed ends after the last frame");
  check(feed.replay(), "journal feed reports replay mode");

  std::filesystem::remove_all(directory);
}

void test_shm_overrun_fails_closed() {
  const std::string name =
      "strat_feed_overrun_" + std::to_string(static_cast<long>(::getpid()));
  md::distribution::ShmChannelWriter writer(name, 2);
  strat::ShmFeed feed(name);
  check(writer.publish(quote_event(1, 2'000, 1)), "first overwrite-test event published");
  check(writer.publish(quote_event(2, 2'001, 1)), "second overwrite-test event published");
  check(writer.publish(quote_event(3, 2'002, 1)), "third overwrite-test event published");
  const strat::FeedFrame frame = feed.next();
  check(frame.status == strat::FeedStatus::Error, "SHM overrun is an error");
  check(feed.missed() == 2, "SHM overrun records both overwritten events");
}

void test_shm_channel() {
  const std::string name =
      "strat_feed_shm_" + std::to_string(static_cast<long>(::getpid()));
  md::distribution::ShmChannelWriter writer(name, 8);
  check(writer.publish(quote_event(1, 2'000, 1)), "first SHM event published");
  check(writer.publish(quote_event(2, 2'002, 1)), "second SHM event published");

  strat::ShmFeed feed(name);
  const strat::FeedFrame first = feed.next();
  check(first.status == strat::FeedStatus::Event, "SHM feed delivers the first event");
  check(first.event != nullptr && first.event->last_price == 2'000, "SHM event price");
  const strat::FeedFrame second = feed.next();
  check(second.status == strat::FeedStatus::Event, "SHM feed delivers the second event");
  check(feed.next().status == strat::FeedStatus::Empty, "idle SHM feed reports empty");
  check(!feed.replay(), "SHM feed is live");
}

}  // namespace

int main() {
  test_synthetic_rescale();
  test_inexact_scale_is_rejected();
  test_journal_replay();
  test_shm_channel();
  test_shm_overrun_fails_closed();
  if (failures != 0) {
    std::fprintf(stderr, "%d feed check(s) failed\n", failures);
    return 1;
  }
  std::printf("strategy feed tests passed\n");
  return 0;
}
