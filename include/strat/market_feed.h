#pragma once
#pragma once

#include "market/distribution/shm_channel.h"
#include "market/event.h"
#include "market/mmap_journal.h"
#include "market/preprocess/book.h"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

namespace strat {

enum class FeedStatus : std::uint8_t { Event = 0, Empty = 1, End = 2, Error = 3 };

struct FeedFrame {
  FeedStatus status{FeedStatus::Empty};
  const md::MarketEvent* event{nullptr};
  const md::preprocess::L2Book* book{nullptr};
  std::string error;
};

struct FeedOptions {
  // 0 keeps the event's own scale. A non-zero value rescales prices/quantities
  // into one canonical unit shared with the OMS contract.
  std::uint32_t price_scale{0};
  std::uint32_t quantity_scale{0};
  std::size_t book_capacity{64};
};

// Market input boundary. The runtime does not care whether events arrive from
// the live shared-memory bus, a normalized journal, or a synthetic source.
class MarketFeed {
 public:
  virtual ~MarketFeed() = default;

  virtual FeedFrame next() = 0;
  virtual bool replay() const = 0;

  std::uint64_t skipped() const noexcept { return skipped_; }

 protected:
  std::uint64_t skipped_{0};
};

// Tails the normalized segmented journal written by market_data_feed. A
// finished or incomplete tail reports End.
class JournalFeed final : public MarketFeed {
 public:
  explicit JournalFeed(std::filesystem::path directory, FeedOptions options = {});

  FeedFrame next() override;
  bool replay() const override { return true; }

  std::uint64_t corrupt() const noexcept { return corrupt_; }

 private:
  FeedOptions options_;
  md::SegmentStreamReader reader_;
  md::preprocess::BookManager books_;
  md::MarketEvent current_{};
  std::uint64_t corrupt_{0};
};

// Reads the market_data_feed shared-memory distribution channel. Live mode
// reports Empty while idle; replay mode ends when the preloaded channel drains.
class ShmFeed final : public MarketFeed {
 public:
  ShmFeed(std::string name, FeedOptions options = {}, bool replay = false);

  FeedFrame next() override;
  bool replay() const override { return replay_; }

  std::uint64_t missed() const noexcept { return missed_; }
  std::uint64_t corrupt() const noexcept { return corrupt_; }

 private:
  FeedOptions options_;
  md::distribution::ShmChannelReader reader_;
  md::preprocess::BookManager books_;
  md::MarketEvent current_{};
  bool replay_{false};
  std::uint64_t missed_{0};
  std::uint64_t corrupt_{0};
};

// Deterministic in-memory feed used by the CLI demo and tests.
class SyntheticFeed final : public MarketFeed {
 public:
  SyntheticFeed(std::vector<md::MarketEvent> events, FeedOptions options = {});

  FeedFrame next() override;
  bool replay() const override { return true; }

 private:
  FeedOptions options_;
  std::vector<md::MarketEvent> events_;
  std::size_t next_{0};
  md::preprocess::BookManager books_;
  md::MarketEvent current_{};
};

}  // namespace strat
