#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace strat {

using SteadyTimePoint = std::chrono::steady_clock::time_point;

struct LatencyStats {
  std::uint64_t count{0};
  std::uint64_t dropped{0};
  std::uint64_t p50{0};
  std::uint64_t p99{0};
  std::uint64_t p999{0};
  std::uint64_t max{0};
  std::uint64_t total_ns{0};
};

// Fixed-capacity, single-writer recorder. count and total_ns describe retained
// samples; dropped counts observations rejected after the capacity was reached.
class LatencyRecorder {
 public:
  explicit LatencyRecorder(std::size_t capacity = 0);

  // Never allocates or grows the sample buffer.
  void record(std::uint64_t latency_ns) noexcept;
  LatencyStats snapshot();
  void clear() noexcept;

  std::size_t capacity() const noexcept { return samples_.capacity(); }

 private:
  std::vector<std::uint64_t> samples_;
  std::uint64_t dropped_{0};
  std::uint64_t total_ns_{0};
};

}  // namespace strat
