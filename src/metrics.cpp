#include "strat/metrics.h"

#include <algorithm>

namespace strat {
namespace {

std::uint64_t percentile(const std::vector<std::uint64_t>& samples, std::size_t numerator,
                         std::size_t denominator) {
  const std::size_t count = samples.size();
  if (count == 0) {
    return 0;
  }
  const std::size_t rank = (count / denominator) * numerator +
                           ((count % denominator) * numerator + denominator - 1) / denominator;
  return samples[rank - 1];
}

}  // namespace

LatencyRecorder::LatencyRecorder(std::size_t capacity) { samples_.reserve(capacity); }

void LatencyRecorder::record(std::uint64_t latency_ns) noexcept {
  if (samples_.size() == samples_.capacity()) {
    ++dropped_;
    return;
  }
  samples_.push_back(latency_ns);
  total_ns_ += latency_ns;
}

LatencyStats LatencyRecorder::snapshot() {
  std::sort(samples_.begin(), samples_.end());
  LatencyStats result;
  result.count = samples_.size();
  result.dropped = dropped_;
  result.p50 = percentile(samples_, 1, 2);
  result.p99 = percentile(samples_, 99, 100);
  result.p999 = percentile(samples_, 999, 1000);
  result.max = samples_.empty() ? 0 : samples_.back();
  result.total_ns = total_ns_;
  return result;
}

void LatencyRecorder::clear() noexcept {
  samples_.clear();
  dropped_ = 0;
  total_ns_ = 0;
}

}  // namespace strat
