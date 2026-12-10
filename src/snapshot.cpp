#include "strat/runtime.h"

#include "oms/journal.h"
#include "oms/oms.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace strat {
namespace {

constexpr std::uint64_t kFnvOffset = 1469598103934665603ULL;
constexpr std::uint64_t kFnvPrime = 1099511628211ULL;
constexpr std::uint64_t kSnapshotVersion = 1;

std::uint64_t hash_bytes(std::uint64_t hash, const void* data, std::size_t size) {
  const auto* bytes = static_cast<const std::byte*>(data);
  for (std::size_t index = 0; index < size; ++index) {
    hash ^= static_cast<unsigned char>(bytes[index]);
    hash *= kFnvPrime;
  }
  return hash;
}

std::uint64_t hash_string(std::uint64_t hash, std::string_view value) {
  hash = hash_bytes(hash, value.data(), value.size());
  const unsigned char delimiter = 0xff;
  return hash_bytes(hash, &delimiter, 1);
}

template <typename T>
std::uint64_t hash_integer(std::uint64_t hash, T value) {
  using Unsigned = std::make_unsigned_t<T>;
  const Unsigned converted = static_cast<Unsigned>(value);
  std::array<unsigned char, sizeof(T)> bytes{};
  for (std::size_t index = 0; index < bytes.size(); ++index) {
    bytes[index] = static_cast<unsigned char>(converted >> (index * 8));
  }
  return hash_bytes(hash, bytes.data(), bytes.size());
}

std::uint64_t hash_strategy(const std::vector<std::byte>& data) {
  return hash_bytes(kFnvOffset, data.data(), data.size());
}

std::vector<std::byte> read_bytes(const std::filesystem::path& path) {
  std::ifstream input(path, std::ios::binary | std::ios::ate);
  if (!input) {
    throw std::runtime_error("cannot open strategy snapshot: " + path.string());
  }
  const std::streamsize size = input.tellg();
  if (size < 0) {
    throw std::runtime_error("cannot determine strategy snapshot size");
  }
  std::vector<std::byte> data(static_cast<std::size_t>(size));
  input.seekg(0);
  if (size > 0 && !input.read(reinterpret_cast<char*>(data.data()), size)) {
    throw std::runtime_error("cannot read complete strategy snapshot");
  }
  return data;
}

void write_bytes(const std::filesystem::path& path, const std::vector<std::byte>& data) {
  std::ofstream output(path, std::ios::binary | std::ios::trunc);
  if (!output) {
    throw std::runtime_error("cannot create strategy snapshot: " + path.string());
  }
  if (!data.empty()) {
    output.write(reinterpret_cast<const char*>(data.data()),
                 static_cast<std::streamsize>(data.size()));
  }
  output.flush();
  if (!output) {
    throw std::runtime_error("cannot write complete strategy snapshot");
  }
}

struct Manifest {
  std::string run_id;
  std::uint64_t sequence{0};
  std::int64_t last_market_sequence{-1};
  oms::TimeNs last_event_time{0};
  std::uint64_t oms_hash{0};
  std::uint64_t strategy_hash{0};
  std::uint64_t config_hash{0};
};

std::uint64_t parse_u64(std::string_view text, std::string_view key) {
  std::size_t consumed = 0;
  const std::string value(text);
  const auto parsed = std::stoull(value, &consumed, 10);
  if (consumed != value.size()) {
    throw std::runtime_error("invalid snapshot integer for " + std::string(key));
  }
  return parsed;
}

std::int64_t parse_i64(std::string_view text, std::string_view key) {
  std::size_t consumed = 0;
  const std::string value(text);
  const auto parsed = std::stoll(value, &consumed, 10);
  if (consumed != value.size()) {
    throw std::runtime_error("invalid snapshot integer for " + std::string(key));
  }
  return parsed;
}

Manifest read_manifest(const std::filesystem::path& path, std::uint64_t& version) {
  std::ifstream input(path);
  if (!input) {
    throw std::runtime_error("cannot open engine manifest: " + path.string());
  }
  Manifest manifest;
  std::array<bool, 8> present{};
  std::string line;
  while (std::getline(input, line)) {
    if (line.empty()) {
      continue;
    }
    const auto separator = line.find('=');
    if (separator == std::string::npos) {
      throw std::runtime_error("malformed engine manifest line");
    }
    const std::string_view key(line.data(), separator);
    const std::string_view value(line.data() + separator + 1, line.size() - separator - 1);
    std::size_t slot = 0;
    if (key == "format") {
      version = parse_u64(value, key);
      slot = 0;
    } else if (key == "run_id") {
      manifest.run_id = value;
      slot = 1;
    } else if (key == "sequence") {
      manifest.sequence = parse_u64(value, key);
      slot = 2;
    } else if (key == "last_market_sequence") {
      manifest.last_market_sequence = parse_i64(value, key);
      slot = 3;
    } else if (key == "last_event_time") {
      manifest.last_event_time = parse_i64(value, key);
      slot = 4;
    } else if (key == "oms_hash") {
      manifest.oms_hash = parse_u64(value, key);
      slot = 5;
    } else if (key == "strategy_hash") {
      manifest.strategy_hash = parse_u64(value, key);
      slot = 6;
    } else if (key == "config_hash") {
      manifest.config_hash = parse_u64(value, key);
      slot = 7;
    } else {
      throw std::runtime_error("unknown engine manifest key: " + std::string(key));
    }
    if (present[slot]) {
      throw std::runtime_error("duplicate engine manifest key: " + std::string(key));
    }
    present[slot] = true;
  }
  for (const bool set : present) {
    if (!set) {
      throw std::runtime_error("engine manifest is incomplete");
    }
  }
  return manifest;
}

void replace_file(const std::filesystem::path& temporary, const std::filesystem::path& target) {
  std::filesystem::rename(temporary, target);
}

}  // namespace

std::uint64_t Runtime::config_fingerprint() const {
  std::uint64_t hash = kFnvOffset;
  for (const std::string* value : {&config_.instrument_id, &config_.strategy_id, &config_.owner_id,
                                   &config_.account_id, &config_.run_id}) {
    hash = hash_string(hash, *value);
  }
  hash = hash_integer(hash, config_.market_instrument_id);
  hash = hash_integer(hash, config_.source_id);
  hash = hash_integer(hash, config_.bar_period_ns);
  hash = hash_integer(hash, config_.instrument.tick_size);
  hash = hash_integer(hash, config_.instrument.lot_size);
  hash = hash_integer(hash, config_.instrument.reference_price);
  hash = hash_integer(hash, config_.instrument.lower_limit);
  hash = hash_integer(hash, config_.instrument.upper_limit);
  hash = hash_integer(hash, config_.instrument.volume_multiple);
  hash = hash_integer(hash, config_.risk.max_order_quantity);
  hash = hash_integer(hash, config_.risk.max_order_notional);
  hash = hash_integer(hash, static_cast<std::uint8_t>(config_.risk.allow_short));
  hash = hash_integer(hash, static_cast<std::uint8_t>(config_.risk.allow_replay_market));
  return hash;
}

void Runtime::restore_snapshot() {
  std::uint64_t version = 0;
  const Manifest manifest = read_manifest(config_.snapshot_directory / "engine.manifest", version);
  if (version != kSnapshotVersion || manifest.run_id != config_.run_id ||
      manifest.config_hash != config_fingerprint()) {
    throw std::runtime_error("engine snapshot version, run id, or configuration does not match");
  }
  const auto strategy_data = read_bytes(config_.snapshot_directory / "strategy.snapshot");
  if (hash_strategy(strategy_data) != manifest.strategy_hash) {
    throw std::runtime_error("strategy snapshot hash does not match the manifest");
  }
  const oms::OmsState saved_oms =
      oms::read_snapshot(config_.snapshot_directory / "oms.snapshot");
  if (oms::state_hash(saved_oms) != manifest.oms_hash) {
    throw std::runtime_error("OMS snapshot hash does not match the manifest");
  }

  // The recovered OMS may already include a valid journal suffix. Reconcile its
  // current state before restoring strategy intents, so missing external orders
  // cannot be resubmitted as if they were still live.
  oms_->reconcile_with_gateway();
  strategy_->restore_snapshot(strategy_data);
  context_.restore_sequence(manifest.sequence);
  last_market_sequence_ = manifest.last_market_sequence;
  last_event_time_ = manifest.last_event_time;
}

void Runtime::save_snapshot() {
  if (config_.snapshot_directory.empty()) {
    throw std::invalid_argument("snapshot directory is empty");
  }
  (void)pump_reports();
  oms_->flush();
  const std::vector<std::byte> strategy_data = strategy_->capture_snapshot();
  std::filesystem::create_directories(config_.snapshot_directory);
  const auto oms_path = config_.snapshot_directory / "oms.snapshot";
  const auto strategy_path = config_.snapshot_directory / "strategy.snapshot";
  const auto manifest_path = config_.snapshot_directory / "engine.manifest";
  const auto oms_tmp = oms_path.string() + ".tmp";
  const auto strategy_tmp = strategy_path.string() + ".tmp";
  const auto manifest_tmp = manifest_path.string() + ".tmp";

  write_bytes(strategy_tmp, strategy_data);
  oms::write_snapshot(oms_tmp, oms_->state());
  {
    std::ofstream output(manifest_tmp, std::ios::trunc);
    if (!output) {
      throw std::runtime_error("cannot create engine manifest");
    }
    output << "format=" << kSnapshotVersion << '\n'
           << "run_id=" << config_.run_id << '\n'
           << "sequence=" << context_.sequence_ << '\n'
           << "last_market_sequence=" << last_market_sequence_ << '\n'
           << "last_event_time=" << last_event_time_ << '\n'
           << "oms_hash=" << oms_->hash() << '\n'
           << "strategy_hash=" << hash_strategy(strategy_data) << '\n'
           << "config_hash=" << config_fingerprint() << '\n';
    output.flush();
    if (!output) {
      throw std::runtime_error("cannot write complete engine manifest");
    }
  }
  replace_file(strategy_tmp, strategy_path);
  replace_file(oms_tmp, oms_path);
  replace_file(manifest_tmp, manifest_path);
}

}  // namespace strat
