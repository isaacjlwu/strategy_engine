#include "market/distribution/legacy_dispatcher.h"
#include "market/ingest/custom_protocol.h"
#include "market/ingest/custom_tcp.h"
#include "oms/domain.h"
#include "oms/gateway.h"
#include "oms/oms.h"
#include "oms/risk.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <new>
#include <sched.h>
#include <signal.h>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <sys/mman.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include <vector>

namespace {

constexpr std::size_t kRingCapacity = 1U << 16;
constexpr std::uint64_t kSentinel = std::numeric_limits<std::uint64_t>::max();
constexpr std::int64_t kNanosPerSecond = 1'000'000'000LL;

static_assert((kRingCapacity & (kRingCapacity - 1)) == 0,
              "ring capacity must be a power of two");

enum class Mode : std::uint8_t { Synthetic, K2o };

struct Config {
  Mode mode{Mode::Synthetic};
  std::size_t events{1'000'000};
};

struct TimeBase {
  std::int64_t system_ns{0};
  std::int64_t steady_ns{0};
};

std::int64_t clock_ns(clockid_t clock_id) {
  timespec value{};
  clock_gettime(clock_id, &value);
  return static_cast<std::int64_t>(value.tv_sec) * kNanosPerSecond + value.tv_nsec;
}

std::int64_t unified_now_ns(const TimeBase& base) {
  return base.system_ns + clock_ns(CLOCK_MONOTONIC) - base.steady_ns;
}

void pin_cpu(int cpu) {
#if defined(__linux__)
  cpu_set_t set;
  CPU_ZERO(&set);
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wsign-conversion"
  CPU_SET(cpu, &set);
#pragma GCC diagnostic pop
  (void)sched_setaffinity(0, sizeof(set), &set);
#else
  (void)cpu;
#endif
}

inline void cpu_relax() {
#if defined(__x86_64__) || defined(__i386__)
  __builtin_ia32_pause();
#else
  std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

template <typename T>
struct SpscRing {
  SpscRing() : head(0), tail(0) {}

  bool push(const T& value) {
    const std::uint64_t current_head = head.load(std::memory_order_relaxed);
    const std::uint64_t current_tail = tail.load(std::memory_order_acquire);
    if (current_head - current_tail >= kRingCapacity) {
      return false;
    }
    slots[current_head & (kRingCapacity - 1)] = value;
    head.store(current_head + 1, std::memory_order_release);
    return true;
  }

  bool pop(T& value) {
    const std::uint64_t current_tail = tail.load(std::memory_order_relaxed);
    const std::uint64_t current_head = head.load(std::memory_order_acquire);
    if (current_tail == current_head) {
      return false;
    }
    value = slots[current_tail & (kRingCapacity - 1)];
    tail.store(current_tail + 1, std::memory_order_release);
    return true;
  }

  std::atomic<std::uint64_t> head;
  std::atomic<std::uint64_t> tail;
  T slots[kRingCapacity];
};

struct MarketMessage {
  std::uint64_t sequence{0};
  std::int64_t kernel_receive_ns{0};
  std::int64_t price{0};
};

struct OrderMessage {
  std::uint64_t sequence{0};
  std::int64_t kernel_receive_ns{0};
  std::int64_t price{0};
  std::int64_t quantity{0};
  std::uint32_t side{0};
  char order_id[48]{};
  char command_id[48]{};
};

struct SharedState {
  SpscRing<MarketMessage> market;
  SpscRing<OrderMessage> orders;
  SpscRing<std::uint64_t> completed;
  std::atomic<int> failed{0};
  TimeBase time_base{};
  md::custom::DecodeStats decode_stats{};
  std::uint64_t missing_kernel_timestamps{0};
  std::uint64_t dispatcher_delivered{0};
  std::uint64_t dispatcher_drained{0};
  std::uint64_t dispatcher_dropped{0};
  std::uint64_t dispatcher_disconnected{0};
};

SharedState* create_shared() {
  void* memory = mmap(nullptr, sizeof(SharedState), PROT_READ | PROT_WRITE,
                      MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  if (memory == MAP_FAILED) {
    return nullptr;
  }
  return new (memory) SharedState();
}

void destroy_shared(SharedState* shared) {
  if (shared != nullptr) {
    shared->~SharedState();
    munmap(shared, sizeof(SharedState));
  }
}

bool failed(const SharedState& shared) {
  return shared.failed.load(std::memory_order_acquire) != 0;
}

int fail(SharedState& shared, const char* message) {
  shared.failed.store(1, std::memory_order_release);
  std::fprintf(stderr, "%s\n", message);
  return 1;
}

int feed_synthetic(SharedState& shared, std::size_t events) {
  for (std::size_t index = 0; index < events; ++index) {
    MarketMessage message{};
    message.sequence = static_cast<std::uint64_t>(index + 1);
    message.kernel_receive_ns = unified_now_ns(shared.time_base);
    message.price = 1'000;
    while (!shared.market.push(message)) {
      if (failed(shared)) {
        return 1;
      }
      cpu_relax();
    }
    std::uint64_t completed_sequence = 0;
    while (!shared.completed.pop(completed_sequence)) {
      if (failed(shared)) {
        return 1;
      }
      cpu_relax();
    }
    if (completed_sequence != message.sequence) {
      return fail(shared, "synthetic completion sequence mismatch");
    }
  }
  MarketMessage end{};
  end.sequence = kSentinel;
  end.kernel_receive_ns = unified_now_ns(shared.time_base);
  while (!shared.market.push(end)) {
    if (failed(shared)) {
      return 1;
    }
    cpu_relax();
  }
  return 0;
}

md::MarketEvent make_trade(std::uint64_t sequence) {
  md::MarketEvent event{};
  event.kind = md::EventKind::Trade;
  event.continuity = md::Continuity::Strict;
  event.instrument_id = 1;
  event.channel_id = 17;
  event.price_scale = 10'000;
  event.quantity_scale = 1;
  event.local_sequence = sequence;
  event.source_sequence = static_cast<std::int64_t>(sequence);
  event.exchange_time_ns = static_cast<std::int64_t>(sequence);
  event.send_mono_ns = clock_ns(CLOCK_MONOTONIC);
  event.side = md::Side::Buy;
  event.trade_price = 1'000;
  event.trade_quantity = 1;
  event.last_price = event.trade_price;
  return event;
}

std::uint64_t invalid_decode_frames(const md::custom::DecodeStats& stats) {
  return stats.invalid_magic + stats.invalid_version + stats.invalid_type +
         stats.invalid_length + stats.invalid_field + stats.invalid_crc;
}

void feed_k2o_io(SharedState& shared, md::custom::CustomTcpServer& server,
                 md::Dispatcher& dispatcher, std::size_t events) {
  try {
    md::custom::CustomDecoder decoder;
    std::array<std::uint8_t, md::custom::kMaxFrameSize> buffer{};
    std::size_t decoded_count = 0;
    std::int64_t pending_kernel_receive_ns = 0;
    auto no_progress_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);

    while (decoded_count < events && !failed(shared)) {
      std::int64_t kernel_receive_ns = 0;
      const auto received =
          server.receive(buffer.data(), buffer.size(), 50, &kernel_receive_ns);
      if (received < 0) {
        throw std::runtime_error("TCP receive failed: " + server.last_error());
      }
      if (received == 0) {
        if (std::chrono::steady_clock::now() >= no_progress_deadline) {
          throw std::runtime_error("TCP receive made no progress for 10 seconds");
        }
        continue;
      }
      no_progress_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
      if (kernel_receive_ns <= 0) {
        ++shared.missing_kernel_timestamps;
        throw std::runtime_error("TCP packet has no SO_TIMESTAMPNS timestamp");
      }
      if (pending_kernel_receive_ns == 0) {
        pending_kernel_receive_ns = kernel_receive_ns;
      }

      std::size_t emitted = 0;
      decoder.feed(buffer.data(), static_cast<std::size_t>(received),
                   [&](const md::custom::DecodedFrame& decoded) {
                     if (emitted != 0) {
                       throw std::runtime_error("single-inflight receive emitted multiple frames");
                     }
                     ++emitted;
                     if (decoded.status != md::custom::DecodeStatus::Ok ||
                         decoded.frame.type != md::custom::MessageType::Trade ||
                         decoded.frame.sequence != decoded_count + 1 ||
                         decoded.frame.event.source_sequence !=
                             static_cast<std::int64_t>(decoded.frame.sequence)) {
                       throw std::runtime_error("decoded frame is not the expected new Trade");
                     }
                     md::MarketEvent event = decoded.frame.event;
                     event.local_sequence = decoded.frame.sequence;
                     event.receive_time_ns = pending_kernel_receive_ns;
                     const auto report = dispatcher.publish(event);
                     if (report.matched != 1 || report.delivered != 1 || report.dropped != 0 ||
                         report.disconnected != 0) {
                       throw std::runtime_error("TCP dispatcher did not deliver exactly one event");
                     }
                     pending_kernel_receive_ns = 0;
                     ++decoded_count;
                   });
    }

    const auto& stats = decoder.stats();
    if (failed(shared)) {
      return;
    }
    if (decoded_count != events || stats.decoded_frames != events ||
        stats.trade_frames != events || stats.duplicate_frames != 0 || stats.gap_frames != 0 ||
        invalid_decode_frames(stats) != 0 || decoder.buffered_bytes() != 0 ||
        pending_kernel_receive_ns != 0) {
      throw std::runtime_error("TCP decode completeness verification failed");
    }
    shared.decode_stats = stats;
  } catch (const std::exception& error) {
    shared.failed.store(1, std::memory_order_release);
    std::fprintf(stderr, "K2O feed I/O failed: %s\n", error.what());
  } catch (...) {
    shared.failed.store(1, std::memory_order_release);
    std::fprintf(stderr, "K2O feed I/O failed with an unknown error\n");
  }
}

int feed_k2o(SharedState& shared, std::size_t events,
             md::custom::CustomTcpServer& server) {
  md::Dispatcher dispatcher;
  const auto subscriber =
      dispatcher.subscribe({kRingCapacity, md::OverflowPolicy::DISCONNECT_SLOW, {}});
  std::thread io;

  try {
    io = std::thread([&] { feed_k2o_io(shared, server, dispatcher, events); });
    std::size_t consumed = 0;
    while (consumed < events) {
      md::MarketEvent event{};
      if (!dispatcher.drain_one(subscriber, event)) {
        if (failed(shared)) {
          throw std::runtime_error("K2O feed I/O failed");
        }
        cpu_relax();
        continue;
      }
      if (event.local_sequence != consumed + 1 || event.receive_time_ns <= 0 ||
          event.trade_price <= 0) {
        throw std::runtime_error("K2O normalized event verification failed");
      }

      MarketMessage message{};
      message.sequence = event.local_sequence;
      message.kernel_receive_ns = event.receive_time_ns;
      message.price = event.trade_price;
      while (!shared.market.push(message)) {
        if (failed(shared)) {
          throw std::runtime_error("K2O market queue failed");
        }
        cpu_relax();
      }

      std::uint64_t completed_sequence = 0;
      while (!shared.completed.pop(completed_sequence)) {
        if (failed(shared)) {
          throw std::runtime_error("K2O completion queue failed");
        }
        cpu_relax();
      }
      if (completed_sequence != message.sequence) {
        throw std::runtime_error("K2O completion sequence mismatch");
      }
      ++consumed;
    }

    io.join();
    if (failed(shared)) {
      throw std::runtime_error("K2O feed I/O failed after the final event");
    }
    const auto stats = dispatcher.stats(subscriber);
    shared.dispatcher_delivered = stats.delivered;
    shared.dispatcher_drained = stats.drained;
    shared.dispatcher_dropped = stats.dropped;
    shared.dispatcher_disconnected = stats.disconnected;
    if (!stats.active || stats.delivered != events || stats.drained != events ||
        stats.dropped != 0 || stats.disconnected != 0 || stats.pending != 0) {
      throw std::runtime_error("K2O dispatcher completeness verification failed");
    }

    MarketMessage end{};
    end.sequence = kSentinel;
    while (!shared.market.push(end)) {
      if (failed(shared)) {
        throw std::runtime_error("K2O sentinel publication failed");
      }
      cpu_relax();
    }
    return 0;
  } catch (const std::exception& error) {
    shared.failed.store(1, std::memory_order_release);
    server.stop();
    if (io.joinable()) {
      io.join();
    }
    std::fprintf(stderr, "K2O feed failed: %s\n", error.what());
    return 1;
  } catch (...) {
    shared.failed.store(1, std::memory_order_release);
    server.stop();
    if (io.joinable()) {
      io.join();
    }
    std::fprintf(stderr, "K2O feed failed with an unknown error\n");
    return 1;
  }
}

int feed_process(SharedState& shared, const Config& config,
                 md::custom::CustomTcpServer* server) {
  pin_cpu(2);
  try {
    return config.mode == Mode::Synthetic ? feed_synthetic(shared, config.events)
                                          : feed_k2o(shared, config.events, *server);
  } catch (const std::exception& error) {
    return fail(shared, error.what());
  } catch (...) {
    return fail(shared, "feed process failed with an unknown error");
  }
}

int strategy_process(SharedState& shared) {
  pin_cpu(3);
  for (;;) {
    MarketMessage market{};
    while (!shared.market.pop(market)) {
      if (failed(shared)) {
        return 1;
      }
      cpu_relax();
    }
    if (market.sequence == kSentinel) {
      OrderMessage end{};
      end.sequence = kSentinel;
      while (!shared.orders.push(end)) {
        if (failed(shared)) {
          return 1;
        }
        cpu_relax();
      }
      return 0;
    }
    if (market.price <= 0 || market.kernel_receive_ns <= 0) {
      return fail(shared, "strategy received an invalid market event");
    }

    OrderMessage order{};
    order.sequence = market.sequence;
    order.kernel_receive_ns = market.kernel_receive_ns;
    order.price = market.price;
    order.quantity = 1;
    order.side = static_cast<std::uint32_t>(oms::Side::Buy);
    std::snprintf(order.order_id, sizeof(order.order_id), "mp-o-%llu",
                  static_cast<unsigned long long>(market.sequence));
    std::snprintf(order.command_id, sizeof(order.command_id), "mp-c-%llu",
                  static_cast<unsigned long long>(market.sequence));
    while (!shared.orders.push(order)) {
      if (failed(shared)) {
        return 1;
      }
      cpu_relax();
    }
  }
}

std::uint64_t percentile(const std::vector<std::uint64_t>& sorted, std::size_t per_mille) {
  if (sorted.empty()) {
    return 0;
  }
  const std::size_t index = std::min(sorted.size() - 1, sorted.size() * per_mille / 1000);
  return sorted[index];
}

std::uint64_t mean_latency(const std::vector<std::uint64_t>& samples) {
  if (samples.empty()) {
    return 0;
  }
  std::uint64_t total = 0;
  for (const std::uint64_t value : samples) {
    total += value;
  }
  return total / samples.size();
}

void print_result(const SharedState& shared, const Config& config,
                  const std::vector<std::uint64_t>& samples, std::int64_t elapsed_ns,
                  std::size_t errors) {
  const double seconds = static_cast<double>(elapsed_ns) / 1e9;
  const double throughput = seconds > 0 ? static_cast<double>(samples.size()) / seconds : 0.0;
  const std::size_t dropped = samples.size() < config.events ? config.events - samples.size() : 0;
  std::ostringstream output;
  output << "{\"schema\":\""
         << (config.mode == Mode::Synthetic ? "multiprocess_t2o/v1" : "multiprocess_k2o/v1")
         << "\",\"events\":" << config.events << ",\"orders\":" << samples.size()
         << ",\"samples\":" << samples.size() << ",\"errors\":" << errors
         << ",\"dropped\":" << dropped << ",\"p50_ns\":" << percentile(samples, 500)
         << ",\"p99_ns\":" << percentile(samples, 990)
         << ",\"p999_ns\":" << percentile(samples, 999)
         << ",\"max_ns\":" << (samples.empty() ? 0 : samples.back())
         << ",\"mean_ns\":" << mean_latency(samples) << ",\"throughput_per_s\":" << throughput
         << ",\"elapsed_ns\":" << elapsed_ns;
  if (config.mode == Mode::K2o) {
    const auto& stats = shared.decode_stats;
    output << ",\"transport\":\"IPv4_loopback_CustomTcp\""
           << ",\"kernel_receive_time_source\":\"SO_TIMESTAMPNS\""
           << ",\"clock\":\"CLOCK_REALTIME\""
           << ",\"start\":\"kernel_receive_ns\""
           << ",\"end\":\"oms_submit_return\""
           << ",\"missing_kernel_timestamps\":" << shared.missing_kernel_timestamps
           << ",\"decoded_frames\":" << stats.decoded_frames
           << ",\"duplicate_frames\":" << stats.duplicate_frames
           << ",\"gap_frames\":" << stats.gap_frames
           << ",\"invalid_frames\":" << invalid_decode_frames(stats)
           << ",\"dispatcher_delivered\":" << shared.dispatcher_delivered
           << ",\"dispatcher_drained\":" << shared.dispatcher_drained
           << ",\"dispatcher_dropped\":" << shared.dispatcher_dropped
           << ",\"dispatcher_disconnected\":" << shared.dispatcher_disconnected;
  }
  output << "}\n";
  std::fputs(output.str().c_str(), stdout);
  std::fflush(stdout);
}

int oms_process(SharedState& shared, const Config& config,
                md::custom::CustomTcpClient* client) {
  pin_cpu(4);
  try {
    oms::Instrument instrument;
    instrument.id = "IF.TEST";
    instrument.tick_size = 1;
    instrument.lot_size = 1;
    instrument.reference_price = 1'000;
    instrument.lower_limit = 1;
    instrument.upper_limit = 1'000'000;
    instrument.require_market = false;

    oms::RiskConfig risk;
    risk.max_order_quantity = 1;
    risk.max_order_notional = std::numeric_limits<oms::Money>::max() / 4;
    risk.allow_short = true;
    risk.require_market = false;

    oms::Account account;
    account.cash = std::numeric_limits<oms::Money>::max() / 4;

    oms::SimulatedGateway gateway(20261210ULL);
    std::map<std::string, oms::Instrument, std::less<>> instruments;
    instruments.emplace(instrument.id, instrument);
    oms::Oms oms(oms::RiskEngine(std::move(instruments), risk), gateway, account, nullptr);
    oms.set_retain_reports(false);
    oms.reserve_state(config.events, config.events);
    gateway.connect();

    md::custom::CustomEncoder encoder(17);
    const auto send_trade = [&](std::uint64_t sequence) {
      const auto frame = encoder.encode_trade(make_trade(sequence));
      if (frame.size() != md::custom::kTradeFrameSize ||
          !client->send(frame.data(), frame.size(), 2000)) {
        throw std::runtime_error("K2O TCP send failed: " + client->last_error());
      }
    };
    if (config.mode == Mode::K2o) {
      send_trade(1);
    }

    std::vector<std::uint64_t> samples;
    samples.reserve(config.events);
    std::size_t errors = 0;
    const auto started = std::chrono::steady_clock::now();

    for (;;) {
      OrderMessage message{};
      while (!shared.orders.pop(message)) {
        if (failed(shared)) {
          throw std::runtime_error("another K2O process failed");
        }
        cpu_relax();
      }
      if (message.sequence == kSentinel) {
        break;
      }

      oms::NewOrderCommand command;
      command.command_id = message.command_id;
      command.order_id = message.order_id;
      command.instrument_id = instrument.id;
      command.market_instrument_id = instrument.id;
      command.side = static_cast<oms::Side>(message.side);
      command.offset = oms::Offset::Open;
      command.price = message.price;
      command.quantity = message.quantity;
      command.timestamp_ns = message.kernel_receive_ns;
      command.owner_id = "mp-owner";
      command.account_id = "mp-account";
      command.strategy_id = "mp-strategy";
      command.time_in_force = oms::TimeInForce::IOC;
      command.price_type = oms::OrderPriceType::Limit;

      const oms::Result result = oms.submit(command);
      const std::int64_t sent_ns = config.mode == Mode::K2o
                                       ? clock_ns(CLOCK_REALTIME)
                                       : unified_now_ns(shared.time_base);
      if (!result.ok()) {
        throw std::runtime_error("OMS submit failed");
      }
      const std::int64_t latency = sent_ns - message.kernel_receive_ns;
      if (latency < 0) {
        throw std::runtime_error("measured kernel-to-order latency is negative");
      }
      samples.push_back(static_cast<std::uint64_t>(latency));
      (void)oms.drain_reports(1024);
      while (!shared.completed.push(message.sequence)) {
        if (failed(shared)) {
          throw std::runtime_error("completion publication failed");
        }
        cpu_relax();
      }
      if (config.mode == Mode::K2o && message.sequence < config.events) {
        send_trade(message.sequence + 1);
      }
    }

    const auto ended = std::chrono::steady_clock::now();
    const auto elapsed_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(ended - started).count();
    if (samples.size() != config.events) {
      ++errors;
    }
    std::sort(samples.begin(), samples.end());
    print_result(shared, config, samples, elapsed_ns, errors);
    oms.flush();
    return errors == 0 ? 0 : 1;
  } catch (const std::exception& error) {
    return fail(shared, error.what());
  } catch (...) {
    return fail(shared, "OMS process failed with an unknown error");
  }
}

Config parse_config(int argc, char** argv) {
  Config config;
  for (int index = 1; index < argc; ++index) {
    if (std::strcmp(argv[index], "--events") == 0 && index + 1 < argc) {
      config.events = static_cast<std::size_t>(std::stoull(argv[++index]));
    } else if (std::strcmp(argv[index], "--mode") == 0 && index + 1 < argc) {
      const std::string mode = argv[++index];
      if (mode == "synthetic") {
        config.mode = Mode::Synthetic;
      } else if (mode == "k2o") {
        config.mode = Mode::K2o;
      } else {
        throw std::runtime_error("mode must be synthetic or k2o");
      }
    } else {
      throw std::runtime_error(
          "usage: multiprocess_t2o_benchmark [--mode synthetic|k2o] [--events N]");
    }
  }
  if (config.events == 0) {
    throw std::runtime_error("events must be positive");
  }
  return config;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    const Config config = parse_config(argc, argv);
    std::unique_ptr<md::custom::CustomTcpServer> server;
    std::unique_ptr<md::custom::CustomTcpClient> client;
    if (config.mode == Mode::K2o) {
      server = std::make_unique<md::custom::CustomTcpServer>(100);
      client = std::make_unique<md::custom::CustomTcpClient>(2000);
      if (!server->start(0) || !client->connect(server->port()) ||
          !server->wait_for_peer(2000)) {
        throw std::runtime_error("TCP loopback setup failed: " + server->last_error() + " / " +
                                 client->last_error());
      }
    }

    SharedState* shared = create_shared();
    if (shared == nullptr) {
      std::fprintf(stderr, "failed to map shared memory\n");
      return 1;
    }
    shared->time_base.system_ns = clock_ns(CLOCK_REALTIME);
    shared->time_base.steady_ns = clock_ns(CLOCK_MONOTONIC);

    pid_t feed = fork();
    if (feed == 0) {
      _exit(feed_process(*shared, config, server.get()));
    }
    pid_t strategy = fork();
    if (strategy == 0) {
      _exit(strategy_process(*shared));
    }
    pid_t oms = fork();
    if (oms == 0) {
      _exit(oms_process(*shared, config, client.get()));
    }

    if (feed < 0 || strategy < 0 || oms < 0) {
      shared->failed.store(1, std::memory_order_release);
      if (server != nullptr) {
        server->stop();
      }
      if (client != nullptr) {
        client->stop();
      }
      for (const pid_t child : {feed, strategy, oms}) {
        if (child > 0) {
          (void)kill(child, SIGTERM);
        }
      }
      for (const pid_t child : {feed, strategy, oms}) {
        if (child > 0) {
          (void)waitpid(child, nullptr, 0);
        }
      }
      destroy_shared(shared);
      std::fprintf(stderr, "fork failed\n");
      return 1;
    }

    if (server != nullptr) {
      server->stop();
    }
    if (client != nullptr) {
      client->stop();
    }

    int status = 0;
    bool child_failed = false;
    for (const pid_t child : {feed, strategy, oms}) {
      if (waitpid(child, &status, 0) < 0) {
        child_failed = true;
      } else if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        child_failed = true;
      }
    }
    const bool failed_result = child_failed || failed(*shared);
    destroy_shared(shared);
    return failed_result ? 1 : 0;
  } catch (const std::exception& error) {
    std::fprintf(stderr, "%s\n", error.what());
    return 1;
  }
}
