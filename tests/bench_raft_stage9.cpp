#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "raft/common/command.h"
#include "raft/common/config.h"
#include "raft/common/log_entry.h"
#include "raft/core/raft_node.h"
#include "raft/state_machine/state_machine_interface.h"
#include "raft/storage/raft_storage.h"

namespace raftdemo
{
  namespace
  {
    using namespace std::chrono_literals;

    class BenchStateMachine final : public IStateMachine
    {
    public:
      ApplyResult Apply(std::uint64_t index,
                        std::uint64_t term,
                        std::span<const std::uint8_t> payload) override
      {
        (void)term;
        (void)payload;
        std::lock_guard<std::mutex> lk(mu_);
        applied_ = index;
        ++apply_count_;
        return {true, "ok"};
      }

      SnapshotResult SaveSnapshot(const std::string &file_path) const override
      {
        std::ofstream out(file_path, std::ios::binary | std::ios::trunc);
        if (!out.is_open())
        {
          return {SnapshotStatus::kIoError, "cannot create snapshot"};
        }
        const std::uint64_t applied = applied_;
        out.write(reinterpret_cast<const char *>(&applied), sizeof(applied));
        return {SnapshotStatus::kOk, "ok"};
      }

      SnapshotResult LoadSnapshot(const std::string &file_path) override
      {
        std::ifstream in(file_path, std::ios::binary);
        if (!in.is_open())
        {
          return {SnapshotStatus::kNotFound, "snapshot missing"};
        }
        std::uint64_t applied = 0;
        in.read(reinterpret_cast<char *>(&applied), sizeof(applied));
        if (!in)
        {
          return {SnapshotStatus::kCorruptedData, "snapshot corrupted"};
        }
        std::lock_guard<std::mutex> lk(mu_);
        applied_ = applied;
        return {SnapshotStatus::kOk, "ok"};
      }

      std::uint64_t ApplyCount() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return apply_count_;
      }

      std::uint64_t AppliedIndex() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return applied_;
      }

    private:
      mutable std::mutex mu_;
      std::uint64_t applied_{0};
      std::uint64_t apply_count_{0};
    };

    struct BenchDir
    {
      std::filesystem::path path;

      explicit BenchDir(const std::string &name)
      {
        path = std::filesystem::temp_directory_path() /
               ("cqupt_bench_stage9_" + name + "_" +
                std::to_string(
                    std::chrono::steady_clock::now().time_since_epoch().count()));
        std::error_code ec;
        std::filesystem::create_directories(path, ec);
      }

      ~BenchDir()
      {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
      }
    };

    std::vector<int> ReserveLoopbackPorts(std::size_t count)
    {
      std::vector<int> fds;
      std::vector<int> ports;
      for (std::size_t i = 0; i < count; ++i)
      {
        const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0)
        {
          break;
        }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        if (::bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0)
        {
          ::close(fd);
          break;
        }
        socklen_t len = sizeof(addr);
        if (::getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &len) != 0)
        {
          ::close(fd);
          break;
        }
        fds.push_back(fd);
        ports.push_back(ntohs(addr.sin_port));
      }
      for (const int fd : fds)
      {
        ::close(fd);
      }
      return ports;
    }

    std::string LoopbackAddress(int port)
    {
      return "127.0.0.1:" + std::to_string(port);
    }

    template <typename Predicate>
    bool WaitUntil(Predicate predicate, std::chrono::milliseconds timeout)
    {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (std::chrono::steady_clock::now() < deadline)
      {
        if (predicate())
        {
          return true;
        }
        std::this_thread::sleep_for(10ms);
      }
      return predicate();
    }

    NodeConfig MakeThreeNodeConfig(int node_id,
                                   int port,
                                   const std::vector<int> &ports,
                                   const std::filesystem::path &root)
    {
      NodeConfig config;
      config.node_id = node_id;
      config.address = LoopbackAddress(port);
      config.data_dir =
          (root / ("node_" + std::to_string(node_id)) / "data").string();
      for (std::size_t i = 0; i < ports.size(); ++i)
      {
        if (static_cast<int>(i) + 1 == node_id)
        {
          continue;
        }
        config.peers.push_back(PeerConfig{static_cast<int>(i) + 1,
                                          LoopbackAddress(ports[i])});
      }
      config.election_timeout_min = 120ms;
      config.election_timeout_max = 240ms;
      config.heartbeat_interval = 30ms;
      config.rpc_deadline = 300ms;
      return config;
    }

    snapshotConfig DisabledSnapshotConfig(const std::filesystem::path &root,
                                          int node_id)
    {
      snapshotConfig config;
      config.enabled = false;
      config.snapshot_dir =
          (root / ("node_" + std::to_string(node_id)) / "snapshots").string();
      config.load_on_startup = false;
      return config;
    }

    double PercentileMs(std::vector<double> samples, double ratio)
    {
      if (samples.empty())
      {
        return 0.0;
      }
      std::sort(samples.begin(), samples.end());
      const double index = ratio * static_cast<double>(samples.size() - 1);
      const auto low = static_cast<std::size_t>(index);
      const auto high = std::min(low + 1, samples.size() - 1);
      const double weight = index - static_cast<double>(low);
      return samples[low] * (1.0 - weight) + samples[high] * weight;
    }

    bool ProposePayload(RaftNode &node, const std::vector<std::uint8_t> &payload)
    {
      Command command;
      command.payload = payload;
      return node.Propose(command).Ok();
    }

    bool RunProposeLatencyBench()
    {
      constexpr int kNodes = 3;
      constexpr int kWarmup = 10;
      constexpr int kProposals = 200;
      BenchDir dir("propose");
      const auto ports = ReserveLoopbackPorts(kNodes);
      if (ports.size() != kNodes)
      {
        std::cerr << "propose_bench: failed to reserve ports\n";
        return false;
      }

      std::vector<std::shared_ptr<RaftNode>> nodes;
      for (int i = 0; i < kNodes; ++i)
      {
        auto node = std::make_shared<RaftNode>(
            MakeThreeNodeConfig(i + 1, ports[i], ports, dir.path),
            DisabledSnapshotConfig(dir.path, i + 1),
            std::make_unique<BenchStateMachine>());
        nodes.push_back(node);
      }
      for (auto &node : nodes)
      {
        node->Start();
      }

      std::shared_ptr<RaftNode> leader;
      const bool elected = WaitUntil(
          [&nodes, &leader]() {
            std::shared_ptr<RaftNode> found;
            for (auto &node : nodes)
            {
              if (node->GetStatusSnapshot().role == "Leader")
              {
                if (found != nullptr)
                {
                  return false;
                }
                found = node;
              }
            }
            if (found == nullptr)
            {
              return false;
            }
            const auto status = found->GetStatusSnapshot();
            for (auto &node : nodes)
            {
              const auto peer = node->GetStatusSnapshot();
              if (peer.term != status.term ||
                  (peer.role != "Leader" && peer.leader_id != status.node_id))
              {
                return false;
              }
            }
            leader = found;
            return true;
          },
          10s);
      if (!elected || leader == nullptr)
      {
        std::cerr << "propose_bench: leader election failed\n";
        for (auto &node : nodes)
        {
          node->Stop();
        }
        return false;
      }

      std::vector<std::uint8_t> payload(256, 0x5A);
      for (int i = 0; i < kWarmup; ++i)
      {
        payload[0] = static_cast<std::uint8_t>(i);
        if (!ProposePayload(*leader, payload))
        {
          std::cerr << "propose_bench: warmup propose failed\n";
          for (auto &node : nodes)
          {
            node->Stop();
          }
          return false;
        }
      }

      std::vector<double> latencies_ms;
      latencies_ms.reserve(kProposals);
      const auto start = std::chrono::steady_clock::now();
      for (int i = 0; i < kProposals; ++i)
      {
        payload[0] = static_cast<std::uint8_t>(i);
        const auto t0 = std::chrono::steady_clock::now();
        const bool ok = ProposePayload(*leader, payload);
        const auto t1 = std::chrono::steady_clock::now();
        if (!ok)
        {
          std::cerr << "propose_bench: propose failed at " << i << '\n';
          for (auto &node : nodes)
          {
            node->Stop();
          }
          return false;
        }
        latencies_ms.push_back(
            std::chrono::duration<double, std::milli>(t1 - t0).count());
      }
      const auto end = std::chrono::steady_clock::now();
      const double total_ms =
          std::chrono::duration<double, std::milli>(end - start).count();
      const double total_s = total_ms / 1000.0;
      double sum = 0.0;
      for (const double value : latencies_ms)
      {
        sum += value;
      }

      std::cout << "benchmark=propose_3node\n"
                << "nodes=3\n"
                << "payload_bytes=256\n"
                << "proposals=" << kProposals << "\n"
                << "throughput_ops_per_sec="
                << (kProposals / total_s) << "\n"
                << "latency_avg_ms="
                << (sum / static_cast<double>(latencies_ms.size())) << "\n"
                << "latency_p50_ms=" << PercentileMs(latencies_ms, 0.50) << "\n"
                << "latency_p95_ms=" << PercentileMs(latencies_ms, 0.95) << "\n"
                << "latency_p99_ms=" << PercentileMs(latencies_ms, 0.99) << "\n";

      for (auto &node : nodes)
      {
        node->Stop();
      }
      return true;
    }

    bool RunWalThroughputBench()
    {
      constexpr int kEntries = 1000;
      constexpr std::size_t kPayloadBytes = 1024;
      BenchDir dir("wal");
      auto storage = CreateFileRaftStorage(dir.path.string());
      RaftStorageError error;
      RaftHardState hard_state;
      hard_state.current_term = 1;
      hard_state.voted_for = 1;
      hard_state.commit_index = kEntries;

      const std::vector<std::uint8_t> payload(kPayloadBytes, 0x3C);
      const auto start = std::chrono::steady_clock::now();
      for (int i = 1; i <= kEntries; ++i)
      {
        LogEntry entry;
        entry.index = static_cast<std::uint64_t>(i);
        entry.term = 1;
        entry.entry_type = LogEntryType::kBusiness;
        entry.encoding_version = kLogEntryEncodingVersion;
        entry.payload = payload;
        if (!storage->Append({entry}, &error) ||
            !storage->SyncThrough(entry.index, &error))
        {
          std::cerr << "wal_bench: append/sync failed at " << i << '\n';
          return false;
        }
      }
      const auto end = std::chrono::steady_clock::now();
      const double total_ms =
          std::chrono::duration<double, std::milli>(end - start).count();
      const double total_s = total_ms / 1000.0;
      const double bytes =
          static_cast<double>(kEntries) * static_cast<double>(kPayloadBytes);

      std::cout << "benchmark=wal_append_sync\n"
                << "entries=" << kEntries << "\n"
                << "payload_bytes=" << kPayloadBytes << "\n"
                << "throughput_entries_per_sec="
                << (kEntries / total_s) << "\n"
                << "throughput_mib_per_sec="
                << (bytes / total_s / (1024.0 * 1024.0)) << "\n"
                << "avg_ms="
                << (total_ms / static_cast<double>(kEntries)) << "\n";
      return true;
    }

    bool RunRecoveryBench()
    {
      constexpr int kEntries = 300;
      BenchDir dir("recovery");
      NodeConfig config;
      config.node_id = 1;
      config.address = LoopbackAddress(ReserveLoopbackPorts(1).front());
      config.data_dir = (dir.path / "data").string();
      config.election_timeout_min = 5ms;
      config.election_timeout_max = 10ms;
      config.heartbeat_interval = 5ms;
      config.rpc_deadline = 50ms;
      const snapshotConfig snap = DisabledSnapshotConfig(dir.path, 1);

      auto machine = std::make_unique<BenchStateMachine>();
      BenchStateMachine *machine_ptr = machine.get();
      auto node = std::make_shared<RaftNode>(config, snap, std::move(machine));
      node->Start();
      if (!WaitUntil([&node]() { return node->GetStatusSnapshot().role == "Leader"; }, 5s))
      {
        std::cerr << "recovery_bench: leader election failed\n";
        node->Stop();
        return false;
      }
      std::vector<std::uint8_t> payload(128, 0x11);
      for (int i = 0; i < kEntries; ++i)
      {
        payload[0] = static_cast<std::uint8_t>(i);
        if (!ProposePayload(*node, payload))
        {
          std::cerr << "recovery_bench: propose failed at " << i << '\n';
          node->Stop();
          return false;
        }
      }
      node->Stop();
      node.reset();

      auto restarted_machine = std::make_unique<BenchStateMachine>();
      BenchStateMachine *restarted_ptr = restarted_machine.get();
      const auto load_start = std::chrono::steady_clock::now();
      auto restarted = std::make_shared<RaftNode>(
          config, snap, std::move(restarted_machine));
      const auto load_end = std::chrono::steady_clock::now();
      restarted->Start();
      const bool ready =
          WaitUntil([&restarted]() {
            return restarted->GetStatusSnapshot().role == "Leader";
          }, 5s);
      const auto ready_end = std::chrono::steady_clock::now();
      const double load_ms =
          std::chrono::duration<double, std::milli>(load_end - load_start).count();
      const double ready_ms =
          std::chrono::duration<double, std::milli>(ready_end - load_start).count();

      std::cout << "benchmark=wal_recovery_restart\n"
                << "entries=" << kEntries << "\n"
                << "recovered_apply_count=" << restarted_ptr->ApplyCount() << "\n"
                << "recovered_applied_index=" << restarted_ptr->AppliedIndex() << "\n"
                << "load_ms=" << load_ms << "\n"
                << "ready_ms=" << ready_ms << "\n";
      restarted->Stop();
      return ready && restarted_ptr->AppliedIndex() >=
                         static_cast<std::uint64_t>(kEntries);
    }
  } // namespace
} // namespace raftdemo

int main()
{
  const bool ok1 = raftdemo::RunProposeLatencyBench();
  const bool ok2 = raftdemo::RunWalThroughputBench();
  const bool ok3 = raftdemo::RunRecoveryBench();
  return (ok1 && ok2 && ok3) ? 0 : 1;
}
