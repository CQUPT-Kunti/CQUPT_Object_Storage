#include "raft/core/raft_node.h"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "raft/core/raft_node_internal.h"
#include "raft/runtime/logging.h"
#include "raft/service/raft_service_impl.h"
#include "raft/replication/replicator.h"
#include "raft/snapshot/snapshot_storage.h"

namespace raftdemo
{
  using namespace raft_internal;

  RaftNode::RaftNode(NodeConfig config)
      : RaftNode(std::move(config), snapshotConfig{}, nullptr)
  {
  }

  RaftNode::RaftNode(NodeConfig config, snapshotConfig snapshot_config)
      : RaftNode(std::move(config), std::move(snapshot_config), nullptr)
  {
  }

  RaftNode::RaftNode(NodeConfig config, std::unique_ptr<IStateMachine> state_machine)
      : RaftNode(std::move(config), snapshotConfig{}, std::move(state_machine))
  {
  }

  RaftNode::RaftNode(NodeConfig config, snapshotConfig snapshot_config,
                     std::unique_ptr<IStateMachine> state_machine)
      : config_(std::move(config)),
        snapshot_config_(std::move(snapshot_config)),
        rng_(std::random_device{}()),
        state_machine_(std::move(state_machine)),
        rpc_metrics_(BuildRpcMetricStateTemplate())
  {
    if (config_.data_dir.empty())
    {
      config_.data_dir = DefaultDataDir(config_.node_id);
    }

    if (snapshot_config_.snapshot_dir.empty())
    {
      snapshot_config_.snapshot_dir = DefaultSnapshotDir(config_.node_id);
    }

    const std::string limits_error = ValidateRaftLimits(config_.limits);
    if (!limits_error.empty())
    {
      throw std::invalid_argument("invalid raft limits: " + limits_error);
    }

    // 每个 Peer 至少一个独立复制 worker；额外保留余量，保证慢 Peer 不阻塞其他 Peer。
    replication_pool_ = std::make_unique<ThreadPool>(
        std::max<std::size_t>(4U, config_.peers.size() + 2U));

    ValidateNodeIdentity();

    storage_ = CreateFileRaftStorage(config_.data_dir, config_.limits.wal_segment_bytes);
    snapshot_storage_ = CreateFileSnapshotStorage(snapshot_config_.snapshot_dir,
                                                  snapshot_config_.file_prefix);

    RaftHardState hard_state;
    std::vector<LogEntry> loaded_log;
    RaftStorageRecoveryReport recovery_report;
    RaftStorageError storage_error;
    if (!storage_->Load(&hard_state, &loaded_log, &recovery_report, &storage_error))
    {
      throw std::runtime_error("failed to load raft state for node " +
                               std::to_string(config_.node_id) + ": " +
                               FormatRaftStorageError(storage_error));
    }
    for (const auto &diagnostic : recovery_report.diagnostics)
    {
      Log(NodeTag(config_.node_id), "storage recovery: ", diagnostic);
    }

    if (recovery_report.hard_state_loaded)
    {
      current_term_ = hard_state.current_term;
      voted_for_ = hard_state.voted_for;
      // HardState 只保存 current_term / voted_for / commit_index；last_applied
      // 不落盘，状态机由快照 + 已提交日志重放重建，避免用历史 last_applied 跳过重放。
      commit_index_ = hard_state.commit_index;
      last_applied_ = 0;
      log_ = std::move(loaded_log);
      if (log_.empty())
      {
        log_.push_back(LogEntry{0, 0, LogEntryType::kNoOp,
                                kLogEntryEncodingVersion, {}});
      }

      const std::uint64_t loaded_last_log_index = LastLogIndexLocked();
      if (commit_index_ > loaded_last_log_index && loaded_last_log_index > 0)
      {
        Log(NodeTag(config_.node_id),
            "clamp persisted commit boundary during restart recovery, persisted_commit_index=",
            commit_index_, ", last_log_index=", loaded_last_log_index);
        commit_index_ = loaded_last_log_index;
      }

      Log(NodeTag(config_.node_id), "loaded hard state and WAL from ", storage_->DataDir(),
          ", term=", current_term_, ", voted_for=", voted_for_,
          ", first_log_index=", FirstLogIndexLocked(),
          ", last_log_index=", LastLogIndexLocked(),
          ", commit_index=", commit_index_,
          ", replay_from=", last_applied_ + 1,
          ", torn_tail_truncated=", recovery_report.torn_tail_truncated,
          ", index_rebuilt=", recovery_report.index_rebuilt);
    }
    else
    {
      log_.push_back(LogEntry{0, 0, LogEntryType::kNoOp,
                              kLogEntryEncodingVersion, {}});
    }

    if (snapshot_config_.enabled && snapshot_config_.load_on_startup)
    {
      std::string snapshot_error;
      if (!LoadLatestSnapshotOnStartup(&snapshot_error) && !snapshot_error.empty())
      {
        throw std::runtime_error("failed to load snapshot for node " +
                                 std::to_string(config_.node_id) + ": " + snapshot_error);
      }
    }

    if (commit_index_ > last_applied_)
    {
      ApplyResult replay_result = ApplyCommittedEntries();
      if (!replay_result.Ok)
      {
        throw std::runtime_error("failed to replay committed log entries for node " +
                                 std::to_string(config_.node_id) + ": " + replay_result.message +
                                 ", commit_index=" + std::to_string(commit_index_) +
                                 ", last_applied=" + std::to_string(last_applied_) +
                                 ", last_snapshot_index=" + std::to_string(last_snapshot_index_) +
                                 ", last_snapshot_term=" + std::to_string(last_snapshot_term_) +
                                 ", last_log_index=" + std::to_string(LastLogIndexLocked()));
      }
    }
    Log(NodeTag(config_.node_id),
        "restart recovery complete, has_persisted_state=", recovery_report.hard_state_loaded,
        ", term=", current_term_, ", voted_for=", voted_for_,
        ", commit_index=", commit_index_, ", last_applied=", last_applied_,
        ", last_snapshot_index=", last_snapshot_index_,
        ", last_snapshot_term=", last_snapshot_term_,
        ", first_log_index=", FirstLogIndexLocked(),
        ", last_log_index=", LastLogIndexLocked());
  }

  RaftNode::~RaftNode() { Stop(); }

  void RaftNode::Start()
  {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true))
    {
      return;
    }

    rpc_pool_.Start();
    if (replication_pool_)
    {
      replication_pool_->Start();
    }
    InitClients();
    scheduler_.Start();
    StartSnapshotWorker();
    InitServer();

    {
      std::lock_guard<std::mutex> lk(mu_);
      ResetElectionTimerLocked();
      ResetSnapshotTimerLocked();
    }

    const RuntimeMembershipRole local_role_hint =
        local_runtime_membership_role_hint_;
    Log(NodeTag(config_.node_id), "started at ", config_.address, ", peers=", config_.peers.size(),
        ", committed_voter_count=",
        CountCommittedVotersForLocalRole(config_, local_role_hint),
        ", quorum=",
        ComputeCommittedVoterQuorumSizeForLocalRole(config_, local_role_hint),
        ", data_dir=", config_.data_dir, ", snapshot_dir=", snapshot_config_.snapshot_dir);
  }

  void RaftNode::Stop()
  {
    bool expected = true;
    if (!running_.compare_exchange_strong(expected, false))
    {
      return;
    }

    // 唤醒因等待多数派复制而阻塞的 Propose；它们会检查 running_ 后退出。
    replication_cv_.notify_all();

    {
      std::lock_guard<std::mutex> lk(mu_);
      CancelElectionTimerLocked();
      if (heartbeat_timer_id_)
      {
        scheduler_.Cancel(*heartbeat_timer_id_);
        heartbeat_timer_id_.reset();
      }
      if (snapshot_timer_id_)
      {
        scheduler_.Cancel(*snapshot_timer_id_);
        snapshot_timer_id_.reset();
      }
    }

    StopSnapshotWorker();

    if (server_)
    {
      server_->Shutdown();
    }
    scheduler_.Stop();
    rpc_pool_.Stop();
    if (replication_pool_)
    {
      replication_pool_->Stop();
    }

    {
      std::lock_guard<std::mutex> lk(mu_);
      replication_workers_.clear();
      std::string persist_error;
      if (!PersistHardStateLocked(&persist_error))
      {
        Log(NodeTag(config_.node_id), "persist hard state on stop failed: ", persist_error);
      }
    }

    Log(NodeTag(config_.node_id), "stopped");
  }

  void RaftNode::Wait()
  {
    if (server_)
    {
      server_->Wait();
    }
  }

  void RaftNode::ValidateNodeIdentity()
  {
    std::error_code ec;
    std::filesystem::create_directories(config_.data_dir, ec);
    if (ec)
    {
      throw std::runtime_error("failed to create data directory " + config_.data_dir +
                               ": " + ec.message());
    }

    const std::filesystem::path identity_path =
        std::filesystem::path(config_.data_dir) / kIdentityFileName;
    const std::filesystem::path structured_identity_path =
        std::filesystem::path(config_.data_dir) / kStructuredIdentityFileName;

    if (std::filesystem::exists(identity_path, ec))
    {
      const auto values = ReadIdentityFile(identity_path);
      const auto node_id_it = values.find("node_id");
      if (node_id_it == values.end())
      {
        throw std::runtime_error("identity file missing node_id: " + identity_path.string());
      }

      const int stored_node_id = std::stoi(node_id_it->second);
      if (stored_node_id != config_.node_id)
      {
        throw std::runtime_error("data directory identity mismatch: data_dir=" + config_.data_dir +
                                 ", expected node_id=" + std::to_string(config_.node_id) +
                                 ", found node_id=" + std::to_string(stored_node_id));
      }
    }
    else
    {
      std::ofstream out(identity_path, std::ios::trunc);
      if (!out.is_open())
      {
        throw std::runtime_error("failed to create identity file: " + identity_path.string());
      }

      out << "node_id=" << config_.node_id << '\n';
      out << "address=" << config_.address << '\n';
      out.flush();
      if (!out)
      {
        throw std::runtime_error("failed to write identity file: " + identity_path.string());
      }
    }

    local_runtime_membership_role_hint_ = RuntimeMembershipRole::kVoter;
    if (std::filesystem::exists(structured_identity_path, ec))
    {
      const auto values = ReadIdentityFile(structured_identity_path);
      if (const auto membership_state_it = values.find("membership_state");
          membership_state_it != values.end())
      {
        const auto parsed_role =
            ParseRuntimeMembershipRoleHint(membership_state_it->second);
        if (parsed_role != RuntimeMembershipRole::kUnknown)
        {
          local_runtime_membership_role_hint_ = parsed_role;
        }
      }
    }
  }

  bool RaftNode::IsRunning() const
  {
    return running_.load();
  }

  NodeStatusSnapshot RaftNode::GetStatusSnapshot() const
  {
    std::lock_guard<std::mutex> lk(mu_);

    NodeStatusSnapshot snapshot;
    snapshot.node_id = config_.node_id;
    snapshot.address = config_.address;
    snapshot.role = RoleName(role_);
    snapshot.term = current_term_;
    snapshot.leader_id = leader_id_;
    snapshot.leader_address = AddressForNodeLocked(leader_id_);
    snapshot.commit_index = commit_index_;
    snapshot.last_applied = last_applied_;
    snapshot.last_log_index = LastLogIndexLocked();
    snapshot.snapshot_index = last_snapshot_index_;

    snapshot.peers.reserve(config_.peers.size());
    for (const auto &peer : config_.peers)
    {
      PeerReplicationStatus peer_status;
      peer_status.peer_id = peer.node_id;
      peer_status.address = peer.address;
      if (const auto match_it = match_index_.find(peer.node_id); match_it != match_index_.end())
      {
        peer_status.match_index = match_it->second;
      }
      if (const auto next_it = next_index_.find(peer.node_id); next_it != next_index_.end())
      {
        peer_status.next_index = next_it->second;
      }
      snapshot.peers.push_back(std::move(peer_status));
    }

    return snapshot;
  }

  NodeMetricsSnapshot RaftNode::GetMetricsSnapshot() const
  {
    std::lock_guard<std::mutex> lk(metrics_mu_);

    NodeMetricsSnapshot snapshot;
    snapshot.propose_success_count = propose_success_count_;
    snapshot.propose_failure_count = propose_failure_count_;
    snapshot.election_count = election_count_;
    snapshot.leader_change_count = leader_change_count_;
    snapshot.snapshot_success_count = snapshot_success_count_;
    snapshot.snapshot_failure_count = snapshot_failure_count_;
    snapshot.storage_persist_failure_count = storage_persist_failure_count_;
    snapshot.rpc_metrics.reserve(rpc_metrics_.size());
    for (const auto &metric : rpc_metrics_)
    {
      snapshot.rpc_metrics.push_back(RpcMetricsSnapshot{
          metric.name,
          metric.success_count,
          metric.failure_count,
          metric.total_latency_us,
          metric.max_latency_us,
      });
    }
    return snapshot;
  }

  std::string RaftNode::Describe() const
  {
    const NodeStatusSnapshot status = GetStatusSnapshot();
    std::ostringstream oss;
    oss << "node=" << status.node_id
        << ", role=" << status.role
        << ", term=" << status.term;
    {
      std::lock_guard<std::mutex> lk(mu_);
      oss << ", voted_for=" << voted_for_;
    }
    oss << ", leader=" << status.leader_id
        << ", leader_address=" << status.leader_address
        << ", last_log_index=" << status.last_log_index
        << ", commit_index=" << status.commit_index
        << ", last_applied=" << status.last_applied
        << ", last_snapshot_index=" << status.snapshot_index;

    if (!status.peers.empty())
    {
      oss << ", peers=[";
      for (std::size_t i = 0; i < status.peers.size(); ++i)
      {
        if (i > 0)
        {
          oss << "; ";
        }
        oss << status.peers[i].peer_id
            << "(match=" << status.peers[i].match_index
            << ",next=" << status.peers[i].next_index << ")";
      }
      oss << "]";
    }

    return oss.str();
  }

  IStateMachine *RaftNode::GetStateMachine()
  {
    return state_machine_.get();
  }

  const IStateMachine *RaftNode::GetStateMachine() const
  {
    return state_machine_.get();
  }

  void RaftNode::SetSnapshotFormatValidator(SnapshotFormatValidator validator)
  {
    if (snapshot_storage_)
    {
      snapshot_storage_->SetFormatValidator(std::move(validator));
    }
  }

  const char *RaftNode::RoleName(Role role)
  {
    switch (role)
    {
    case Role::kFollower:
      return "Follower";
    case Role::kCandidate:
      return "Candidate";
    case Role::kLeader:
      return "Leader";
    }
    return "Unknown";
  }

  const char *RaftNode::RpcKindName(RpcKind kind)
  {
    switch (kind)
    {
    case RpcKind::kRequestVote:
      return "request_vote";
    case RpcKind::kAppendEntries:
      return "append_entries";
    case RpcKind::kInstallSnapshot:
      return "install_snapshot";
    }
    return "unknown";
  }

  std::vector<RaftNode::RpcMetricState> RaftNode::BuildRpcMetricStateTemplate()
  {
    std::vector<RpcMetricState> metrics;
    metrics.reserve(3);
    for (const RpcKind kind : {
             RpcKind::kRequestVote,
             RpcKind::kAppendEntries,
             RpcKind::kInstallSnapshot,
         })
    {
      metrics.push_back(RpcMetricState{RpcKindName(kind), 0, 0, 0, 0});
    }
    return metrics;
  }

  RaftNode::RpcMetricState &RaftNode::RpcMetricLocked(RpcKind kind)
  {
    return rpc_metrics_.at(static_cast<std::size_t>(kind));
  }

  void RaftNode::MaybeRecordLeaderChangeLocked(int old_leader_id, int new_leader_id)
  {
    if (old_leader_id == new_leader_id || new_leader_id < 0)
    {
      return;
    }
    std::lock_guard<std::mutex> lk(metrics_mu_);
    ++leader_change_count_;
  }

  void RaftNode::RecordProposeResult(bool success)
  {
    std::lock_guard<std::mutex> lk(metrics_mu_);
    if (success)
    {
      ++propose_success_count_;
    }
    else
    {
      ++propose_failure_count_;
    }
  }

  void RaftNode::RecordElectionStarted()
  {
    std::lock_guard<std::mutex> lk(metrics_mu_);
    ++election_count_;
  }

  void RaftNode::RecordRpcLatency(RpcKind kind, bool success, std::chrono::microseconds latency)
  {
    std::lock_guard<std::mutex> lk(metrics_mu_);
    auto &metric = RpcMetricLocked(kind);
    if (success)
    {
      ++metric.success_count;
    }
    else
    {
      ++metric.failure_count;
    }
    const auto latency_us = static_cast<std::uint64_t>(std::max<std::int64_t>(0, latency.count()));
    metric.total_latency_us += latency_us;
    metric.max_latency_us = std::max(metric.max_latency_us, latency_us);
  }

  void RaftNode::RecordSnapshotOutcome(bool success)
  {
    std::lock_guard<std::mutex> lk(metrics_mu_);
    if (success)
    {
      ++snapshot_success_count_;
    }
    else
    {
      ++snapshot_failure_count_;
    }
  }

  void RaftNode::RecordStoragePersistFailure()
  {
    std::lock_guard<std::mutex> lk(metrics_mu_);
    ++storage_persist_failure_count_;
  }

  bool RaftNode::PersistHardStateLocked(std::string *reason)
  {
    if (!storage_)
    {
      if (reason != nullptr)
      {
        *reason = "storage is null";
      }
      return false;
    }

    RaftHardState hard_state;
    hard_state.current_term = current_term_;
    hard_state.voted_for = voted_for_;
    hard_state.commit_index = commit_index_;
    RaftStorageError error;
    if (!storage_->SaveHardState(hard_state, &error))
    {
      if (reason != nullptr)
      {
        *reason = FormatRaftStorageError(error);
      }
      RecordStoragePersistFailure();
      return false;
    }
    return true;
  }

  bool RaftNode::PersistLogAppendLocked(const std::vector<LogEntry> &entries,
                                        std::string *reason)
  {
    if (entries.empty())
    {
      return true;
    }
    if (!storage_)
    {
      if (reason != nullptr)
      {
        *reason = "storage is null";
      }
      return false;
    }

    RaftStorageError error;
    if (!storage_->Append(entries, &error))
    {
      if (reason != nullptr)
      {
        *reason = FormatRaftStorageError(error);
      }
      RecordStoragePersistFailure();
      return false;
    }
    if (!storage_->SyncThrough(entries.back().index, &error))
    {
      if (reason != nullptr)
      {
        *reason = FormatRaftStorageError(error);
      }
      RecordStoragePersistFailure();
      return false;
    }
    return true;
  }

  bool RaftNode::PersistLogTruncateLocked(std::uint64_t first_invalid_index,
                                          std::string *reason)
  {
    if (!storage_)
    {
      if (reason != nullptr)
      {
        *reason = "storage is null";
      }
      return false;
    }
    RaftStorageError error;
    if (!storage_->TruncateSuffix(first_invalid_index, &error))
    {
      if (reason != nullptr)
      {
        *reason = FormatRaftStorageError(error);
      }
      RecordStoragePersistFailure();
      return false;
    }
    return true;
  }

  bool RaftNode::PersistSnapshotCompactedLocked(std::uint64_t snapshot_index,
                                                std::string *reason)
  {
    if (!storage_)
    {
      if (reason != nullptr)
      {
        *reason = "storage is null";
      }
      return false;
    }
    if (snapshot_index == 0)
    {
      if (reason != nullptr)
      {
        *reason = "kCompactUnsafe: snapshot_index must be greater than 0";
      }
      RecordStoragePersistFailure();
      return false;
    }

    RaftStorageError error;
    // 快照文件已持久化后才登记安全边界，供 CompactPrefix 安全门禁校验。
    storage_->SetSnapshotSafeIndex(snapshot_index);

    // 内存日志没有快照边界之后的保留后缀时，清掉 WAL 中可能残留的旧尾部。
    if (LastLogIndexLocked() <= snapshot_index)
    {
      if (!storage_->TruncateSuffix(SafeAddOne(snapshot_index), &error))
      {
        if (reason != nullptr)
        {
          *reason = FormatRaftStorageError(error);
        }
        RecordStoragePersistFailure();
        return false;
      }
    }
    if (!storage_->CompactPrefix(snapshot_index, &error))
    {
      if (reason != nullptr)
      {
        *reason = FormatRaftStorageError(error);
      }
      RecordStoragePersistFailure();
      return false;
    }
    return PersistHardStateLocked(reason);
  }

} // namespace raftdemo
