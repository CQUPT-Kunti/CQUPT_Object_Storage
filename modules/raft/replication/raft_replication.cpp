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

  Replicator *RaftNode::GetOrCreateReplicatorLocked(const PeerConfig &peer)
  {
    auto it = replicators_.find(peer.node_id);
    if (it != replicators_.end())
    {
      return it->second.get();
    }

    const bool is_pending_learner =
        std::any_of(pending_add_learner_proposals_.begin(),
                    pending_add_learner_proposals_.end(),
                    [&peer](const PendingAddLearnerProposal &proposal)
                    {
                      return proposal.candidate_raft_id == peer.node_id &&
                             proposal.candidate_raft_address == peer.address;
                    });
    const auto target_role = is_pending_learner
                                 ? ReplicationTargetRole::kLearner
                                 : ReplicationTargetRole::kCommittedVoter;
    auto replicator = std::make_unique<Replicator>(*this, peer, target_role);
    Replicator *raw = replicator.get();
    replicators_.emplace(peer.node_id, std::move(replicator));
    return raw;
  }

  void RaftNode::OnAppendEntries(const raft::AppendEntriesRequest &request,
                                 raft::AppendEntriesResponse *response)
  {
    std::unique_lock<std::mutex> lk(mu_);
    response->set_term(current_term_);
    response->set_success(false);
    response->set_match_index(last_snapshot_index_);
    response->set_last_log_index(LastLogIndexLocked());
    response->set_conflict_index(0);
    response->set_conflict_term(0);

    bool should_apply = false;

    if (request.term() < current_term_)
    {
      return;
    }

    if (request.term() > current_term_ || role_ != Role::kFollower ||
        leader_id_ != request.leader_id())
    {
      if (!BecomeFollowerLocked(request.term(), request.leader_id(), "received append entries"))
      {
        response->set_term(current_term_);
        response->set_last_log_index(LastLogIndexLocked());
        return;
      }
    }
    else
    {
      leader_id_ = request.leader_id();
      ResetElectionTimerLocked();
    }

    if (request.prev_log_index() < last_snapshot_index_)
    {
      response->set_term(current_term_);
      SetAppendEntriesConflictHintLocked(request.prev_log_index(), response);
      return;
    }

    if (!HasLogAtIndexLocked(request.prev_log_index()))
    {
      response->set_term(current_term_);
      SetAppendEntriesConflictHintLocked(request.prev_log_index(), response);
      return;
    }

    if (TermAtIndexLocked(request.prev_log_index()) != request.prev_log_term())
    {
      response->set_term(current_term_);
      SetAppendEntriesConflictHintLocked(request.prev_log_index(), response);
      return;
    }

    // 先校验整批条目的协议版本与类型，避免部分写入后才发现非法条目。
    for (int req_idx = 0; req_idx < request.entries_size(); ++req_idx)
    {
      const auto &req_entry = request.entries(req_idx);
      if (!IsKnownLogEntryType(req_entry.entry_type()) ||
          !IsSupportedLogEntryEncoding(req_entry.encoding_version()))
      {
        Log(NodeTag(config_.node_id),
            "reject append entries with unsupported entry_type or encoding_version, index=",
            req_entry.index(), ", entry_type=", req_entry.entry_type(),
            ", encoding_version=", req_entry.encoding_version());
        response->set_term(current_term_);
        response->set_success(false);
        return;
      }
    }

    const std::uint64_t old_last_index = LastLogIndexLocked();
    bool log_changed = false;
    std::optional<std::uint64_t> first_changed_index;
    std::optional<std::vector<LogEntry>> old_log;
    std::uint64_t match_index = request.prev_log_index();

    for (int req_idx = 0; req_idx < request.entries_size(); ++req_idx)
    {
      const auto &req_entry = request.entries(req_idx);
      if (req_entry.index() <= last_snapshot_index_)
      {
        match_index = std::max<std::uint64_t>(match_index, req_entry.index());
        continue;
      }

      if (req_entry.index() > SafeAddOne(LastLogIndexLocked()))
      {
        response->set_term(current_term_);
        SetAppendEntriesConflictHintLocked(req_entry.index() - 1, response);
        return;
      }

      if (HasLogAtIndexLocked(req_entry.index()))
      {
        const std::size_t offset = LogOffsetLocked(req_entry.index());
        if (log_[offset].term != req_entry.term())
        {
          if (!old_log.has_value())
          {
            old_log = log_;
          }
          if (!first_changed_index.has_value())
          {
            first_changed_index = req_entry.index();
          }
          log_.resize(offset);
          log_changed = true;
        }
        else
        {
          match_index = req_entry.index();
          continue;
        }
      }

      if (!old_log.has_value())
      {
        old_log = log_;
      }
      if (!first_changed_index.has_value())
      {
        first_changed_index = req_entry.index();
      }
      LogEntry appended_entry;
      appended_entry.index = req_entry.index();
      appended_entry.term = req_entry.term();
      appended_entry.entry_type = static_cast<LogEntryType>(req_entry.entry_type());
      appended_entry.encoding_version = req_entry.encoding_version();
      appended_entry.payload.assign(req_entry.payload().begin(),
                                    req_entry.payload().end());
      log_.push_back(std::move(appended_entry));
      log_changed = true;
      match_index = req_entry.index();
    }

    if (log_changed)
    {
      std::string persist_error;
      bool persist_ok = true;
      const std::uint64_t changed_at =
          first_changed_index.has_value() ? *first_changed_index : 0;

      if (changed_at <= old_last_index)
      {
        // 覆盖已有尾部：先截断 WAL >= changed_at 的帧，再追加新后缀。
        persist_ok = PersistLogTruncateLocked(changed_at, &persist_error);
      }
      if (persist_ok && first_changed_index.has_value() &&
          HasLogAtIndexLocked(changed_at))
      {
        const std::size_t persist_offset = LogOffsetLocked(changed_at);
        std::vector<LogEntry> entries_to_persist(log_.begin() + persist_offset,
                                                 log_.end());
        persist_ok = PersistLogAppendLocked(entries_to_persist, &persist_error);
      }

      if (!persist_ok)
      {
        if (old_log.has_value())
        {
          log_ = std::move(*old_log);
        }
        // 尽力把 WAL 恢复到内存旧日志状态，避免内存与磁盘分叉。
        if (first_changed_index.has_value())
        {
          std::string restore_error;
          if (PersistLogTruncateLocked(*first_changed_index, &restore_error))
          {
            std::vector<LogEntry> restore_entries;
            for (const auto &entry : log_)
            {
              if (entry.index >= *first_changed_index)
              {
                restore_entries.push_back(entry);
              }
            }
            if (!restore_entries.empty() &&
                !PersistLogAppendLocked(restore_entries, &restore_error))
            {
              Log(NodeTag(config_.node_id),
                  "restore WAL tail after append failure failed: ", restore_error);
            }
          }
          else
          {
            Log(NodeTag(config_.node_id),
                "restore WAL truncate after append failure failed: ", restore_error);
          }
        }
        Log(NodeTag(config_.node_id), "append entries persist failed: ", persist_error);
        response->set_term(current_term_);
        response->set_success(false);
        response->set_match_index(match_index);
        response->set_last_log_index(LastLogIndexLocked());
        return;
      }
    }

    if (request.leader_commit() > commit_index_)
    {
      const std::uint64_t new_commit =
          std::min<std::uint64_t>(request.leader_commit(), LastLogIndexLocked());

      if (new_commit > commit_index_)
      {
        const std::uint64_t old_commit_index = commit_index_;
        commit_index_ = new_commit;
        std::string persist_error;
        if (!PersistHardStateLocked(&persist_error))
        {
          commit_index_ = old_commit_index;
          Log(NodeTag(config_.node_id), "persist commit index after append entries failed: ", persist_error);
          response->set_term(current_term_);
          response->set_success(false);
          response->set_match_index(match_index);
          response->set_last_log_index(LastLogIndexLocked());
          return;
        }
        should_apply = true;
      }
    }

    response->set_term(current_term_);
    response->set_success(true);
    response->set_match_index(match_index);
    response->set_last_log_index(LastLogIndexLocked());

    lk.unlock();

    if (should_apply)
    {
      ApplyResult result = ApplyCommittedEntries();
      if (!result.Ok)
      {
        Log(NodeTag(config_.node_id),
            "apply committed entries failed after append entries, reason=",
            result.message);
      }
    }
  }

  RaftNode::ReplicationOutcome RaftNode::ReplicateLogEntryToMajority(
      std::uint64_t log_index)
  {
    return ReplicateLogEntryToMajority(
        log_index,
        std::chrono::steady_clock::now() + ScaleDeadline(config_.rpc_deadline, 20));
  }

  RaftNode::ReplicationOutcome RaftNode::ReplicateLogEntryToMajority(
      std::uint64_t log_index,
      std::chrono::steady_clock::time_point deadline)
  {

    while (std::chrono::steady_clock::now() < deadline)
    {
      std::vector<PeerConfig> peers;
      std::uint64_t term = 0;
      {
        std::lock_guard<std::mutex> lk(mu_);
        if (!running_.load() || role_ != Role::kLeader)
        {
          return ReplicationOutcome::kLostLeadership;
        }
        if (!HasLogAtIndexLocked(log_index))
        {
          return log_index <= last_snapshot_index_ ? ReplicationOutcome::kReplicated
                                                   : ReplicationOutcome::kLogUnavailable;
        }
        peers = BuildUniqueCommittedVoterPeers(config_);
        term = current_term_;

        for (const auto &peer : peers)
        {
          GetOrCreateReplicatorLocked(peer);
        }
      }

      const std::size_t majority = ComputeCommittedVoterQuorumSize(config_);
      if (majority <= 1)
      {
        return ReplicationOutcome::kReplicated;
      }

      {
        std::lock_guard<std::mutex> lk(mu_);
        const std::size_t replicated_count =
            CountReplicatedCommittedVoters(config_, match_index_, log_index);
        if (replicated_count >= majority)
        {
          return ReplicationOutcome::kReplicated;
        }
      }

      for (const auto &peer : peers)
      {
        Replicator *replicator = nullptr;
        {
          std::lock_guard<std::mutex> lk(mu_);
          if (!running_.load() || role_ != Role::kLeader || current_term_ != term)
          {
            return ReplicationOutcome::kLostLeadership;
          }
          const auto it = match_index_.find(peer.node_id);
          if (it != match_index_.end() && it->second >= log_index)
          {
            continue;
          }
          replicator = GetOrCreateReplicatorLocked(peer);
        }

        bool should_apply = false;
        if (replicator != nullptr)
        {
          replicator->ReplicateOnce(term, log_index, &should_apply);
        }

        if (should_apply)
        {
          ApplyResult result = ApplyCommittedEntries();
          if (!result.Ok)
          {
            Log(NodeTag(config_.node_id),
                "apply committed entries failed after replication, reason=",
                result.message);
          }
        }

        {
          std::lock_guard<std::mutex> lk(mu_);
          if (!running_.load())
          {
            return ReplicationOutcome::kLostLeadership;
          }
          if (role_ != Role::kLeader || current_term_ != term)
          {
            return ReplicationOutcome::kLostLeadership;
          }
          const std::size_t replicated_count =
              CountReplicatedCommittedVoters(config_, match_index_, log_index);
          if (replicated_count >= majority)
          {
            return ReplicationOutcome::kReplicated;
          }
        }
      }

      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    return ReplicationOutcome::kTimeout;
  }

  void RaftNode::AdvanceCommitIndexUnlocked()
  {
    if (role_ != Role::kLeader)
    {
      return;
    }

    if (log_.empty())
    {
      return;
    }

    const auto committed_voter_peers = BuildUniqueCommittedVoterPeers(config_);
    const std::size_t majority = ComputeCommittedVoterQuorumSize(config_);
    const std::uint64_t last_index = LastLogIndexLocked();

    for (std::uint64_t index = last_index; index > commit_index_; --index)
    {
      if (!HasLogAtIndexLocked(index))
      {
        continue;
      }

      if (TermAtIndexLocked(index) != current_term_)
      {
        continue;
      }

      std::size_t replicated_count = 1;
      for (const auto &peer : committed_voter_peers)
      {
        const auto it = match_index_.find(peer.node_id);
        if (it != match_index_.end() && it->second >= index)
        {
          ++replicated_count;
        }
      }

      if (replicated_count >= majority)
      {
        commit_index_ = index;
        std::string persist_error;
        if (!PersistHardStateLocked(&persist_error))
        {
          Log(NodeTag(config_.node_id), "persist advanced commit index failed: ", persist_error);
        }
        return;
      }
    }
  }

} // namespace raftdemo
