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
#include "raft/common/metadata_command.h"
#include "raft/service/metadata_service_impl.h"
#include "raft/service/raft_service_impl.h"
#include "raft/replication/replicator.h"
#include "raft/state_machine/metadata_state_machine.h"
#include "raft/snapshot/snapshot_storage.h"

namespace raftdemo
{
  using namespace raft_internal;

  ProposeResult RaftNode::Propose(const Command &command)
  {
    ProposeResult result;
    std::string reason;
    std::string command_data;
    std::uint64_t log_index = 0;
    std::uint64_t term = 0;

    {
      std::unique_lock<std::mutex> lk(mu_);

      if (!running_.load())
      {
        result.status = ProposeStatus::kNodeStopping;
        result.leader_id = leader_id_;
        result.term = current_term_;
        result.message = "node is stopping";
        RecordProposeResult(false);
        return result;
      }

      if (role_ != Role::kLeader)
      {
        result.status = ProposeStatus::kNotLeader;
        result.leader_id = leader_id_;
        result.term = current_term_;
        result.message = "node is not the leader";
        RecordProposeResult(false);
        return result;
      }

      if (!ValidateCommandUnlocked(command, &reason))
      {
        result.status = ProposeStatus::kInvalidCommand;
        result.leader_id = config_.node_id;
        result.term = current_term_;
        result.message = reason;
        RecordProposeResult(false);
        return result;
      }

      // 命令序列化后准备写入日志
      command_data = command.Serialize();
      if (command_data.empty())
      {
        result.status = ProposeStatus::kInvalidCommand;
        result.leader_id = config_.node_id;
        result.term = current_term_;
        result.message = "failed to serialize command";
        RecordProposeResult(false);
        return result;
      }

      // 先追加到本地日志，后续再复制到其他节点
      term = current_term_;
      log_index = AppendLocalLogUnlocked(command_data);
      if (log_index == 0)
      {
        result.status = ProposeStatus::kReplicationFailed;
        result.leader_id = config_.node_id;
        result.term = current_term_;
        result.message = "failed to append and persist local log entry";
        RecordProposeResult(false);
        return result;
      }

      result.leader_id = config_.node_id;
      result.term = term;
      result.log_index = log_index;
      result.message = "log appended locally";
    }

    // 锁外复制，避免长时间阻塞 Raft 核心状态
    const ReplicationOutcome replicated = ReplicateLogEntryToMajority(log_index);
    if (replicated != ReplicationOutcome::kReplicated)
    {
      std::lock_guard<std::mutex> lk(mu_);
      result.leader_id = leader_id_;
      result.term = current_term_;
      if (replicated == ReplicationOutcome::kTimeout)
      {
        result.status = ProposeStatus::kTimeout;
        result.message = "timed out waiting for majority replication";
      }
      else if (replicated == ReplicationOutcome::kLostLeadership)
      {
        result.status = ProposeStatus::kNotLeader;
        result.message = "lost leadership before the log entry reached a majority";
      }
      else
      {
        result.status = ProposeStatus::kReplicationFailed;
        result.message = "failed to replicate log entry to majority";
      }
      RecordProposeResult(false);
      return result;
    }

    {
      std::lock_guard<std::mutex> lk(mu_);
      // 达到多数派节点后推进提交位置
      AdvanceCommitIndexUnlocked();
    }

    ApplyResult apply_result = ApplyCommittedEntries();
    if (!apply_result.Ok)
    {
      result.status = ProposeStatus::kApplyFailed;
      result.message = apply_result.message;
      RecordProposeResult(false);
      return result;
    }

    {
      std::lock_guard<std::mutex> lk(mu_);
      if (last_applied_ < log_index)
      {
        result.status = ProposeStatus::kApplyFailed;
        result.message = "log committed but not applied";
        RecordProposeResult(false);
        return result;
      }
    }

    result.status = ProposeStatus::kOk;
    result.message = "command committed and applied";
    RecordProposeResult(true);
    return result;
  }

  ProposeResult RaftNode::ProposeMetadata(const std::string &metadata_command_data)
  {
    ProposeResult result;
    std::string reason;
    MetadataCommand metadata_command;
    if (!ParseMetadataCommand(metadata_command_data, &metadata_command))
    {
      result.status = ProposeStatus::kInvalidCommand;
      result.message = "failed to parse metadata command";
      RecordProposeResult(false);
      return result;
    }

    if (!ValidateMetadataCommand(metadata_command, &reason))
    {
      result.status = ProposeStatus::kInvalidCommand;
      result.message = "invalid metadata command: " + reason;
      RecordProposeResult(false);
      return result;
    }

    const auto wait_timeout = config_.rpc_deadline;
    if (wait_timeout <= std::chrono::milliseconds::zero())
    {
      result.status = ProposeStatus::kTimeout;
      result.message = "metadata proposal deadline already expired before admission";
      RecordProposeResult(false);
      return result;
    }

    const auto wait_deadline = std::chrono::steady_clock::now() + wait_timeout;
    const std::string fingerprint =
        ComputeMetadataCommandFingerprint(metadata_command);
    const std::string &request_id = metadata_command.request_id;
    std::shared_ptr<MetadataProposalTracker> tracker;
    bool joined_existing = false;

    {
      std::unique_lock<std::mutex> lk(mu_);

      if (!running_.load())
      {
        result.status = ProposeStatus::kNodeStopping;
        result.leader_id = leader_id_;
        result.term = current_term_;
        result.message = "node is stopping";
        RecordProposeResult(false);
        return result;
      }

      if (role_ != Role::kLeader)
      {
        result.status = ProposeStatus::kNotLeader;
        result.leader_id = leader_id_;
        result.term = current_term_;
        result.message = "node is not the leader";
        RecordProposeResult(false);
        return result;
      }

      if (std::chrono::steady_clock::now() >= wait_deadline)
      {
        result.status = ProposeStatus::kTimeout;
        result.leader_id = config_.node_id;
        result.term = current_term_;
        result.message = "metadata proposal deadline already expired before admission";
        RecordProposeResult(false);
        return result;
      }

      PruneCompletedMetadataProposalsLocked();

      const auto completed_it = metadata_completed_proposals_.find(request_id);
      if (completed_it != metadata_completed_proposals_.end())
      {
        if (completed_it->second.fingerprint != fingerprint)
        {
          result.status = ProposeStatus::kApplyFailed;
          result.leader_id = config_.node_id;
          result.term = current_term_;
          result.message = "idempotency conflict: request_id maps to different command";
          RecordProposeResult(false);
          return result;
        }

        result = completed_it->second.result;
        RecordProposeResult(result.Ok());
        return result;
      }

      const auto inflight_it = metadata_inflight_proposals_.find(request_id);
      if (inflight_it != metadata_inflight_proposals_.end())
      {
        if (inflight_it->second->fingerprint != fingerprint)
        {
          result.status = ProposeStatus::kApplyFailed;
          result.leader_id = config_.node_id;
          result.term = current_term_;
          result.message = "idempotency conflict: request_id maps to different command";
          RecordProposeResult(false);
          return result;
        }

        tracker = inflight_it->second;
        joined_existing = true;
      }
      else
      {
        if (metadata_inflight_proposals_.size() >= kMaxInflightMetadataProposals)
        {
          result.status = ProposeStatus::kOverloaded;
          result.leader_id = config_.node_id;
          result.term = current_term_;
          result.message =
              "metadata proposal admission rejected: in-flight limit reached";
          RecordProposeResult(false);
          return result;
        }

        tracker = std::make_shared<MetadataProposalTracker>();
        tracker->fingerprint = fingerprint;
        metadata_inflight_proposals_.emplace(request_id, tracker);
      }
    }

    if (!joined_existing)
    {
      rpc_pool_.Submit(
          [this, request_id, metadata_command_data, tracker]()
          {
            ExecuteMetadataProposal(request_id, metadata_command_data, tracker);
          });
    }

    if (WaitForMetadataProposalTracker(tracker, wait_deadline, &result))
    {
      RecordProposeResult(result.Ok());
      return result;
    }

    {
      std::lock_guard<std::mutex> lk(mu_);
      result.status = ProposeStatus::kTimeout;
      result.leader_id = leader_id_;
      result.term = current_term_;
      result.message = "timed out waiting for metadata proposal completion";
    }
    RecordProposeResult(false);
    return result;
  }

  void RaftNode::ExecuteMetadataProposal(
      const std::string &request_id,
      const std::string &metadata_command_data,
      std::shared_ptr<MetadataProposalTracker> tracker)
  {
    Command command;
    command.type = CommandType::kMetadata;
    command.metadata_payload = metadata_command_data;

    ProposeResult result;
    std::string reason;
    std::string command_data;
    std::uint64_t log_index = 0;
    std::uint64_t term = 0;
    bool completed_in_lock_scope = false;

    {
      std::unique_lock<std::mutex> lk(mu_);

      if (!running_.load())
      {
        result.status = ProposeStatus::kNodeStopping;
        result.leader_id = leader_id_;
        result.term = current_term_;
        result.message = "node is stopping";
        completed_in_lock_scope = true;
      }
      else if (role_ != Role::kLeader)
      {
        result.status = ProposeStatus::kNotLeader;
        result.leader_id = leader_id_;
        result.term = current_term_;
        result.message = "node is not the leader";
        completed_in_lock_scope = true;
      }
      else if (!ValidateCommandUnlocked(command, &reason))
      {
        result.status = ProposeStatus::kInvalidCommand;
        result.leader_id = config_.node_id;
        result.term = current_term_;
        result.message = reason;
        completed_in_lock_scope = true;
      }
      else
      {
        command_data = command.Serialize();
        if (command_data.empty())
        {
          result.status = ProposeStatus::kInvalidCommand;
          result.leader_id = config_.node_id;
          result.term = current_term_;
          result.message = "failed to serialize command";
          completed_in_lock_scope = true;
        }

        if (!completed_in_lock_scope)
        {
          term = current_term_;
          log_index = AppendLocalLogUnlocked(command_data);
          if (log_index == 0)
          {
            result.status = ProposeStatus::kReplicationFailed;
            result.leader_id = config_.node_id;
            result.term = current_term_;
            result.message = "failed to append and persist local log entry";
            completed_in_lock_scope = true;
          }
        }

        if (!completed_in_lock_scope)
        {
          result.leader_id = config_.node_id;
          result.term = term;
          result.log_index = log_index;
          result.message = "log appended locally";
        }
      }
    }

    if (completed_in_lock_scope)
    {
      CompleteMetadataProposal(request_id, tracker, tracker->fingerprint, result);
      return;
    }

    const ReplicationOutcome replicated = ReplicateLogEntryToMajority(
        log_index,
        std::chrono::steady_clock::now() + ScaleDeadline(config_.rpc_deadline, 20));
    if (replicated != ReplicationOutcome::kReplicated)
    {
      {
        std::lock_guard<std::mutex> lk(mu_);
        result.leader_id = leader_id_;
        result.term = current_term_;
      }
      if (replicated == ReplicationOutcome::kTimeout)
      {
        result.status = ProposeStatus::kTimeout;
        result.message = "timed out waiting for majority replication";
      }
      else if (replicated == ReplicationOutcome::kLostLeadership)
      {
        result.status = ProposeStatus::kNotLeader;
        result.message = "lost leadership before the log entry reached a majority";
      }
      else
      {
        result.status = ProposeStatus::kReplicationFailed;
        result.message = "failed to replicate log entry to majority";
      }
      CompleteMetadataProposal(request_id, tracker, tracker->fingerprint, result);
      return;
    }

    {
      std::lock_guard<std::mutex> lk(mu_);
      AdvanceCommitIndexUnlocked();
    }

    ApplyResult apply_result = ApplyCommittedEntries();
    if (!apply_result.Ok)
    {
      result.status = ProposeStatus::kApplyFailed;
      result.message = apply_result.message;
      CompleteMetadataProposal(request_id, tracker, tracker->fingerprint, result);
      return;
    }

    {
      std::lock_guard<std::mutex> lk(mu_);
      if (last_applied_ < log_index)
      {
        result.status = ProposeStatus::kApplyFailed;
        result.message = "log committed but not applied";
        completed_in_lock_scope = true;
      }
    }

    if (completed_in_lock_scope)
    {
      CompleteMetadataProposal(request_id, tracker, tracker->fingerprint, result);
      return;
    }

    result.status = ProposeStatus::kOk;
    result.message = apply_result.message;
    CompleteMetadataProposal(request_id, tracker, tracker->fingerprint, result);
  }

  bool RaftNode::WaitForMetadataProposalTracker(
      const std::shared_ptr<MetadataProposalTracker> &tracker,
      std::chrono::steady_clock::time_point deadline,
      ProposeResult *result) const
  {
    if (tracker == nullptr)
    {
      return false;
    }

    std::unique_lock<std::mutex> lk(tracker->mu);
    while (!tracker->completed)
    {
      if (tracker->cv.wait_until(lk, deadline) == std::cv_status::timeout)
      {
        return false;
      }
    }

    if (result != nullptr)
    {
      *result = tracker->result;
    }
    return true;
  }

  void RaftNode::CompleteMetadataProposal(
      const std::string &request_id,
      const std::shared_ptr<MetadataProposalTracker> &tracker,
      const std::string &fingerprint,
      const ProposeResult &result)
  {
    if (tracker != nullptr)
    {
      {
        std::lock_guard<std::mutex> tracker_lk(tracker->mu);
        tracker->completed = true;
        tracker->result = result;
      }
      tracker->cv.notify_all();
    }

    std::lock_guard<std::mutex> lk(mu_);
    const auto inflight_it = metadata_inflight_proposals_.find(request_id);
    if (inflight_it != metadata_inflight_proposals_.end() &&
        inflight_it->second == tracker)
    {
      metadata_inflight_proposals_.erase(inflight_it);
    }
    if (result.status == ProposeStatus::kOk ||
        result.status == ProposeStatus::kApplyFailed ||
        result.status == ProposeStatus::kInvalidCommand)
    {
      metadata_completed_proposals_[request_id] =
          CompletedMetadataProposal{fingerprint, result};
      metadata_completed_proposal_order_.push_back(request_id);
      PruneCompletedMetadataProposalsLocked();
    }
  }

  void RaftNode::PruneCompletedMetadataProposalsLocked()
  {
    while (metadata_completed_proposal_order_.size() >
           kCompletedMetadataProposalCacheLimit)
    {
      const std::string request_id =
          metadata_completed_proposal_order_.front();
      metadata_completed_proposal_order_.erase(
          metadata_completed_proposal_order_.begin());
      metadata_completed_proposals_.erase(request_id);
    }
  }

  bool RaftNode::ValidateCommandUnlocked(const Command &command, std::string *reason) const
  {
    if (!command.IsValid())
    {
      if (reason != nullptr)
      {
        *reason = "invalid command";
      }
      return false;
    }

    const std::string serialized = command.Serialize();
    if (serialized.empty())
    {
      if (reason != nullptr)
      {
        *reason = "command serialization result is empty";
      }
      return false;
    }
    if (serialized.size() > config_.proposal_limits.max_command_bytes)
    {
      if (reason != nullptr)
      {
        *reason = "command size exceeds limit";
      }
      return false;
    }
    return true;
  }

  bool RaftNode::ProposeNoOpEntry()
  {
    std::uint64_t log_index = 0;

    {
      std::lock_guard<std::mutex> lk(mu_);
      if (!running_.load() || role_ != Role::kLeader)
      {
        return false;
      }
      log_index = AppendLocalLogUnlocked(kInternalNoOpCommand);
      if (log_index == 0)
      {
        return false;
      }
    }

    if (ReplicateLogEntryToMajority(log_index) != ReplicationOutcome::kReplicated)
    {
      return false;
    }

    {
      std::lock_guard<std::mutex> lk(mu_);
      AdvanceCommitIndexUnlocked();
    }

    ApplyResult apply_result = ApplyCommittedEntries();
    if (!apply_result.Ok)
    {
      Log(NodeTag(config_.node_id), "leader no-op apply failed, reason=", apply_result.message);
      return false;
    }

    return true;
  }

} // namespace raftdemo
