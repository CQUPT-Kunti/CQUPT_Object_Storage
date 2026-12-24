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

  ProposeResult RaftNode::Propose(const Command &command)
  {
    ProposeResult result;
    std::string reason;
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

      // 不透明二进制 payload 直接写入日志（0 字节合法；大小已在上方统一校验）
      term = current_term_;
      log_index = AppendLocalLogUnlocked(command.payload, LogEntryType::kBusiness);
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
    result.message = apply_result.message;
    RecordProposeResult(true);
    return result;
  }

  bool RaftNode::ValidateCommandUnlocked(const Command &command, std::string *reason) const
  {
    if (state_machine_ == nullptr)
    {
      if (reason != nullptr)
      {
        *reason = "state machine is not configured";
      }
      return false;
    }
    if (!command.IsValid())
    {
      if (reason != nullptr)
      {
        *reason = "invalid command";
      }
      return false;
    }

    // 0 字节合法；仅按单条日志 payload 上限拒绝（4 MiB 默认阈值，不截断）。
    if (command.payload.size() > config_.limits.max_entry_bytes)
    {
      if (reason != nullptr)
      {
        *reason = "log entry payload size " +
                  std::to_string(command.payload.size()) +
                  " exceeds max_entry_bytes limit " +
                  std::to_string(config_.limits.max_entry_bytes);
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
      log_index = AppendLocalLogUnlocked({}, LogEntryType::kNoOp);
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
