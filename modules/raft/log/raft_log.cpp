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

  std::uint64_t RaftNode::FirstLogIndexLocked() const
  {
    return log_.empty() ? last_snapshot_index_ : log_.front().index;
  }

  std::uint64_t RaftNode::LastLogIndexLocked() const
  {
    return log_.empty() ? last_snapshot_index_ : log_.back().index;
  }

  std::uint64_t RaftNode::LastLogTermLocked() const
  {
    return log_.empty() ? last_snapshot_term_ : log_.back().term;
  }

  bool RaftNode::HasLogAtIndexLocked(std::uint64_t index) const
  {
    if (log_.empty())
    {
      return false;
    }
    return index >= log_.front().index && index <= log_.back().index;
  }

  std::size_t RaftNode::LogOffsetLocked(std::uint64_t index) const
  {
    return static_cast<std::size_t>(index - log_.front().index);
  }

  const LogEntry *RaftNode::LogAtIndexLocked(std::uint64_t index) const
  {
    if (!HasLogAtIndexLocked(index))
    {
      return nullptr;
    }
    return &log_[LogOffsetLocked(index)];
  }

  std::uint64_t RaftNode::TermAtIndexLocked(std::uint64_t index) const
  {
    if (index == last_snapshot_index_)
    {
      return last_snapshot_term_;
    }
    const LogEntry *record = LogAtIndexLocked(index);
    return record == nullptr ? 0 : record->term;
  }

  std::uint64_t RaftNode::FirstIndexOfTermLocked(std::uint64_t term) const
  {
    for (const auto &record : log_)
    {
      if (record.term == term)
      {
        return record.index;
      }
    }
    return 0;
  }

  bool RaftNode::CompactLogPrefixLocked(std::uint64_t last_included_index,
                                        std::uint64_t last_included_term,
                                        std::string *reason)
  {
    return RestoreLogAfterSnapshotLocked(last_included_index, last_included_term,
                                         true, reason);
  }

  bool RaftNode::RestoreLogAfterSnapshotLocked(std::uint64_t last_included_index,
                                               std::uint64_t last_included_term,
                                               bool keep_suffix_when_boundary_matches,
                                               std::string *reason)
  {
    if (reason != nullptr)
    {
      reason->clear();
    }
    if (last_included_index <= last_snapshot_index_ && !log_.empty() &&
        log_.front().index == last_snapshot_index_)
    {
      return true;
    }

    bool keep_suffix = false;
    if (!log_.empty() && log_.front().index > last_included_index)
    {
      // WAL 已被压缩为从快照边界之后开始的连续后缀：全部保留。
      keep_suffix = true;
    }
    else if (keep_suffix_when_boundary_matches)
    {
      const LogEntry *boundary = LogAtIndexLocked(last_included_index);
      keep_suffix = boundary != nullptr && boundary->term == last_included_term;
      if (!keep_suffix && last_included_index == last_snapshot_index_)
      {
        keep_suffix = last_snapshot_term_ == last_included_term;
      }
    }

    std::vector<LogEntry> suffix;
    if (keep_suffix)
    {
      // 保留后缀必须从快照覆盖点的下一条开始连续，不能制造索引空洞。
      std::uint64_t expected_index = SafeAddOne(last_included_index);
      for (const auto &record : log_)
      {
        if (record.index <= last_included_index)
        {
          continue;
        }
        if (record.index != expected_index)
        {
          if (reason != nullptr)
          {
            *reason = "snapshot log suffix is not contiguous: expected_index=" +
                      std::to_string(expected_index) +
                      ", actual_index=" + std::to_string(record.index) +
                      ", snapshot_index=" + std::to_string(last_included_index);
          }
          return false;
        }
        suffix.push_back(record);
        expected_index = SafeAddOne(expected_index);
      }
    }

    std::vector<LogEntry> compacted;
    compacted.reserve(1 + suffix.size());
    compacted.push_back(LogEntry{last_included_index, last_included_term,
                                 LogEntryType::kSnapshotMarker,
                                 kLogEntryEncodingVersion, {}});
    for (auto &record : suffix)
    {
      compacted.push_back(std::move(record));
    }

    log_ = std::move(compacted);
    last_snapshot_index_ = last_included_index;
    last_snapshot_term_ = last_included_term;

    if (commit_index_ < last_snapshot_index_)
    {
      commit_index_ = last_snapshot_index_;
    }
    if (last_applied_ < last_snapshot_index_)
    {
      last_applied_ = last_snapshot_index_;
    }
    RecomputeEffectiveMembershipLocked();
    return true;
  }

  void RaftNode::SetAppendEntriesConflictHintLocked(
      std::uint64_t probe_index, raft::AppendEntriesResponse *response) const
  {
    if (response == nullptr)
    {
      return;
    }

    response->set_last_log_index(LastLogIndexLocked());
    response->set_conflict_index(0);
    response->set_conflict_term(0);

    if (probe_index < last_snapshot_index_)
    {
      response->set_conflict_index(SafeAddOne(last_snapshot_index_));
      return;
    }

    if (!HasLogAtIndexLocked(probe_index))
    {
      response->set_conflict_index(SafeAddOne(LastLogIndexLocked()));
      return;
    }

    const std::uint64_t conflict_term = TermAtIndexLocked(probe_index);
    response->set_conflict_term(conflict_term);
    response->set_conflict_index(FirstIndexOfTermLocked(conflict_term));
  }

  std::uint64_t RaftNode::AppendLocalLogUnlocked(std::vector<std::uint8_t> payload,
                                                 LogEntryType entry_type)
  {
    const std::uint64_t new_index = SafeAddOne(LastLogIndexLocked());
    LogEntry new_entry{
        new_index,
        current_term_,
        entry_type,
        kLogEntryEncodingVersion,
        std::move(payload),
    };
    log_.push_back(new_entry);

    match_index_[config_.node_id] = new_index;
    next_index_[config_.node_id] = SafeAddOne(new_index);

    std::string persist_error;
    if (!PersistLogAppendLocked({new_entry}, &persist_error))
    {
      log_.pop_back();
      match_index_[config_.node_id] = LastLogIndexLocked();
      next_index_[config_.node_id] = SafeAddOne(LastLogIndexLocked());
      // 追加可能已部分写入：清理 >= new_index 的尾部，保持 WAL 与内存日志一致。
      std::string truncate_error;
      if (!PersistLogTruncateLocked(new_index, &truncate_error))
      {
        Log(NodeTag(config_.node_id), "rollback local log WAL tail failed: ", truncate_error);
      }
      Log(NodeTag(config_.node_id), "append local log persist failed: ", persist_error);
      return 0;
    }

    return new_index;
  }

} // namespace raftdemo
