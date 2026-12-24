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

  ApplyResult RaftNode::ApplyCommittedEntries()
  {
    std::lock_guard<std::mutex> apply_lk(apply_mu_);

    while (true)
    {
      std::uint64_t apply_index = 0;
      std::uint64_t apply_term = 0;
      std::vector<std::uint8_t> payload;
      LogEntryType entry_type = LogEntryType::kBusiness;
      IStateMachine *state_machine = nullptr;

      {
        std::lock_guard<std::mutex> lk(mu_);

        if (last_applied_ < last_snapshot_index_)
        {
          last_applied_ = last_snapshot_index_;
        }

        if (last_applied_ >= commit_index_)
        {
          return {true, "nothing to apply"};
        }

        apply_index = last_applied_ + 1;

        if (!HasLogAtIndexLocked(apply_index))
        {
          std::ostringstream oss;
          oss << "apply index out of range, apply_index=" << apply_index
              << ", commit_index=" << commit_index_
              << ", last_applied=" << last_applied_
              << ", last_snapshot_index=" << last_snapshot_index_
              << ", first_log_index=" << FirstLogIndexLocked()
              << ", last_log_index=" << LastLogIndexLocked();
          return {false, oss.str()};
        }

        const LogEntry *record = LogAtIndexLocked(apply_index);
        if (record == nullptr)
        {
          std::ostringstream oss;
          oss << "apply log record is missing, apply_index=" << apply_index
              << ", commit_index=" << commit_index_
              << ", last_applied=" << last_applied_
              << ", last_snapshot_index=" << last_snapshot_index_
              << ", first_log_index=" << FirstLogIndexLocked()
              << ", last_log_index=" << LastLogIndexLocked();
          return {false, oss.str()};
        }

        payload = record->payload;
        entry_type = record->entry_type;
        apply_term = record->term;
        state_machine = state_machine_.get();
      }

      ApplyResult result;
      switch (entry_type)
      {
      case LogEntryType::kBusiness:
      {
        if (state_machine == nullptr)
        {
          return {false, "state machine is null"};
        }
        result = state_machine->Apply(
            apply_index, apply_term,
            std::span<const std::uint8_t>(payload.data(), payload.size()));
        break;
      }
      case LogEntryType::kMembership:
      {
        result = ApplyAtomicBatchPromotionCommand(apply_index, payload);
        if (result.Ok && state_machine != nullptr)
        {
          state_machine->OnInternalEntryApplied(apply_index, apply_term);
        }
        break;
      }
      case LogEntryType::kNoOp:
      case LogEntryType::kSnapshotMarker:
      {
        // 内部条目不进入业务 Apply：只推进状态机已应用边界。
        result = {true, "internal entry applied"};
        if (state_machine != nullptr)
        {
          state_machine->OnInternalEntryApplied(apply_index, apply_term);
        }
        break;
      }
      default:
      {
        result = {false, "unknown log entry type"};
        break;
      }
      }
      if (!result.Ok)
      {
        Log(NodeTag(config_.node_id),
            "state machine apply failed, index=", apply_index,
            ", reason=", result.message);
        return result;
      }

      {
        std::lock_guard<std::mutex> lk(mu_);
        if (last_applied_ < apply_index)
        {
          last_applied_ = apply_index;
          std::string persist_error;
          if (!PersistStateLocked(&persist_error))
          {
            Log(NodeTag(config_.node_id), "persist last applied after apply failed: ", persist_error);
            return {false, persist_error};
          }
        }
        MaybeScheduleSnapshotLocked(false);
      }
    }
  }

} // namespace raftdemo
