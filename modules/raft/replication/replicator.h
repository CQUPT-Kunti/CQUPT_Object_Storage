#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>

#include "raft.pb.h"
#include "raft/common/config.h"

namespace raftdemo
{

  class RaftNode;

  enum class ReplicationTargetRole : std::uint8_t
  {
    kCommittedVoter = 0,
    kLearner = 1,
  };

  class Replicator
  {
  public:
    Replicator(RaftNode &node, PeerConfig peer, ReplicationTargetRole target_role);

    int PeerId() const;
    ReplicationTargetRole TargetRole() const;

    // Replicate at most one batch to this follower. target_index == 0 means a
    // heartbeat/probe replication. When target_index > 0, the return value tells
    // whether this follower is known to have replicated at least target_index.
    bool ReplicateOnce(std::uint64_t leader_term, std::uint64_t target_index,
                       bool *should_apply);

    // Runtime state helpers for tests/debugging. They do not affect consensus.
    // 复制 worker 在未匹配时的建议等待时长（退避中返回剩余时间，否则返回最小重试间隔）。
    std::chrono::milliseconds RetryDelay() const;

  private:
    bool BuildAppendEntriesRequest(std::uint64_t leader_term,
                                   raft::AppendEntriesRequest *request,
                                   bool *should_install_snapshot);
    bool HandleAppendEntriesResponse(std::uint64_t leader_term,
                                     std::uint64_t target_index,
                                     const raft::AppendEntriesResponse &response,
                                     std::uint64_t attempt_prev_index,
                                     std::uint64_t attempt_last_sent_index,
                                     bool *should_apply);

    bool IsTargetMatched(std::uint64_t target_index) const;
    bool IsBackoffActiveLocked(std::chrono::steady_clock::time_point now) const;
    void ResetBackoffLocked();
    void RecordTransportFailureLocked();
    void FinishAppendRpcLocked();

    RaftNode &node_;
    PeerConfig peer_;
    ReplicationTargetRole target_role_{ReplicationTargetRole::kCommittedVoter};
    mutable std::mutex mu_;

    bool append_inflight_{false};
    bool snapshot_inflight_{false};
    std::chrono::steady_clock::time_point next_retry_time_{};
    std::chrono::milliseconds retry_backoff_{std::chrono::milliseconds(20)};
  };

} // namespace raftdemo
