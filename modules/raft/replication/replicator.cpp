#include "raft/replication/replicator.h"

#include <algorithm>
#include <chrono>
#include <limits>
#include <sstream>
#include <string>
#include <utility>

#include "raft/runtime/logging.h"
#include "raft/core/raft_node.h"

namespace raftdemo
{
  namespace
  {
    constexpr auto kInitialRetryBackoff = std::chrono::milliseconds(20);
    constexpr auto kMaxRetryBackoff = std::chrono::milliseconds(500);
    constexpr auto kMinReplicationRetryDelay = std::chrono::milliseconds(2);

    std::uint64_t SafeAddOne(std::uint64_t value)
    {
      return value == std::numeric_limits<std::uint64_t>::max() ? value : value + 1;
    }

    const char *ReplicationTargetRoleName(const ReplicationTargetRole role)
    {
      switch (role)
      {
      case ReplicationTargetRole::kCommittedVoter:
        return "committed_voter";
      case ReplicationTargetRole::kLearner:
        return "learner";
      }
      return "unknown";
    }
  } // namespace

  Replicator::Replicator(RaftNode &node,
                         PeerConfig peer,
                         ReplicationTargetRole target_role)
      : node_(node),
        peer_(std::move(peer)),
        target_role_(target_role),
        retry_backoff_(kInitialRetryBackoff)
  {
  }

  int Replicator::PeerId() const
  {
    return peer_.node_id;
  }

  ReplicationTargetRole Replicator::TargetRole() const
  {
    return target_role_;
  }

  bool Replicator::HasInflightRpc() const
  {
    std::lock_guard<std::mutex> lk(mu_);
    return append_inflight_ || snapshot_inflight_;
  }

  std::uint64_t Replicator::InflightEntries() const
  {
    std::lock_guard<std::mutex> lk(mu_);
    return static_cast<std::uint64_t>(inflight_entries_);
  }

  std::uint64_t Replicator::InflightBytes() const
  {
    std::lock_guard<std::mutex> lk(mu_);
    return static_cast<std::uint64_t>(inflight_bytes_);
  }

  std::chrono::milliseconds Replicator::RetryDelay() const
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (next_retry_time_ != std::chrono::steady_clock::time_point{})
    {
      const auto now = std::chrono::steady_clock::now();
      if (now < next_retry_time_)
      {
        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(next_retry_time_ - now);
        return std::max(kMinReplicationRetryDelay, remaining);
      }
    }
    return kMinReplicationRetryDelay;
  }

  std::string Replicator::DebugString() const
  {
    std::lock_guard<std::mutex> lk(mu_);
    std::ostringstream oss;
    oss << "peer=" << peer_.node_id
        << ", target_role=" << ReplicationTargetRoleName(target_role_)
        << ", append_inflight=" << append_inflight_
        << ", inflight_entries=" << inflight_entries_
        << ", inflight_bytes=" << inflight_bytes_
        << ", snapshot_inflight=" << snapshot_inflight_
        << ", backoff_ms=" << retry_backoff_.count()
        << ", append_rpc_started=" << append_rpc_started_
        << ", append_rpc_finished=" << append_rpc_finished_
        << ", snapshot_rpc_started=" << snapshot_rpc_started_
        << ", snapshot_rpc_finished=" << snapshot_rpc_finished_
        << ", snapshot_rpc_succeeded=" << snapshot_rpc_succeeded_
        << ", snapshot_rpc_failed=" << snapshot_rpc_failed_
        << ", transport_failures=" << transport_failures_;
    if (last_snapshot_index_ > 0)
    {
      oss << ", last_snapshot_index=" << last_snapshot_index_
          << ", last_snapshot_term=" << last_snapshot_term_
          << ", last_snapshot_applied_index=" << last_snapshot_applied_index_
          << ", last_snapshot_peer_log_index=" << last_snapshot_peer_log_index_;
    }
    return oss.str();
  }

  bool Replicator::ReplicateOnce(std::uint64_t leader_term, std::uint64_t target_index,
                                 bool *should_apply)
  {
    if (should_apply != nullptr)
    {
      *should_apply = false;
    }

    raft::AppendEntriesRequest request;
    bool should_install_snapshot = false;
    std::uint64_t attempt_id = 0;
    std::uint64_t attempt_prev_index = 0;
    std::uint64_t attempt_last_sent_index = 0;

    {
      std::lock_guard<std::mutex> replicator_lk(mu_);

      if (IsTargetMatched(target_index))
      {
        return true;
      }

      // 每个 Peer 自身是有界窗口：已经有一批在途时不再发送新批；慢 Peer 只阻塞
      // 自己的复制 worker，不会占用其他 Peer 的复制 worker。
      if (append_inflight_ || snapshot_inflight_)
      {
        return false;
      }

      const auto now = std::chrono::steady_clock::now();
      if (IsBackoffActiveLocked(now))
      {
        return false;
      }

      if (!BuildAppendEntriesRequest(leader_term, &request, &should_install_snapshot))
      {
        return false;
      }

      if (should_install_snapshot)
      {
        snapshot_inflight_ = true;
        ++snapshot_rpc_started_;
      }
      else
      {
        const RaftLimits &limits = node_.config_.limits;
        const std::size_t request_entries =
            static_cast<std::size_t>(request.entries_size());
        std::size_t request_bytes = 0;
        for (int i = 0; i < request.entries_size(); ++i)
        {
          request_bytes += request.entries(i).payload().size();
        }
        if (request_entries > limits.max_inflight_entries ||
            (request_entries > 1 && request_bytes > limits.max_inflight_bytes))
        {
          return false;
        }

        append_inflight_ = true;
        ++append_rpc_started_;
        attempt_id = ++append_attempt_seq_;
        inflight_attempt_id_ = attempt_id;
        inflight_prev_index_ = request.prev_log_index();
        inflight_last_sent_index_ =
            request_entries > 0 ? request.entries(request.entries_size() - 1).index()
                                : request.prev_log_index();
        inflight_entries_ = request_entries;
        inflight_bytes_ = request_bytes;
        attempt_prev_index = inflight_prev_index_;
        attempt_last_sent_index = inflight_last_sent_index_;
      }
    }

    if (should_install_snapshot)
    {
      RaftNode::SnapshotProgress progress;
      const bool ok = node_.SendInstallSnapshotToPeer(peer_.node_id, leader_term, &progress);

      {
        std::lock_guard<std::mutex> replicator_lk(mu_);
        FinishSnapshotRpcLocked();
        const std::uint64_t previous_snapshot_index = last_snapshot_index_;
        if (progress.last_snapshot_index > previous_snapshot_index)
        {
          last_snapshot_index_ = progress.last_snapshot_index;
          last_snapshot_term_ = progress.last_snapshot_term;
        }
        else if (progress.last_snapshot_index == previous_snapshot_index)
        {
          last_snapshot_term_ =
              std::max<std::uint64_t>(last_snapshot_term_, progress.last_snapshot_term);
        }
        last_snapshot_applied_index_ =
            std::max<std::uint64_t>(last_snapshot_applied_index_,
                                    progress.last_applied_index);
        last_snapshot_peer_log_index_ =
            std::max<std::uint64_t>(last_snapshot_peer_log_index_,
                                    progress.last_log_index);
        if (ok)
        {
          ++snapshot_rpc_succeeded_;
          ResetBackoffLocked();
        }
        else
        {
          ++snapshot_rpc_failed_;
          RecordTransportFailureLocked();
        }
      }

      if (target_index == 0)
      {
        return ok;
      }
      return ok && IsTargetMatched(target_index);
    }

    auto response = node_.AppendEntriesRpc(peer_.node_id, request);
    if (!response.has_value())
    {
      std::lock_guard<std::mutex> replicator_lk(mu_);
      FinishAppendRpcLocked();
      RecordTransportFailureLocked();
      return false;
    }

    bool matched = false;
    bool response_success = response->success();
    {
      // 过期/重复响应防护：只接受当前在途 attempt 的响应。
      std::lock_guard<std::mutex> replicator_lk(mu_);
      if (attempt_id == 0 || attempt_id != inflight_attempt_id_)
      {
        return false;
      }
    }
    matched = HandleAppendEntriesResponse(leader_term, target_index, *response,
                                          attempt_id, attempt_prev_index,
                                          attempt_last_sent_index, should_apply);

    {
      std::lock_guard<std::mutex> replicator_lk(mu_);
      FinishAppendRpcLocked();
      // A successful AppendEntries or a valid rejection both mean the peer
      // responded and the replication state moved forward or backward
      // deliberately.  Only transport failures/backpressure use retry backoff.
      if (response_success)
      {
        ResetBackoffLocked();
      }
      else
      {
        next_retry_time_ = std::chrono::steady_clock::now();
      }
    }

    return matched;
  }

  bool Replicator::BuildAppendEntriesRequest(std::uint64_t leader_term,
                                             raft::AppendEntriesRequest *request,
                                             bool *should_install_snapshot)
  {
    if (request == nullptr || should_install_snapshot == nullptr)
    {
      return false;
    }

    *should_install_snapshot = false;

    std::lock_guard<std::mutex> lk(node_.mu_);
    if (!node_.running_.load() || node_.role_ != Role::kLeader ||
        node_.current_term_ != leader_term)
    {
      return false;
    }

    auto &next_index = node_.next_index_[peer_.node_id];
    if (next_index == 0)
    {
      next_index = SafeAddOne(node_.LastLogIndexLocked());
    }

    // If the follower needs a log entry earlier than the first log retained by
    // the leader, normal AppendEntries cannot repair it.  Install snapshot first.
    if (next_index <= node_.FirstLogIndexLocked())
    {
      *should_install_snapshot = true;
      return true;
    }

    const std::uint64_t prev_log_index = next_index - 1;
    const std::uint64_t prev_log_term = node_.TermAtIndexLocked(prev_log_index);
    if (prev_log_term == 0 && prev_log_index != 0)
    {
      *should_install_snapshot = true;
      return true;
    }

    request->set_term(leader_term);
    request->set_leader_id(node_.config_.node_id);
    request->set_prev_log_index(prev_log_index);
    request->set_prev_log_term(prev_log_term);
    request->set_leader_commit(node_.commit_index_);

    const RaftLimits &limits = node_.config_.limits;
    // 单批既受 AppendEntries 批量预算限制，也受每 Peer 在途窗口限制。
    const std::size_t batch_entry_budget =
        std::min(limits.max_append_entries_count, limits.max_inflight_entries);
    const std::size_t batch_byte_budget =
        std::min(limits.max_append_entries_bytes, limits.max_inflight_bytes);
    std::size_t entry_count = 0;
    std::size_t bytes_count = 0;
    for (std::uint64_t index = next_index;
         index <= node_.LastLogIndexLocked() &&
         entry_count < batch_entry_budget;
         ++index)
    {
      const LogEntry *record = node_.LogAtIndexLocked(index);
      if (record == nullptr)
      {
        break;
      }

      // 批量预算独立于单条日志上限：超过预算的条目单独放行（entry_count == 0），
      // 由单条上限与 gRPC 消息上限共同约束请求大小。
      const std::size_t next_bytes = bytes_count + record->payload.size();
      if (entry_count > 0 && next_bytes > batch_byte_budget)
      {
        break;
      }

      auto *entry = request->add_entries();
      entry->set_index(record->index);
      entry->set_term(record->term);
      entry->set_encoding_version(record->encoding_version);
      entry->set_entry_type(static_cast<std::uint32_t>(record->entry_type));
      if (!record->payload.empty())
      {
        entry->set_payload(record->payload.data(), record->payload.size());
      }
      bytes_count = next_bytes;
      ++entry_count;
    }

    return true;
  }

  bool Replicator::HandleAppendEntriesResponse(std::uint64_t leader_term,
                                               std::uint64_t target_index,
                                               const raft::AppendEntriesResponse &response,
                                               std::uint64_t attempt_id,
                                               std::uint64_t attempt_prev_index,
                                               std::uint64_t attempt_last_sent_index,
                                               bool *should_apply)
  {
    std::lock_guard<std::mutex> lk(node_.mu_);
    if (!node_.running_.load())
    {
      return false;
    }

    if (response.term() > node_.current_term_)
    {
      node_.BecomeFollowerLocked(response.term(), -1,
                                 "peer replied higher term in AppendEntries");
      return false;
    }

    if (node_.role_ != Role::kLeader || node_.current_term_ != leader_term)
    {
      return false;
    }

    // 旧 Term / 过期响应：直接忽略，不回退 next_index/match_index，不推进 commit。
    if (response.term() < node_.current_term_)
    {
      return false;
    }

    if (attempt_id == 0)
    {
      return false;
    }

    if (response.success())
    {
      auto &match_index = node_.match_index_[peer_.node_id];
      auto &next_index = node_.next_index_[peer_.node_id];

      // 响应只能证明本次实际发送的日志范围：乱序、重复或伪造的
      // match_index 若越过本次发送尾部，最多推进到 attempt_last_sent_index，
      // 不允许跨缺口推进，也不允许越过 Leader 当前日志尾部。
      std::uint64_t reported_match = response.match_index();
      const std::uint64_t upper_bound =
          std::min<std::uint64_t>(attempt_last_sent_index, node_.LastLogIndexLocked());
      if (reported_match > upper_bound)
      {
        reported_match = upper_bound;
      }
      // success 至少应确认 prev_log_index 已匹配，否则视为无效/乱序响应。
      if (reported_match < attempt_prev_index)
      {
        return false;
      }

      if (reported_match > match_index)
      {
        match_index = reported_match;
      }
      // next_index 只增不减（除非确定冲突由拒绝路径回退），且始终位于 match 之后。
      next_index = std::max<std::uint64_t>(next_index, SafeAddOne(match_index));

      if (target_role_ == ReplicationTargetRole::kCommittedVoter)
      {
        const std::uint64_t old_commit_index = node_.commit_index_;
        node_.AdvanceCommitIndexUnlocked();
        if (should_apply != nullptr && node_.commit_index_ > old_commit_index)
        {
          *should_apply = true;
        }
      }

      // 即使 commit 未变化，也要唤醒等待多数派匹配的 Propose。
      node_.replication_cv_.notify_all();
      return target_index == 0 || match_index >= target_index;
    }

    auto &next_index = node_.next_index_[peer_.node_id];
    auto &match_index = node_.match_index_[peer_.node_id];
    const std::uint64_t matched_floor = SafeAddOne(match_index);
    std::uint64_t hinted_next = 0;

    if (response.conflict_term() != 0)
    {
      for (auto it = node_.log_.rbegin(); it != node_.log_.rend(); ++it)
      {
        if (it->term == response.conflict_term())
        {
          hinted_next = SafeAddOne(it->index);
          break;
        }
      }

      if (hinted_next == 0)
      {
        hinted_next = response.conflict_index();
      }
    }
    else if (response.conflict_index() != 0)
    {
      hinted_next = response.conflict_index();
    }
    else
    {
      hinted_next = SafeAddOne(response.last_log_index());
    }

    const std::uint64_t leader_last_next = SafeAddOne(node_.LastLogIndexLocked());
    if (hinted_next > leader_last_next)
    {
      hinted_next = leader_last_next;
    }
    if (hinted_next == 0)
    {
      hinted_next = next_index > 1 ? next_index - 1 : 1;
    }

    // 确定冲突回退不能退到已知已匹配前缀之前（不能跨过 match_index），
    // 也不能把 next_index 向前推；重复/过期拒绝响应因此是幂等且不回退的。
    if (hinted_next < matched_floor)
    {
      hinted_next = matched_floor;
    }
    if (next_index == 0 || hinted_next < next_index)
    {
      next_index = hinted_next;
    }

    // Do not clamp next_index to FirstLogIndex here.  Leaving it below the
    // retained log boundary lets BuildAppendEntriesRequest switch to
    // InstallSnapshot on the next attempt.
    return false;
  }

  bool Replicator::IsTargetMatched(std::uint64_t target_index) const
  {
    if (target_index == 0)
    {
      return false;
    }

    std::lock_guard<std::mutex> lk(node_.mu_);
    const auto it = node_.match_index_.find(peer_.node_id);
    return it != node_.match_index_.end() && it->second >= target_index;
  }

  bool Replicator::IsBackoffActiveLocked(std::chrono::steady_clock::time_point now) const
  {
    return next_retry_time_ != std::chrono::steady_clock::time_point{} && now < next_retry_time_;
  }

  void Replicator::ResetBackoffLocked()
  {
    retry_backoff_ = kInitialRetryBackoff;
    next_retry_time_ = std::chrono::steady_clock::time_point{};
  }

  void Replicator::RecordTransportFailureLocked()
  {
    ++transport_failures_;
    const auto now = std::chrono::steady_clock::now();
    next_retry_time_ = now + retry_backoff_;
    retry_backoff_ = std::min(kMaxRetryBackoff, retry_backoff_ * 2);
  }

  void Replicator::FinishAppendRpcLocked()
  {
    append_inflight_ = false;
    inflight_attempt_id_ = 0;
    inflight_prev_index_ = 0;
    inflight_last_sent_index_ = 0;
    inflight_entries_ = 0;
    inflight_bytes_ = 0;
    ++append_rpc_finished_;
  }

  void Replicator::FinishSnapshotRpcLocked()
  {
    snapshot_inflight_ = false;
    ++snapshot_rpc_finished_;
  }

} // namespace raftdemo
