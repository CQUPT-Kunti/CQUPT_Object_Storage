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

  void RaftNode::CancelElectionTimerLocked()
  {
    // Cancel() may race with a callback which has already been dequeued by the
    // scheduler. The generation check makes such old callbacks harmless.
    ++election_timer_generation_;

    if (election_timer_id_)
    {
      scheduler_.Cancel(*election_timer_id_);
      election_timer_id_.reset();
    }
  }

  void RaftNode::ResetElectionTimerLocked()
  {
    CancelElectionTimerLocked();

    // Leaders send heartbeats; they do not wait for heartbeats from others.
    // Therefore a leader must not keep an election timer running.
    if (!running_.load() || role_ == Role::kLeader)
    {
      return;
    }

    const auto timeout = RandomElectionTimeoutLocked();
    const auto timer_generation = election_timer_generation_;
    auto weak = weak_from_this();
    election_timer_id_ = scheduler_.ScheduleAfter(timeout, [weak, timer_generation]
                                                  {
    if (auto self = weak.lock()) {
      self->OnElectionTimeout(timer_generation);
    } });
  }

  void RaftNode::ResetHeartbeatTimerLocked()
  {
    if (heartbeat_timer_id_)
    {
      scheduler_.Cancel(*heartbeat_timer_id_);
      heartbeat_timer_id_.reset();
    }

    if (role_ != Role::kLeader)
    {
      return;
    }

    auto weak = weak_from_this();
    const auto interval = config_.heartbeat_interval;
    heartbeat_timer_id_ = scheduler_.ScheduleAfter(interval, [weak]
                                                   {
    if (auto self = weak.lock()) {
      self->SendHeartbeats();
      std::lock_guard<std::mutex> lk(self->mu_);
      if (self->running_.load() && self->role_ == Role::kLeader) {
        self->ResetHeartbeatTimerLocked();
      }
    } });
  }

  std::chrono::milliseconds RaftNode::RandomElectionTimeoutLocked()
  {
    const auto min_ms = static_cast<int>(config_.election_timeout_min.count());
    const auto max_ms = static_cast<int>(config_.election_timeout_max.count());
    std::uniform_int_distribution<int> dist(min_ms, max_ms);
    return std::chrono::milliseconds(dist(rng_));
  }

  void RaftNode::OnElectionTimeout(std::uint64_t timer_generation)
  {
    {
      std::lock_guard<std::mutex> lk(mu_);

      if (!running_.load())
      {
        return;
      }

      // Ignore callbacks from stale election timers. This prevents an old timer
      // from starting a new election after this node has already become leader.
      if (timer_generation != election_timer_generation_)
      {
        return;
      }

      if (role_ == Role::kLeader)
      {
        return;
      }

      election_timer_id_.reset();
    }

    StartElection();
  }

  void RaftNode::StartElection()
  {
    std::uint64_t term = 0;
    std::uint64_t last_log_index = 0;
    std::uint64_t last_log_term = 0;
    std::vector<PeerConfig> peers;
    int quorum = 0;

    {
      std::lock_guard<std::mutex> lk(mu_);
      if (!running_.load() || role_ == Role::kLeader)
      {
        return;
      }

      const RuntimeMembershipSummary runtime_membership =
          BuildRuntimeMembershipSummaryLocked();
      if (runtime_membership.local_role != RuntimeMembershipRole::kVoter)
      {
        ResetElectionTimerLocked();
        Log(NodeTag(config_.node_id),
            "skip election because local runtime membership is non-voter, role=",
            RuntimeMembershipRoleName(runtime_membership.local_role));
        return;
      }

      RecordElectionStarted();

      const auto old_role = role_;
      const auto old_term = current_term_;
      const auto old_voted_for = voted_for_;
      const auto old_leader_id = leader_id_;

      role_ = Role::kCandidate;
      ++current_term_;
      voted_for_ = config_.node_id;
      leader_id_ = -1;

      std::string persist_error;
      if (!PersistStateLocked(&persist_error))
      {
        role_ = old_role;
        current_term_ = old_term;
        voted_for_ = old_voted_for;
        leader_id_ = old_leader_id;
        ResetElectionTimerLocked();
        Log(NodeTag(config_.node_id), "start election aborted, persist failed: ", persist_error);
        return;
      }

      term = current_term_;
      last_log_index = LastLogIndexLocked();
      last_log_term = LastLogTermLocked();
      peers.clear();
      peers.reserve(runtime_membership.voter_entries.size());
      for (const auto &entry : runtime_membership.voter_entries)
      {
        if (entry.raft_id == config_.node_id)
        {
          continue;
        }
        peers.push_back(PeerConfig{entry.raft_id, entry.address});
      }
      quorum = static_cast<int>(runtime_membership.committed_voter_quorum_size);

      ResetElectionTimerLocked();
      Log(NodeTag(config_.node_id), "start election, term=", term,
          ", last_log_index=", last_log_index, ", last_log_term=", last_log_term);
    }

    auto votes = std::make_shared<std::atomic<int>>(1);
    auto won = std::make_shared<std::atomic<bool>>(false);
    auto weak = weak_from_this();

    if (quorum <= 1)
    {
      OnElectionWon(term);
      return;
    }

    for (const auto &peer : peers)
    {
      rpc_pool_.Submit([weak, peer, term, last_log_index, last_log_term, votes, won, quorum]
                       {
      auto self = weak.lock();
      if (!self || !self->running_.load()) {
        return;
      }

      raft::VoteRequest request;
      request.set_term(term);
      request.set_candidate_id(self->config_.node_id);
      request.set_last_log_index(last_log_index);
      request.set_last_log_term(last_log_term);

      auto response = self->RequestVoteRpc(peer.node_id, request);
      if (!response.has_value()) {
        return;
      }

      {
        std::lock_guard<std::mutex> lk(self->mu_);
        if (!self->running_.load()) {
          return;
        }
        if (response->term() > self->current_term_) {
          self->BecomeFollowerLocked(response->term(), -1,
                                     "peer replied higher term in RequestVote");
          return;
        }
        if (self->role_ != Role::kCandidate || self->current_term_ != term) {
          return;
        }
      }

      if (!response->vote_granted()) {
        return;
      }

      const int total = votes->fetch_add(1) + 1;
      if (total >= quorum && !won->exchange(true)) {
        self->OnElectionWon(term);
      } });
    }
  }

  void RaftNode::OnElectionWon(std::uint64_t term)
  {
    bool should_send_heartbeat = false;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (!running_.load())
      {
        return;
      }
      if (role_ != Role::kCandidate || current_term_ != term)
      {
        return;
      }

      const RuntimeMembershipSummary runtime_membership =
          BuildRuntimeMembershipSummaryLocked();
      if (runtime_membership.local_role != RuntimeMembershipRole::kVoter)
      {
        Log(NodeTag(config_.node_id),
            "reject leadership transition because local runtime membership is non-voter, role=",
            RuntimeMembershipRoleName(runtime_membership.local_role));
        return;
      }

      BecomeLeaderLocked();
      should_send_heartbeat = true;
      Log(NodeTag(config_.node_id), "won election, become leader, term=", current_term_);
    }

    if (should_send_heartbeat)
    {
      if (!ProposeNoOpEntry())
      {
        Log(NodeTag(config_.node_id), "leader no-op append/replication did not complete");
      }
      SendHeartbeats();
    }
  }

  void RaftNode::SendHeartbeats()
  {
    std::vector<PeerConfig> peers;
    std::uint64_t term = 0;

    {
      std::lock_guard<std::mutex> lk(mu_);
      if (!running_.load() || role_ != Role::kLeader)
      {
        return;
      }
      peers = BuildUniqueCommittedVoterPeers(config_);
      const auto learner_peers = LearnerReplicationPeersLocked();
      peers.insert(peers.end(), learner_peers.begin(), learner_peers.end());
      term = current_term_;

      for (const auto &peer : peers)
      {
        GetOrCreateReplicatorLocked(peer);
      }
    }

    auto weak = weak_from_this();
    for (const auto &peer : peers)
    {
      rpc_pool_.Submit([weak, peer, term]
                       {
    auto self = weak.lock();
    if (!self || !self->running_.load()) {
      return;
    }

    Replicator* replicator = nullptr;
    {
      std::lock_guard<std::mutex> lk(self->mu_);
      if (!self->running_.load() || self->role_ != Role::kLeader || self->current_term_ != term) {
        return;
      }
      replicator = self->GetOrCreateReplicatorLocked(peer);
    }

    bool should_apply = false;
    if (replicator != nullptr) {
      replicator->ReplicateOnce(term, 0, &should_apply);
    }

    if (should_apply) {
      ApplyResult result = self->ApplyCommittedEntries();
      if (!result.Ok) {
        Log(NodeTag(self->config_.node_id),
            "apply committed entries failed after heartbeat replication, reason=",
            result.message);
      }
    } });
    }
  }

  bool RaftNode::BecomeFollowerLocked(std::uint64_t new_term, int new_leader,
                                      const std::string &reason)
  {
    const auto old_role = role_;
    const auto old_term = current_term_;
    const auto old_leader_id = leader_id_;
    bool hard_state_changed = false;

    if (new_term > current_term_)
    {
      current_term_ = new_term;
      voted_for_ = -1;
      hard_state_changed = true;
    }

    role_ = Role::kFollower;
    leader_id_ = new_leader;
    MaybeRecordLeaderChangeLocked(old_leader_id, leader_id_);

    if (heartbeat_timer_id_)
    {
      scheduler_.Cancel(*heartbeat_timer_id_);
      heartbeat_timer_id_.reset();
    }

    if (role_ != Role::kLeader)
    {
      ResetAllPendingLearnerReplicationStateLocked();
      pending_add_learner_proposals_.clear();
      inflight_atomic_batch_promotion_log_index_.reset();
    }

    ResetElectionTimerLocked();

    bool persist_ok = true;
    if (hard_state_changed)
    {
      std::string persist_error;
      persist_ok = PersistStateLocked(&persist_error);
      if (!persist_ok)
      {
        Log(NodeTag(config_.node_id), "persist follower hard state failed: ", persist_error);
      }
    }

    if (old_role != role_ || old_term != current_term_)
    {
      Log(NodeTag(config_.node_id), "become follower, term=", current_term_, ", leader=",
          leader_id_, ", reason=", reason);
    }

    return persist_ok;
  }

  void RaftNode::BecomeLeaderLocked()
  {
    const auto old_leader_id = leader_id_;
    role_ = Role::kLeader;
    leader_id_ = config_.node_id;
    MaybeRecordLeaderChangeLocked(old_leader_id, leader_id_);

    CancelElectionTimerLocked();

    const auto last_log_index = LastLogIndexLocked();
    ResetAllPendingLearnerReplicationStateLocked();
    pending_add_learner_proposals_.clear();
    inflight_atomic_batch_promotion_log_index_.reset();
    next_index_.clear();
    match_index_.clear();
    match_index_[config_.node_id] = last_log_index;
    next_index_[config_.node_id] = SafeAddOne(last_log_index);
    for (const auto &peer : config_.peers)
    {
      next_index_[peer.node_id] = SafeAddOne(last_log_index);
      match_index_[peer.node_id] = 0;
      EnsurePeerClientLocked(peer);
      GetOrCreateReplicatorLocked(peer);
    }

    ResetHeartbeatTimerLocked();
  }

  bool RaftNode::IsCandidateLogUpToDateLocked(std::uint64_t last_log_index,
                                              std::uint64_t last_log_term) const
  {
    const auto my_last_term = LastLogTermLocked();
    if (last_log_term != my_last_term)
    {
      return last_log_term > my_last_term;
    }
    return last_log_index >= LastLogIndexLocked();
  }

  void RaftNode::OnRequestVote(const raft::VoteRequest &request, raft::VoteResponse *response)
  {
    std::lock_guard<std::mutex> lk(mu_);
    response->set_term(current_term_);
    response->set_vote_granted(false);

    if (request.term() < current_term_)
    {
      return;
    }

    if (request.term() > current_term_)
    {
      if (!BecomeFollowerLocked(request.term(), -1, "received higher term vote request"))
      {
        response->set_term(current_term_);
        return;
      }
    }

    const RuntimeMembershipSummary runtime_membership =
        BuildRuntimeMembershipSummaryLocked();
    if (runtime_membership.local_role != RuntimeMembershipRole::kVoter)
    {
      response->set_term(current_term_);
      Log(NodeTag(config_.node_id),
          "reject vote request because local runtime membership is non-voter, role=",
          RuntimeMembershipRoleName(runtime_membership.local_role),
          ", candidate=", request.candidate_id(),
          ", term=", request.term());
      return;
    }

    const bool up_to_date =
        IsCandidateLogUpToDateLocked(request.last_log_index(), request.last_log_term());
    const bool can_vote = (voted_for_ == -1 || voted_for_ == request.candidate_id());

    if (can_vote && up_to_date)
    {
      const int old_voted_for = voted_for_;
      voted_for_ = request.candidate_id();

      std::string persist_error;
      if (PersistStateLocked(&persist_error))
      {
        response->set_vote_granted(true);
        ResetElectionTimerLocked();
        Log(NodeTag(config_.node_id), "grant vote to candidate=", request.candidate_id(),
            ", term=", current_term_);
      }
      else
      {
        voted_for_ = old_voted_for;
        Log(NodeTag(config_.node_id), "reject vote because persist failed, candidate=",
            request.candidate_id(), ", reason=", persist_error);
      }
    }

    response->set_term(current_term_);
  }

} // namespace raftdemo
