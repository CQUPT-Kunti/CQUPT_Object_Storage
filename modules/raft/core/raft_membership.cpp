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

  RuntimeMembershipSummary RaftNode::GetRuntimeMembershipSummary() const
  {
    std::lock_guard<std::mutex> lk(mu_);
    return BuildRuntimeMembershipSummaryLocked();
  }

  CommittedMembershipQuorumSummary RaftNode::GetCommittedMembershipQuorumSummary() const
  {
    std::lock_guard<std::mutex> lk(mu_);

    CommittedMembershipQuorumSummary summary;
    summary.committed_log_index = commit_index_;
    summary.committed_term = TermAtIndexLocked(commit_index_);

    // 当前阶段 RaftNode 内部没有运行时 membership authority；诊断摘要必须只读取
    // 已提交配置边界下当前节点已知的成员集，不能根据 live 节点或 ViewNode 观测降 quorum。
    summary.voter_ids = BuildCommittedVoterIdsForLocalRole(
        config_, local_runtime_membership_role_hint_);

    // 第一阶段暂未把 learner membership 下沉到 RaftNode 运行时，因此这里保持只读空集，
    // 避免把 registered-only 或观测节点误计入 committed voter quorum。
    summary.voter_count = summary.voter_ids.size();
    summary.learner_count = summary.learner_ids.size();
    summary.quorum_size = ComputeCommittedVoterQuorumSize(summary.voter_count);
    summary.local_role = std::binary_search(summary.voter_ids.begin(),
                                            summary.voter_ids.end(),
                                            config_.node_id)
                             ? CommittedMembershipRole::kVoter
                             : CommittedMembershipRole::kNonMember;
    return summary;
  }

  RuntimeMembershipSummary RaftNode::BuildRuntimeMembershipSummaryLocked() const
  {
    RuntimeMembershipSummary summary;
    summary.committed_log_index = commit_index_;
    summary.committed_term = TermAtIndexLocked(commit_index_);

    std::map<std::int32_t, RuntimeMembershipEntry> voter_entries_by_id;
    if (local_runtime_membership_role_hint_ != RuntimeMembershipRole::kLearner &&
        local_runtime_membership_role_hint_ != RuntimeMembershipRole::kNonMember)
    {
      voter_entries_by_id.emplace(
          config_.node_id,
          MakeCommittedVoterRuntimeEntry(config_.node_id, config_.address));
    }
    for (const auto &peer : BuildUniqueCommittedVoterPeers(config_))
    {
      voter_entries_by_id.try_emplace(
          peer.node_id,
          MakeCommittedVoterRuntimeEntry(peer.node_id, peer.address));
    }

    for (const auto &[raft_id, entry] : voter_entries_by_id)
    {
      auto voter_entry = entry;
      if (const auto match_it = match_index_.find(raft_id); match_it != match_index_.end())
      {
        voter_entry.match_index = match_it->second;
      }
      if (const auto next_it = next_index_.find(raft_id); next_it != next_index_.end())
      {
        voter_entry.next_index = next_it->second;
      }
      if (raft_id == config_.node_id)
      {
        voter_entry.last_snapshot_index = last_snapshot_index_;
        voter_entry.last_snapshot_term = last_snapshot_term_;
        voter_entry.last_applied_index = last_applied_;
        voter_entry.observed_last_log_index = LastLogIndexLocked();
      }
      else if (const auto snapshot_it = peer_snapshot_progress_.find(raft_id);
               snapshot_it != peer_snapshot_progress_.end())
      {
        voter_entry.last_snapshot_index = snapshot_it->second.last_snapshot_index;
        voter_entry.last_snapshot_term = snapshot_it->second.last_snapshot_term;
        voter_entry.last_applied_index = snapshot_it->second.last_applied_index;
        voter_entry.observed_last_log_index = snapshot_it->second.last_log_index;
      }
      summary.voter_ids.push_back(raft_id);
      summary.voter_entries.push_back(std::move(voter_entry));
    }

    if (local_runtime_membership_role_hint_ == RuntimeMembershipRole::kLearner)
    {
      RuntimeMembershipEntry local_learner_entry;
      local_learner_entry.raft_id = config_.node_id;
      local_learner_entry.address = config_.address;
      local_learner_entry.role = RuntimeMembershipRole::kLearner;
      local_learner_entry.committed = false;
      local_learner_entry.pending = false;
      if (const auto match_it = match_index_.find(local_learner_entry.raft_id);
          match_it != match_index_.end())
      {
        local_learner_entry.match_index = match_it->second;
      }
      if (const auto next_it = next_index_.find(local_learner_entry.raft_id);
          next_it != next_index_.end())
      {
        local_learner_entry.next_index = next_it->second;
      }
      local_learner_entry.last_snapshot_index = last_snapshot_index_;
      local_learner_entry.last_snapshot_term = last_snapshot_term_;
      local_learner_entry.last_applied_index = last_applied_;
      local_learner_entry.observed_last_log_index = LastLogIndexLocked();
      summary.learner_ids.push_back(local_learner_entry.raft_id);
      summary.learner_entries.push_back(local_learner_entry);
    }

    for (const auto &pending_proposal : pending_add_learner_proposals_)
    {
      RuntimeMembershipEntry learner_entry;
      learner_entry.raft_id = pending_proposal.candidate_raft_id;
      learner_entry.address = pending_proposal.candidate_raft_address;
      learner_entry.role = RuntimeMembershipRole::kLearner;
      learner_entry.committed = false;
      learner_entry.pending = true;
      if (const auto match_it = match_index_.find(learner_entry.raft_id);
          match_it != match_index_.end())
      {
        learner_entry.match_index = match_it->second;
      }
      if (const auto next_it = next_index_.find(learner_entry.raft_id);
          next_it != next_index_.end())
      {
        learner_entry.next_index = next_it->second;
      }
      if (const auto snapshot_it = peer_snapshot_progress_.find(learner_entry.raft_id);
          snapshot_it != peer_snapshot_progress_.end())
      {
        learner_entry.last_snapshot_index = snapshot_it->second.last_snapshot_index;
        learner_entry.last_snapshot_term = snapshot_it->second.last_snapshot_term;
        learner_entry.last_applied_index = snapshot_it->second.last_applied_index;
        learner_entry.observed_last_log_index = snapshot_it->second.last_log_index;
      }
      learner_entry.canonical_node_id = pending_proposal.node_id;
      learner_entry.candidate_incarnation_id =
          pending_proposal.candidate_incarnation_id;
      learner_entry.candidate_sequence =
          pending_proposal.candidate_sequence;
      learner_entry.persistent_generation =
          pending_proposal.persistent_generation;
      learner_entry.data_dir_fingerprint =
          pending_proposal.data_dir_fingerprint;
      if (voter_entries_by_id.find(learner_entry.raft_id) ==
              voter_entries_by_id.end() &&
          std::find(summary.learner_ids.begin(),
                    summary.learner_ids.end(),
                    learner_entry.raft_id) == summary.learner_ids.end())
      {
        summary.learner_ids.push_back(learner_entry.raft_id);
        summary.learner_entries.push_back(learner_entry);
      }
    }

    summary.voter_count = summary.voter_entries.size();
    summary.learner_count = summary.learner_entries.size();
    summary.committed_voter_quorum_size =
        ComputeCommittedVoterQuorumSize(summary.voter_count);

    if (local_runtime_membership_role_hint_ == RuntimeMembershipRole::kLearner)
    {
      summary.local_role = RuntimeMembershipRole::kLearner;
    }
    else if (local_runtime_membership_role_hint_ == RuntimeMembershipRole::kNonMember)
    {
      summary.local_role = RuntimeMembershipRole::kNonMember;
    }
    else if (std::binary_search(summary.voter_ids.begin(),
                                summary.voter_ids.end(),
                                config_.node_id))
    {
      summary.local_role = RuntimeMembershipRole::kVoter;
    }
    else if (std::binary_search(summary.learner_ids.begin(),
                                summary.learner_ids.end(),
                                config_.node_id))
    {
      summary.local_role = RuntimeMembershipRole::kLearner;
    }
    else
    {
      summary.local_role = RuntimeMembershipRole::kNonMember;
    }

    return summary;
  }

  AddLearnerProposalResult RaftNode::ProposeAddLearner(
      const AddLearnerProposalRequest &request)
  {
    AddLearnerProposalResult result;
    result.canonical_node_id = request.node_id;
    result.assigned_raft_id = request.candidate_raft_id;

    if (const auto validation_error = ValidateAddLearnerProposalRequest(request);
        validation_error.has_value())
    {
      result.status = AddLearnerProposalStatus::kInvalidArgument;
      result.message = *validation_error;
      return result;
    }

    std::lock_guard<std::mutex> lk(mu_);
    result.leader_id = leader_id_;
    result.term = current_term_;
    result.membership_epoch = commit_index_;

    if (!running_.load())
    {
      result.status = AddLearnerProposalStatus::kNodeStopping;
      result.message = "node is stopping";
      return result;
    }

    if (role_ != Role::kLeader)
    {
      result.status = AddLearnerProposalStatus::kNotLeader;
      result.message = "AddLearner authority belongs to the current leader";
      return result;
    }

    result.leader_id = config_.node_id;

    if (HasCommittedVoterRaftId(config_, request.candidate_raft_id))
    {
      result.status = AddLearnerProposalStatus::kRejected;
      result.message = "candidate_raft_id already exists in committed voter set";
      return result;
    }

    const auto is_same_pending = [&](const PendingAddLearnerProposal &pending)
    {
      return pending.cluster_id == request.cluster_id &&
             pending.node_id == request.node_id &&
             pending.candidate_raft_id == request.candidate_raft_id &&
             pending.candidate_client_address == request.candidate_client_address &&
             pending.candidate_raft_address == request.candidate_raft_address &&
             pending.candidate_incarnation_id == request.candidate_incarnation_id &&
             pending.candidate_sequence == request.candidate_sequence &&
             pending.persistent_generation == request.persistent_generation &&
             pending.data_dir_fingerprint == request.data_dir_fingerprint;
    };

    const auto conflicts_with_pending = [&](const PendingAddLearnerProposal &pending)
    {
      if (pending.cluster_id != request.cluster_id)
      {
        return false;
      }
      return pending.node_id == request.node_id ||
             pending.candidate_raft_id == request.candidate_raft_id ||
             pending.candidate_client_address == request.candidate_client_address ||
             pending.candidate_raft_address == request.candidate_raft_address ||
             pending.data_dir_fingerprint == request.data_dir_fingerprint;
    };

    for (const auto &pending : pending_add_learner_proposals_)
    {
      result.membership_epoch = pending.accepted_membership_epoch;
      if (is_same_pending(pending))
      {
        result.status = AddLearnerProposalStatus::kDuplicate;
        result.message =
            "duplicate AddLearner proposal for pending learner candidate";
        return result;
      }

      if (conflicts_with_pending(pending))
      {
        result.status = AddLearnerProposalStatus::kRejected;
        result.message =
            "conflicting AddLearner proposal for learner candidate already pending";
        return result;
      }
    }

    if (pending_add_learner_proposals_.size() >= 2U)
    {
      result.status = AddLearnerProposalStatus::kPendingMembershipChange;
      result.message = "pending AddLearner proposal set already reached atomic batch boundary";
      return result;
    }

    const PendingAddLearnerProposal pending_proposal{
        .cluster_id = request.cluster_id,
        .node_id = request.node_id,
        .candidate_raft_id = request.candidate_raft_id,
        .candidate_client_address = request.candidate_client_address,
        .candidate_raft_address = request.candidate_raft_address,
        .candidate_incarnation_id = request.candidate_incarnation_id,
        .candidate_sequence = request.candidate_sequence,
        .persistent_generation = request.persistent_generation,
        .data_dir_fingerprint = request.data_dir_fingerprint,
        .accepted_membership_epoch = commit_index_,
    };
    pending_add_learner_proposals_.push_back(pending_proposal);
    std::sort(pending_add_learner_proposals_.begin(),
              pending_add_learner_proposals_.end(),
              [](const PendingAddLearnerProposal &lhs,
                 const PendingAddLearnerProposal &rhs)
              {
                return lhs.candidate_raft_id < rhs.candidate_raft_id;
              });
    InitializePendingLearnerReplicationStateLocked(pending_proposal);
    result.status = AddLearnerProposalStatus::kAcceptedPendingCommit;
    result.membership_epoch = commit_index_;
    result.message = pending_add_learner_proposals_.size() >= 2U
                         ? "AddLearner proposal admitted into atomic batch learner set"
                         : "AddLearner proposal admitted on leader; learner catch-up remains pending until atomic batch promote is safe";
    return result;
  }

  AddLearnerProposalResult RaftNode::PromoteReadyLearnerBatch(
      const AddLearnerProposalRequest &request)
  {
    AddLearnerProposalResult result;
    result.canonical_node_id = request.node_id;
    result.assigned_raft_id = request.candidate_raft_id;

    if (const auto validation_error = ValidateAddLearnerProposalRequest(request);
        validation_error.has_value())
    {
      result.status = AddLearnerProposalStatus::kInvalidArgument;
      result.message = *validation_error;
      return result;
    }

    std::optional<std::uint64_t> atomic_batch_log_index;
    {
      std::lock_guard<std::mutex> lk(mu_);
      result.leader_id = leader_id_;
      result.term = current_term_;
      result.membership_epoch = commit_index_;

      if (!running_.load())
      {
        result.status = AddLearnerProposalStatus::kNodeStopping;
        result.message = "node is stopping";
        return result;
      }

      if (role_ != Role::kLeader)
      {
        result.status = AddLearnerProposalStatus::kNotLeader;
        result.message = "batch learner promotion authority belongs to the current leader";
        return result;
      }

      result.leader_id = config_.node_id;

      auto pending_it = std::find_if(
          pending_add_learner_proposals_.begin(),
          pending_add_learner_proposals_.end(),
          [&request](const PendingAddLearnerProposal &pending)
          {
            return pending.cluster_id == request.cluster_id &&
                   pending.node_id == request.node_id &&
                   pending.candidate_raft_id == request.candidate_raft_id &&
                   pending.candidate_client_address == request.candidate_client_address &&
                   pending.candidate_raft_address == request.candidate_raft_address &&
                   pending.candidate_incarnation_id ==
                       request.candidate_incarnation_id &&
                   pending.candidate_sequence == request.candidate_sequence &&
                   pending.persistent_generation ==
                       request.persistent_generation &&
                   pending.data_dir_fingerprint ==
                       request.data_dir_fingerprint;
          });
      if (pending_it == pending_add_learner_proposals_.end())
      {
        if (HasCommittedVoterRaftId(config_, request.candidate_raft_id))
        {
          result.status = AddLearnerProposalStatus::kRejected;
          result.message =
              "candidate_raft_id already exists in committed voter set";
          return result;
        }
        result.status = AddLearnerProposalStatus::kRejected;
        result.message =
            "batch learner promotion requires an existing pending learner";
        return result;
      }

      if (!IsPendingLearnerReadyForPromotionLocked(*pending_it))
      {
        result.status = AddLearnerProposalStatus::kPendingMembershipChange;
        result.message =
            "batch learner promotion blocked because learner is still catching up";
        return result;
      }

      const auto targets = CollectAtomicBatchPromotionTargetsLocked();
      if (targets.empty())
      {
        const std::size_t single_target_voter_count =
            CommittedVoterCountLocked() + 1U;
        if (const auto validation_error =
                ValidateTargetCommittedVoterCountLocked(single_target_voter_count);
            validation_error.has_value())
        {
          result.status = AddLearnerProposalStatus::kRejected;
          result.message =
              *validation_error +
              "; waiting for another ready learner before membership commit";
          return result;
        }
        result.status = AddLearnerProposalStatus::kPendingMembershipChange;
        result.message =
            "batch learner promotion waiting for another ready learner";
        return result;
      }

      if (const auto validation_error =
              ValidateAtomicBatchPromotionTargetsLocked(targets);
          validation_error.has_value())
      {
        result.status = AddLearnerProposalStatus::kRejected;
        result.message = *validation_error;
        return result;
      }

      atomic_batch_log_index = PrepareAtomicBatchPromotionLogIndexLocked(targets);
      if (!atomic_batch_log_index.has_value())
      {
        result.status = AddLearnerProposalStatus::kPendingMembershipChange;
        result.message =
            "batch learner promotion boundary is not ready to append committed membership change";
        return result;
      }
    }

    const ReplicationOutcome replication_outcome =
        ReplicateLogEntryToMajority(*atomic_batch_log_index);
    if (replication_outcome != ReplicationOutcome::kReplicated)
    {
      std::lock_guard<std::mutex> lk(mu_);
      result.leader_id = leader_id_;
      result.term = current_term_;
      result.membership_epoch = commit_index_;
      if (!running_.load())
      {
        result.status = AddLearnerProposalStatus::kNodeStopping;
        result.message = "node is stopping";
        return result;
      }
      if (role_ != Role::kLeader)
      {
        result.status = AddLearnerProposalStatus::kNotLeader;
        result.message =
            "batch learner promotion lost leader before membership commit";
        return result;
      }
      result.leader_id = config_.node_id;
      result.status = AddLearnerProposalStatus::kPendingMembershipChange;
      result.message =
          "batch learner promotion did not reach committed membership";
      return result;
    }

    {
      std::lock_guard<std::mutex> lk(mu_);
      AdvanceCommitIndexUnlocked();
    }

    const ApplyResult apply_result = ApplyCommittedEntries();
    if (!apply_result.Ok)
    {
      std::lock_guard<std::mutex> lk(mu_);
      result.leader_id = leader_id_;
      result.term = current_term_;
      result.membership_epoch = commit_index_;
      if (!running_.load())
      {
        result.status = AddLearnerProposalStatus::kNodeStopping;
        result.message = "node is stopping";
        return result;
      }
      if (role_ != Role::kLeader)
      {
        result.status = AddLearnerProposalStatus::kNotLeader;
        result.message =
            "batch learner promotion lost leader before membership apply";
        return result;
      }
      result.leader_id = config_.node_id;
      result.status = AddLearnerProposalStatus::kRejected;
      result.message = apply_result.message;
      return result;
    }

    {
      std::lock_guard<std::mutex> lk(mu_);
      result.leader_id = leader_id_;
      result.term = current_term_;
      result.membership_epoch = commit_index_;
      result.committed_membership_changed =
          HasCommittedVoterRaftId(config_, request.candidate_raft_id);
    }
    result.status = AddLearnerProposalStatus::kAcceptedPendingCommit;
    result.message = apply_result.message;
    return result;
  }

  std::vector<PeerConfig> RaftNode::LearnerReplicationPeersLocked() const
  {
    std::vector<PeerConfig> peers;
    peers.reserve(pending_add_learner_proposals_.size());
    for (const auto &pending : pending_add_learner_proposals_)
    {
      if (pending.candidate_raft_id <= 0 || pending.candidate_raft_address.empty())
      {
        continue;
      }
      if (pending.candidate_raft_id == config_.node_id ||
          std::any_of(config_.peers.begin(),
                      config_.peers.end(),
                      [&pending](const PeerConfig &peer)
                      {
                        return peer.node_id == pending.candidate_raft_id;
                      }))
      {
        continue;
      }
      peers.push_back(
          PeerConfig{pending.candidate_raft_id, pending.candidate_raft_address});
    }
    return peers;
  }

  void RaftNode::InitializePendingLearnerReplicationStateLocked(
      const PendingAddLearnerProposal &proposal)
  {
    if (proposal.candidate_raft_id <= 0 || proposal.candidate_raft_address.empty())
    {
      return;
    }

    const PeerConfig pending_learner{proposal.candidate_raft_id,
                                     proposal.candidate_raft_address};
    match_index_[pending_learner.node_id] = 0;
    next_index_[pending_learner.node_id] = SafeAddOne(LastLogIndexLocked());
    EnsurePeerClientLocked(pending_learner);
    GetOrCreateReplicatorLocked(pending_learner);
  }

  void RaftNode::ResetPendingLearnerReplicationStateLocked(
      const std::int32_t learner_raft_id)
  {
    if (learner_raft_id <= 0)
    {
      return;
    }

    match_index_.erase(learner_raft_id);
    next_index_.erase(learner_raft_id);
    peer_snapshot_progress_.erase(learner_raft_id);
    replicators_.erase(learner_raft_id);
    clients_.erase(learner_raft_id);
  }

  void RaftNode::ResetAllPendingLearnerReplicationStateLocked()
  {
    for (const auto &pending : pending_add_learner_proposals_)
    {
      ResetPendingLearnerReplicationStateLocked(pending.candidate_raft_id);
    }
  }

  bool RaftNode::IsAtomicBatchPromotionCommand(
      const std::string &command_data) const
  {
    return command_data.rfind(kInternalAtomicBatchPromotionCommandPrefix, 0) == 0;
  }

  ApplyResult RaftNode::ApplyAtomicBatchPromotionCommand(
      const std::uint64_t apply_index,
      const std::vector<std::uint8_t> &payload)
  {
    const std::string command_data(payload.begin(), payload.end());
    std::vector<AtomicBatchPromotionTarget> targets;
    std::string reason;
    if (!ParseAtomicBatchPromotionCommand(command_data, &targets, &reason))
    {
      return {false, "invalid atomic batch promotion command: " + reason};
    }

    std::lock_guard<std::mutex> lk(mu_);
    if (const auto validation_error =
            ValidateAtomicBatchPromotionTargetsLocked(targets);
        validation_error.has_value())
    {
      return {false, *validation_error};
    }
    std::map<std::int32_t, std::string> target_voters;
    for (const auto &target : targets)
    {
      target_voters[target.raft_id] = target.address;
    }

    std::unordered_set<std::int32_t> previous_peer_ids;
    for (const auto &peer : config_.peers)
    {
      previous_peer_ids.insert(peer.node_id);
    }

    std::vector<PeerConfig> new_peers;
    new_peers.reserve(target_voters.size() - 1U);
    for (const auto &[raft_id, address] : target_voters)
    {
      if (raft_id == config_.node_id)
      {
        continue;
      }
      new_peers.push_back(PeerConfig{raft_id, address});
    }

    config_.peers = std::move(new_peers);
    inflight_atomic_batch_promotion_log_index_.reset();
    pending_add_learner_proposals_.erase(
        std::remove_if(pending_add_learner_proposals_.begin(),
                       pending_add_learner_proposals_.end(),
                       [&target_voters](const PendingAddLearnerProposal &proposal)
                       {
                         return target_voters.find(proposal.candidate_raft_id) !=
                                target_voters.end();
                       }),
        pending_add_learner_proposals_.end());
    local_runtime_membership_role_hint_ = RuntimeMembershipRole::kVoter;

    for (const auto &peer : config_.peers)
    {
      const bool was_new_peer =
          previous_peer_ids.find(peer.node_id) == previous_peer_ids.end();
      if (was_new_peer)
      {
        replicators_.erase(peer.node_id);
      }
      EnsurePeerClientLocked(peer);
      if (role_ == Role::kLeader)
      {
        GetOrCreateReplicatorLocked(peer);
      }
    }

    match_index_[config_.node_id] =
        std::max<std::uint64_t>(match_index_[config_.node_id], LastLogIndexLocked());
    next_index_[config_.node_id] = SafeAddOne(LastLogIndexLocked());

    return {true,
            "atomic batch learner promotion committed at index " +
                std::to_string(apply_index)};
  }

  std::string RaftNode::BuildAtomicBatchPromotionCommandLocked(
      const std::vector<AtomicBatchPromotionTarget> &targets) const
  {
    std::ostringstream oss;
    oss << kInternalAtomicBatchPromotionCommandPrefix;
    bool first = true;
    for (const auto &target : targets)
    {
      if (!first)
      {
        oss << ';';
      }
      first = false;
      oss << target.raft_id << ',' << HexEncode(target.address);
    }
    return oss.str();
  }

  bool RaftNode::ParseAtomicBatchPromotionCommand(
      const std::string &command_data,
      std::vector<AtomicBatchPromotionTarget> *targets,
      std::string *reason) const
  {
    if (targets == nullptr)
    {
      if (reason != nullptr)
      {
        *reason = "targets output is null";
      }
      return false;
    }
    targets->clear();

    if (!IsAtomicBatchPromotionCommand(command_data))
    {
      if (reason != nullptr)
      {
        *reason = "missing internal command prefix";
      }
      return false;
    }

    const std::string payload =
        command_data.substr(std::char_traits<char>::length(
            kInternalAtomicBatchPromotionCommandPrefix));
    std::size_t begin = 0U;
    while (begin < payload.size())
    {
      const std::size_t end = payload.find(';', begin);
      const std::string token =
          payload.substr(begin,
                         end == std::string::npos ? std::string::npos : end - begin);
      if (token.empty())
      {
        if (reason != nullptr)
        {
          *reason = "empty promotion target token";
        }
        return false;
      }

      const std::size_t comma = token.find(',');
      if (comma == std::string::npos)
      {
        if (reason != nullptr)
        {
          *reason = "promotion target is missing delimiter";
        }
        return false;
      }

      AtomicBatchPromotionTarget target;
      try
      {
        target.raft_id = std::stoi(token.substr(0, comma));
      }
      catch (const std::exception &)
      {
        if (reason != nullptr)
        {
          *reason = "promotion target raft_id is invalid";
        }
        return false;
      }
      if (!HexDecode(std::string_view(token).substr(comma + 1U), &target.address) ||
          target.address.empty())
      {
        if (reason != nullptr)
        {
          *reason = "promotion target address is invalid";
        }
        return false;
      }
      targets->push_back(std::move(target));

      if (end == std::string::npos)
      {
        break;
      }
      begin = end + 1U;
    }

    if (targets->size() < 3U)
    {
      if (reason != nullptr)
      {
        *reason = "promotion target voter count is too small";
      }
      return false;
    }
    return true;
  }

  std::size_t RaftNode::CommittedVoterCountLocked() const
  {
    return BuildUniqueCommittedVoterPeers(config_).size() + 1U;
  }

  std::optional<std::string> RaftNode::ValidateTargetCommittedVoterCountLocked(
      const std::size_t target_voter_count) const
  {
    if (target_voter_count < 3U)
    {
      return "target committed voter count must be at least 3 before membership commit";
    }
    if (target_voter_count % 2U == 0U)
    {
      return "target committed voter count " +
             std::to_string(target_voter_count) +
             " must stay odd before membership commit";
    }
    return std::nullopt;
  }

  std::optional<std::string> RaftNode::ValidateAtomicBatchPromotionTargetsLocked(
      const std::vector<AtomicBatchPromotionTarget> &targets) const
  {
    std::map<std::int32_t, std::string> target_voters;
    for (const auto &target : targets)
    {
      if (target.raft_id <= 0 || target.address.empty())
      {
        return "atomic batch promotion target is incomplete";
      }
      target_voters[target.raft_id] = target.address;
    }

    if (const auto validation_error =
            ValidateTargetCommittedVoterCountLocked(target_voters.size());
        validation_error.has_value())
    {
      return validation_error;
    }
    if (target_voters.find(config_.node_id) == target_voters.end())
    {
      return "atomic batch promotion would remove local node";
    }
    return std::nullopt;
  }

  bool RaftNode::IsPendingLearnerReadyForPromotionLocked(
      const PendingAddLearnerProposal &proposal) const
  {
    const auto match_it = match_index_.find(proposal.candidate_raft_id);
    const auto snapshot_it =
        peer_snapshot_progress_.find(proposal.candidate_raft_id);
    std::uint64_t highest_observed = 0;
    if (match_it != match_index_.end())
    {
      highest_observed = std::max(highest_observed, match_it->second);
    }
    if (snapshot_it != peer_snapshot_progress_.end())
    {
      highest_observed =
          std::max(highest_observed, snapshot_it->second.last_snapshot_index);
      highest_observed =
          std::max(highest_observed, snapshot_it->second.last_applied_index);
      highest_observed =
          std::max(highest_observed, snapshot_it->second.last_log_index);
    }
    return highest_observed > 0 && highest_observed >= commit_index_;
  }

  std::vector<RaftNode::AtomicBatchPromotionTarget>
  RaftNode::CollectAtomicBatchPromotionTargetsLocked() const
  {
    std::vector<AtomicBatchPromotionTarget> ready_promotions;
    for (const auto &pending : pending_add_learner_proposals_)
    {
      if (!IsPendingLearnerReadyForPromotionLocked(pending))
      {
        continue;
      }
      ready_promotions.push_back(
          AtomicBatchPromotionTarget{pending.candidate_raft_id,
                                     pending.candidate_raft_address});
    }

    if (ready_promotions.size() < 2U)
    {
      return {};
    }

    std::sort(ready_promotions.begin(),
              ready_promotions.end(),
              [](const AtomicBatchPromotionTarget &lhs,
                 const AtomicBatchPromotionTarget &rhs)
              {
                return lhs.raft_id < rhs.raft_id;
              });
    ready_promotions.resize(2U);

    std::map<std::int32_t, std::string> target_voters;
    target_voters[config_.node_id] = config_.address;
    for (const auto &peer : BuildUniqueCommittedVoterPeers(config_))
    {
      target_voters[peer.node_id] = peer.address;
    }
    for (const auto &promoted : ready_promotions)
    {
      target_voters[promoted.raft_id] = promoted.address;
    }

    if (target_voters.size() % 2U == 0U)
    {
      return {};
    }

    std::vector<AtomicBatchPromotionTarget> targets;
    targets.reserve(target_voters.size());
    for (const auto &[raft_id, address] : target_voters)
    {
      targets.push_back(AtomicBatchPromotionTarget{raft_id, address});
    }
    return targets;
  }

  std::optional<std::uint64_t> RaftNode::PrepareAtomicBatchPromotionLogIndexLocked(
      const std::vector<AtomicBatchPromotionTarget> &targets)
  {
    if (!running_.load() || role_ != Role::kLeader)
    {
      return std::nullopt;
    }

    if (inflight_atomic_batch_promotion_log_index_.has_value())
    {
      if (*inflight_atomic_batch_promotion_log_index_ <= commit_index_)
      {
        inflight_atomic_batch_promotion_log_index_.reset();
        return std::nullopt;
      }
      if (HasLogAtIndexLocked(*inflight_atomic_batch_promotion_log_index_))
      {
        return inflight_atomic_batch_promotion_log_index_;
      }
      inflight_atomic_batch_promotion_log_index_.reset();
    }

    if (targets.empty())
    {
      return std::nullopt;
    }
    if (ValidateAtomicBatchPromotionTargetsLocked(targets).has_value())
    {
      return std::nullopt;
    }

    const std::string command_text =
        BuildAtomicBatchPromotionCommandLocked(targets);
    std::vector<std::uint8_t> membership_payload(command_text.begin(),
                                                 command_text.end());
    const std::uint64_t log_index = AppendLocalLogUnlocked(
        std::move(membership_payload), LogEntryType::kMembership);
    if (log_index == 0)
    {
      return std::nullopt;
    }
    inflight_atomic_batch_promotion_log_index_ = log_index;
    return inflight_atomic_batch_promotion_log_index_;
  }
} // namespace raftdemo
