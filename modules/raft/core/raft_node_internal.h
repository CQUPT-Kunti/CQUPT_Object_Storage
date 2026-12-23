// RaftNode 拆分后的内部共享工具声明。
// 说明：本文件仅为职责拆分过渡期服务，后续优化阶段可将这些 helper 下沉到对应职责模块。
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "raft/core/raft_node.h"

namespace raftdemo
{
  namespace raft_internal
  {
    inline constexpr const char *kInternalNoOpCommand = "__raft_internal_noop__";
    inline constexpr const char *kInternalAtomicBatchPromotionCommandPrefix =
        "__raft_internal_atomic_batch_promote_v1__";
    inline constexpr const char *kSnapshotMarkerCommand = "snapshot";
    inline constexpr const char *kIdentityFileName = "node_identity.txt";
    inline constexpr const char *kStructuredIdentityFileName = "node.identity";
    inline constexpr std::size_t kMaxInflightMetadataProposals = 4;
    inline constexpr std::size_t kCompletedMetadataProposalCacheLimit = 64;

    std::chrono::milliseconds ScaleDeadline(std::chrono::milliseconds base,
                                            int multiplier);
    std::uint64_t SafeAddOne(std::uint64_t value);
    std::string NodeTag(int node_id);
    std::string HexEncode(std::string_view value);
    bool HexDecode(std::string_view encoded, std::string *value);
    std::string DefaultDataDir(int node_id);
    std::string DefaultSnapshotDir(int node_id);
    std::string Trim(std::string text);
    std::map<std::string, std::string> ReadIdentityFile(const std::filesystem::path &path);

    std::size_t ComputeCommittedVoterQuorumSize(std::size_t voter_count);
    std::vector<PeerConfig> BuildUniqueCommittedVoterPeers(const NodeConfig &config);
    std::vector<int> BuildCommittedVoterIds(const NodeConfig &config);
    bool LocalRoleCountsAsCommittedVoter(RuntimeMembershipRole local_role_hint);
    std::vector<int> BuildCommittedVoterIdsForLocalRole(
        const NodeConfig &config,
        RuntimeMembershipRole local_role_hint);
    std::size_t CountCommittedVoters(const NodeConfig &config);
    std::size_t ComputeCommittedVoterQuorumSize(const NodeConfig &config);
    std::size_t CountCommittedVotersForLocalRole(
        const NodeConfig &config,
        RuntimeMembershipRole local_role_hint);
    std::size_t ComputeCommittedVoterQuorumSizeForLocalRole(
        const NodeConfig &config,
        RuntimeMembershipRole local_role_hint);
    std::size_t CountReplicatedCommittedVoters(
        const NodeConfig &config,
        const std::unordered_map<int, std::uint64_t> &match_index_by_peer_id,
        std::uint64_t log_index);

    std::optional<std::string> ValidateAddLearnerProposalRequest(
        const AddLearnerProposalRequest &request);
    bool HasCommittedVoterRaftId(const NodeConfig &config,
                                 std::int32_t candidate_raft_id);
    RuntimeMembershipEntry MakeCommittedVoterRuntimeEntry(std::int32_t raft_id,
                                                          std::string address);
    RuntimeMembershipRole ParseRuntimeMembershipRoleHint(
        const std::string &membership_state);
    const char *RuntimeMembershipRoleName(RuntimeMembershipRole role);

  } // namespace raft_internal
} // namespace raftdemo
