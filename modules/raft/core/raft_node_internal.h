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

#include "raft/core/raft_node.h"

namespace raftdemo
{
  namespace raft_internal
  {
    inline constexpr const char *kIdentityFileName = "node_identity.txt";
    inline constexpr const char *kStructuredIdentityFileName = "node.identity";

    std::chrono::milliseconds ScaleDeadline(std::chrono::milliseconds base,
                                            int multiplier);
    std::uint64_t SafeAddOne(std::uint64_t value);
    std::string NodeTag(int node_id);
    std::string DefaultDataDir(int node_id);
    std::string DefaultSnapshotDir(int node_id);
    std::string Trim(std::string text);
    std::map<std::string, std::string> ReadIdentityFile(const std::filesystem::path &path);

    std::optional<std::string> ValidateAddLearnerProposalRequest(
        const AddLearnerProposalRequest &request);
    RuntimeMembershipRole ParseRuntimeMembershipRoleHint(
        const std::string &membership_state);
    const char *RuntimeMembershipRoleName(RuntimeMembershipRole role);

  } // namespace raft_internal
} // namespace raftdemo
