#include "raft/core/raft_node_internal.h"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

namespace raftdemo
{
  namespace raft_internal
  {
    std::chrono::milliseconds ScaleDeadline(std::chrono::milliseconds base,
                                            const int multiplier)
    {
      if (base <= std::chrono::milliseconds::zero())
      {
        return std::chrono::milliseconds::zero();
      }
      const auto count = base.count();
      if (count > std::numeric_limits<std::int64_t>::max() / multiplier)
      {
        return std::chrono::milliseconds::max();
      }
      return std::chrono::milliseconds(count * multiplier);
    }

    std::uint64_t SafeAddOne(std::uint64_t value)
    {
      return value == std::numeric_limits<std::uint64_t>::max() ? value : value + 1;
    }

    std::string NodeTag(int node_id) { return "node-" + std::to_string(node_id); }

    std::string DefaultDataDir(int node_id)
    {
      return "./raft_data/node_" + std::to_string(node_id);
    }

    std::string DefaultSnapshotDir(int node_id)
    {
      return "./raft_snapshots/node_" + std::to_string(node_id);
    }

    std::string Trim(std::string text)
    {
      const auto first = text.find_first_not_of(" \t\r\n");
      if (first == std::string::npos)
      {
        return "";
      }
      const auto last = text.find_last_not_of(" \t\r\n");
      return text.substr(first, last - first + 1);
    }

    std::map<std::string, std::string> ReadIdentityFile(const std::filesystem::path &path)
    {
      std::ifstream in(path);
      if (!in.is_open())
      {
        throw std::runtime_error("failed to open identity file: " + path.string());
      }

      std::map<std::string, std::string> values;
      std::string line;
      while (std::getline(in, line))
      {
        line = Trim(line);
        if (line.empty())
        {
          continue;
        }
        const auto pos = line.find('=');
        if (pos == std::string::npos)
        {
          throw std::runtime_error("invalid identity line: " + line);
        }
        values.emplace(Trim(line.substr(0, pos)), Trim(line.substr(pos + 1)));
      }
      return values;
    }

    std::optional<std::string> ValidateAddLearnerProposalRequest(
        const AddLearnerProposalRequest &request)
    {
      if (request.cluster_id.empty())
      {
        return "cluster_id is required";
      }
      if (request.node_id.empty())
      {
        return "node_id is required";
      }
      if (request.candidate_raft_id <= 0)
      {
        return "candidate_raft_id must be positive";
      }
      if (request.candidate_client_address.empty())
      {
        return "candidate_client_address is required";
      }
      if (request.candidate_raft_address.empty())
      {
        return "candidate_raft_address is required";
      }
      if (request.candidate_incarnation_id.empty())
      {
        return "candidate_incarnation_id is required";
      }
      if (request.candidate_sequence == 0)
      {
        return "candidate_sequence must be non-zero";
      }
      if (request.persistent_generation == 0)
      {
        return "persistent_generation must be non-zero";
      }
      if (request.data_dir_fingerprint.empty())
      {
        return "data_dir_fingerprint is required";
      }
      return std::nullopt;
    }

    RuntimeMembershipRole ParseRuntimeMembershipRoleHint(
        const std::string &membership_state)
    {
      if (membership_state == "voter")
      {
        return RuntimeMembershipRole::kVoter;
      }
      if (membership_state == "learner")
      {
        return RuntimeMembershipRole::kLearner;
      }
      if (membership_state == "joining" ||
          membership_state == "candidate" ||
          membership_state == "non_raft")
      {
        return RuntimeMembershipRole::kNonMember;
      }
      return RuntimeMembershipRole::kUnknown;
    }

    const char *RuntimeMembershipRoleName(const RuntimeMembershipRole role)
    {
      switch (role)
      {
      case RuntimeMembershipRole::kVoter:
        return "voter";
      case RuntimeMembershipRole::kLearner:
        return "learner";
      case RuntimeMembershipRole::kNonMember:
        return "non_member";
      case RuntimeMembershipRole::kUnknown:
      default:
        return "unknown";
      }
    }

  } // namespace raft_internal
} // namespace raftdemo
