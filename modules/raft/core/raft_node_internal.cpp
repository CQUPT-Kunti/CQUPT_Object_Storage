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

    std::string HexEncode(std::string_view value)
    {
      static constexpr char kHexDigits[] = "0123456789abcdef";
      std::string encoded;
      encoded.reserve(value.size() * 2U);
      for (const unsigned char ch : value)
      {
        encoded.push_back(kHexDigits[(ch >> 4U) & 0x0FU]);
        encoded.push_back(kHexDigits[ch & 0x0FU]);
      }
      return encoded;
    }

    bool HexDecode(std::string_view encoded, std::string *value)
    {
      if (value == nullptr || encoded.size() % 2U != 0U)
      {
        return false;
      }

      auto decode_nibble = [](const char ch) -> int
      {
        if (ch >= '0' && ch <= '9')
        {
          return ch - '0';
        }
        if (ch >= 'a' && ch <= 'f')
        {
          return 10 + ch - 'a';
        }
        if (ch >= 'A' && ch <= 'F')
        {
          return 10 + ch - 'A';
        }
        return -1;
      };

      std::string decoded;
      decoded.reserve(encoded.size() / 2U);
      for (std::size_t index = 0; index < encoded.size(); index += 2U)
      {
        const int high = decode_nibble(encoded[index]);
        const int low = decode_nibble(encoded[index + 1U]);
        if (high < 0 || low < 0)
        {
          return false;
        }
        decoded.push_back(static_cast<char>((high << 4U) | low));
      }
      *value = std::move(decoded);
      return true;
    }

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

    std::size_t ComputeCommittedVoterQuorumSize(const std::size_t voter_count)
    {
      if (voter_count == 0)
      {
        return 0;
      }
      return voter_count / 2 + 1;
    }

    std::vector<PeerConfig> BuildUniqueCommittedVoterPeers(
        const NodeConfig &config)
    {
      std::vector<PeerConfig> peers;
      peers.reserve(config.peers.size());

      std::unordered_set<std::int32_t> seen_ids;
      seen_ids.insert(config.node_id);

      for (const auto &peer : config.peers)
      {
        if (!seen_ids.insert(peer.node_id).second)
        {
          continue;
        }
        peers.push_back(peer);
      }

      return peers;
    }

    std::vector<int> BuildCommittedVoterIds(const NodeConfig &config)
    {
      std::vector<int> voter_ids;
      voter_ids.reserve(config.peers.size() + 1);
      voter_ids.push_back(config.node_id);

      for (const auto &peer : BuildUniqueCommittedVoterPeers(config))
      {
        voter_ids.push_back(peer.node_id);
      }

      std::sort(voter_ids.begin(), voter_ids.end());
      return voter_ids;
    }

    bool LocalRoleCountsAsCommittedVoter(
        const RuntimeMembershipRole local_role_hint)
    {
      return local_role_hint != RuntimeMembershipRole::kLearner &&
             local_role_hint != RuntimeMembershipRole::kNonMember;
    }

    std::vector<int> BuildCommittedVoterIdsForLocalRole(
        const NodeConfig &config,
        const RuntimeMembershipRole local_role_hint)
    {
      std::vector<int> voter_ids;
      voter_ids.reserve(config.peers.size() + 1);

      if (LocalRoleCountsAsCommittedVoter(local_role_hint))
      {
        voter_ids.push_back(config.node_id);
      }

      for (const auto &peer : BuildUniqueCommittedVoterPeers(config))
      {
        voter_ids.push_back(peer.node_id);
      }

      std::sort(voter_ids.begin(), voter_ids.end());
      voter_ids.erase(std::unique(voter_ids.begin(), voter_ids.end()),
                      voter_ids.end());
      return voter_ids;
    }

    std::size_t CountCommittedVoters(const NodeConfig &config)
    {
      return BuildCommittedVoterIds(config).size();
    }

    std::size_t ComputeCommittedVoterQuorumSize(const NodeConfig &config)
    {
      return ComputeCommittedVoterQuorumSize(CountCommittedVoters(config));
    }

    std::size_t CountCommittedVotersForLocalRole(
        const NodeConfig &config,
        const RuntimeMembershipRole local_role_hint)
    {
      return BuildCommittedVoterIdsForLocalRole(config, local_role_hint).size();
    }

    std::size_t ComputeCommittedVoterQuorumSizeForLocalRole(
        const NodeConfig &config,
        const RuntimeMembershipRole local_role_hint)
    {
      return ComputeCommittedVoterQuorumSize(
          CountCommittedVotersForLocalRole(config, local_role_hint));
    }

    std::size_t CountReplicatedCommittedVoters(
        const NodeConfig &config,
        const std::unordered_map<int, std::uint64_t> &match_index_by_peer_id,
        const std::uint64_t log_index)
    {
      std::size_t replicated_voter_count = 1;
      for (const auto &peer : BuildUniqueCommittedVoterPeers(config))
      {
        const auto it = match_index_by_peer_id.find(peer.node_id);
        if (it != match_index_by_peer_id.end() && it->second >= log_index)
        {
          ++replicated_voter_count;
        }
      }
      return replicated_voter_count;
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

    bool HasCommittedVoterRaftId(const NodeConfig &config,
                                 const std::int32_t candidate_raft_id)
    {
      if (candidate_raft_id == config.node_id)
      {
        return true;
      }
      return std::any_of(config.peers.begin(),
                         config.peers.end(),
                         [candidate_raft_id](const PeerConfig &peer)
                         {
                           return peer.node_id == candidate_raft_id;
                         });
    }

    RuntimeMembershipEntry MakeCommittedVoterRuntimeEntry(
        const std::int32_t raft_id,
        std::string address)
    {
      RuntimeMembershipEntry entry;
      entry.raft_id = raft_id;
      entry.address = std::move(address);
      entry.role = RuntimeMembershipRole::kVoter;
      entry.committed = true;
      entry.pending = false;
      return entry;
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
