#include "raft/core/raft_node.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "raft/core/raft_node_internal.h"
#include "raft/runtime/logging.h"
#include "raft/replication/replicator.h"

namespace raftdemo
{
  using namespace raft_internal;

  namespace
  {
    constexpr const char *kMembershipFileName = "membership.bin";
    constexpr std::uint8_t kMembershipEncodingVersion = 1U;
    constexpr std::uint32_t kMaxMembershipEntries = 100000U;

    void AppendU32(std::vector<std::uint8_t> *out, std::uint32_t value)
    {
      const auto *bytes = reinterpret_cast<const std::uint8_t *>(&value);
      out->insert(out->end(), bytes, bytes + sizeof(value));
    }

    void AppendU64(std::vector<std::uint8_t> *out, std::uint64_t value)
    {
      const auto *bytes = reinterpret_cast<const std::uint8_t *>(&value);
      out->insert(out->end(), bytes, bytes + sizeof(value));
    }

    void AppendString(std::vector<std::uint8_t> *out, const std::string &value)
    {
      AppendU32(out, static_cast<std::uint32_t>(value.size()));
      out->insert(out->end(), value.begin(), value.end());
    }

    void AppendMember(std::vector<std::uint8_t> *out, const PeerConfig &member)
    {
      const std::int32_t node_id = member.node_id;
      const auto *bytes = reinterpret_cast<const std::uint8_t *>(&node_id);
      out->insert(out->end(), bytes, bytes + sizeof(node_id));
      AppendString(out, member.address);
    }

    bool ReadU32(const std::vector<std::uint8_t> &in, std::size_t *offset,
                 std::uint32_t *value)
    {
      if (offset == nullptr || value == nullptr || *offset + sizeof(std::uint32_t) > in.size())
      {
        return false;
      }
      std::memcpy(value, in.data() + *offset, sizeof(std::uint32_t));
      *offset += sizeof(std::uint32_t);
      return true;
    }

    bool ReadU64(const std::vector<std::uint8_t> &in, std::size_t *offset,
                 std::uint64_t *value)
    {
      if (offset == nullptr || value == nullptr || *offset + sizeof(std::uint64_t) > in.size())
      {
        return false;
      }
      std::memcpy(value, in.data() + *offset, sizeof(std::uint64_t));
      *offset += sizeof(std::uint64_t);
      return true;
    }

    bool ReadString(const std::vector<std::uint8_t> &in, std::size_t *offset,
                    std::string *value)
    {
      std::uint32_t length = 0;
      if (!ReadU32(in, offset, &length) || *offset + length > in.size())
      {
        return false;
      }
      value->assign(reinterpret_cast<const char *>(in.data() + *offset), length);
      *offset += length;
      return true;
    }

    bool ReadMembers(const std::vector<std::uint8_t> &in, std::size_t *offset,
                     std::vector<PeerConfig> *members)
    {
      std::uint32_t count = 0;
      if (!ReadU32(in, offset, &count) || count > kMaxMembershipEntries)
      {
        return false;
      }
      members->clear();
      members->reserve(count);
      for (std::uint32_t i = 0; i < count; ++i)
      {
        std::int32_t node_id = 0;
        if (*offset + sizeof(std::int32_t) > in.size())
        {
          return false;
        }
        std::memcpy(&node_id, in.data() + *offset, sizeof(std::int32_t));
        *offset += sizeof(std::int32_t);
        std::string address;
        if (!ReadString(in, offset, &address) || node_id <= 0 || address.empty())
        {
          return false;
        }
        members->push_back(PeerConfig{node_id, std::move(address)});
      }
      return true;
    }

    void SortUniqueMembers(std::vector<PeerConfig> *members)
    {
      std::sort(members->begin(), members->end(),
                [](const PeerConfig &lhs, const PeerConfig &rhs)
                {
                  return lhs.node_id < rhs.node_id;
                });
      members->erase(std::unique(members->begin(), members->end(),
                                 [](const PeerConfig &lhs, const PeerConfig &rhs)
                                 {
                                   return lhs.node_id == rhs.node_id;
                                 }),
                     members->end());
    }

    void NormalizeMembershipConfig(MembershipConfig *config)
    {
      SortUniqueMembers(&config->voters);
      SortUniqueMembers(&config->learners);
      SortUniqueMembers(&config->next_voters);
    }

    const PeerConfig *FindMember(const std::vector<PeerConfig> &members,
                                       int node_id)
    {
      const auto it = std::lower_bound(
          members.begin(), members.end(), node_id,
          [](const PeerConfig &member, int id)
          { return member.node_id < id; });
      if (it == members.end() || it->node_id != node_id)
      {
        return nullptr;
      }
      return &*it;
    }

    bool ValidateMembershipConfig(const MembershipConfig &config, std::string *reason)
    {
      if (config.voters.empty())
      {
        if (reason != nullptr)
        {
          *reason = "membership config has no voters";
        }
        return false;
      }
      auto check_unique_positive = [reason](const std::vector<PeerConfig> &members,
                                            const char *name)
      {
        std::int32_t previous_id = 0;
        for (const auto &member : members)
        {
          if (member.node_id <= 0 || member.address.empty())
          {
            if (reason != nullptr)
            {
              *reason = std::string(name) + " member has invalid id or address";
            }
            return false;
          }
          if (member.node_id == previous_id)
          {
            if (reason != nullptr)
            {
              *reason = std::string(name) + " contains duplicate node_id";
            }
            return false;
          }
          previous_id = member.node_id;
        }
        return true;
      };
      if (!check_unique_positive(config.voters, "voters") ||
          !check_unique_positive(config.learners, "learners") ||
          !check_unique_positive(config.next_voters, "next_voters"))
      {
        return false;
      }
      return true;
    }

    std::vector<std::uint8_t> EncodeMembershipConfig(const MembershipConfig &config)
    {
      std::vector<std::uint8_t> out;
      out.reserve(64U + (config.voters.size() + config.learners.size() +
                         config.next_voters.size()) * 24U);
      out.push_back(kMembershipEncodingVersion);
      AppendU64(&out, config.config_index);
      auto append_members = [&out](const std::vector<PeerConfig> &members)
      {
        AppendU32(&out, static_cast<std::uint32_t>(members.size()));
        for (const auto &member : members)
        {
          AppendMember(&out, member);
        }
      };
      append_members(config.voters);
      append_members(config.learners);
      append_members(config.next_voters);
      return out;
    }

    bool DecodeMembershipConfig(const std::vector<std::uint8_t> &bytes,
                                MembershipConfig *config,
                                std::string *reason)
    {
      if (config == nullptr || bytes.empty() || bytes.front() != kMembershipEncodingVersion)
      {
        if (reason != nullptr)
        {
          *reason = "invalid membership config header";
        }
        return false;
      }
      std::size_t offset = 1U;
      MembershipConfig parsed;
      if (!ReadU64(bytes, &offset, &parsed.config_index) ||
          !ReadMembers(bytes, &offset, &parsed.voters) ||
          !ReadMembers(bytes, &offset, &parsed.learners) ||
          !ReadMembers(bytes, &offset, &parsed.next_voters) ||
          offset != bytes.size())
      {
        if (reason != nullptr)
        {
          *reason = "truncated membership config payload";
        }
        return false;
      }
      NormalizeMembershipConfig(&parsed);
      if (!ValidateMembershipConfig(parsed, reason))
      {
        return false;
      }
      *config = std::move(parsed);
      return true;
    }

    std::filesystem::path MembershipFilePath(const NodeConfig &config)
    {
      return std::filesystem::path(config.data_dir) / kMembershipFileName;
    }

    bool ReadBinaryFile(const std::filesystem::path &path,
                        std::vector<std::uint8_t> *bytes,
                        std::string *reason)
    {
      std::ifstream in(path, std::ios::binary);
      if (!in.is_open())
      {
        if (reason != nullptr)
        {
          *reason = "cannot open membership config file: " + path.string();
        }
        return false;
      }
      bytes->assign((std::istreambuf_iterator<char>(in)),
                    std::istreambuf_iterator<char>());
      if (!in.good() && !in.eof())
      {
        if (reason != nullptr)
        {
          *reason = "cannot read membership config file: " + path.string();
        }
        return false;
      }
      return true;
    }

    bool WriteBinaryFileAtomic(const std::filesystem::path &path,
                               const std::vector<std::uint8_t> &bytes,
                               std::string *reason)
    {
      const std::filesystem::path temp_path = path.string() + ".tmp";
      {
        std::ofstream out(temp_path, std::ios::binary | std::ios::trunc);
        if (!out.is_open())
        {
          if (reason != nullptr)
          {
            *reason = "cannot open membership temp file: " + temp_path.string();
          }
          return false;
        }
        if (!bytes.empty())
        {
          out.write(reinterpret_cast<const char *>(bytes.data()),
                    static_cast<std::streamsize>(bytes.size()));
        }
        out.flush();
        if (!out)
        {
          if (reason != nullptr)
          {
            *reason = "cannot write membership temp file: " + temp_path.string();
          }
          return false;
        }
      }
      std::error_code ec;
      std::filesystem::rename(temp_path, path, ec);
      if (ec)
      {
        if (reason != nullptr)
        {
          *reason = "cannot publish membership config file: " + ec.message();
        }
        return false;
      }
      return true;
    }

    MembershipConfig BootstrapMembershipConfig(const NodeConfig &config,
                                               RuntimeMembershipRole local_role_hint)
    {
      MembershipConfig membership;
      if (local_role_hint != RuntimeMembershipRole::kLearner &&
          local_role_hint != RuntimeMembershipRole::kNonMember)
      {
        membership.voters.push_back(PeerConfig{config.node_id, config.address});
      }
      for (const auto &peer : config.peers)
      {
        if (peer.node_id <= 0 || peer.node_id == config.node_id || peer.address.empty())
        {
          continue;
        }
        membership.voters.push_back(PeerConfig{peer.node_id, peer.address});
      }
      if (local_role_hint == RuntimeMembershipRole::kLearner)
      {
        membership.learners.push_back(PeerConfig{config.node_id, config.address});
      }
      NormalizeMembershipConfig(&membership);
      return membership;
    }

    std::uint64_t QuorumSize(std::size_t member_count)
    {
      return member_count == 0 ? 0 : member_count / 2 + 1;
    }

    AddLearnerProposalStatus ToAddLearnerStatus(MembershipChangeStatus status)
    {
      switch (status)
      {
      case MembershipChangeStatus::kOk:
      case MembershipChangeStatus::kDuplicate:
        return AddLearnerProposalStatus::kAcceptedPendingCommit;
      case MembershipChangeStatus::kPending:
        return AddLearnerProposalStatus::kPendingMembershipChange;
      case MembershipChangeStatus::kRejected:
        return AddLearnerProposalStatus::kRejected;
      case MembershipChangeStatus::kNotLeader:
        return AddLearnerProposalStatus::kNotLeader;
      case MembershipChangeStatus::kNodeStopping:
        return AddLearnerProposalStatus::kNodeStopping;
      case MembershipChangeStatus::kInvalidArgument:
        return AddLearnerProposalStatus::kInvalidArgument;
      }
      return AddLearnerProposalStatus::kRejected;
    }

  } // namespace

  RuntimeMembershipRole RaftNode::ValidateNodeIdentity()
  {
    std::error_code ec;
    std::filesystem::create_directories(config_.data_dir, ec);
    if (ec)
    {
      throw std::runtime_error("failed to create data directory " + config_.data_dir +
                               ": " + ec.message());
    }

    const std::filesystem::path identity_path =
        std::filesystem::path(config_.data_dir) / kIdentityFileName;
    const std::filesystem::path structured_identity_path =
        std::filesystem::path(config_.data_dir) / kStructuredIdentityFileName;

    if (std::filesystem::exists(identity_path, ec))
    {
      const auto values = ReadIdentityFile(identity_path);
      const auto node_id_it = values.find("node_id");
      if (node_id_it == values.end())
      {
        throw std::runtime_error("identity file missing node_id: " + identity_path.string());
      }
      const int stored_node_id = std::stoi(node_id_it->second);
      if (stored_node_id != config_.node_id)
      {
        throw std::runtime_error("data directory identity mismatch: data_dir=" + config_.data_dir +
                                 ", expected node_id=" + std::to_string(config_.node_id) +
                                 ", found node_id=" + std::to_string(stored_node_id));
      }
    }
    else
    {
      std::ofstream out(identity_path, std::ios::trunc);
      if (!out.is_open())
      {
        throw std::runtime_error("failed to create identity file: " + identity_path.string());
      }
      out << "node_id=" << config_.node_id << '\n';
      out << "address=" << config_.address << '\n';
      out.flush();
      if (!out)
      {
        throw std::runtime_error("failed to write identity file: " + identity_path.string());
      }
    }

    RuntimeMembershipRole local_role_hint = RuntimeMembershipRole::kVoter;
    if (std::filesystem::exists(structured_identity_path, ec))
    {
      const auto values = ReadIdentityFile(structured_identity_path);
      if (const auto membership_state_it = values.find("membership_state");
          membership_state_it != values.end())
      {
        const auto parsed_role = ParseRuntimeMembershipRoleHint(membership_state_it->second);
        if (parsed_role != RuntimeMembershipRole::kUnknown)
        {
          local_role_hint = parsed_role;
        }
      }
    }
    return local_role_hint;
  }

  void RaftNode::InitMembershipConfig(const RuntimeMembershipRole local_role_hint)
  {
    std::error_code ec;
    if (std::filesystem::exists(MembershipFilePath(config_), ec))
    {
      std::string reason;
      if (!LoadMembershipConfigFile(&reason))
      {
        throw std::runtime_error("failed to load membership config for node " +
                                 std::to_string(config_.node_id) + ": " + reason);
      }
      effective_membership_ = membership_;
      effective_membership_index_ = membership_.config_index;
      return;
    }

    membership_ = BootstrapMembershipConfig(config_, local_role_hint);
    effective_membership_ = membership_;
    effective_membership_index_ = membership_.config_index;
  }

  bool RaftNode::LoadMembershipConfigFile(std::string *reason)
  {
    std::vector<std::uint8_t> bytes;
    if (!ReadBinaryFile(MembershipFilePath(config_), &bytes, reason))
    {
      return false;
    }
    MembershipConfig parsed;
    if (!DecodeMembershipConfig(bytes, &parsed, reason))
    {
      return false;
    }
    membership_ = std::move(parsed);
    return true;
  }

  bool RaftNode::PersistMembershipConfigLocked(std::string *reason)
  {
    return WriteBinaryFileAtomic(MembershipFilePath(config_),
                                 EncodeMembershipConfig(membership_), reason);
  }

  std::string RaftNode::EncodeMembershipForSnapshotLocked(const std::uint64_t snapshot_index) const
  {
    if (membership_.voters.empty() || membership_.config_index > snapshot_index)
    {
      return "";
    }
    const auto bytes = EncodeMembershipConfig(membership_);
    return std::string(bytes.begin(), bytes.end());
  }

  bool RaftNode::ParseMembershipSnapshotConfig(const std::string &bytes,
                                               const std::uint64_t snapshot_index,
                                               MembershipConfig *config,
                                               std::string *reason) const
  {
    if (config == nullptr)
    {
      return false;
    }
    std::vector<std::uint8_t> raw(bytes.begin(), bytes.end());
    MembershipConfig parsed;
    if (!DecodeMembershipConfig(raw, &parsed, reason))
    {
      return false;
    }
    if (parsed.config_index > snapshot_index)
    {
      if (reason != nullptr)
      {
        *reason = "snapshot membership config index exceeds snapshot boundary";
      }
      return false;
    }
    *config = std::move(parsed);
    return true;
  }

  bool RaftNode::AdoptMembershipSnapshotConfigLocked(const MembershipConfig &config,
                                                     std::string *reason)
  {
    if (!ValidateMembershipConfig(config, reason))
    {
      return false;
    }
    const MembershipConfig previous_membership = membership_;
    const MembershipConfig previous_effective = effective_membership_;
    const std::uint64_t previous_effective_index = effective_membership_index_;
    membership_ = config;
    effective_membership_ = config;
    effective_membership_index_ = config.config_index;
    if (!PersistMembershipConfigLocked(reason))
    {
      membership_ = previous_membership;
      effective_membership_ = previous_effective;
      effective_membership_index_ = previous_effective_index;
      return false;
    }
    for (const auto *members : {&membership_.voters, &membership_.learners,
                                &membership_.next_voters})
    {
      for (const auto &member : *members)
      {
        if (member.node_id != config_.node_id)
        {
          EnsurePeerClientLocked(PeerConfig{member.node_id, member.address});
        }
      }
    }
    return true;
  }

  void RaftNode::RecomputeEffectiveMembershipLocked()
  {
    MembershipConfig effective = membership_;
    std::uint64_t effective_index = membership_.config_index;
    for (auto it = log_.rbegin(); it != log_.rend(); ++it)
    {
      if (it->entry_type != LogEntryType::kMembership)
      {
        continue;
      }
      if (it->index <= membership_.config_index)
      {
        break;
      }
      MembershipConfig decoded;
      std::string reason;
      if (!DecodeMembershipConfig(it->payload, &decoded, &reason))
      {
        Log(NodeTag(config_.node_id), "decode effective membership entry failed, index=",
            it->index, ", reason=", reason);
        break;
      }
      decoded.config_index = it->index;
      effective = std::move(decoded);
      effective_index = it->index;
      break;
    }
    effective_membership_ = std::move(effective);
    effective_membership_index_ = effective_index;
  }

  bool RaftNode::IsLocalVoterLocked() const
  {
    return IsVoterInEffectiveMembershipLocked(config_.node_id);
  }

  bool RaftNode::IsVoterInEffectiveMembershipLocked(const int node_id) const
  {
    if (FindMember(effective_membership_.voters, node_id) != nullptr)
    {
      return true;
    }
    return effective_membership_.Joint() &&
           FindMember(effective_membership_.next_voters, node_id) != nullptr;
  }

  bool RaftNode::HasVoteQuorumLocked(const std::vector<int> &granted_ids) const
  {
    auto granted = [&granted_ids](const int node_id)
    {
      return std::find(granted_ids.begin(), granted_ids.end(), node_id) != granted_ids.end();
    };
    auto majority = [&granted](const std::vector<PeerConfig> &members)
    {
      if (members.empty())
      {
        return false;
      }
      std::size_t count = 0;
      for (const auto &member : members)
      {
        if (granted(member.node_id))
        {
          ++count;
        }
      }
      return count >= QuorumSize(members.size());
    };
    if (!majority(effective_membership_.voters))
    {
      return false;
    }
    return !effective_membership_.Joint() ||
           majority(effective_membership_.next_voters);
  }

  bool RaftNode::HasReplicationQuorumLocked(const std::uint64_t log_index) const
  {
    auto replicated = [this, log_index](const int node_id)
    {
      if (node_id == config_.node_id)
      {
        return LastLogIndexLocked() >= log_index;
      }
      const auto it = match_index_.find(node_id);
      return it != match_index_.end() && it->second >= log_index;
    };
    auto majority = [&replicated](const std::vector<PeerConfig> &members)
    {
      if (members.empty())
      {
        return false;
      }
      std::size_t count = 0;
      for (const auto &member : members)
      {
        if (replicated(member.node_id))
        {
          ++count;
        }
      }
      return count >= QuorumSize(members.size());
    };
    if (!majority(effective_membership_.voters))
    {
      return false;
    }
    return !effective_membership_.Joint() ||
           majority(effective_membership_.next_voters);
  }

  std::vector<PeerConfig> RaftNode::MembershipPeersLocked(const bool voters_only) const
  {
    std::vector<PeerConfig> members = effective_membership_.voters;
    members.insert(members.end(), effective_membership_.next_voters.begin(),
                   effective_membership_.next_voters.end());
    if (!voters_only)
    {
      members.insert(members.end(), effective_membership_.learners.begin(),
                     effective_membership_.learners.end());
    }
    std::vector<PeerConfig> peers;
    peers.reserve(members.size());
    std::vector<int> seen;
    for (const auto &member : members)
    {
      if (member.node_id <= 0 || member.node_id == config_.node_id ||
          member.address.empty())
      {
        continue;
      }
      if (std::find(seen.begin(), seen.end(), member.node_id) != seen.end())
      {
        continue;
      }
      seen.push_back(member.node_id);
      peers.push_back(PeerConfig{member.node_id, member.address});
    }
    std::sort(peers.begin(), peers.end(),
              [](const PeerConfig &lhs, const PeerConfig &rhs)
              { return lhs.node_id < rhs.node_id; });
    return peers;
  }

  std::uint64_t RaftNode::AppendMembershipConfigLocked(const MembershipConfig &config)
  {
    const auto payload = EncodeMembershipConfig(config);
    const std::uint64_t index = AppendLocalLogUnlocked(payload, LogEntryType::kMembership);
    if (index == 0)
    {
      return 0;
    }
    MembershipConfig effective = config;
    effective.config_index = index;
    effective_membership_ = std::move(effective);
    effective_membership_index_ = index;
    return index;
  }

  bool RaftNode::CommitMembershipEntryInternal(const std::uint64_t log_index,
                                              MembershipChangeResult *result)
  {
    const ReplicationOutcome outcome = ReplicateLogEntryToMajority(log_index);
    {
      std::lock_guard<std::mutex> lk(mu_);
      result->leader_id = leader_id_;
      result->term = current_term_;
      if (outcome != ReplicationOutcome::kReplicated)
      {
        if (outcome == ReplicationOutcome::kLostLeadership)
        {
          result->status = MembershipChangeStatus::kNotLeader;
          result->message = "lost leadership during membership change";
        }
        else if (outcome == ReplicationOutcome::kTimeout)
        {
          result->status = MembershipChangeStatus::kPending;
          result->message = "membership entry replication timed out";
        }
        else
        {
          result->status = MembershipChangeStatus::kRejected;
          result->message = "membership entry replication failed";
        }
        return false;
      }
      AdvanceCommitIndexUnlocked();
    }

    const ApplyResult apply_result = ApplyCommittedEntries();
    if (!apply_result.Ok)
    {
      std::lock_guard<std::mutex> lk(mu_);
      result->leader_id = leader_id_;
      result->term = current_term_;
      result->config_index = membership_.config_index;
      result->status = MembershipChangeStatus::kRejected;
      result->message = "apply membership entry failed: " + apply_result.message;
      return false;
    }

    std::lock_guard<std::mutex> lk(mu_);
    result->leader_id = leader_id_;
    result->term = current_term_;
    result->config_index = membership_.config_index;
    if (last_applied_ < log_index)
    {
      result->status = MembershipChangeStatus::kPending;
      result->message = "membership entry committed but not applied";
      return false;
    }
    return true;
  }

  bool RaftNode::FinalizeJointMembership(MembershipChangeResult *result)
  {
    std::uint64_t log_index = 0;
    {
      std::lock_guard<std::mutex> lk(mu_);
      result->leader_id = leader_id_;
      result->term = current_term_;
      result->config_index = membership_.config_index;
      if (!running_.load())
      {
        membership_change_in_progress_ = false;
        result->status = MembershipChangeStatus::kNodeStopping;
        result->message = "node is stopping";
        return false;
      }
      if (role_ != Role::kLeader)
      {
        membership_change_in_progress_ = false;
        result->status = MembershipChangeStatus::kNotLeader;
        result->message = "not leader";
        return false;
      }
      if (!membership_.Joint())
      {
        membership_change_in_progress_ = false;
        result->status = MembershipChangeStatus::kOk;
        result->config_index = membership_.config_index;
        result->message = "membership config is stable";
        return true;
      }

      const bool pending_final_in_log =
          effective_membership_index_ > membership_.config_index &&
          !effective_membership_.Joint();
      if (pending_final_in_log)
      {
        log_index = effective_membership_index_;
      }
      else
      {
        const MembershipConfig &source =
            (effective_membership_index_ > membership_.config_index &&
             effective_membership_.Joint())
                ? effective_membership_
                : membership_;
        MembershipConfig final_config;
        final_config.voters = source.next_voters;
        final_config.learners = source.learners;
        log_index = AppendMembershipConfigLocked(final_config);
        if (log_index == 0)
        {
          membership_change_in_progress_ = false;
          result->status = MembershipChangeStatus::kRejected;
          result->message = "failed to append final membership config";
          return false;
        }
      }
    }

    if (!CommitMembershipEntryInternal(log_index, result))
    {
      std::lock_guard<std::mutex> lk(mu_);
      membership_change_in_progress_ = false;
      return false;
    }

    std::lock_guard<std::mutex> lk(mu_);
    membership_change_in_progress_ = false;
    result->leader_id = leader_id_;
    result->term = current_term_;
    result->config_index = membership_.config_index;
    if (membership_.Joint())
    {
      result->status = MembershipChangeStatus::kPending;
      result->message = "joint membership change remains in progress";
      return false;
    }
    result->status = MembershipChangeStatus::kOk;
    result->message = "membership config committed";
    return true;
  }

  void RaftNode::CompleteMembershipChangeAfterLeaderChange()
  {
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (!running_.load() || role_ != Role::kLeader ||
          membership_change_in_progress_)
      {
        return;
      }
      if (!membership_.Joint())
      {
        return;
      }
      membership_change_in_progress_ = true;
    }
    MembershipChangeResult result;
    if (!FinalizeJointMembership(&result))
    {
      Log(NodeTag(config_.node_id),
          "complete membership change after leader change failed: ", result.message);
    }
  }

  bool RaftNode::ApplyMembershipEntry(const std::uint64_t index,
                                      const std::vector<std::uint8_t> &payload,
                                      std::string *reason)
  {
    MembershipConfig config;
    if (!DecodeMembershipConfig(payload, &config, reason))
    {
      return false;
    }
    config.config_index = index;

    std::lock_guard<std::mutex> lk(mu_);
    if (index < membership_.config_index)
    {
      // 重启恢复时 membership.bin 可能已记录更新的已应用配置，重放旧条目不得回退。
      RecomputeEffectiveMembershipLocked();
      return true;
    }
    const MembershipConfig previous_membership = membership_;
    const MembershipConfig previous_effective = effective_membership_;
    const std::uint64_t previous_effective_index = effective_membership_index_;

    membership_ = config;
    if (!PersistMembershipConfigLocked(reason))
    {
      membership_ = previous_membership;
      effective_membership_ = previous_effective;
      effective_membership_index_ = previous_effective_index;
      return false;
    }
    RecomputeEffectiveMembershipLocked();

    for (const auto *members : {&membership_.voters, &membership_.learners,
                                &membership_.next_voters})
    {
      for (const auto &member : *members)
      {
        if (member.node_id == config_.node_id)
        {
          continue;
        }
        const PeerConfig peer{member.node_id, member.address};
        EnsurePeerClientLocked(peer);
        if (role_ == Role::kLeader)
        {
          if (match_index_.find(member.node_id) == match_index_.end())
          {
            match_index_[member.node_id] = 0;
            next_index_[member.node_id] = SafeAddOne(LastLogIndexLocked());
          }
          GetOrCreateReplicatorLocked(peer);
        }
      }
    }

    if (role_ == Role::kLeader && !IsLocalVoterLocked())
    {
      role_ = Role::kFollower;
      leader_id_ = -1;
      replication_cv_.notify_all();
    }
    if (role_ == Role::kLeader && running_.load())
    {
      KickReplicationLocked(current_term_, true);
    }
    return true;
  }

  MembershipChangeResult RaftNode::AddNode(const int node_id,
                                           const std::string &address)
  {
    MembershipChangeResult result;
    result.leader_id = -1;
    if (node_id <= 0 || address.empty())
    {
      result.status = MembershipChangeStatus::kInvalidArgument;
      result.message = "node_id must be positive and address is required";
      return result;
    }

    std::uint64_t learner_log_index = 0;
    bool appended_learner_config = false;
    {
      std::lock_guard<std::mutex> lk(mu_);
      result.leader_id = leader_id_;
      result.term = current_term_;
      result.config_index = membership_.config_index;
      if (!running_.load())
      {
        result.status = MembershipChangeStatus::kNodeStopping;
        result.message = "node is stopping";
        return result;
      }
      if (role_ != Role::kLeader)
      {
        result.status = MembershipChangeStatus::kNotLeader;
        result.message = "AddNode authority belongs to the current leader";
        return result;
      }
      result.leader_id = config_.node_id;

      if (FindMember(membership_.voters, node_id) != nullptr ||
          (membership_.Joint() &&
           FindMember(membership_.next_voters, node_id) != nullptr))
      {
        result.status = MembershipChangeStatus::kDuplicate;
        result.message = "node is already a committed voter";
        return result;
      }
      if (membership_change_in_progress_ || membership_.Joint() ||
          effective_membership_index_ > membership_.config_index)
      {
        result.status = MembershipChangeStatus::kPending;
        result.message = "another membership change is in progress";
        return result;
      }

      const PeerConfig *existing_learner = FindMember(membership_.learners, node_id);
      if (existing_learner != nullptr)
      {
        if (existing_learner->address != address)
        {
          result.status = MembershipChangeStatus::kRejected;
          result.message = "address mismatch for existing learner";
          return result;
        }
        membership_change_in_progress_ = true;
      }
      else
      {
        MembershipConfig next = membership_;
        next.learners.push_back(PeerConfig{node_id, address});
        NormalizeMembershipConfig(&next);
        membership_change_in_progress_ = true;
        learner_log_index = AppendMembershipConfigLocked(next);
        if (learner_log_index == 0)
        {
          membership_change_in_progress_ = false;
          result.status = MembershipChangeStatus::kRejected;
          result.message = "failed to append learner membership config";
          return result;
        }
        appended_learner_config = true;
      }
    }

    if (appended_learner_config &&
        !CommitMembershipEntryInternal(learner_log_index, &result))
    {
      std::lock_guard<std::mutex> lk(mu_);
      membership_change_in_progress_ = false;
      return result;
    }

    const auto deadline = std::chrono::steady_clock::now() +
                          ScaleDeadline(config_.rpc_deadline, 20);
    {
      std::unique_lock<std::mutex> lk(mu_);
      KickReplicationLocked(current_term_, true);
      while (true)
      {
        if (!running_.load())
        {
          membership_change_in_progress_ = false;
          result.status = MembershipChangeStatus::kNodeStopping;
          result.leader_id = leader_id_;
          result.term = current_term_;
          result.config_index = membership_.config_index;
          result.message = "node is stopping";
          return result;
        }
        if (role_ != Role::kLeader)
        {
          membership_change_in_progress_ = false;
          result.status = MembershipChangeStatus::kNotLeader;
          result.leader_id = leader_id_;
          result.term = current_term_;
          result.config_index = membership_.config_index;
          result.message = "lost leadership while learner is catching up";
          return result;
        }
        const auto match_it = match_index_.find(node_id);
        if (match_it != match_index_.end() && match_it->second >= commit_index_ &&
            match_it->second > 0)
        {
          break;
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline)
        {
          membership_change_in_progress_ = false;
          result.leader_id = config_.node_id;
          result.term = current_term_;
          result.config_index = membership_.config_index;
          result.status = MembershipChangeStatus::kPending;
          result.message = "learner added but still catching up; retry AddNode";
          return result;
        }
        replication_cv_.wait_until(lk, std::min(deadline, now + std::chrono::milliseconds(50)));
        KickReplicationLocked(current_term_, false);
      }
    }

    {
      std::lock_guard<std::mutex> lk(mu_);
      if (!running_.load())
      {
        membership_change_in_progress_ = false;
        result.status = MembershipChangeStatus::kNodeStopping;
        result.message = "node is stopping";
        return result;
      }
      if (role_ != Role::kLeader)
      {
        membership_change_in_progress_ = false;
        result.status = MembershipChangeStatus::kNotLeader;
        result.leader_id = leader_id_;
        result.term = current_term_;
        result.message = "lost leadership before learner promotion";
        return result;
      }
      if (membership_.Joint() ||
          effective_membership_index_ > membership_.config_index)
      {
        membership_change_in_progress_ = false;
        result.status = MembershipChangeStatus::kPending;
        result.message = "another membership change is in progress";
        return result;
      }
      MembershipConfig joint = membership_;
      joint.next_voters = membership_.voters;
      joint.next_voters.push_back(PeerConfig{node_id, address});
      joint.learners.erase(
          std::remove_if(joint.learners.begin(), joint.learners.end(),
                         [node_id](const PeerConfig &member)
                         { return member.node_id == node_id; }),
          joint.learners.end());
      NormalizeMembershipConfig(&joint);
      learner_log_index = AppendMembershipConfigLocked(joint);
      if (learner_log_index == 0)
      {
        membership_change_in_progress_ = false;
        result.status = MembershipChangeStatus::kRejected;
        result.message = "failed to append joint membership config";
        return result;
      }
      result.leader_id = config_.node_id;
      result.term = current_term_;
    }

    if (!CommitMembershipEntryInternal(learner_log_index, &result))
    {
      std::lock_guard<std::mutex> lk(mu_);
      membership_change_in_progress_ = false;
      return result;
    }
    FinalizeJointMembership(&result);
    return result;
  }

  MembershipChangeResult RaftNode::RemoveNode(const int node_id)
  {
    MembershipChangeResult result;
    if (node_id <= 0)
    {
      result.status = MembershipChangeStatus::kInvalidArgument;
      result.message = "node_id must be positive";
      return result;
    }

    std::uint64_t log_index = 0;
    {
      std::lock_guard<std::mutex> lk(mu_);
      result.leader_id = leader_id_;
      result.term = current_term_;
      result.config_index = membership_.config_index;
      if (!running_.load())
      {
        result.status = MembershipChangeStatus::kNodeStopping;
        result.message = "node is stopping";
        return result;
      }
      if (role_ != Role::kLeader)
      {
        result.status = MembershipChangeStatus::kNotLeader;
        result.message = "RemoveNode authority belongs to the current leader";
        return result;
      }
      result.leader_id = config_.node_id;

      if (membership_change_in_progress_ || membership_.Joint() ||
          effective_membership_index_ > membership_.config_index)
      {
        result.status = MembershipChangeStatus::kPending;
        result.message = "another membership change is in progress";
        return result;
      }

      const bool is_voter = FindMember(membership_.voters, node_id) != nullptr;
      const bool is_learner = FindMember(membership_.learners, node_id) != nullptr;
      if (!is_voter && !is_learner)
      {
        result.status = MembershipChangeStatus::kRejected;
        result.message = "node is not a member";
        return result;
      }
      if (is_voter && membership_.voters.size() <= 1U)
      {
        result.status = MembershipChangeStatus::kRejected;
        result.message = "cannot remove the last voter";
        return result;
      }

      membership_change_in_progress_ = true;
      if (is_voter)
      {
        MembershipConfig joint = membership_;
        joint.next_voters = membership_.voters;
        joint.next_voters.erase(
            std::remove_if(joint.next_voters.begin(), joint.next_voters.end(),
                           [node_id](const PeerConfig &member)
                           { return member.node_id == node_id; }),
            joint.next_voters.end());
        joint.learners.erase(
            std::remove_if(joint.learners.begin(), joint.learners.end(),
                           [node_id](const PeerConfig &member)
                           { return member.node_id == node_id; }),
            joint.learners.end());
        NormalizeMembershipConfig(&joint);
        if (joint.next_voters.empty())
        {
          membership_change_in_progress_ = false;
          result.status = MembershipChangeStatus::kRejected;
          result.message = "joint membership next voters would be empty";
          return result;
        }
        log_index = AppendMembershipConfigLocked(joint);
        if (log_index == 0)
        {
          membership_change_in_progress_ = false;
          result.status = MembershipChangeStatus::kRejected;
          result.message = "failed to append joint membership config";
          return result;
        }
      }
      else
      {
        MembershipConfig next = membership_;
        next.learners.erase(
            std::remove_if(next.learners.begin(), next.learners.end(),
                           [node_id](const PeerConfig &member)
                           { return member.node_id == node_id; }),
            next.learners.end());
        NormalizeMembershipConfig(&next);
        log_index = AppendMembershipConfigLocked(next);
        if (log_index == 0)
        {
          membership_change_in_progress_ = false;
          result.status = MembershipChangeStatus::kRejected;
          result.message = "failed to append learner removal config";
          return result;
        }
      }
      result.leader_id = config_.node_id;
      result.term = current_term_;
    }

    if (!CommitMembershipEntryInternal(log_index, &result))
    {
      std::lock_guard<std::mutex> lk(mu_);
      membership_change_in_progress_ = false;
      return result;
    }
    FinalizeJointMembership(&result);
    return result;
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

    MembershipChangeResult change_result;
    std::uint64_t log_index = 0;
    {
      std::lock_guard<std::mutex> lk(mu_);
      result.leader_id = leader_id_;
      result.term = current_term_;
      result.membership_epoch = membership_.config_index;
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

      if (FindMember(membership_.voters, request.candidate_raft_id) != nullptr ||
          (membership_.Joint() &&
           FindMember(membership_.next_voters, request.candidate_raft_id) != nullptr))
      {
        result.status = AddLearnerProposalStatus::kRejected;
        result.message = "candidate_raft_id already exists in committed voter set";
        return result;
      }
      const PeerConfig *learner =
          FindMember(membership_.learners, request.candidate_raft_id);
      if (learner != nullptr)
      {
        if (learner->address != request.candidate_raft_address)
        {
          result.status = AddLearnerProposalStatus::kRejected;
          result.message = "conflicting AddLearner proposal for existing learner";
        }
        else
        {
          result.status = AddLearnerProposalStatus::kDuplicate;
          result.message = "duplicate AddLearner proposal for existing learner";
        }
        result.membership_epoch = membership_.config_index;
        return result;
      }
      if (membership_change_in_progress_ || membership_.Joint() ||
          effective_membership_index_ > membership_.config_index)
      {
        result.status = AddLearnerProposalStatus::kPendingMembershipChange;
        result.message = "another membership change is in progress";
        return result;
      }

      MembershipConfig next = membership_;
      next.learners.push_back(
          PeerConfig{request.candidate_raft_id, request.candidate_raft_address});
      NormalizeMembershipConfig(&next);
      membership_change_in_progress_ = true;
      log_index = AppendMembershipConfigLocked(next);
      if (log_index == 0)
      {
        membership_change_in_progress_ = false;
        result.status = AddLearnerProposalStatus::kRejected;
        result.message = "failed to append learner membership config";
        return result;
      }
      result.leader_id = config_.node_id;
    }

    if (!CommitMembershipEntryInternal(log_index, &change_result))
    {
      std::lock_guard<std::mutex> lk(mu_);
      membership_change_in_progress_ = false;
      result.status = ToAddLearnerStatus(change_result.status);
      result.leader_id = change_result.leader_id;
      result.term = change_result.term;
      result.membership_epoch = change_result.config_index;
      result.message = change_result.message;
      return result;
    }

    std::lock_guard<std::mutex> lk(mu_);
    membership_change_in_progress_ = false;
    result.status = AddLearnerProposalStatus::kAcceptedPendingCommit;
    result.leader_id = leader_id_;
    result.term = current_term_;
    result.membership_epoch = membership_.config_index;
    result.committed_membership_changed = false;
    result.message = "AddLearner proposal admitted into learner set; learner catch-up pending";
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

    std::uint64_t log_index = 0;
    {
      std::lock_guard<std::mutex> lk(mu_);
      result.leader_id = leader_id_;
      result.term = current_term_;
      result.membership_epoch = membership_.config_index;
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

      if (FindMember(membership_.voters, request.candidate_raft_id) != nullptr ||
          (membership_.Joint() &&
           FindMember(membership_.next_voters, request.candidate_raft_id) != nullptr))
      {
        result.status = AddLearnerProposalStatus::kRejected;
        result.message = "candidate_raft_id already exists in committed voter set";
        return result;
      }
      const PeerConfig *learner =
          FindMember(membership_.learners, request.candidate_raft_id);
      if (learner == nullptr)
      {
        result.status = AddLearnerProposalStatus::kRejected;
        result.message = "promotion requires an existing pending learner";
        return result;
      }
      if (membership_change_in_progress_ || membership_.Joint() ||
          effective_membership_index_ > membership_.config_index)
      {
        result.status = AddLearnerProposalStatus::kPendingMembershipChange;
        result.message = "another membership change is in progress";
        return result;
      }
      const auto match_it = match_index_.find(request.candidate_raft_id);
      const std::uint64_t highest_observed =
          match_it == match_index_.end() ? 0 : match_it->second;
      if (highest_observed == 0 || highest_observed < commit_index_)
      {
        result.status = AddLearnerProposalStatus::kPendingMembershipChange;
        result.message = "learner promotion blocked because learner is still catching up";
        return result;
      }

      MembershipConfig joint = membership_;
      joint.next_voters = membership_.voters;
      joint.next_voters.push_back(*learner);
      joint.learners.erase(
          std::remove_if(joint.learners.begin(), joint.learners.end(),
                         [&request](const PeerConfig &member)
                         { return member.node_id == request.candidate_raft_id; }),
          joint.learners.end());
      NormalizeMembershipConfig(&joint);
      membership_change_in_progress_ = true;
      log_index = AppendMembershipConfigLocked(joint);
      if (log_index == 0)
      {
        membership_change_in_progress_ = false;
        result.status = AddLearnerProposalStatus::kRejected;
        result.message = "failed to append joint membership config";
        return result;
      }
      result.leader_id = config_.node_id;
    }

    MembershipChangeResult change_result;
    if (!CommitMembershipEntryInternal(log_index, &change_result))
    {
      std::lock_guard<std::mutex> lk(mu_);
      membership_change_in_progress_ = false;
      result.status = ToAddLearnerStatus(change_result.status);
      result.leader_id = change_result.leader_id;
      result.term = change_result.term;
      result.membership_epoch = change_result.config_index;
      result.message = change_result.message;
      return result;
    }
    if (!FinalizeJointMembership(&change_result))
    {
      result.status = ToAddLearnerStatus(change_result.status);
      result.leader_id = change_result.leader_id;
      result.term = change_result.term;
      result.membership_epoch = change_result.config_index;
      result.message = change_result.message;
      return result;
    }

    std::lock_guard<std::mutex> lk(mu_);
    result.status = AddLearnerProposalStatus::kAcceptedPendingCommit;
    result.leader_id = leader_id_;
    result.term = current_term_;
    result.membership_epoch = membership_.config_index;
    result.committed_membership_changed =
        FindMember(membership_.voters, request.candidate_raft_id) != nullptr;
    result.message = "learner promoted into committed voter set";
    return result;
  }

  CommittedMembershipQuorumSummary RaftNode::GetCommittedMembershipQuorumSummary() const
  {
    std::lock_guard<std::mutex> lk(mu_);

    CommittedMembershipQuorumSummary summary;
    summary.committed_log_index = commit_index_;
    summary.committed_term = TermAtIndexLocked(commit_index_);
    for (const auto &member : membership_.voters)
    {
      summary.voter_ids.push_back(member.node_id);
    }
    for (const auto &member : membership_.learners)
    {
      summary.learner_ids.push_back(member.node_id);
    }
    std::sort(summary.voter_ids.begin(), summary.voter_ids.end());
    summary.voter_count = summary.voter_ids.size();
    summary.learner_count = summary.learner_ids.size();
    summary.quorum_size = QuorumSize(summary.voter_count);

    const bool local_voter =
        FindMember(membership_.voters, config_.node_id) != nullptr ||
        (membership_.Joint() &&
         FindMember(membership_.next_voters, config_.node_id) != nullptr);
    if (local_voter)
    {
      summary.local_role = CommittedMembershipRole::kVoter;
    }
    else if (FindMember(membership_.learners, config_.node_id) != nullptr)
    {
      summary.local_role = CommittedMembershipRole::kLearner;
    }
    else
    {
      summary.local_role = CommittedMembershipRole::kNonMember;
    }
    return summary;
  }

  RuntimeMembershipSummary RaftNode::GetRuntimeMembershipSummary() const
  {
    std::lock_guard<std::mutex> lk(mu_);
    RuntimeMembershipSummary summary;
    summary.committed_log_index = commit_index_;
    summary.committed_term = TermAtIndexLocked(commit_index_);

    for (const auto &member : membership_.voters)
    {
      summary.voter_ids.push_back(member.node_id);
    }
    std::sort(summary.voter_ids.begin(), summary.voter_ids.end());
    summary.voter_count = summary.voter_ids.size();
    summary.committed_voter_quorum_size = QuorumSize(summary.voter_count);

    for (const auto &member : membership_.learners)
    {
      RuntimeMembershipEntry entry;
      entry.raft_id = member.node_id;
      entry.address = member.address;
      if (const auto match_it = match_index_.find(member.node_id);
          match_it != match_index_.end())
      {
        entry.match_index = match_it->second;
      }
      if (const auto next_it = next_index_.find(member.node_id);
          next_it != next_index_.end())
      {
        entry.next_index = next_it->second;
      }
      if (const auto snapshot_it = peer_snapshot_progress_.find(member.node_id);
          snapshot_it != peer_snapshot_progress_.end())
      {
        entry.last_snapshot_index = snapshot_it->second.last_snapshot_index;
        entry.last_applied_index = snapshot_it->second.last_applied_index;
        entry.observed_last_log_index = snapshot_it->second.last_log_index;
      }
      summary.learner_ids.push_back(entry.raft_id);
      summary.learner_entries.push_back(entry);
    }
    summary.learner_count = summary.learner_entries.size();

    const bool local_voter =
        FindMember(membership_.voters, config_.node_id) != nullptr ||
        (membership_.Joint() &&
         FindMember(membership_.next_voters, config_.node_id) != nullptr);
    if (local_voter)
    {
      summary.local_role = RuntimeMembershipRole::kVoter;
    }
    else if (FindMember(membership_.learners, config_.node_id) != nullptr)
    {
      summary.local_role = RuntimeMembershipRole::kLearner;
    }
    else
    {
      summary.local_role = RuntimeMembershipRole::kNonMember;
    }
    return summary;
  }

} // namespace raftdemo
