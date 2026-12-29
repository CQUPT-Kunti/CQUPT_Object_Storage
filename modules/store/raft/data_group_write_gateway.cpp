#include "store/raft/data_group_write_gateway.h"

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "raft/core/raft_node.h"
#include "raft/common/command.h"
#include "raft/group/group_id.h"
#include "store/raft/data_command.h"
#include "store/raft/data_state_machine.h"
#include "store/raft/pg_group_host.h"

namespace storedemo
{
    namespace
    {
        const clusterdemo::PgGroupConfig *FindGroup(
            const clusterdemo::PgLayout &layout,
            const std::uint32_t pg_id)
        {
            for (const auto &group : layout.groups)
            {
                if (group.pg_id == pg_id)
                {
                    return &group;
                }
            }
            return nullptr;
        }

        const clusterdemo::PgMemberConfig *FindMember(
            const clusterdemo::PgGroupConfig &group,
            const std::string &store_id)
        {
            for (const auto &member : group.members)
            {
                if (member.store_id == store_id)
                {
                    return &member;
                }
            }
            return nullptr;
        }

        const clusterdemo::PgMemberConfig *FindMemberByRaftId(
            const clusterdemo::PgGroupConfig &group,
            const std::int32_t raft_id)
        {
            if (raft_id <= 0)
            {
                return nullptr;
            }
            for (const auto &member : group.members)
            {
                if (member.raft_id == raft_id)
                {
                    return &member;
                }
            }
            return nullptr;
        }

        bool HasChecksumConstraint(const ChunkChecksum &checksum)
        {
            return checksum.algorithm != ChunkChecksumAlgorithm::kUnknown ||
                   !checksum.value.empty() || checksum.size_bytes != 0 ||
                   checksum.computed_at != 0;
        }

        bool ChecksumsEqual(const ChunkChecksum &lhs, const ChunkChecksum &rhs)
        {
            return lhs.algorithm == rhs.algorithm && lhs.value == rhs.value &&
                   lhs.size_bytes == rhs.size_bytes;
        }

        std::string ToLowerAscii(std::string text)
        {
            std::transform(text.begin(),
                           text.end(),
                           text.begin(),
                           [](const unsigned char ch)
                           {
                               return static_cast<char>(std::tolower(ch));
                           });
            return text;
        }

        DataWriteOutcome MakeOutcome(const StorageNodeStatusCode status,
                                     std::string detail,
                                     std::optional<std::uint32_t> pg_id = std::nullopt)
        {
            DataWriteOutcome outcome;
            outcome.status = status;
            outcome.error_detail = std::move(detail);
            if (pg_id.has_value())
            {
                outcome.pg_id = *pg_id;
                outcome.group_id = raftdemo::GroupIdToString(
                    PgGroupHost::GroupIdForPg(*pg_id));
            }
            return outcome;
        }

        void FillLeaderHint(const clusterdemo::PgGroupConfig &group,
                            const std::int32_t leader_id,
                            DataWriteOutcome *outcome)
        {
            const auto *leader = FindMemberByRaftId(group, leader_id);
            if (leader == nullptr)
            {
                return;
            }
            outcome->leader_store_id = leader->store_id;
            outcome->leader_endpoint = leader->data_endpoint;
        }

        StorageNodeStatusCode MapProposeFailure(
            const raftdemo::ProposeResult &result,
            std::string *detail)
        {
            const std::string message =
                result.message.empty()
                    ? std::string("Raft propose failed: ") +
                          std::to_string(static_cast<int>(result.status))
                    : result.message;
            *detail = message;
            switch (result.status)
            {
            case raftdemo::ProposeStatus::kNotLeader:
                return StorageNodeStatusCode::kNotLeader;
            case raftdemo::ProposeStatus::kInvalidCommand:
                return StorageNodeStatusCode::kInvalidArgument;
            case raftdemo::ProposeStatus::kApplyFailed:
            {
                const auto lowered = ToLowerAscii(message);
                if (lowered.find("conflict") != std::string::npos)
                {
                    return StorageNodeStatusCode::kConflict;
                }
                if (lowered.find("checksum") != std::string::npos)
                {
                    return StorageNodeStatusCode::kChecksumMismatch;
                }
                if (lowered.find("disk full") != std::string::npos ||
                    lowered.find("no space") != std::string::npos)
                {
                    return StorageNodeStatusCode::kDiskFull;
                }
                return StorageNodeStatusCode::kIoError;
            }
            case raftdemo::ProposeStatus::kTimeout:
                return StorageNodeStatusCode::kTimeout;
            case raftdemo::ProposeStatus::kOverloaded:
                return StorageNodeStatusCode::kOverloaded;
            case raftdemo::ProposeStatus::kNodeStopping:
            case raftdemo::ProposeStatus::kReplicationFailed:
            case raftdemo::ProposeStatus::kCommitFailed:
            default:
                return StorageNodeStatusCode::kNodeUnavailable;
            }
        }
    } // namespace

    DataGroupWriteGateway::DataGroupWriteGateway(
        PgGroupHost *host,
        clusterdemo::PgLayout layout,
        std::string local_store_id,
        const std::size_t max_chunk_bytes)
        : host_(host),
          layout_(std::move(layout)),
          local_store_id_(std::move(local_store_id)),
          max_chunk_bytes_(max_chunk_bytes)
    {
    }

    DataWriteOutcome DataGroupWriteGateway::WriteChunk(
        const WriteChunkRequest &request,
        const std::optional<std::uint32_t> request_pg_id) const
    {
        if (host_ == nullptr)
        {
            return MakeOutcome(StorageNodeStatusCode::kNodeUnavailable,
                               "gateway is not attached to a PgGroupHost");
        }
        if (max_chunk_bytes_ == 0)
        {
            return MakeOutcome(StorageNodeStatusCode::kInvalidArgument,
                               "max_chunk_bytes must be greater than 0");
        }

        ChunkIdentity identity = request.identity;
        std::string error_detail;
        if (identity.chunk_id.empty())
        {
            if (!identity.HasChunkKey())
            {
                return MakeOutcome(StorageNodeStatusCode::kInvalidArgument,
                                   "write request must include chunk_id or full chunk identity");
            }
            const auto make_status = MakeChunkId(identity.object_id,
                                                 identity.version,
                                                 identity.chunk_index,
                                                 &identity.chunk_id,
                                                 &error_detail);
            if (make_status != StorageNodeStatusCode::kOk)
            {
                return MakeOutcome(StorageNodeStatusCode::kInvalidArgument,
                                   std::move(error_detail));
            }
        }
        if (ValidateChunkId(identity.chunk_id, &error_detail) !=
            StorageNodeStatusCode::kOk)
        {
            return MakeOutcome(StorageNodeStatusCode::kInvalidArgument,
                               std::move(error_detail));
        }
        ChunkIdentity parsed;
        if (ParseChunkId(identity.chunk_id, &parsed, &error_detail) !=
            StorageNodeStatusCode::kOk)
        {
            return MakeOutcome(StorageNodeStatusCode::kInvalidArgument,
                               std::move(error_detail));
        }
        if (!identity.object_id.empty() &&
            identity.object_id != parsed.object_id)
        {
            return MakeOutcome(StorageNodeStatusCode::kInvalidArgument,
                               "chunk_id does not match object_id");
        }
        if (identity.version != 0 && identity.version != parsed.version)
        {
            return MakeOutcome(StorageNodeStatusCode::kInvalidArgument,
                               "chunk_id does not match version");
        }
        if (identity.chunk_index != 0 &&
            identity.chunk_index != parsed.chunk_index)
        {
            return MakeOutcome(StorageNodeStatusCode::kInvalidArgument,
                               "chunk_id does not match chunk_index");
        }
        parsed.offset = identity.offset;
        identity = std::move(parsed);

        std::uint32_t pg_id = 0;
        if (clusterdemo::ComputePgId(identity.chunk_id,
                                     layout_.pg_count,
                                     &pg_id) != clusterdemo::PgLayoutStatus::kOk)
        {
            return MakeOutcome(StorageNodeStatusCode::kInvalidArgument,
                               "unable to compute pg_id for chunk_id");
        }
        const auto pg_outcome = [&](const StorageNodeStatusCode status,
                                    std::string detail)
        {
            return MakeOutcome(status, std::move(detail), pg_id);
        };

        if (request_pg_id.has_value() && *request_pg_id != pg_id)
        {
            return pg_outcome(StorageNodeStatusCode::kInvalidArgument,
                              "request pg_id does not match computed pg_id");
        }

        const auto *group = FindGroup(layout_, pg_id);
        if (group == nullptr || FindMember(*group, local_store_id_) == nullptr)
        {
            return pg_outcome(StorageNodeStatusCode::kNotFound,
                              "local store is not a member of the target PG");
        }

        const auto node = host_->NodeForPg(pg_id);
        if (node == nullptr)
        {
            return pg_outcome(StorageNodeStatusCode::kNotFound,
                              "local DATA raft group is not available for PG");
        }

        const auto snapshot = node->GetStatusSnapshot();
        if (snapshot.role != "Leader")
        {
            auto outcome = pg_outcome(StorageNodeStatusCode::kNotLeader,
                                      "local group member is not the PG leader");
            FillLeaderHint(*group,
                           static_cast<std::int32_t>(snapshot.leader_id),
                           &outcome);
            return outcome;
        }

        if (request.payload.empty())
        {
            return pg_outcome(StorageNodeStatusCode::kInvalidArgument,
                              "WriteChunk payload must not be empty");
        }
        if (request.payload.size() > max_chunk_bytes_)
        {
            return pg_outcome(StorageNodeStatusCode::kInvalidArgument,
                              "WriteChunk payload exceeds max_chunk_bytes");
        }
        const auto payload_size =
            static_cast<std::uint64_t>(request.payload.size());
        if (request.expected_size.has_value() &&
            *request.expected_size != payload_size)
        {
            return pg_outcome(StorageNodeStatusCode::kInvalidArgument,
                              "WriteChunk payload size does not match expected_size");
        }
        if (request.request_id.empty())
        {
            return pg_outcome(StorageNodeStatusCode::kInvalidArgument,
                              "WriteChunk request_id must not be empty");
        }
        if (request.request_id.size() > kDataCommandMaxRequestIdBytes)
        {
            return pg_outcome(StorageNodeStatusCode::kInvalidArgument,
                              "WriteChunk request_id exceeds maximum length");
        }

        ChunkChecksum actual_checksum;
        if (HasChecksumConstraint(request.expected_checksum))
        {
            const auto verify_status = VerifyChunkChecksum(
                request.payload,
                request.expected_checksum,
                &actual_checksum,
                &error_detail);
            if (verify_status != StorageNodeStatusCode::kOk)
            {
                const auto mapped =
                    (verify_status == StorageNodeStatusCode::kUnsupported ||
                     verify_status == StorageNodeStatusCode::kInvalidArgument)
                        ? StorageNodeStatusCode::kInvalidArgument
                        : verify_status;
                return pg_outcome(mapped,
                                  error_detail.empty()
                                      ? ToString(verify_status)
                                      : std::move(error_detail));
            }
        }
        else
        {
            const auto compute_status = ComputeChunkChecksum(
                request.payload, &actual_checksum, &error_detail);
            if (compute_status != StorageNodeStatusCode::kOk)
            {
                return pg_outcome(StorageNodeStatusCode::kInvalidArgument,
                                  std::move(error_detail));
            }
        }

        const auto *state_machine = host_->StateMachineForPg(pg_id);
        if (state_machine == nullptr)
        {
            return pg_outcome(StorageNodeStatusCode::kNodeUnavailable,
                              "DataStateMachine is not available for PG");
        }
        if (const auto existing =
                state_machine->FindChunk(identity.chunk_id);
            existing.has_value())
        {
            if (existing->size == payload_size &&
                ChecksumsEqual(existing->checksum, actual_checksum))
            {
                auto outcome = pg_outcome(StorageNodeStatusCode::kOk, {});
                outcome.durable = true;
                outcome.already_exists = true;
                outcome.size = existing->size;
                outcome.checksum = existing->checksum;
                outcome.log_index = existing->applied_index;
                outcome.term = existing->applied_term;
                return outcome;
            }
            return pg_outcome(StorageNodeStatusCode::kConflict,
                              "chunk content conflicts with existing checkpoint");
        }

        DataCommand command;
        command.encoding_version = kDataCommandEncodingVersion;
        command.type = DataCommandType::kWriteChunk;
        command.request_id = request.request_id;
        command.identity = identity;
        command.expected_size = payload_size;
        command.expected_checksum = actual_checksum;
        command.payload = request.payload;

        std::string encoded;
        const auto encode_status =
            EncodeDataCommand(command, max_chunk_bytes_, &encoded);
        if (encode_status != DataCommandDecodeStatus::kOk)
        {
            return pg_outcome(StorageNodeStatusCode::kInvalidArgument,
                              ToString(encode_status));
        }

        raftdemo::Command raft_command;
        raft_command.payload.assign(encoded.begin(), encoded.end());
        const auto result = node->Propose(raft_command);
        if (result.Ok())
        {
            auto outcome = pg_outcome(StorageNodeStatusCode::kOk, {});
            outcome.durable = true;
            outcome.already_exists = false;
            outcome.log_index = result.log_index;
            outcome.term = result.term;
            outcome.size = payload_size;
            outcome.checksum = actual_checksum;
            return outcome;
        }

        std::string detail;
        const auto mapped = MapProposeFailure(result, &detail);
        auto outcome = pg_outcome(mapped, std::move(detail));
        if (mapped == StorageNodeStatusCode::kNotLeader)
        {
            auto leader_id = result.leader_id;
            if (leader_id <= 0)
            {
                leader_id = static_cast<std::int32_t>(
                    node->GetStatusSnapshot().leader_id);
            }
            FillLeaderHint(*group, leader_id, &outcome);
        }
        return outcome;
    }
} // namespace storedemo
