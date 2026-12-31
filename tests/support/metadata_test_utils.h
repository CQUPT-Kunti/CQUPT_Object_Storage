#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <optional>
#include <span>
#include <string>

#include "raft/metadata_app/metadata_command.h"
#include "raft/metadata_app/metadata_node.h"
#include "raft/metadata_app/metadata_state_machine.h"

namespace raftdemo
{
    std::string SerializeMetadataCommand(const MetadataCommand &command);
} // namespace raftdemo

namespace raftdemo::test
{
    inline std::span<const std::uint8_t> PayloadBytes(const std::string &payload)
    {
        return {reinterpret_cast<const std::uint8_t *>(payload.data()), payload.size()};
    }

    inline ApplyResult ApplyCommandPayload(MetadataStateMachine &machine,
                                           const std::uint64_t index,
                                           const std::string &payload,
                                           const std::uint64_t term = 0)
    {
        return machine.Apply(index, term, PayloadBytes(payload));
    }

    inline ApplyResult ApplyMetadataCommand(MetadataStateMachine &machine,
                                            const std::uint64_t index,
                                            const MetadataCommand &command,
                                            const std::uint64_t term = 0)
    {
        return ApplyCommandPayload(machine, index,
                                   raftdemo::SerializeMetadataCommand(command), term);
    }

    inline MetadataCommand MakeCreateBucketCommand(const std::string &bucket,
                                                   const std::string &request_id,
                                                   const std::uint64_t create_time = 1710000000)
    {
        MetadataCommand command;
        command.command_type = MetadataCommandType::kCreateBucket;
        command.request_id = request_id;
        command.create_bucket = CreateBucketCommandPayload{
            BucketRecord{bucket, create_time, false, std::nullopt}};
        command.request_context = RequestRecord{
            request_id,
            MetadataRequestType::kCreateBucket,
            bucket,
            "",
            "accepted",
            0,
            create_time,
            std::nullopt};
        return command;
    }

    inline MetadataCommand MakeDeleteBucketCommand(const std::string &bucket,
                                                   const std::string &request_id,
                                                   const bool if_empty = true)
    {
        MetadataCommand command;
        command.command_type = MetadataCommandType::kDeleteBucket;
        command.request_id = request_id;
        command.delete_bucket = DeleteBucketCommandPayload{bucket, if_empty};
        return command;
    }

    inline MetadataCommand MakeCreateObjectCommand(const std::string &bucket,
                                                   const std::string &object_key,
                                                   const std::string &object_id,
                                                   const std::string &request_id,
                                                   const std::uint64_t create_time = 1710000001)
    {
        MetadataCommand command;
        command.command_type = MetadataCommandType::kCreateObject;
        command.request_id = request_id;
        command.create_object = CreateObjectCommandPayload{
            ObjectRecord{bucket,
                         object_key,
                         object_id,
                         1,
                         512,
                         "etag-" + object_id,
                         ObjectState::PENDING,
                         {},
                         create_time,
                         std::nullopt,
                         std::nullopt}};
        command.request_context = RequestRecord{
            request_id,
            MetadataRequestType::kCreateObject,
            bucket,
            object_key,
            "accepted",
            0,
            create_time,
            std::nullopt};
        return command;
    }

    inline MetadataCommand MakeCreateObjectCommandWithSizeVersion(
        const std::string &bucket,
        const std::string &object_key,
        const std::string &object_id,
        const std::uint64_t version,
        const std::string &request_id,
        const std::uint64_t size,
        const std::string &etag,
        const std::uint64_t create_time = 1712000001)
    {
        MetadataCommand command;
        command.command_type = MetadataCommandType::kCreateObject;
        command.request_id = request_id;
        command.create_object = CreateObjectCommandPayload{
            ObjectRecord{bucket,
                         object_key,
                         object_id,
                         version,
                         size,
                         etag,
                         ObjectState::PENDING,
                         {},
                         create_time,
                         std::nullopt,
                         std::nullopt,
                         std::nullopt,
                         std::nullopt,
                         std::nullopt,
                         std::nullopt}};
        command.request_context = RequestRecord{
            request_id,
            MetadataRequestType::kCreateObject,
            bucket,
            object_key,
            "accepted",
            0,
            create_time,
            std::nullopt};
        return command;
    }

    inline MetadataCommand MakeCommitObjectCommand(const std::string &bucket,
                                                   const std::string &object_key,
                                                   const std::string &object_id,
                                                   const std::string &request_id,
                                                   const std::uint64_t commit_time = 1710000005)
    {
        const std::string checksum_a(64U, 'a');
        const std::string checksum_b(64U, 'b');
        MetadataCommand command;
        command.command_type = MetadataCommandType::kCommitObject;
        command.request_id = request_id;
        command.commit_object = CommitObjectCommandPayload{
            bucket,
            object_key,
            object_id,
            1,
            512,
            "etag-commit-" + object_id,
            {ChunkRef{object_id + "~1~0", 0, 256, 0U, checksum_a},
             ChunkRef{object_id + "~1~1", 256, 256, 1U, checksum_b}},
            commit_time,
            1U,
            256U,
            1U,
            1U};
        command.request_context = RequestRecord{
            request_id,
            MetadataRequestType::kCommitObject,
            bucket,
            object_key,
            "accepted",
            0,
            commit_time,
            std::nullopt};
        return command;
    }

    inline MetadataCommand MakeAbortObjectCommand(const std::string &bucket,
                                                  const std::string &object_key,
                                                  const std::string &object_id,
                                                  const std::string &request_id,
                                                  const std::uint64_t abort_time = 1710000006)
    {
        MetadataCommand command;
        command.command_type = MetadataCommandType::kAbortObject;
        command.request_id = request_id;
        command.abort_object = AbortObjectCommandPayload{
            bucket,
            object_key,
            object_id,
            1};
        command.request_context = RequestRecord{
            request_id,
            MetadataRequestType::kAbortObject,
            bucket,
            object_key,
            "accepted",
            0,
            abort_time,
            std::nullopt};
        return command;
    }

    inline MetadataCommand MakeDeleteObjectCommand(const std::string &bucket,
                                                   const std::string &object_key,
                                                   const std::string &object_id,
                                                   const std::string &request_id,
                                                   const std::uint64_t delete_time = 1710000007)
    {
        MetadataCommand command;
        command.command_type = MetadataCommandType::kDeleteObject;
        command.request_id = request_id;
        command.delete_object = DeleteObjectCommandPayload{
            bucket,
            object_key,
            object_id,
            1,
            delete_time};
        command.request_context = RequestRecord{
            request_id,
            MetadataRequestType::kDeleteObject,
            bucket,
            object_key,
            "accepted",
            0,
            delete_time,
            std::nullopt};
        return command;
    }

    inline MetadataRecord MakeLegacyCreateRecord(const std::string &object_key,
                                                 const std::string &request_id,
                                                 const std::string &payload = "payload")
    {
        MetadataRecord record;
        record.object_key = object_key;
        record.object_size = 16;
        record.chunk_size = 8;
        record.chunk_count = 2;
        record.checksum = "checksum";
        record.mock_locations = {"node-a", "node-b"};
        record.payload = payload;
        record.create_request_id = request_id;
        return record;
    }

    inline MetadataCommand MakeLegacyCommitCommand(const std::string &object_key,
                                                   const std::string &request_id,
                                                   const std::string &commit_info = "commit-note")
    {
        MetadataCommand command;
        command.operation = MetadataOperation::kCommit;
        command.request_id = request_id;
        command.object_key = object_key;
        command.commit_info = commit_info;
        return command;
    }

    inline std::filesystem::path MakeSnapshotPath(const std::string &filename)
    {
        const std::filesystem::path dir = "tmp/metadata-state-machine-tests";
        std::error_code ec;
        std::filesystem::create_directories(dir, ec);
        return dir / filename;
    }

    inline NodeConfig MakeSingleNodeConfig(const std::filesystem::path &root)
    {
        NodeConfig cfg;
        cfg.node_id = 1;
        cfg.address = "127.0.0.1:0";
        cfg.election_timeout_min = std::chrono::milliseconds(200);
        cfg.election_timeout_max = std::chrono::milliseconds(350);
        cfg.heartbeat_interval = std::chrono::milliseconds(60);
        cfg.rpc_deadline = std::chrono::milliseconds(250);
        cfg.data_dir = (root / "data" / "node_1").string();
        return cfg;
    }

    inline snapshotConfig MakeSingleNodeSnapshotConfig(const std::filesystem::path &root)
    {
        snapshotConfig cfg;
        cfg.enabled = false;
        cfg.snapshot_dir = (root / "snapshots" / "node_1").string();
        cfg.load_on_startup = false;
        cfg.file_prefix = "snapshot";
        return cfg;
    }

    template <typename T>
    inline void WritePod(std::ofstream &out, const T &value)
    {
        out.write(reinterpret_cast<const char *>(&value), sizeof(T));
    }
} // namespace raftdemo::test
