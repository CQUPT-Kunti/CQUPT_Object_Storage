#pragma once

#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "raft/metadata_app/metadata_command.h"
#include "raft/metadata_app/metadata_result.h"
#include "raft/state_machine/state_machine_interface.h"
#include "raft/snapshot/snapshot_storage.h"

namespace raftdemo
{
    struct MetadataHeadObjectResponse
    {
        MetadataResult result;
        std::optional<ObjectRecord> record;
    };

    struct MetadataListObjectsResponse
    {
        MetadataResult result;
        std::vector<ObjectRecord> records;
        std::string next_page_token;
    };

    // Metadata 快照数据格式（MDS2）校验器；由应用装配层注册到快照存储。
    SnapshotFormatValidator MakeMetadataSnapshotFormatValidator();

    class MetadataStateMachine final : public IStateMachine
    {
    public:
        using IStateMachine::Apply;

        ApplyResult Apply(std::uint64_t index,
                          std::uint64_t term,
                          std::span<const std::uint8_t> payload) override;
        void OnInternalEntryApplied(std::uint64_t index,
                                    std::uint64_t term) override;

        SnapshotResult SaveSnapshot(const std::string &file_path) const override;
        SnapshotResult LoadSnapshot(const std::string &file_path) override;
        std::optional<AppliedBoundary> GetAppliedBoundary() const override;

        MetadataHeadObjectResponse HeadObject(const HeadObjectQuery &query) const;
        MetadataListObjectsResponse ListObjects(const ListObjectsQuery &query) const;

        std::uint64_t LastAppliedIndex() const;
        std::uint64_t LastAppliedTerm() const;
        std::size_t BucketCount() const;
        std::size_t ObjectCount() const;
        std::size_t RequestCount() const;
        std::size_t TombstoneCount() const;
        std::optional<BucketRecord> FindBucket(std::string_view bucket) const;
        std::optional<ObjectRecord> FindObject(std::string_view bucket,
                                               std::string_view object_key) const;
        std::optional<std::string> FindIndexedObjectId(std::string_view bucket,
                                                       std::string_view object_key) const;
        std::optional<std::vector<ChunkRef>> FindChunkRefs(std::string_view bucket,
                                                           std::string_view object_key) const;

    private:
        mutable std::shared_mutex mu_;
        std::uint64_t last_applied_index_{0};
        std::uint64_t last_applied_term_{0};
        std::unordered_map<std::string, BucketRecord> buckets_;
        std::unordered_map<std::string, ObjectRecord> objects_;
        std::unordered_map<std::string, std::vector<std::string>> object_index_;
        std::unordered_map<std::string, std::vector<ChunkRef>> chunk_ref_index_;
        std::unordered_map<ClientRequestId, RequestRecord> requests_;
        std::unordered_map<ClientRequestId, std::string> request_fingerprints_;
        std::unordered_map<std::string, Tombstone> tombstones_;
    };

} // namespace raftdemo
