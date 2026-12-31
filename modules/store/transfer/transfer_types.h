#pragma once

// PG 单发对象传输（PgObjectTransfer）共享的类型与 checksum 状态。
// 旧副本列表扇出传输/会话已全部删除，本文件只保留 PG 单格式路径需要的最小白名单。

#include "store/common/store_types.h"

#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace storedemo
{
    enum class ObjectTransferDirection : std::uint8_t
    {
        kUnknown = 0,
        kUpload = 1,
        kDownload = 2,
    };

    enum class ObjectTransferStage : std::uint8_t
    {
        kUnknown = 0,
        kPreparing = 1,
        kDiscoveringMetadata = 2,
        kPlanningWrite = 3,
        kUploadingChunks = 4,
        kCommittingObject = 5,
        kFetchingManifest = 6,
        kDownloadingChunks = 7,
        kVerifyingChecksums = 8,
        kCompleted = 9,
        kFailed = 10,
        kCancelled = 11,
    };

    enum class ObjectTransferStatusCode : std::uint8_t
    {
        kOk = 0,
        kInvalidArgument = 1,
        kNotFound = 2,
        kConflict = 3,
        kDiscoveryUnavailable = 4,
        kMetadataNotLeader = 5,
        kMetadataRejected = 6,
        kStorageRejected = 7,
        kChecksumMismatch = 8,
        kIoError = 9,
        kTimeout = 10,
        kCancelled = 11,
        kUnsupported = 12,
        kInternalError = 13,
    };

    [[nodiscard]] inline bool IsSuccessfulObjectTransferStatus(
        const ObjectTransferStatusCode status)
    {
        return status == ObjectTransferStatusCode::kOk;
    }

    // 对象级 facts 只包含 size/checksum/etag 等 metadata 信息，
    // 不包含真实 payload，也不能作为 Raft inline payload 通道。
    struct TransferObjectChecksumFacts
    {
        std::uint64_t size{0};
        ChunkChecksum checksum;
        std::string etag;
    };

    // CommitObject 和 COMMITTED manifest 共享的 chunk facts 边界（PG 单格式）。
    struct TransferCommittedChunk
    {
        ChunkIdentity identity;
        std::uint64_t size{0};
        ChunkChecksum checksum;
        std::optional<std::uint32_t> pg_id;
    };

    // upload 本地准备出的 chunk facts。
    struct TransferPreparedChunk
    {
        std::uint32_t chunk_index{0};
        std::uint64_t offset{0};
        std::uint64_t size{0};
        ChunkChecksum checksum;
    };

    // 对象创建（PENDING）返回的 metadata facts；PG 单格式下不再携带副本放置计划。
    struct TransferWritePlan
    {
        std::string request_id;
        std::string bucket;
        std::string object_key;
        std::string object_id;
        std::uint64_t version{0};
        std::uint64_t chunk_size_bytes{0};
        TransferObjectChecksumFacts object_checksum;
        std::uint64_t created_at_unix_ms{0};
    };

    // Download 只接受 MetadataNode 返回的 COMMITTED PG manifest facts。
    struct TransferCommittedManifest
    {
        std::string bucket;
        std::string object_key;
        std::string object_id;
        std::uint64_t version{0};
        TransferObjectChecksumFacts object_checksum;
        std::vector<TransferCommittedChunk> chunks;
        std::uint64_t committed_at_unix_ms{0};
        std::optional<std::uint32_t> manifest_version;
        std::optional<std::uint64_t> chunk_size;
        std::optional<std::uint32_t> hash_version;
        std::optional<std::uint64_t> map_epoch;
    };

    struct ObjectTransferDiagnostic
    {
        ObjectTransferStatusCode status{ObjectTransferStatusCode::kOk};
        std::string message;
        std::string request_id;
        std::string node_id;
        std::string endpoint;
        ChunkId chunk_id;
        std::uint32_t chunk_index{0};
        std::uint64_t offset{0};
        bool retryable{false};
    };

    struct TransferFailureSummary
    {
        ObjectTransferStatusCode status{ObjectTransferStatusCode::kOk};
        std::string error_detail;
        std::string node_id;
        std::string endpoint;
        ChunkId chunk_id;
        std::uint32_t chunk_index{0};
        std::uint64_t offset{0};
        bool retryable{false};

        [[nodiscard]] bool ok() const
        {
            return IsSuccessfulObjectTransferStatus(status);
        }
    };

    struct TransferSessionSnapshot
    {
        ObjectTransferDirection direction{ObjectTransferDirection::kUnknown};
        ObjectTransferStage stage{ObjectTransferStage::kUnknown};
        std::string request_id;
        std::string cluster_id;
        std::string bucket;
        std::string object_key;
        std::string object_id;
        std::uint64_t version{0};
        std::filesystem::path source_path;
        std::filesystem::path destination_path;
        std::uint64_t chunk_size{0};
        std::uint32_t concurrency{0};
        std::uint64_t bytes_completed{0};
        std::uint64_t total_bytes{0};
        std::uint32_t chunks_completed{0};
        std::uint32_t total_chunks{0};
        bool metadata_commit_attempted{false};
        bool committed_visible{false};
        bool final_checksum_verified{false};
        std::optional<TransferFailureSummary> failure;
    };

    struct TransferChecksumUpdateRequest
    {
        std::uint32_t chunk_index{0};
        std::uint64_t offset{0};
        std::string_view payload;
        std::optional<ChunkChecksum> expected_chunk_checksum;
    };

    struct TransferChecksumUpdateResult
    {
        ObjectTransferStatusCode status{ObjectTransferStatusCode::kOk};
        std::string error_detail;
        ChunkChecksum chunk_checksum;
        std::uint64_t bytes_processed{0};
        std::uint32_t chunks_processed{0};
        bool chunk_checksum_verified{false};

        [[nodiscard]] bool ok() const
        {
            return IsSuccessfulObjectTransferStatus(status);
        }
    };

    struct TransferChecksumSnapshot
    {
        std::uint64_t bytes_processed{0};
        std::uint32_t chunks_processed{0};
        bool finalized{false};
        std::optional<TransferObjectChecksumFacts> object_checksum;
    };

    struct TransferChecksumFinalizeResult
    {
        ObjectTransferStatusCode status{ObjectTransferStatusCode::kOk};
        std::string error_detail;
        TransferObjectChecksumFacts object_checksum;

        [[nodiscard]] bool ok() const
        {
            return IsSuccessfulObjectTransferStatus(status);
        }
    };

    // checksum state 只维护增量 checksum facts。
    // 它不能要求调用方先把完整文件或完整对象 payload 一次性拼进内存。
    class TransferChecksumState
    {
    public:
        virtual ~TransferChecksumState();

        virtual TransferChecksumUpdateResult Append(
            const TransferChecksumUpdateRequest &request) = 0;
        virtual TransferChecksumFinalizeResult Finalize() = 0;
        virtual TransferChecksumSnapshot Snapshot() const = 0;
        virtual void Reset() = 0;
    };

    // 返回默认的增量对象 checksum state。
    // 它只维护 chunk/object checksum facts，不缓存完整对象 payload。
    [[nodiscard]] std::unique_ptr<TransferChecksumState> CreateTransferChecksumState();

} // namespace storedemo
