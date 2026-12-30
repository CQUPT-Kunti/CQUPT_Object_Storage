#pragma once

#include "store/transfer/object_transfer.h"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace viewdemo
{
    class ViewNodeClient;
}

namespace storedemo
{
    class MetadataTransferClient;
    class StorageTransferClient;

    struct PgObjectTransferConfig
    {
        // 路由/无 Leader 重查次数上限。
        std::uint32_t max_route_attempts{8};
        // 单块 WriteChunk 次数上限（含首次）。
        std::uint32_t max_write_attempts{4};
        std::chrono::milliseconds retry_backoff{20};
    };

    struct PgUploadRequest
    {
        std::string request_id;
        std::string cluster_id;
        std::string bucket;
        std::string object_key;
        std::string object_id;
        std::string etag;
        std::filesystem::path source_path;
        std::uint64_t chunk_size{0};
        std::uint64_t client_time_unix_ms{0};
    };

    struct PgUploadResult
    {
        ObjectTransferStatusCode status{ObjectTransferStatusCode::kOk};
        std::string error_detail;
        TransferSessionSnapshot session;
        std::vector<TransferPreparedChunk> prepared_chunks;
        std::vector<TransferCommittedChunk> committed_chunks;
        std::optional<TransferCommittedManifest> committed_manifest;
        std::vector<ObjectTransferDiagnostic> diagnostics;
        bool commit_attempted{false};
        bool committed{false};
        std::uint32_t write_chunk_attempts{0};
        std::uint32_t write_chunk_retries{0};
        std::uint32_t commit_attempts{0};

        [[nodiscard]] bool ok() const
        {
            return status == ObjectTransferStatusCode::kOk;
        }
    };

    // PgObjectTransfer：PG 单发上传路径。
    // 每个 chunk 只向 PG 当前 Leader 发送一份 WriteChunk；对象可见性仍仅由 Meta
    // CommitObject 决定。它不是 metadata authority，也不扇出到多个副本。
    class PgObjectTransfer
    {
    public:
        PgObjectTransfer(
            std::shared_ptr<viewdemo::ViewNodeClient> view_client,
            std::shared_ptr<MetadataTransferClient> metadata_client,
            std::shared_ptr<StorageTransferClient> storage_client,
            PgObjectTransferConfig config = {});

        PgUploadResult Upload(const PgUploadRequest &request) const;

    private:
        std::shared_ptr<viewdemo::ViewNodeClient> view_client_;
        std::shared_ptr<MetadataTransferClient> metadata_client_;
        std::shared_ptr<StorageTransferClient> storage_client_;
        PgObjectTransferConfig config_;
    };

} // namespace storedemo
