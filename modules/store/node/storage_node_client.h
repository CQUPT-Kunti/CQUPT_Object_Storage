#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "storage_node.grpc.pb.h"
#include "store/chunk/chunk_store.h"
#include "store/node/storage_node_registry.h"
#include "store/runtime/storage_executor.h"

namespace storedemo
{
    enum class StorageNodeWriteDurability : std::uint8_t
    {
        kUnspecified = 0,
        kPublish = 1,
    };

    struct StorageNodeClientConfig
    {
        std::uint32_t max_write_retries{0};
    };

    struct StorageNodeClientWriteChunkOptions
    {
        StorageTaskContext context;
        StorageNodeWriteDurability durability{StorageNodeWriteDurability::kPublish};
    };

    struct StorageNodeClientReadChunkOptions
    {
        StorageTaskContext context;
    };

    struct StorageNodeClientDeleteChunkOptions
    {
        StorageTaskContext context;
    };

    struct StorageNodeClientScrubChunkOptions
    {
        StorageTaskContext context;
    };

    struct StorageNodeClientRepairChunkOptions
    {
        StorageTaskContext context;
    };

    struct StorageNodeClientRegistryOptions
    {
        StorageTaskContext context;
    };

    struct StorageNodeClientDeleteChunkRequest
    {
        std::string request_id;
        ChunkId chunk_id;
        std::string object_id;
        std::uint64_t version{0};
        std::uint32_t chunk_index{0};
        ChunkChecksum expected_checksum;
        std::string reason;
        std::string metadata_boundary;
    };

    struct StorageNodeClientDeleteChunkResponse : ChunkStoreResult
    {
        ChunkMetadata metadata;
        bool deleted{false};
        bool already_missing{false};
        bool already_deleted{false};
        bool retryable{false};
    };

    struct StorageNodeClientScrubChunkRequest
    {
        std::string request_id;
        ChunkId chunk_id;
        std::string object_id;
        std::uint64_t version{0};
        std::uint32_t chunk_index{0};
        std::uint64_t expected_size{0};
        ChunkChecksum expected_checksum;
        bool verify_checksum{true};
        bool quarantine_on_corruption{true};
    };

    struct StorageNodeClientScrubChunkResponse : ChunkStoreResult
    {
        ChunkMetadata metadata;
        ChunkState state_before{ChunkState::kMissing};
        ChunkState state_after{ChunkState::kMissing};
        ChunkChecksum expected_checksum;
        ChunkChecksum observed_checksum;
        std::uint64_t expected_size{0};
        std::uint64_t observed_size{0};
        bool checksum_verified{false};
        bool known_corrupted{false};
        bool known_missing{false};
        bool quarantined{false};
        bool repair_required{false};
        bool retryable{false};
    };

    struct StorageNodeClientRepairChunkRequest
    {
        std::string request_id;
        ChunkId chunk_id;
        std::string object_id;
        std::uint64_t version{0};
        std::uint32_t chunk_index{0};
        std::uint64_t offset{0};
        std::uint64_t expected_size{0};
        ChunkChecksum expected_checksum;
        StorageNodeId source_node_id;
        std::uint64_t source_size{0};
        ChunkChecksum source_checksum;
        ChunkState source_state{ChunkState::kMissing};
        bool source_checksum_verified{false};
        std::string payload;
        StorageNodeWriteDurability durability{StorageNodeWriteDurability::kPublish};
    };

    struct StorageNodeClientRepairChunkResponse : ChunkStoreResult
    {
        ChunkMetadata metadata;
        StorageNodeId source_node_id;
        ChunkState source_state{ChunkState::kMissing};
        ChunkState target_state{ChunkState::kMissing};
        ChunkChecksum expected_checksum;
        ChunkChecksum observed_checksum;
        std::uint64_t expected_size{0};
        std::uint64_t observed_size{0};
        bool source_checksum_verified{false};
        bool source_unavailable{false};
        bool target_durable{false};
        bool already_exists{false};
        bool repaired{false};
        bool retryable{false};
    };

    struct StorageNodeClientBatchDeleteChunkRequest
    {
        ChunkId chunk_id;
        std::string object_id;
        std::uint64_t version{0};
        std::uint32_t chunk_index{0};
        ChunkChecksum expected_checksum;
        std::string reason;
        std::string metadata_boundary;
    };

    using StorageNodeClientBatchDeleteChunkResult =
        StorageNodeClientDeleteChunkResponse;

    struct StorageNodeClientBatchDeleteChunksRequest
    {
        std::string request_id;
        std::vector<StorageNodeClientBatchDeleteChunkRequest> chunks;
    };

    struct StorageNodeClientBatchDeleteChunksResponse : ChunkStoreResult
    {
        std::vector<StorageNodeClientBatchDeleteChunkResult> results;
        std::uint32_t success_count{0};
        std::uint32_t idempotent_count{0};
        std::uint32_t retryable_failure_count{0};
        std::uint32_t non_retryable_failure_count{0};
        bool partial_failure{false};
    };

    struct StorageNodeClientRegisterStorageNodeRequest
    {
        std::string request_id;
        StorageNodeId node_id;
        std::string endpoint;
        std::string incarnation_id;
        std::uint64_t observed_at_unix_ms{0};
        StorageNodeRegistryFacts facts;
    };

    struct StorageNodeClientRegisterStorageNodeResponse
    {
        StorageNodeStatusCode status{StorageNodeStatusCode::kOk};
        std::string error_detail;
        std::uint64_t retry_after_ms{0};
        bool created{false};
        bool idempotent{false};
        StorageNodeRegistryNodeSnapshot snapshot;
    };

    struct StorageNodeClientHeartbeatRequest
    {
        std::string request_id;
        StorageNodeId node_id;
        std::string endpoint;
        std::string incarnation_id;
        std::uint64_t sequence{0};
        std::uint64_t observed_at_unix_ms{0};
        StorageNodeRegistryFacts facts;
    };

    struct StorageNodeClientHealthReportRequest
    {
        std::string request_id;
        StorageNodeId node_id;
        std::string endpoint;
        std::string incarnation_id;
        std::uint64_t sequence{0};
        std::uint64_t observed_at_unix_ms{0};
        StorageNodeRegistryHealthFacts health;
    };

    struct StorageNodeClientCapacityReportRequest
    {
        std::string request_id;
        StorageNodeId node_id;
        std::string endpoint;
        std::string incarnation_id;
        std::uint64_t sequence{0};
        std::uint64_t observed_at_unix_ms{0};
        StorageNodeRegistryCapacityFacts capacity;
    };

    struct StorageNodeClientLoadReportRequest
    {
        std::string request_id;
        StorageNodeId node_id;
        std::string endpoint;
        std::string incarnation_id;
        std::uint64_t sequence{0};
        std::uint64_t observed_at_unix_ms{0};
        StorageNodeRegistryLoadFacts load;
    };

    struct StorageNodeClientFactUpdateResponse
    {
        StorageNodeStatusCode status{StorageNodeStatusCode::kOk};
        std::string error_detail;
        std::uint64_t retry_after_ms{0};
        std::uint64_t accepted_sequence{0};
        bool applied{false};
        bool idempotent{false};
        bool stale_ignored{false};
        StorageNodeRegistryNodeSnapshot snapshot;
    };

    class StorageNodeClient
    {
    public:
        explicit StorageNodeClient(
            std::unique_ptr<storage::StorageNodeService::StubInterface> stub,
            StorageNodeClientConfig config = {});
        explicit StorageNodeClient(std::shared_ptr<grpc::Channel> channel,
                                   StorageNodeClientConfig config = {});

        WriteChunkResponse WriteChunk(
            const WriteChunkRequest &request,
            StorageNodeClientWriteChunkOptions options = {});

        ReadChunkResponse ReadChunk(
            const ReadChunkRequest &request,
            StorageNodeClientReadChunkOptions options = {});

        StorageNodeClientScrubChunkResponse ScrubChunk(
            const StorageNodeClientScrubChunkRequest &request,
            StorageNodeClientScrubChunkOptions options = {});

        StorageNodeClientRepairChunkResponse RepairChunk(
            const StorageNodeClientRepairChunkRequest &request,
            StorageNodeClientRepairChunkOptions options = {});

        StorageNodeClientDeleteChunkResponse DeleteChunk(
            const StorageNodeClientDeleteChunkRequest &request,
            StorageNodeClientDeleteChunkOptions options = {});

        StorageNodeClientDeleteChunkResponse DeleteChunk(
            const DeleteChunkRequest &request,
            StorageNodeClientDeleteChunkOptions options = {});

        StorageNodeClientBatchDeleteChunksResponse BatchDeleteChunks(
            const StorageNodeClientBatchDeleteChunksRequest &request,
            StorageNodeClientDeleteChunkOptions options = {});

        StorageNodeClientRegisterStorageNodeResponse RegisterStorageNode(
            const StorageNodeClientRegisterStorageNodeRequest &request,
            StorageNodeClientRegistryOptions options = {});

        StorageNodeClientFactUpdateResponse UpdateStorageNodeHeartbeat(
            const StorageNodeClientHeartbeatRequest &request,
            StorageNodeClientRegistryOptions options = {});

        StorageNodeClientFactUpdateResponse ReportHealth(
            const StorageNodeClientHealthReportRequest &request,
            StorageNodeClientRegistryOptions options = {});

        StorageNodeClientFactUpdateResponse ReportCapacity(
            const StorageNodeClientCapacityReportRequest &request,
            StorageNodeClientRegistryOptions options = {});

        StorageNodeClientFactUpdateResponse ReportLoad(
            const StorageNodeClientLoadReportRequest &request,
            StorageNodeClientRegistryOptions options = {});

        [[nodiscard]] const StorageNodeClientConfig &config() const;

    private:
        std::unique_ptr<storage::StorageNodeService::StubInterface> stub_;
        StorageNodeClientConfig config_;
    };
}
