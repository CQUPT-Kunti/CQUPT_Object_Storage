#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <grpcpp/grpcpp.h>

#include "store/chunk/chunk_store.h"
#include "store/runtime/storage_executor.h"

namespace storedemo
{
    struct StorageTransferTarget
    {
        StorageNodeId node_id;
        std::string endpoint;
    };

    struct StorageTransferResult
    {
        StorageNodeStatusCode status{StorageNodeStatusCode::kOk};
        std::string error_detail;
        std::uint64_t retry_after_ms{0};
        bool retryable{false};
        StorageTransferTarget target;

        [[nodiscard]] bool ok() const
        {
            return status == StorageNodeStatusCode::kOk;
        }
    };

    struct StorageTransferWriteRequest
    {
        // 同一 chunk 的幂等重试必须复用同一 request_id 和 chunk identity。
        std::string request_id;
        StorageTransferTarget target;
        ChunkIdentity identity;
        std::uint64_t offset{0};
        std::optional<std::uint64_t> expected_size;
        ChunkChecksum expected_checksum;
        StorageTaskContext context;
        std::optional<std::uint32_t> pg_id;
        // 这里只允许单个 bounded chunk payload，不能传整对象 buffer。
        std::string payload;
    };

    struct StorageTransferWriteResult : StorageTransferResult
    {
        ChunkMetadata metadata;
        bool durable{false};
        bool already_exists{false};
        std::uint32_t pg_id{0};
        std::string group_id;
        std::uint64_t log_index{0};
        std::uint64_t term{0};
        std::string leader_store_id;
        std::string leader_endpoint;
    };

    enum class StorageTransferAttemptState : std::uint8_t
    {
        kNotStarted = 1,
        kRejectedBeforeTransfer = 2,
        kRemoteStateUncertain = 3,
        kFailed = 4,
        kDurableSuccess = 5,
    };

    const char *ToString(StorageTransferAttemptState state);

    // Preferred RDMA 写尝试的结果：显式 attempt state + 既有写结果。
    struct StorageRdmaWriteAttempt
    {
        StorageTransferAttemptState state{StorageTransferAttemptState::kNotStarted};
        StorageTransferWriteResult result;
    };

    // RDMA 写尝试的窄接口；实现只上报状态与结果，不自行回退 gRPC。
    class StorageRdmaWriteTransport
    {
    public:
        virtual ~StorageRdmaWriteTransport() = default;
        virtual StorageRdmaWriteAttempt WriteChunkAttempt(
            const StorageTransferWriteRequest &request,
            const std::string &rdma_endpoint) = 0;
    };

    struct StorageTransferReadRequest
    {
        // download 重试必须复用同一 request_id / chunk identity，便于诊断和幂等追踪。
        std::string request_id;
        StorageTransferTarget target;
        ChunkIdentity identity;
        std::optional<ChunkReadRange> range;
        ChunkChecksum expected_checksum;
        bool verify_checksum{false};
        StorageTaskContext context;
    };

    struct StorageTransferReadResult : StorageTransferResult
    {
        ChunkMetadata metadata;
        ChunkChecksum actual_checksum;
        // 读取结果只承载单次 chunk read 的 bounded payload，不承担整文件缓存。
        std::string payload;
        bool verified{false};
    };

    struct StorageTransferClientConfig
    {
        // 透传给 StorageNodeClient 的单次 WriteChunk RPC 内部重试上限。
        std::uint32_t max_write_retries{0};
        // transfer adapter 对可重试临时失败额外允许的写入重试次数。
        std::uint32_t max_transient_write_retries{1};
        // transfer adapter 对可重试临时失败额外允许的读取重试次数。
        std::uint32_t max_transient_read_retries{1};
        // 有界退避起始值；为 0 时表示发生 retry 时不主动 sleep。
        std::uint32_t initial_backoff_ms{10};
        // 有界退避上限，避免因单个 chunk 传输放大阻塞。
        std::uint32_t max_backoff_ms{50};
        // 大 chunk 下载需要同步放宽 gRPC 收发消息上限；0 表示使用内部默认值。
        std::uint64_t grpc_message_limit_bytes{0};
        // 为空时默认使用 insecure channel credentials。
        std::shared_ptr<grpc::ChannelCredentials> channel_credentials;
        // RDMA 优先写路径开关；只在存在 RDMA 写传输实现时生效。
        bool prefer_rdma{false};
        // MVP 规则：RDMA endpoint 端口 = gRPC endpoint 端口 + 该偏移。
        std::uint16_t rdma_port_offset{0};
    };

    class StorageTransferClient
    {
    public:
        virtual ~StorageTransferClient() = default;

        // 只负责对单个 StorageNode 发起 chunk 写入，不决定对象是否可见或是否 COMMITTED。
        virtual StorageTransferWriteResult WriteChunk(
            const StorageTransferWriteRequest &request) = 0;

        // 只负责对单个 StorageNode 发起 chunk 读取，不负责 manifest 选择或下载拼接编排。
        virtual StorageTransferReadResult ReadChunk(
            const StorageTransferReadRequest &request) = 0;
    };

    // 返回一个基于 StorageNode gRPC data-plane 的 transfer adapter。
    // 它只负责单 chunk 的 read/write RPC 映射，不负责对象可见性、manifest、
    // ViewNode discovery 或 upload/download 编排。
    std::shared_ptr<StorageTransferClient> CreateGrpcStorageTransferClient(
        StorageTransferClientConfig config = {});

    // Preferred RDMA 装饰器：RDMA 尝试仅允许在 not_started /
    // rejected_before_transfer 时回退 fallback（gRPC）；读路径始终走 fallback。
    std::shared_ptr<StorageTransferClient> CreatePreferredStorageTransferClient(
        std::shared_ptr<StorageRdmaWriteTransport> preferred,
        std::shared_ptr<StorageTransferClient> fallback,
        std::uint16_t rdma_port_offset = 0);

    // 从 gRPC data endpoint 的主机 + 配置端口偏移推导 RDMA endpoint（MVP 桥接规则）。
    std::optional<std::string> DeriveRdmaEndpoint(std::string_view grpc_endpoint,
                                                  std::uint16_t port_offset);
}
