#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

#include "cluster/pg_layout.h"
#include "store/chunk/chunk_store.h"
#include "store/common/store_types.h"

namespace storedemo
{
    class PgGroupHost;

    struct DataWriteOutcome
    {
        StorageNodeStatusCode status{StorageNodeStatusCode::kInvalidArgument};
        std::string error_detail;
        std::uint32_t pg_id{0};
        std::string group_id;
        std::uint64_t log_index{0};
        std::uint64_t term{0};
        std::uint64_t size{0};
        ChunkChecksum checksum;
        bool durable{false};
        bool already_exists{false};
        std::string leader_store_id;
        std::string leader_endpoint;
    };

    // 把 Store 的 WriteChunk 请求转换为本地 DATA/<pgid> 组的 Raft 提案：
    // 校验、Leader 检查、幂等/冲突判断都在这里完成，落盘只发生在 DataStateMachine::Apply。
    class DataGroupWriteGateway
    {
    public:
        DataGroupWriteGateway(PgGroupHost *host,
                              clusterdemo::PgLayout layout,
                              std::string local_store_id,
                              std::size_t max_chunk_bytes);

        DataWriteOutcome WriteChunk(
            const WriteChunkRequest &request,
            std::optional<std::uint32_t> request_pg_id) const;

    private:
        PgGroupHost *host_{nullptr};
        clusterdemo::PgLayout layout_;
        std::string local_store_id_;
        std::size_t max_chunk_bytes_{0};
    };
} // namespace storedemo
