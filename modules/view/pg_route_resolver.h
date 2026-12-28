#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "view/view_client.h"

namespace viewdemo
{
    enum class PgResolveStatus : std::uint8_t
    {
        kOk = 0,
        kNoLeader = 1,
        kNotFound = 2,
        kInvalidResponse = 3,
        kTransportError = 4,
    };

    struct PgRouteTarget
    {
        std::uint32_t pg_id{0};
        std::string store_id;
        std::int32_t raft_id{0};
        std::string data_endpoint;
        std::uint64_t term{0};
        std::uint64_t map_epoch{0};
        std::vector<PgMemberInfo> members;
    };

    struct PgRouteResolveResult
    {
        PgResolveStatus status{PgResolveStatus::kTransportError};
        PgRouteTarget target;
        std::string message;

        [[nodiscard]] bool ok() const
        {
            return status == PgResolveStatus::kOk;
        }
    };

    // 由 GetLayout 结果 + ChunkID 解析当前 Leader 目标；仅校验 hash_version 与 pg_count。
    PgRouteResolveResult ResolveRouteByChunkId(ViewNodeClient &client,
                                               const std::string &cluster_id,
                                               std::string_view chunk_id,
                                               const PgLayoutInfo &layout);

    // 按 PGID 解析当前 Leader；无 Leader 返回 kNoLeader，绝不取 members[0] 冒充。
    PgRouteResolveResult ResolveRouteByPgId(ViewNodeClient &client,
                                            const std::string &cluster_id,
                                            std::uint32_t pg_id);
} // namespace viewdemo
