#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "cluster/cluster_config.h"

namespace clusterdemo
{
    inline constexpr std::uint32_t kPgHashVersionV1 = 1U;

    enum class PgLayoutStatus : std::uint8_t
    {
        kOk = 0,
        kInvalidChunkId = 1,
        kInvalidPgCount = 2,
        kInvalidConfig = 3,
    };

    // FNV-1a 64-bit，对 chunk_id 原始字节；不做 ChunkID 合法性判断。
    std::uint64_t StableHash64V1(std::string_view chunk_id);

    // 先校验 ChunkID 合法性（沿用 ValidateChunkId 规则）与 pg_count > 0。
    PgLayoutStatus ComputePgId(std::string_view chunk_id,
                               std::uint32_t pg_count,
                               std::uint32_t *pg_id);

    struct PgMemberConfig
    {
        std::string store_id;
        std::int32_t raft_id{0};
        std::string data_endpoint;
        std::string raft_address;
    };

    struct PgGroupConfig
    {
        std::uint32_t pg_id{0};
        std::vector<PgMemberConfig> members;
    };

    struct PgLayout
    {
        std::string cluster_id;
        std::uint64_t map_epoch{0};
        std::uint32_t pg_count{0};
        std::uint32_t hash_version{kPgHashVersionV1};
        std::vector<PgGroupConfig> groups;
    };

    // 配置需通过 ValidateClusterConfig；失败时返回 kInvalidConfig 并填写 reason。
    PgLayoutStatus BuildFixedPgLayout(const ClusterConfig &config,
                                      PgLayout *layout,
                                      std::string *reason);
} // namespace clusterdemo
