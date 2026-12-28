#pragma once

#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "cluster/pg_layout.h"

namespace viewdemo
{
    enum class PgGroupRole : std::uint8_t
    {
        kUnspecified = 0,
        kFollower = 1,
        kCandidate = 2,
        kLeader = 3,
    };

    struct PgMemberInfo
    {
        std::string store_id;
        std::int32_t raft_id{0};
        std::string data_endpoint;
        std::string raft_address;
    };

    struct PgLayoutInfo
    {
        std::string cluster_id;
        std::uint32_t pg_count{0};
        std::uint32_t hash_version{0};
        std::uint64_t map_epoch{0};
    };

    struct PgLeaderHint
    {
        std::string store_id;
        std::int32_t raft_id{0};
        std::uint64_t observed_term{0};
        std::uint64_t observed_at_unix_ms{0};
    };

    struct PgRoute
    {
        std::uint64_t map_epoch{0};
        std::vector<PgMemberInfo> members;
        std::optional<PgLeaderHint> leader_hint;

        [[nodiscard]] bool has_leader_hint() const
        {
            return leader_hint.has_value();
        }
    };

    struct PgGroupStatusReport
    {
        std::string cluster_id;
        std::string store_id;
        std::int32_t raft_id{0};
        std::string incarnation_id;
        std::uint64_t sequence{0};
        std::uint32_t pg_id{0};
        PgGroupRole role{PgGroupRole::kUnspecified};
        std::uint64_t term{0};
        std::string leader_store_id;
        std::int32_t leader_raft_id{0};
        std::uint64_t observed_at_unix_ms{0};
    };

    enum class PgReportStatus : std::uint8_t
    {
        kAccepted = 0,
        kStaleIgnored = 1,
        kInvalidArgument = 2,
        kNotFound = 3,
    };

    // Monitor 侧固定 PGMap 与观测表。布局只读，上报只更新观测，不改变 PGMap/map_epoch。
    class PgDirectory
    {
    public:
        explicit PgDirectory(clusterdemo::PgLayout layout);

        [[nodiscard]] const clusterdemo::PgLayout &Layout() const;

        // 未知/越界 pgid 返回空；无 LEADER 观测时 leader_hint 为空。
        [[nodiscard]] std::optional<PgRoute> GetRoute(std::uint32_t pg_id) const;

        PgReportStatus Report(const PgGroupStatusReport &report);

    private:
        struct Observation
        {
            std::string incarnation_id;
            std::uint64_t sequence{0};
            std::int32_t raft_id{0};
            PgGroupRole role{PgGroupRole::kUnspecified};
            std::uint64_t term{0};
            std::uint64_t observed_at_unix_ms{0};
            std::unordered_set<std::string> retired_incarnations;
        };

        clusterdemo::PgLayout layout_;
        mutable std::mutex mutex_;
        std::map<std::pair<std::uint32_t, std::string>, Observation>
            observations_;
    };
} // namespace viewdemo
