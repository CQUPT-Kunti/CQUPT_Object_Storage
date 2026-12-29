#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "cluster/pg_layout.h"
#include "raft/group/group_id.h"

namespace raftdemo
{
    class RaftGroupManager;
    class RaftNode;
}

namespace storedemo
{
    class ChunkStore;
    class DataStateMachine;

    struct PgGroupHostOptions
    {
        clusterdemo::PgLayout layout{};
        std::string local_store_id;
        std::filesystem::path data_root;
        std::shared_ptr<ChunkStore> chunk_store;
        std::size_t max_chunk_bytes{4U * 1024U * 1024U};
        std::uint64_t snapshot_log_threshold{30};
        std::chrono::milliseconds heartbeat_interval{80};
        std::chrono::milliseconds election_timeout_min{300};
        std::chrono::milliseconds election_timeout_max{600};
        std::chrono::milliseconds rpc_deadline{250};
    };

    struct LocalPgGroupStatus
    {
        std::uint32_t pg_id{0};
        raftdemo::GroupId group_id{};
        std::string role;
        std::uint64_t term{0};
        std::int32_t leader_id{-1};
    };

    struct GroupHostDiagnostic
    {
        std::uint32_t pg_id{0};
        std::string phase;
        std::string message;
    };

    struct GroupHostStartResult
    {
        std::size_t created_groups{0};
        std::vector<GroupHostDiagnostic> diagnostics;
    };

    // Store 侧 DATA/<pgid> 组托管：每个所属 PG 一个独立 Raft 组，单 PG 失败不影响其他 PG。
    class PgGroupHost
    {
    public:
        explicit PgGroupHost(PgGroupHostOptions options);
        ~PgGroupHost();

        PgGroupHost(const PgGroupHost &) = delete;
        PgGroupHost &operator=(const PgGroupHost &) = delete;

        GroupHostStartResult Start();
        void Stop();
        std::vector<LocalPgGroupStatus> LocalStatuses() const;
        const std::vector<GroupHostDiagnostic> &Diagnostics() const;
        std::shared_ptr<raftdemo::RaftNode> NodeForPg(std::uint32_t pg_id) const;
        DataStateMachine *StateMachineForPg(std::uint32_t pg_id) const;

        static raftdemo::GroupId GroupIdForPg(std::uint32_t pg_id);

    private:
        struct LocalGroup
        {
            std::uint32_t pg_id{0};
            raftdemo::GroupId group_id{};
        };

        PgGroupHostOptions options_;
        mutable std::mutex mutex_;
        std::unique_ptr<raftdemo::RaftGroupManager> manager_;
        std::vector<LocalGroup> local_groups_;
        std::vector<GroupHostDiagnostic> diagnostics_;
    };
} // namespace storedemo
