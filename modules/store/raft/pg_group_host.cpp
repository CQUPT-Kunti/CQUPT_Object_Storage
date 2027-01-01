#include "store/raft/pg_group_host.h"

#include <cstddef>
#include <memory>
#include <string>
#include <utility>

#include "raft/common/config.h"
#include "raft/group/raft_group_manager.h"
#include "store/chunk/chunk_store.h"
#include "store/raft/data_command.h"
#include "store/raft/data_state_machine.h"

namespace storedemo
{
    namespace
    {
        const clusterdemo::PgMemberConfig *FindLocalMember(
            const clusterdemo::PgGroupConfig &group,
            const std::string &store_id)
        {
            for (const auto &member : group.members)
            {
                if (member.store_id == store_id)
                {
                    return &member;
                }
            }
            return nullptr;
        }

        bool IsValidRaftAddress(const std::string &address)
        {
            const auto separator = address.rfind(':');
            if (separator == std::string::npos || separator == 0 ||
                separator + 1 >= address.size())
            {
                return false;
            }
            unsigned long port = 0;
            for (std::size_t i = separator + 1; i < address.size(); ++i)
            {
                const char ch = address[i];
                if (ch < '0' || ch > '9')
                {
                    return false;
                }
                port = port * 10U + static_cast<unsigned long>(ch - '0');
                if (port > 65535U)
                {
                    return false;
                }
            }
            return port > 0;
        }
    } // namespace

    PgGroupHost::PgGroupHost(PgGroupHostOptions options)
        : options_(std::move(options))
    {
    }

    PgGroupHost::~PgGroupHost()
    {
        Stop();
    }

    raftdemo::GroupId PgGroupHost::GroupIdForPg(const std::uint32_t pg_id)
    {
        return raftdemo::GroupId{raftdemo::kGroupTypeData, pg_id};
    }

    GroupHostStartResult PgGroupHost::Start()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        GroupHostStartResult result;
        if (manager_ != nullptr)
        {
            result.created_groups = local_groups_.size();
            result.diagnostics = diagnostics_;
            return result;
        }
        if (options_.data_root.empty())
        {
            diagnostics_.push_back(GroupHostDiagnostic{
                .phase = "config",
                .message = "group host data_root must not be empty"});
            result.diagnostics = diagnostics_;
            return result;
        }

        manager_ = std::make_unique<raftdemo::RaftGroupManager>(
            options_.data_root.string());
        diagnostics_.clear();
        local_groups_.clear();

        for (const auto &group : options_.layout.groups)
        {
            const auto *local = FindLocalMember(group, options_.local_store_id);
            if (local == nullptr)
            {
                continue;
            }
            if (!IsValidRaftAddress(local->raft_address))
            {
                diagnostics_.push_back(GroupHostDiagnostic{
                    .pg_id = group.pg_id,
                    .phase = "create",
                    .message = "invalid raft_address: " + local->raft_address});
                continue;
            }
            if (options_.chunk_store == nullptr)
            {
                diagnostics_.push_back(GroupHostDiagnostic{
                    .pg_id = group.pg_id,
                    .phase = "config",
                    .message = "chunk_store must not be null"});
                continue;
            }
            if (options_.max_chunk_bytes == 0)
            {
                diagnostics_.push_back(GroupHostDiagnostic{
                    .pg_id = group.pg_id,
                    .phase = "config",
                    .message = "max_chunk_bytes must be greater than 0"});
                continue;
            }

            const auto group_id = GroupIdForPg(group.pg_id);
            std::error_code ec;
            std::filesystem::create_directories(
                std::filesystem::path(options_.data_root) /
                    raftdemo::GroupDirectoryName(group_id) / "snapshots",
                ec);
            if (ec)
            {
                diagnostics_.push_back(GroupHostDiagnostic{
                    .pg_id = group.pg_id,
                    .phase = "create",
                    .message = "create snapshot directory failed: " + ec.message()});
                continue;
            }

            raftdemo::NodeConfig node_config;
            node_config.node_id = local->raft_id;
            node_config.address = local->raft_address;
            node_config.election_timeout_min = options_.election_timeout_min;
            node_config.election_timeout_max = options_.election_timeout_max;
            node_config.heartbeat_interval = options_.heartbeat_interval;
            node_config.rpc_deadline = options_.rpc_deadline;
            node_config.limits.max_entry_bytes =
                options_.max_chunk_bytes + kDataCommandMaxHeaderBytes;
            for (const auto &member : group.members)
            {
                if (member.store_id == options_.local_store_id)
                {
                    continue;
                }
                node_config.peers.push_back(raftdemo::PeerConfig{
                    .node_id = member.raft_id,
                    .address = member.raft_address});
            }

            raftdemo::GroupOptions group_options;
            group_options.node_config = std::move(node_config);
            group_options.snapshot_config =
                raftdemo::snapshotConfig{
                    .enabled = true,
                    .log_threshold = options_.snapshot_log_threshold};
            group_options.state_machine = std::make_unique<DataStateMachine>(
                group.pg_id, options_.chunk_store, options_.max_chunk_bytes);
            group_options.auto_start = true;

            const auto create_result =
                manager_->CreateGroup(group_id, std::move(group_options));
            if (!create_result.ok())
            {
                diagnostics_.push_back(GroupHostDiagnostic{
                    .pg_id = group.pg_id,
                    .phase = "create",
                    .message = create_result.message});
                continue;
            }
            local_groups_.push_back(LocalGroup{group.pg_id, group_id});
            ++result.created_groups;
        }
        result.diagnostics = diagnostics_;
        return result;
    }

    void PgGroupHost::Stop()
    {
        std::unique_ptr<raftdemo::RaftGroupManager> manager;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            manager = std::move(manager_);
            local_groups_.clear();
        }
        if (manager != nullptr)
        {
            manager->StopAll();
        }
    }

    std::vector<LocalPgGroupStatus> PgGroupHost::LocalStatuses() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<LocalPgGroupStatus> statuses;
        if (manager_ == nullptr)
        {
            return statuses;
        }
        statuses.reserve(local_groups_.size());
        for (const auto &group : local_groups_)
        {
            const auto route = manager_->Route(group.group_id);
            if (!route.ok())
            {
                continue;
            }
            const auto snapshot = route.node->GetStatusSnapshot();
            statuses.push_back(LocalPgGroupStatus{
                .pg_id = group.pg_id,
                .group_id = group.group_id,
                .role = snapshot.role,
                .term = snapshot.term,
                .leader_id = snapshot.leader_id});
        }
        return statuses;
    }

    const std::vector<GroupHostDiagnostic> &PgGroupHost::Diagnostics() const
    {
        return diagnostics_;
    }

    std::shared_ptr<raftdemo::RaftNode> PgGroupHost::NodeForPg(
        const std::uint32_t pg_id) const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (manager_ == nullptr)
        {
            return nullptr;
        }
        const auto route = manager_->Route(GroupIdForPg(pg_id));
        return route.ok() ? route.node : nullptr;
    }

    DataStateMachine *PgGroupHost::StateMachineForPg(
        const std::uint32_t pg_id) const
    {
        const auto node = NodeForPg(pg_id);
        if (node == nullptr)
        {
            return nullptr;
        }
        return dynamic_cast<DataStateMachine *>(node->GetStateMachine());
    }
} // namespace storedemo
