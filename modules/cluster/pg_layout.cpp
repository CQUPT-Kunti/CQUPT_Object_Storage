#include "cluster/pg_layout.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "store/common/store_types.h"

namespace clusterdemo
{
    namespace
    {
        constexpr std::uint64_t kFnv1aOffsetBasis = 14695981039346656037ULL;
        constexpr std::uint64_t kFnv1aPrime = 1099511628211ULL;

        void SetReason(std::string *reason, const std::string &message)
        {
            if (reason != nullptr)
            {
                *reason = message;
            }
        }

        std::string JoinIssues(const ClusterConfigValidationResult &validation)
        {
            std::string message;
            for (const ClusterConfigValidationIssue &issue : validation.issues)
            {
                if (!message.empty())
                {
                    message += "; ";
                }
                message += DescribeClusterConfigIssue(issue);
            }
            return message;
        }
    } // namespace

    std::uint64_t StableHash64V1(const std::string_view chunk_id)
    {
        std::uint64_t hash = kFnv1aOffsetBasis;
        for (const char ch : chunk_id)
        {
            hash ^= static_cast<unsigned char>(ch);
            hash *= kFnv1aPrime;
        }
        return hash;
    }

    PgLayoutStatus ComputePgId(const std::string_view chunk_id,
                               const std::uint32_t pg_count,
                               std::uint32_t *pg_id)
    {
        if (chunk_id.empty() ||
            storedemo::ValidateChunkId(chunk_id, nullptr) !=
                storedemo::StorageNodeStatusCode::kOk)
        {
            return PgLayoutStatus::kInvalidChunkId;
        }
        if (pg_count == 0)
        {
            return PgLayoutStatus::kInvalidPgCount;
        }
        if (pg_id != nullptr)
        {
            *pg_id = static_cast<std::uint32_t>(
                StableHash64V1(chunk_id) % pg_count);
        }
        return PgLayoutStatus::kOk;
    }

    PgLayoutStatus BuildFixedPgLayout(const ClusterConfig &config,
                                      PgLayout *layout,
                                      std::string *reason)
    {
        if (layout == nullptr)
        {
            SetReason(reason, "layout output must not be null");
            return PgLayoutStatus::kInvalidConfig;
        }
        SetReason(reason, {});

        const ClusterConfigValidationResult validation =
            ValidateClusterConfig(config);
        if (!validation.ok())
        {
            SetReason(reason, JoinIssues(validation));
            return PgLayoutStatus::kInvalidConfig;
        }

        std::vector<const StorageNodeConfig *> sorted_storage;
        sorted_storage.reserve(config.storage_nodes.size());
        for (const StorageNodeConfig &node : config.storage_nodes)
        {
            sorted_storage.push_back(&node);
        }
        std::sort(sorted_storage.begin(),
                  sorted_storage.end(),
                  [](const StorageNodeConfig *lhs,
                     const StorageNodeConfig *rhs) {
                      return *lhs->node_id < *rhs->node_id;
                  });

        const std::size_t storage_count = sorted_storage.size();
        const std::size_t replica_count = config.chunk_policy.replica_count;
        const std::size_t pg_count = static_cast<std::size_t>(
            config.pg_runtime.pg_count.value_or(1));

        std::uint32_t port_base = 0;
        if (config.pg_runtime.data_raft_port_base.has_value())
        {
            port_base = config.pg_runtime.data_raft_port_base.value();
        }
        else
        {
            for (const StorageNodeConfig &node : config.storage_nodes)
            {
                const std::size_t separator = node.endpoint.rfind(':');
                if (separator == std::string::npos)
                {
                    SetReason(reason, "storage endpoint must use host:port");
                    return PgLayoutStatus::kInvalidConfig;
                }
                const std::uint32_t port = static_cast<std::uint32_t>(
                    std::stoul(node.endpoint.substr(separator + 1U)));
                port_base = std::max(port_base, port);
            }
            for (const MetadataNodeConfig &node : config.metadata_nodes)
            {
                const std::size_t separator = node.endpoint.rfind(':');
                if (separator != std::string::npos)
                {
                    const std::uint32_t port = static_cast<std::uint32_t>(
                        std::stoul(node.endpoint.substr(separator + 1U)));
                    port_base = std::max(port_base, port);
                }
            }
            for (const ViewNodeConfig &node : config.view_nodes)
            {
                const std::size_t separator = node.endpoint.rfind(':');
                if (separator != std::string::npos)
                {
                    const std::uint32_t port = static_cast<std::uint32_t>(
                        std::stoul(node.endpoint.substr(separator + 1U)));
                    port_base = std::max(port_base, port);
                }
            }
            port_base += 1U;
        }

        PgLayout result;
        result.cluster_id = config.cluster_id;
        result.map_epoch = config.pg_runtime.map_epoch.value_or(1);
        result.pg_count = static_cast<std::uint32_t>(pg_count);
        result.hash_version = kPgHashVersionV1;
        result.groups.reserve(pg_count);

        for (std::size_t pg = 0; pg < pg_count; ++pg)
        {
            PgGroupConfig group;
            group.pg_id = static_cast<std::uint32_t>(pg);
            group.members.reserve(replica_count);
            for (std::size_t offset = 0; offset < replica_count; ++offset)
            {
                const std::size_t storage_index =
                    (pg + offset) % storage_count;
                const StorageNodeConfig &node =
                    *sorted_storage[storage_index];
                const std::size_t separator = node.endpoint.rfind(':');

                PgMemberConfig member;
                member.store_id = *node.node_id;
                member.raft_id = node.raft_id.value_or(
                    static_cast<std::int32_t>(storage_index) + 1);
                member.data_endpoint = node.endpoint;
                const std::uint32_t raft_port =
                    port_base + static_cast<std::uint32_t>(pg * storage_count +
                                                           storage_index);
                member.raft_address =
                    node.endpoint.substr(0, separator) + ":" +
                    std::to_string(raft_port);
                group.members.push_back(std::move(member));
            }
            result.groups.push_back(std::move(group));
        }

        *layout = std::move(result);
        return PgLayoutStatus::kOk;
    }
} // namespace clusterdemo
