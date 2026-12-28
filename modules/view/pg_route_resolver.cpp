#include "view/pg_route_resolver.h"

#include <string>
#include <utility>

#include "cluster/pg_layout.h"

namespace viewdemo
{
    namespace
    {
        PgRouteResolveResult Result(const PgResolveStatus status,
                                    std::string message)
        {
            return PgRouteResolveResult{status, {}, std::move(message)};
        }
    } // namespace

    PgRouteResolveResult ResolveRouteByPgId(ViewNodeClient &client,
                                            const std::string &cluster_id,
                                            const std::uint32_t pg_id)
    {
        const auto call = client.GetPGRoute(GetPGRouteRequest{
            .request_id = "pg-route-" + std::to_string(pg_id),
            .cluster_id = cluster_id,
            .pg_id = pg_id});
        if (!call.transport_ok())
        {
            return Result(PgResolveStatus::kTransportError,
                          call.rpc.grpc_error_message);
        }

        const auto status = call.result.summary.status;
        if (status != ViewRegistryStatusCode::kOk)
        {
            PgResolveStatus mapped = PgResolveStatus::kTransportError;
            if (status == ViewRegistryStatusCode::kNotFound)
            {
                mapped = PgResolveStatus::kNotFound;
            }
            else if (status == ViewRegistryStatusCode::kInvalidArgument ||
                     status == ViewRegistryStatusCode::kUnsupported)
            {
                mapped = PgResolveStatus::kInvalidResponse;
            }
            return Result(mapped, call.result.summary.message);
        }

        const auto &route = call.result.route;
        if (route.members.empty())
        {
            return Result(PgResolveStatus::kInvalidResponse,
                          "route has no members");
        }

        PgRouteTarget target;
        target.pg_id = pg_id;
        target.map_epoch = route.map_epoch;
        target.members = route.members;
        if (!route.leader_hint.has_value())
        {
            return PgRouteResolveResult{PgResolveStatus::kNoLeader,
                                        std::move(target),
                                        "no leader reported"};
        }

        const auto &hint = *route.leader_hint;
        for (const auto &member : route.members)
        {
            if (member.store_id == hint.store_id &&
                member.raft_id == hint.raft_id)
            {
                target.store_id = member.store_id;
                target.raft_id = member.raft_id;
                target.data_endpoint = member.data_endpoint;
                target.term = hint.observed_term;
                return PgRouteResolveResult{PgResolveStatus::kOk,
                                            std::move(target),
                                            {}};
            }
        }
        return PgRouteResolveResult{PgResolveStatus::kInvalidResponse,
                                    std::move(target),
                                    "leader hint is not a member"};
    }

    PgRouteResolveResult ResolveRouteByChunkId(ViewNodeClient &client,
                                               const std::string &cluster_id,
                                               const std::string_view chunk_id,
                                               const PgLayoutInfo &layout)
    {
        if (layout.hash_version != clusterdemo::kPgHashVersionV1 ||
            layout.pg_count == 0)
        {
            return Result(PgResolveStatus::kInvalidResponse,
                          "layout has invalid hash_version or pg_count");
        }
        std::uint32_t pg_id = 0;
        if (clusterdemo::ComputePgId(chunk_id, layout.pg_count, &pg_id) !=
            clusterdemo::PgLayoutStatus::kOk)
        {
            return Result(PgResolveStatus::kInvalidResponse,
                          "invalid chunk_id");
        }
        return ResolveRouteByPgId(client, cluster_id, pg_id);
    }
} // namespace viewdemo
