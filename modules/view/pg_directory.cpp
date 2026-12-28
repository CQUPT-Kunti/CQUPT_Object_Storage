#include "view/pg_directory.h"

#include <mutex>
#include <string_view>

namespace viewdemo
{
    namespace
    {
        const clusterdemo::PgGroupConfig *FindGroup(
            const clusterdemo::PgLayout &layout,
            const std::uint32_t pg_id)
        {
            for (const auto &group : layout.groups)
            {
                if (group.pg_id == pg_id)
                {
                    return &group;
                }
            }
            return nullptr;
        }

        const clusterdemo::PgMemberConfig *FindMember(
            const clusterdemo::PgGroupConfig &group,
            const std::string_view store_id)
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
    } // namespace

    PgDirectory::PgDirectory(clusterdemo::PgLayout layout)
        : layout_(std::move(layout))
    {
    }

    const clusterdemo::PgLayout &PgDirectory::Layout() const
    {
        return layout_;
    }

    std::optional<PgRoute> PgDirectory::GetRoute(const std::uint32_t pg_id) const
    {
        const auto *group = FindGroup(layout_, pg_id);
        if (group == nullptr)
        {
            return std::nullopt;
        }

        PgRoute route;
        route.map_epoch = layout_.map_epoch;
        route.members.reserve(group->members.size());
        for (const auto &member : group->members)
        {
            route.members.push_back(PgMemberInfo{
                .store_id = member.store_id,
                .raft_id = member.raft_id,
                .data_endpoint = member.data_endpoint,
                .raft_address = member.raft_address});
        }

        std::lock_guard<std::mutex> lock(mutex_);
        PgLeaderHint best;
        bool has_best = false;
        for (const auto &[key, observation] : observations_)
        {
            if (key.first != pg_id || observation.role != PgGroupRole::kLeader)
            {
                continue;
            }
            const bool better =
                !has_best || observation.term > best.observed_term ||
                (observation.term == best.observed_term &&
                 key.second < best.store_id);
            if (better)
            {
                has_best = true;
                best = PgLeaderHint{
                    .store_id = key.second,
                    .raft_id = observation.raft_id,
                    .observed_term = observation.term,
                    .observed_at_unix_ms = observation.observed_at_unix_ms};
            }
        }
        if (has_best)
        {
            route.leader_hint = best;
        }
        return route;
    }

    PgReportStatus PgDirectory::Report(const PgGroupStatusReport &report)
    {
        if (report.cluster_id != layout_.cluster_id)
        {
            return PgReportStatus::kInvalidArgument;
        }
        const auto *group = FindGroup(layout_, report.pg_id);
        if (group == nullptr)
        {
            return PgReportStatus::kNotFound;
        }
        const auto *member = FindMember(*group, report.store_id);
        if (member == nullptr || member->raft_id != report.raft_id)
        {
            return PgReportStatus::kInvalidArgument;
        }
        if (report.incarnation_id.empty() ||
            report.role == PgGroupRole::kUnspecified)
        {
            return PgReportStatus::kInvalidArgument;
        }

        std::lock_guard<std::mutex> lock(mutex_);
        const auto key = std::make_pair(report.pg_id, report.store_id);
        auto [it, inserted] = observations_.try_emplace(key);
        Observation &observation = it->second;
        if (!inserted)
        {
            if (report.incarnation_id == observation.incarnation_id)
            {
                if (report.term < observation.term ||
                    (report.term == observation.term &&
                     report.sequence <= observation.sequence))
                {
                    return PgReportStatus::kStaleIgnored;
                }
            }
            else if (observation.retired_incarnations.count(
                         report.incarnation_id) > 0)
            {
                return PgReportStatus::kStaleIgnored;
            }
            else
            {
                // 换代：旧代次记入 retired，新代次从任意 term 重新建立观测。
                observation.retired_incarnations.insert(
                    observation.incarnation_id);
            }
        }

        observation.incarnation_id = report.incarnation_id;
        observation.sequence = report.sequence;
        observation.raft_id = report.raft_id;
        observation.role = report.role;
        observation.term = report.term;
        observation.observed_at_unix_ms = report.observed_at_unix_ms;
        return PgReportStatus::kAccepted;
    }
} // namespace viewdemo
