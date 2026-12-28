#pragma once

#include <cstdint>
#include <mutex>
#include <optional>
#include <span>
#include <string>

#include "raft/state_machine/state_machine_interface.h"

namespace storedemo
{
    // 014 Data Raft 接入前的占位状态机：只维护已应用边界，不接触 ChunkStore。
    class PgPlaceholderStateMachine final : public raftdemo::IStateMachine
    {
    public:
        raftdemo::ApplyResult Apply(std::uint64_t index,
                                    std::uint64_t term,
                                    std::span<const std::uint8_t> payload) override;
        void OnInternalEntryApplied(std::uint64_t index,
                                    std::uint64_t term) override;
        raftdemo::SnapshotResult SaveSnapshot(
            const std::string &file_path) const override;
        raftdemo::SnapshotResult LoadSnapshot(
            const std::string &file_path) override;
        std::optional<raftdemo::AppliedBoundary> GetAppliedBoundary() const override;

        [[nodiscard]] std::uint64_t ApplyCount() const;

    private:
        mutable std::mutex mutex_;
        std::uint64_t last_applied_index_{0};
        std::uint64_t last_applied_term_{0};
        std::uint64_t apply_count_{0};
    };
} // namespace storedemo
