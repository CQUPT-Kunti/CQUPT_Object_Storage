#pragma once

#include <cstdint>
#include <optional>
#include <string>

namespace raftdemo
{
    struct ApplyResult
    {
        bool Ok{false};
        std::string message;
    };

    enum class SnapshotStatus : std::uint8_t
    {
        kOk = 0,
        kInvalidArgument = 1,
        kIoError = 2,
        kCorruptedData = 3,
        kNotFound = 4,
        kVersionMismatch = 5,
        kInternalError = 6
    };

    // 状态机当前已应用到内存快照中的日志边界（用于快照恢复后的边界核验）。
    struct AppliedBoundary
    {
        std::uint64_t index{0};
        std::uint64_t term{0};
    };

    struct SnapshotResult
    {
        SnapshotStatus status{SnapshotStatus::kInternalError};
        std::string message;

        bool Ok() const
        {
            return status == SnapshotStatus::kOk;
        }
    };

    class IStateMachine
    {
    public:
        virtual ~IStateMachine() = default;

        virtual ApplyResult Apply(std::uint64_t index,
                                  std::uint64_t term,
                                  const std::string &command_data) = 0;

        virtual ApplyResult Apply(std::uint64_t index,
                                  const std::string &command_data)
        {
            return Apply(index, 0, command_data);
        }

        virtual SnapshotResult SaveSnapshot(const std::string &file_path) const = 0;
        virtual SnapshotResult LoadSnapshot(const std::string &file_path) = 0;

        // 可选：状态机恢复快照后报告自身实际应用边界；返回 nullopt 表示由 Core 信任快照元数据。
        virtual std::optional<AppliedBoundary> GetAppliedBoundary() const
        {
            return std::nullopt;
        }
    };
} // namespace raftdemo
