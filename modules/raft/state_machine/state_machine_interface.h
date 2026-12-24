#pragma once

#include <cstdint>
#include <optional>
#include <span>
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

        // 不透明二进制 payload：0 字节、非法 UTF-8 与任意字节都必须原样交付，不做文本假设。
        virtual ApplyResult Apply(std::uint64_t index,
                                  std::uint64_t term,
                                  std::span<const std::uint8_t> payload) = 0;

        virtual ApplyResult Apply(std::uint64_t index,
                                  std::span<const std::uint8_t> payload)
        {
            return Apply(index, 0, payload);
        }

        // 可选：Core 应用内部条目（NoOp / 成员变更 / 快照边界）时只推进状态机的已应用边界，
        // 不把它当作业务写入。默认实现为空，需要维护应用边界的状态机可覆写。
        virtual void OnInternalEntryApplied(std::uint64_t /*index*/,
                                            std::uint64_t /*term*/)
        {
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
