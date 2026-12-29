#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>

#include "raft/state_machine/state_machine_interface.h"
#include "store/chunk/chunk_store.h"
#include "store/common/store_types.h"

namespace storedemo
{
    struct DataChunkCheckpoint
    {
        ChunkIdentity identity;
        std::uint64_t size{0};
        ChunkChecksum checksum;
        std::uint64_t applied_index{0};
        std::uint64_t applied_term{0};
    };

    // 单个 DATA/<pgid> 组的真实状态机：只把已提交的 DataCommand 写入本地 ChunkStore，
    // 并在快照中保存完整检查点（PGDS1），不感知对象可见性或网络/元数据职责。
    class DataStateMachine final : public raftdemo::IStateMachine
    {
    public:
        DataStateMachine(std::uint32_t pg_id,
                         std::shared_ptr<ChunkStore> chunk_store,
                         std::size_t max_chunk_bytes);
        ~DataStateMachine() override = default;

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

        std::optional<DataChunkCheckpoint> FindChunk(const std::string &chunk_id) const;
        std::size_t ChunkCount() const;
        std::uint64_t ApplyFailureCount() const;
        std::uint32_t PgId() const;

    private:
        raftdemo::SnapshotStatus VerifyCheckpointAgainstStore(
            const DataChunkCheckpoint &checkpoint) const;

        std::uint32_t pg_id_{0};
        std::shared_ptr<ChunkStore> chunk_store_;
        std::size_t max_chunk_bytes_{0};
        mutable std::mutex mutex_;
        std::unordered_map<std::string, DataChunkCheckpoint> chunks_;
        std::uint64_t last_applied_index_{0};
        std::uint64_t last_applied_term_{0};
        std::uint64_t apply_failure_count_{0};
    };
} // namespace storedemo
