#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "raft/common/log_entry.h"

namespace raftdemo
{

  // HardState 独立于 WAL 原子保存：当前任期、投票与已提交边界。
  struct RaftHardState
  {
    std::uint64_t current_term{0};
    int voted_for{-1};
    std::uint64_t commit_index{0};
  };

  enum class RaftStorageErrorKind
  {
    kNone = 0,
    kInvalidArgument,
    kIoError,
    kUnsupportedFormat,
    kCorruptedFrame,
    kCorruptedIndex,
    kMissingSegment,
    kNonContiguousLog,
    kHardStateInconsistent,
    kCompactUnsafe,
  };

  struct RaftStorageError
  {
    RaftStorageErrorKind kind{RaftStorageErrorKind::kNone};
    std::string message;

    bool Ok() const { return kind == RaftStorageErrorKind::kNone; }
    void Reset()
    {
      kind = RaftStorageErrorKind::kNone;
      message.clear();
    }
  };

  // 启动恢复诊断：明确记录索引重建、torn tail 截断等降级路径。
  struct RaftStorageRecoveryReport
  {
    bool hard_state_loaded{false};
    bool index_rebuilt{false};
    bool torn_tail_truncated{false};
    std::uint64_t first_log_index{0};
    std::uint64_t last_log_index{0};
    std::uint64_t truncated_to_index{0};
    std::size_t entry_count{0};
    std::vector<std::string> diagnostics;
  };

  // 增量 WAL + 独立 HardState 存储接口。
  // 物理布局：
  //   data_dir/
  //     hard_state.bin                 （独立原子保存，CRC 校验）
  //     log/
  //       segment_00000000000000000001.wal
  //       wal.index                    （Index -> (segment_id, offset) 映射）
  class IRaftStorage
  {
  public:
    virtual ~IRaftStorage() = default;

    // 启动恢复：读取 HardState 与 WAL 中全部完整帧。
    // - 尾部未写完的帧（torn write）截断到最后一个完整帧并在 report 中标记；
    // - 索引缺失/损坏时降级为扫描段文件恢复并重建索引，诊断写入 report.diagnostics；
    // - 帧 CRC 失败、段缺失、日志 index 不连续、HardState 与日志不一致时返回明确错误类型。
    virtual bool Load(RaftHardState *hard_state,
                      std::vector<LogEntry> *log,
                      RaftStorageRecoveryReport *report,
                      RaftStorageError *error) = 0;

    // 追加日志帧到当前段；不重写已有日志。段大小超过配置阈值时 rollover。
    virtual bool Append(const std::vector<LogEntry> &entries,
                        RaftStorageError *error) = 0;

    // fsync 当前段与索引，保证指定 index 及之前的日志已持久化。
    virtual bool SyncThrough(std::uint64_t index, RaftStorageError *error) = 0;

    // 原子保存 HardState（current_term / voted_for / commit_index）。
    virtual bool SaveHardState(const RaftHardState &state, RaftStorageError *error) = 0;

    // 从 first_index 起按字节预算读取；max_bytes == 0 表示不限制；至少返回一条。
    virtual bool ReadRange(std::uint64_t first_index,
                           std::size_t max_bytes,
                           std::vector<LogEntry> *out,
                           RaftStorageError *error) = 0;

    // 截断 >= first_invalid_index 的尾部（冲突回退），同步更新索引与段文件。
    virtual bool TruncateSuffix(std::uint64_t first_invalid_index,
                                RaftStorageError *error) = 0;

    // 记录已持久化快照覆盖到的边界（快照安全条件）。0 表示当前没有可用快照。
    virtual void SetSnapshotSafeIndex(std::uint64_t snapshot_index) = 0;
    virtual std::uint64_t SnapshotSafeIndex() const = 0;

    // 压缩前缀：仅当 safe_index 大于 0 且不超过已持久化快照边界时允许；
    // 未满足安全条件时返回 kCompactUnsafe，绝不静默删除 WAL。
    virtual bool CompactPrefix(std::uint64_t safe_index, RaftStorageError *error) = 0;

    virtual const std::string &DataDir() const = 0;
  };

  std::unique_ptr<IRaftStorage> CreateFileRaftStorage(std::string data_dir);
  std::unique_ptr<IRaftStorage> CreateFileRaftStorage(std::string data_dir,
                                                      std::size_t wal_segment_bytes);

  const char *RaftStorageErrorKindName(RaftStorageErrorKind kind);
  std::string FormatRaftStorageError(const RaftStorageError &error);

} // namespace raftdemo
