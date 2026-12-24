# Scope

负责 Raft 持久化边界：独立 HardState + 增量 WAL（按字节分段）。Core 不再整包重写日志。

## Files

- `raft_storage.h`：`RaftHardState`、`RaftStorageErrorKind`、`RaftStorageRecoveryReport`、`IRaftStorage`
- `raft_storage.cpp`：`FileRaftStorage`（WAL 帧、索引、HardState 原子替换、torn tail 截断、压缩门禁）

## 物理布局

- `data_dir/hard_state.bin`：原子保存 `current_term / voted_for / commit_index`（CRC 校验，tmp + fsync + rename + dir fsync）
- `data_dir/log/segment_<id>.wal`：按字节阈值 rollover；每帧含显式 entry_type / encoding_version 与 CRC32
- `data_dir/log/wal.index`：`Index -> (segment_id, offset)` 映射；缺失/损坏时扫描段文件重建并记录诊断

## Responsibilities

- `Load`：恢复 HardState + WAL 完整帧；torn tail 截断；索引重建诊断；帧 CRC 失败 / 段缺失 / 日志不连续 / HardState 不一致明确报错
- `Append / SyncThrough`：增量追加与 fsync
- `SaveHardState`：独立原子保存
- `ReadRange`：按 index 与字节预算读取
- `TruncateSuffix`：冲突回退截断尾部
- `SetSnapshotSafeIndex / CompactPrefix`：快照安全门禁；未满足条件返回 `kCompactUnsafe`，绝不静默删除

## Out of Scope

- 不负责选举、复制、commit 与 apply 语义
- 不负责快照文件本身读写（在 `snapshot/`）

## Dependencies

- 允许依赖：`raft/common/log_entry.h`、`raft/common/limits.h`（`RaftLimits::wal_segment_bytes`）

## Change Rules

- 不得绕过 `SyncThrough` 宣称已持久化
- 不得在未满足快照安全条件时删除 WAL / 压缩前缀
- 持久化格式只保留当前版本，不保留旧格式兼容分支
