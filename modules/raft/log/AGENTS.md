# Scope

负责 Raft 日志管理与索引管理：日志索引查询、日志前缀压缩、快照后日志恢复、冲突提示生成、本地追加日志。
本目录承接从 `RaftNode` 拆出的日志职责实现，不负责磁盘文件格式（在 `storage/`）。

## Files

- `raft_log.cpp`：`FirstLogIndexLocked`、`LastLogIndexLocked`、`LastLogTermLocked`、`HasLogAtIndexLocked`、`LogOffsetLocked`、`LogAtIndexLocked`、`TermAtIndexLocked`、`FirstIndexOfTermLocked`、`CompactLogPrefixLocked`、`RestoreLogAfterSnapshotLocked`、`SetAppendEntriesConflictHintLocked`、`AppendLocalLogUnlocked`

## Responsibilities

- 提供日志索引到内存 `log_` 数组的定位与查询 helper
- 处理日志压缩与快照边界后的日志恢复
- 生成 `AppendEntriesResponse` 的 conflict_term/conflict_index 快速回溯提示
- Leader 本地追加日志并持久化

## Out of Scope

- 不负责 segment 文件读写（在 `storage/raft_storage.cpp`）
- 不负责复制策略与回退（在 `replication/`）
- 不负责锁定与快照文件管理（在 `snapshot/`、`core/`）

## Dependencies

- 允许依赖：`raft/core`、`raft/common`、`raft/runtime`

## Change Rules

- 不要改变日志索引语义、冲突提示语义与压缩边界
- 拆分阶段只移动实现，不修改行为

## Risk Areas

- `log_` 下标与 `last_snapshot_index_` 边界
- `AppendLocalLogUnlocked` 持久化失败回滚
- 快照后日志恢复的保留/裁剪规则

## Context Hints

- 先读 `raft/core/raft_node.h` 中 `log_`、`commit_index_`、`last_applied_`、`last_snapshot_*` 字段
- 需要磁盘格式时再读 `raft/storage/raft_storage.cpp`
