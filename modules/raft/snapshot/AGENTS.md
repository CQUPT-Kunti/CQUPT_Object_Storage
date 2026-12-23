# Scope

负责 Raft 快照协调与管理：定时/阈值快照调度、异步快照 worker、启动加载快照、Leader 向落后副本发送 InstallSnapshot、Follower 安装快照。
本目录承接从 `RaftNode` 拆出的快照职责实现；快照目录/文件发布格式由同目录 `snapshot_storage.{h,cpp}` 负责。

## Files

- `raft_snapshot.cpp`：`ResetSnapshotTimerLocked`、`OnSnapshotTimer`、`SendInstallSnapshotToPeer`、`OnInstallSnapshot`、`StartSnapshotWorker`、`StopSnapshotWorker`、`MaybeScheduleSnapshotLocked`、`LoadLatestSnapshotOnStartup`、`SnapshotWorkerLoop`
- `snapshot_storage.h` / `snapshot_storage.cpp`：快照目录保存、枚举、校验和 prune（从 `storage/` 移入）

## Responsibilities

- 维护快照定时器与 `snapshot_worker_`
- 判断并调度快照（日志阈值/定时/应用推进）
- 启动时加载最新有效快照并校对状态机边界
- 实现 `InstallSnapshot` RPC 的发送与安装流程
- 快照完成后压缩日志前缀并 prune 旧快照

## Out of Scope

- 不负责 snapshot 目录/文件格式实现（在 `storage/snapshot_storage.*`）
- 不负责普通日志复制与冲突回退（在 `replication/`）
- 不负责状态机快照内容序列化（在 `state_machine/`）

## Dependencies

- 允许依赖：`raft/core`、`raft/common`、`raft/state_machine`、`raft/storage`、`raft/runtime`

## Change Rules

- 不要改变快照边界校验、安装顺序、日志压缩时机与 prune 语义
- 拆分阶段只移动实现，不修改行为

## Risk Areas

- 快照与日志边界不一致的恢复拒绝逻辑
- 快照安装期间的并发锁顺序（`snapshot_mu_` / `apply_mu_` / `mu_`）
- `InstallSnapshot` 进度同步

## Context Hints

- 先读 `raft/core/raft_node.h` 中快照相关字段与方法声明
- 文件发布/校验细节在 `raft/storage/snapshot_storage.cpp`
