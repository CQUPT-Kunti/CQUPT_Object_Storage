# Scope

负责已提交日志的执行调度：按 `last_applied_ + 1 .. commit_index_` 顺序将已提交日志分发给状态机，并推进 apply 边界与快照调度。
本目录承接从 `RaftNode` 拆出的 apply 职责实现，不实现具体状态机业务。

## Files

- `raft_apply.cpp`：`ApplyCommittedEntries`

## Responsibilities

- 串行化 StateMachine::Apply（`apply_mu_`）
- 解析并分派内部成员命令（原子批量提升等）
- 维护 `last_applied_` 与 `PersistStateLocked`
- apply 完成后触发 `MaybeScheduleSnapshotLocked`

## Out of Scope

- 不负责 commit_index 计算（在 `replication/raft_replication.cpp`）
- 不负责状态机 `MetadataStateMachine` 内部实现（在 `state_machine/`）
- 不负责快照 worker 执行（在 `snapshot/`）

## Dependencies

- 允许依赖：`raft/core`、`raft/common`、`raft/state_machine`、`raft/snapshot`（通过 `RaftNode` 成员调用）

## Change Rules

- 不要改变 apply 顺序、apply 失败处理与持久化顺序
- 拆分阶段只移动实现，不修改行为

## Risk Areas

- apply 索引越界/日志缺失时的错误路径
- `apply_mu_` 与 `mu_` 的锁顺序
- 内部命令与应用日志的边界

## Context Hints

- 先读 `raft/core/raft_node.h` 中 `last_applied_`、`commit_index_`、`apply_mu_`
- 需要内部命令实现时在同仓库 `core/raft_membership.cpp` 查看
