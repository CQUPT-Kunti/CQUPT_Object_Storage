# Scope

负责提案生命周期管理：通用 `Propose`、Metadata 提案提交与在途请求合并、结果缓存、命令校验、Leader no-op 提案。
本目录承接从 `RaftNode` 拆出的提案职责实现，不负责复制循环与状态机应用。

## Files

- `raft_proposal.cpp`：`Propose`、`ProposeMetadata`、`ExecuteMetadataProposal`、`WaitForMetadataProposalTracker`、`CompleteMetadataProposal`、`PruneCompletedMetadataProposalsLocked`、`ValidateCommandUnlocked`、`ProposeNoOpEntry`

## Responsibilities

- 校验并本地追加提案日志
- 驱动复制到多数派并推进提交（调用 `replication/` 与 `apply/` 中的成员方法）
- 管理 Metadata proposal 的 in-flight 合并、完成缓存、超时与幂等去重
- 处理 Leader 上任 no-op 提案

## Out of Scope

- 不负责 `Replicator` 实现与 `AppendEntries` 重试（在 `replication/`）
- 不负责已提交日志应用（在 `apply/`）
- 不负责元数据业务语义（在 `state_machine/`、`raft/common/metadata_command.*`）

## Dependencies

- 允许依赖：`raft/core`、`raft/common`、`raft/replication`、`raft/runtime`、`raft.pb.h`

## Change Rules

- 不要改变提案返回状态、幂等键、指纹与超时语义
- 拆分阶段只移动实现，不修改行为

## Risk Areas

- 多数派复制超时/失去领导权时的返回值
- Metadata 提案 tracker 的并发完成与缓存上限
- 命令大小限制与命令序列化失败路径

## Context Hints

- 先读 `raft/core/raft_node.h` 中的 `Propose`、`ProposeMetadata` 与 `MetadataProposalTracker`
- 复制副本细节在 `raft/replication/replicator.cpp` 与 `raft/replication/raft_replication.cpp`
