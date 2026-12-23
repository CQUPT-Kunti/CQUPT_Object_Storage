# Scope

多 Raft 组（Multi-Raft）管理预留目录：后续用于组路由、多组生命周期与组级资源管理。
当前阶段仅完成目录与职责边界占位，**没有生产代码**；在明确的 Multi-Raft 任务到来前不要在此新增空框架或未使用接口。

## Files

- 当前无源码文件

## Responsibilities（规划）

- 管理多个 Raft 组的路由与生命周期
- 为不同组分配独立状态机与组级配置
- 组级资源与调度隔离

## Out of Scope（当前）

- 不改变单组 `RaftNode` 的选举、复制、apply、snapshot 语义
- 不承载 Metadata/Storage 业务逻辑
- 不在未授权情况下实现 Multi-Raft

## Change Rules

- 当前阶段保持为空占位，不引入未使用类型或接口
- 实施 Multi-Raft 前需先有对应规格与任务授权

## Context Hints

- 单组实现见 `core/`、`election/`、`replication/` 等目录
