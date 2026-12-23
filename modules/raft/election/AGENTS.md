# Scope

负责 Raft 选举与任期管理：选举/心跳定时器、角色转换、选票请求处理。
本目录只承接从 `RaftNode` 拆出的选举职责实现，`RaftNode` 类声明仍在 `modules/raft/core/raft_node.h`。

## Files

- `raft_election.cpp`：`CancelElectionTimerLocked`、`ResetElectionTimerLocked`、`ResetHeartbeatTimerLocked`、`RandomElectionTimeoutLocked`、`OnElectionTimeout`、`StartElection`、`OnElectionWon`、`SendHeartbeats`、`BecomeFollowerLocked`、`BecomeLeaderLocked`、`IsCandidateLogUpToDateLocked`、`OnRequestVote`

## Responsibilities

- 维护选举超时与心跳定时器的启停和代际保护
- 发起选举、统计选票并触发 Leader 转换
- 处理同任期/更高任期的角色降级与 Leader 心跳
- 处理 `RequestVote` RPC 的投票决策与日志新旧判断

## Out of Scope

- 不负责 RPC 发送与连接管理（在 `transport/`）
- 不负责日志存储与索引实现（在 `log/`、`storage/`）
- 不负责提案生命周期（在 `proposal/`）与应用调度（在 `apply/`）

## Dependencies

- 允许依赖：`raft/core`、`raft/common`、`raft/runtime`、`raft/replication`、`raft.pb.h`

## Change Rules

- 不要改变选举安全、term 递增、voted_for 持久化时机与 quorum 规则
- 拆分阶段只移动实现，不修改行为

## Risk Areas

- 选举定时器代际竞争
- term 并发更新与角色转换
- 投票与持久化失败回滚

## Context Hints

- 先读 `raft/core/raft_node.h` 中的 `RaftNode` 声明与 `raft_election.cpp`
- 日志新旧比较依赖 `log/` 中的索引查询方法
