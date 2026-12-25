# Scope

多 Raft 组（Multi-Raft）管理目录：`GroupId` 路由、组生命周期与组级存储/快照命名空间隔离。
每个 Group 持有独立的 `RaftNode` 与完整共识状态；进程级路由表可共享，共识状态零共享。

## Files

- `group_id.h/.cpp`：`GroupId{type,id}`、`GroupIdHash`、规范字符串 `META/0` / `DATA/1` 解析与格式化、目录安全名 `META_0`。
- `raft_group_manager.h/.cpp`：`RaftGroupManager`、`GroupOptions`、`GroupPaths`、`GroupManagerResult`、`GroupRouteResult`。

## Responsibilities

- 维护 `GroupId -> GroupEntry`（独立 `RaftNode` + 独立状态机 + 派生路径）。
- 按 GroupId 派生 `<root>/<GROUP>/data`（WAL + HardState）与 `<root>/<GROUP>/snapshots`，拒绝显式共享路径。
- `CreateGroup / StartGroup / StopGroup / StopAll / Route / ListGroups`。
- 未知 GroupId 路由返回 `kGroupNotFound` 且不回落默认组；已停止组返回 `kGroupStopped`。

## Out of Scope

- 不承载 Metadata / Data / Chunk 业务语义（由 `metadata_app/` 或后续装配层注入状态机）。
- 不修改单组 `RaftNode` 的选举、复制、apply、snapshot 语义。
- 阶段 5 共享边界：路由表、根目录、诊断标签为进程级共享；网络/Timer/ThreadPool 仍由各组独立持有，不共享共识状态。

## Change Rules

- 不得让不同 Group 复用同一个 data_dir / snapshot_dir。
- 不得让未知 GroupId 落入任意已有 Group。
- 不修改 raft.proto（GroupId 路由当前在 C++ 路由层，协议字段扩展需单独授权）。

## Context Hints

- 单组实现见 `core/`、`election/`、`replication/` 等目录，状态机接口见 `state_machine/state_machine_interface.h`。
