# Scope

只定义通用状态机接口 `IStateMachine`；具体状态机实现放在业务应用层（如 `metadata_app/`）。

## Files

- `state_machine_interface.h`：`ApplyResult`、`SnapshotResult`、`AppliedBoundary`、`IStateMachine`

## Responsibilities

- 提供 `Apply(index, term, payload)`（不透明字节串）、`SaveSnapshot/LoadSnapshot` 与可选 `GetAppliedBoundary`
- 不包含任何业务类型、业务解析或业务查询

## Out of Scope

- 不提供 Metadata/KV 等具体状态机
- 不负责日志复制、commit 或快照调度

## Dependencies

- 仅标准库
