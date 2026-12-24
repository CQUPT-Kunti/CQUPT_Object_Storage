# Scope

只负责 Raft 共识 gRPC 服务适配：`RequestVote`、`AppendEntries`、`InstallSnapshot` 回调转发到 `RaftNode`。业务 RPC（如 `MetadataService`）位于业务应用层 `metadata_app/`，由应用层注册到 `RaftNode::RegisterApplicationServices`。

## Files

- `raft_service_impl.h/.cpp`

## Responsibilities

- 将 gRPC 回调转发给 `RaftNode::OnRequestVote/OnAppendEntries/OnInstallSnapshot`
- 记录 RPC 延迟指标并结束 reactor

## Out of Scope

- 不注册、不实现任何业务 RPC
- 不包含业务状态机或业务命令编解码
