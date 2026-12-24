# Scope

负责 Raft 网络通信：gRPC server/client 装配、PeerClient channel/stub 管理、Raft 共识 RPC 发送封装（RequestVote / AppendEntries / InstallSnapshot）。
本目录承接从 `RaftNode` 拆出的传输职责实现；具体 RPC 语义处理仍在 `election/`、`replication/`、`snapshot/`。

## Files

- `raft_transport.cpp`：`InitServer`、`InitClients`、`RequestVoteRpc`、`AppendEntriesRpc`、`InstallSnapshotRpc`、`AddressForNodeLocked`、`EnsurePeerClientLocked`

## Responsibilities

- 初始化和停止 gRPC server、注册 RaftService；通过 `RegisterApplicationServices` 钩子允许应用层扩展注册自己的服务
- 初始化每个 peer 的 channel/stub 并维护 `PeerClient`
- 封装带 deadline 的共识 RPC 发送与响应/错误处理
- 提供节点地址解析 helper

## Out of Scope

- 不负责 RPC handler 的选举/复制/快照业务语义（分别在 `election/`、`replication/`、`snapshot/`）
- 不负责 protobuf schema（在 `proto/`）
- 不负责 gRPC service adapter 的实现细节（Raft 在 `service/`，业务在各自应用层）

## Dependencies

- 允许依赖：`raft/core`、`raft/common`、`raft/service`、`raft/runtime`、`raft.pb.h`、`raft.grpc.pb.h`

## Change Rules

- 不要改变 RPC deadline、错误处理、连接复用与指标记录语义
- 拆分阶段只移动实现，不修改行为

## Risk Areas

- peer client 并发创建与锁
- RPC 超时/取消与 transport failure 分类
- gRPC callback service 生命周期

## Context Hints

- 先读 `raft/core/raft_node.h` 中 `PeerClient`、RPC 相关成员
- 入站回调在 `raft/service/raft_service_impl.cpp`
