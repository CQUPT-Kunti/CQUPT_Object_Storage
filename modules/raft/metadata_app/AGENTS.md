# Scope

Metadata 业务应用装配层：承接从 Raft Core 移出的业务代码（编解码、校验、指纹、幂等、状态机、RPC、快照格式校验、MetadataNode）。

## Files

- `metadata_node.h/.cpp`：`MetadataNode : RaftNode`，注入 `MetadataStateMachine`，提供 `ProposeMetadata` 与 Metadata 状态机访问器，注册 Metadata gRPC 服务与快照格式校验器
- `metadata_command.h/.cpp`：`MetadataCommand` 序列化 / 解析 / 校验 / 指纹
- `metadata_result.h`、`metadata_records.h`、`metadata_command_types.h`、`metadata_query.h`：业务数据模型
- `metadata_service_impl.h/.cpp`：`MetadataService` gRPC 服务实现
- `metadata_state_machine.h/.cpp`：`MetadataStateMachine`、`StrongConsistencyMetadataStateMachine` 与 MDS2 快照格式校验器

## Responsibilities

- 业务命令编解码、字段校验、请求指纹与幂等去重（在途合并 / 完成缓存）
- 业务状态机执行、业务查询与业务快照读写
- 通过 `RaftNode::Propose` 通用入口写入日志，不反向修改 Raft Core
- 通过 `MetadataNode::RegisterApplicationServices` 注册业务 RPC

## Out of Scope

- 不负责共识算法、日志复制、选举、持久化与快照调度（在纯 Raft Core）

## Dependencies

- 允许依赖：`raft/core`、`raft/common`、`raft/state_machine`、`raft/storage`、`raft/snapshot`、`metadata_proto`

## Change Rules

- Core 不得反向依赖本目录
- 保留原 Metadata RPC 协议与业务语义
