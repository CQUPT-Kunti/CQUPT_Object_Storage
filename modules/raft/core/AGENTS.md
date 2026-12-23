# Scope

负责 `RaftNode` 核心状态与协调：生命周期、状态/指标快照、核心日志与状态机恢复入口、成员控制与运行时成员摘要。
原 `modules/raft/node/raft_node.{h,cpp}` 已按职责拆分到 `core/`、`election/`、`log/`、`replication/`、`proposal/`、`apply/`、`snapshot/`、`transport/` 等目录，本目录只保留核心状态定义与协调代码。

## Files

- `raft_node.h`：`RaftNode` 类声明与全部核心数据结构（当前仍为单类状态定义，后续优化再拆内部成员）
- `raft_node.cpp`：构造/析构、`Start`/`Stop`/`Wait`、`ValidateNodeIdentity`、状态/指标快照、`Describe`、状态机访问器、`PersistStateLocked` 等
- `raft_membership.cpp`：运行时成员/committed membership 摘要、`AddLearner`/批量 promote 控制、原子批量提升命令编码与 apply
- `raft_node_internal.h`：拆分过渡期共享的内部 helper 声明与常量（后续可下沉到各职责模块）
- `raft_node_internal.cpp`：上述内部 helper 的实现

## Responsibilities

- 维护 RaftNode 核心状态字段与生命周期
- 处理启停、启动恢复入口与核心身份校验
- 提供状态/指标/成员诊断快照
- 负责成员控制与原子批量提升
- 作为 `RaftNode` 成员函数定义的归属边界，供其他职责文件实现对应成员

## Out of Scope

- 不定义 protobuf schema
- 不实现日志/快照文件格式细节（在 `storage/`）
- 不实现状态机业务 apply（在 `state_machine/`）
- 不实现 RPC 传输细节（在 `transport/`、`service/`）

## Dependencies

- 允许依赖：`raft/common`、`raft/runtime`、`raft/service`、`raft/replication`、`raft/storage`、`raft/state_machine`
- 不应该依赖：`apps`

## Change Rules

- 这是高风险模块
- 不要改选举、复制、apply、snapshot、recovery 语义，除非任务明确要求
- 做结构调整时必须同步检查相关测试
- 拆分过渡期不允许改变任何成员变量布局、持久化格式与行为语义

## Relevant Tests

- `tests/test_raft_election.cpp`
- `tests/test_raft_log_replication.cpp`
- `tests/test_raft_commit_apply.cpp`
- `tests/test_raft_split_brain.cpp`
- `tests/persistence_test.cpp`
- `tests/raft_integration_test.cpp`
- `tests/snapshot_test.cpp`
- `tests/test_raft_snapshot_catchup.cpp`
- `tests/test_raft_snapshot_restart.cpp`
- `tests/test_raft_snapshot_diagnosis.cpp`

## Risk Areas

- term/role 切换
- commit/apply 顺序
- snapshot 裁剪边界
- startup replay
- `IStateMachine` 抽象边界与过渡期 composite 装配
- 并发锁顺序

## Context Hints

- 先读 `raft_node.h`
- 按职责修改对应目录：`election/`、`log/`、`proposal/`、`apply/`、`snapshot/`、`transport/`、`replication/`
- `raft_node_internal.h` 为过渡期内部共享工具，不属于对外接口
