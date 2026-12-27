# Contract: Store 侧 `DATA/<pgid>` 组托管与上报（`modules/store/raft/*`）

**Feature**: 013 ｜ **类型**: 新组件 API + app 装配契约 ｜ **消费者**: `apps/storage_node_app.cpp` / `tests/test_monitor_pg.cpp`

## 1. 依赖边界

- 复用 012：`raftdemo::RaftGroupManager`、`raftdemo::RaftNode`、`raftdemo::IStateMachine`、`raftdemo::GroupId{kGroupTypeData, pgid}`、`GroupOptions`、`GroupPaths`；
- **不得修改** `modules/raft/**`；
- 不得在 `raft_core` 引入 PG/Monitor/Store 符号。

## 2. `PgGroupHost` API

文件：`modules/store/raft/pg_group_host.h` / `.cpp`（namespace `storedemo`），加入 `storage_modules`。

```cpp
namespace storedemo {

struct PgGroupHostOptions {
  clusterdemo::PgLayout layout{};
  std::string local_store_id;
  std::filesystem::path data_root;  // 例如 <storage data_dir>/raft
  std::chrono::milliseconds heartbeat_interval{80};
  std::chrono::milliseconds election_timeout_min{300};
  std::chrono::milliseconds election_timeout_max{600};
  std::chrono::milliseconds rpc_deadline{250};
};

struct LocalPgGroupStatus {
  std::uint32_t pg_id{0};
  raftdemo::GroupId group_id{};
  std::string role;                 // 来自 RaftNode::GetStatusSnapshot().role
  std::uint64_t term{0};
  std::int32_t leader_id{-1};
  std::string leader_address;
};

struct GroupHostDiagnostic {
  std::uint32_t pg_id{0};
  std::string phase;                // "create" / "start" 等
  std::string message;
};

struct GroupHostStartResult {
  std::size_t created_groups{0};
  std::vector<GroupHostDiagnostic> diagnostics;
};

class PgGroupHost {
 public:
  explicit PgGroupHost(PgGroupHostOptions options);
  ~PgGroupHost();

  GroupHostStartResult Start();
  void Stop();
  std::vector<LocalPgGroupStatus> LocalStatuses() const;
  const std::vector<GroupHostDiagnostic> &Diagnostics() const;

  // 唯一 PGID -> GroupId 映射 helper（research R3）
  static raftdemo::GroupId GroupIdForPg(std::uint32_t pg_id);
};
}
```

## 3. 启动/停止契约

1. `Start()`：对 `layout.groups` 中 `members` 含 `local_store_id` 的每个 PG：
   - `GroupId gid = GroupIdForPg(pg_id)`（`type == kGroupTypeData`, `id == pg_id`）；
   - `GroupOptions::node_config`：`node_id = 本地成员.raft_id`、`address = 本地成员.raft_address`、`peers = 其余成员的 {raft_id, raft_address}`、`data_dir`/`snapshot_dir` 留空由 `RaftGroupManager` 按 GroupId 派生；时间参数来自 options；
   - `state_machine = std::make_unique<PgPlaceholderStateMachine>()`；
   - `auto_start = true`；
   - 若 `CreateGroup` 失败：记录 `{pg_id, "create", message}` 到诊断，继续下一个 PG。
2. `Stop()`：停止并清理本地全部组；幂等。
3. `LocalStatuses()`：对每个本地组读取 `RaftNode::GetStatusSnapshot()`，映射 role/term/leader_id/leader_address。

## 4. `PgPlaceholderStateMachine` API

文件：`modules/store/raft/pg_placeholder_state_machine.h` / `.cpp`。

- 实现 `raftdemo::IStateMachine`：`Apply` 仅记录 `last_applied_index/term` 并递增计数返回 ok；`OnInternalEntryApplied` 更新边界；`SaveSnapshot/LoadSnapshot` 读写“魔数 `PGPH1` + index + term + count”；`GetAppliedBoundary` 返回当前 `{index, term}`；
- `Apply` 不写 ChunkStore、不做业务校验；快照文件写入失败返回错误结果。

## 5. `apps/storage_node_app.cpp` 装配契约

- 启动阶段：`BuildFixedPgLayout(config)` 成功后，读取本地 `node_id` 对应 `PgGroupHostOptions`（`data_root = <data_dir>/raft`），`PgGroupHost::Start()`；
- 心跳循环：每次既有 `HeartbeatNode` 后，遍历 `LocalStatuses()` 调用 `ViewNodeClient::ReportGroupStatus`：
  - `cluster_id`、`store_id`（本地稳定 id）、`raft_id`（本地成员 raft_id）、`incarnation_id`（现有 identity 状态）、`sequence`（单调递增）、`pg_id`、`role`（映射 `leader/follower/candidate` → `PgGroupRole`）、`term`、`leader_store_id`（按 `leader_id` 反查 PGMap 成员，查不到留空）、`leader_raft_id`、`observed_at_unix_ms`；
  - 单次调用失败/超时仅记日志与计数，不抛出、不阻塞循环；不改变既有存储心跳与 Chunk RPC 路径；
- 退出阶段：先 `host.Stop()`，再退出循环，不再上报；
- 若 `BuildFixedPgLayout` 失败或本地无所属 PG：记录日志/诊断并按“0 个组”继续启动既有服务（不视为致命错误）。

## 6. 验收断言

- 同一 Store 所属多 PG：组目录 `<root>/DATA_<pgid>/data`、`.../snapshots` 互不相同；
- 3 个 Store 为同一 PG 启动后能选出 Leader；`LocalStatuses()` 反映角色与 term；
- 注入非法端口/地址使某 PG 创建失败时，其他 PG 仍能启动，`Diagnostics()` 含失败记录，既有 ChunkStore 服务不受影响；
- `Stop()` 后所有组停止，重复调用安全；
- 占位状态机不产生任何 ChunkStore 写入。
