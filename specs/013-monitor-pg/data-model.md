# Data Model: Monitor 与 PG 寻址（013）

**Feature**: `specs/013-monitor-pg` ｜ **Date**: 2026-12-27 ｜ **对应**: spec.md FR-001 ~ FR-011、plan.md

本文档描述 013 新增/扩展的数据实体、字段、校验规则与状态语义。所有实体均为进程内运行模型或配置结构，不新增独立持久化文件；既有 Raft 持久化（WAL/HardState/Snapshot/Membership）由 012 负责且本 feature 不改。

## 1. 配置实体（`modules/cluster/cluster_config.h`）

### 1.1 `PgRuntimeSection`（新增，挂在 `ClusterConfig` 下）

| 字段 | 类型 | 约束 | 默认 |
| --- | --- | --- | --- |
| `pg_count` | `std::optional<std::uint64_t>` | `> 0` 且 `<= 1024`（校验上限，防误配） | `1` |
| `hash_version` | `std::optional<std::uint32_t>` | 仅 `1` | `1` |
| `map_epoch` | `std::optional<std::uint64_t>` | `>= 1`；仅布局内容变化时递增 | `1` |
| `data_raft_port_base` | `std::optional<std::uint16_t>` | 分配后所有 `(pgid, member)` 端口 `<= 65535` 且不与 view/metadata/storage 端口冲突 | 生成器按节点端口段之后的空闲基址确定 |

**校验规则**：`pg_count > 0`；`hash_version == 1`；`storage_nodes.size() >= chunk_policy.replica_count`；storage 节点 `node_id` 唯一；分配出的 `raft_id` 无重复；`raft_address` 合法；端口冲突返回明确 issue。

### 1.2 `StorageNodeConfig`（既有，不破坏）

| 字段 | 013 关系 |
| --- | --- |
| `node_id` | 排序键、生成 `raft_id` 取值来源、PGMap 成员 `store_id` |
| `endpoint` | PGMap 成员 `data_endpoint` 与 `raft_address` 的主机部分 |
| `data_dir` | `PgGroupHost` 的 root 父目录（`<data_dir>/raft`） |
| `raft_id`（如新增可选字段） | 显式指定时优先，缺省按排序下标 `1..N` 分配 |

## 2. 布局实体（`modules/cluster/pg_layout.h`，namespace `clusterdemo`）

### 2.1 常量与函数契约

```cpp
inline constexpr std::uint32_t kPgHashVersionV1 = 1U;

enum class PgLayoutStatus : std::uint8_t {
  kOk = 0, kInvalidChunkId = 1, kInvalidPgCount = 2, kInvalidConfig = 3,
};

std::uint64_t StableHash64V1(std::string_view chunk_id);
PgLayoutStatus ComputePgId(std::string_view chunk_id,
                           std::uint32_t pg_count,
                           std::uint32_t *pg_id);

struct PgMemberConfig {
  std::string store_id;
  std::int32_t raft_id{0};
  std::string data_endpoint;
  std::string raft_address;
};
struct PgGroupConfig {
  std::uint32_t pg_id{0};
  std::vector<PgMemberConfig> members;
};
struct PgLayout {
  std::string cluster_id;
  std::uint64_t map_epoch{0};
  std::uint32_t pg_count{0};
  std::uint32_t hash_version{kPgHashVersionV1};
  std::vector<PgGroupConfig> groups;   // size == pg_count
};

PgLayoutStatus BuildFixedPgLayout(const ClusterConfig &config,
                                  PgLayout *layout,
                                  std::string *reason);
```

**校验**：`ComputePgId` 对空/非法 `ChunkID`（沿用 `ValidateChunkId`/`ParseChunkId` 规则）与 `pg_count == 0` 返回 `kInvalidChunkId` / `kInvalidPgCount`；`BuildFixedPgLayout` 要求配置已通过 PG 字段校验，否则返回 `kInvalidConfig` 并填 `reason`。完整 API 契约见 `contracts/pg-layout-api.md`。

### 2.2 生成规则（确定性）

1. `storage_nodes` 按 `node_id` 字典序排序得到 `S[0..N-1]`。
2. `raft_id[i] = 显式值 ?: i + 1`；`data_endpoint[i] = S[i].endpoint`。
3. 对 `p in [0, pg_count)`：`members[j] = S[(p + j) % N]`，`j in [0, replica_count)`。
4. `raft_address[i]` 主机 = `S[i].endpoint` 主机部分；端口 = `data_raft_port_base + p * N + i`。
5. `hash_version = 1`；`map_epoch` 来自配置默认 `1`。

**不变性**：相同 `ClusterConfig` 输入 → 相同 `PgLayout`（逐字段）；节点注册顺序、心跳、重启、选举不参与生成。

## 3. Monitor 观测实体（`modules/view/pg_directory.h`）

### 3.1 内部表

- 布局索引：`pgid -> PgGroupConfig`（只读，由固定 `PgLayout` 构建）。
- 成员索引：`(pgid, store_id) -> raft_id`（用于校验上报的 `raft_id`）。
- 观测表：`(pgid, store_id) -> GroupObservation`。

### 3.2 `GroupObservation`

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `incarnation_id` | `std::string` | Store 进程代次；换代标识 |
| `sequence` | `std::uint64_t` | Store 侧单调递增序号 |
| `role` | enum（`FOLLOWER/CANDIDATE/LEADER/LEARNER`） | 该 Store 自报角色 |
| `term` | `std::uint64_t` | 该组任期 |
| `leader_store_id` | `std::string` | 自报的 Leader 成员 id（可为空） |
| `leader_raft_id` | `std::int32_t` | 自报 Leader 的 raft id |
| `observed_at_unix_ms` | `std::uint64_t` | 上报方观测时间 |
| `has_current_incarnation` | 内部标记 | 记录当前接受的 incarnation，用于拒绝迟到旧代次 |

### 3.3 状态迁移规则（上报）

| 条件 | 结果 | 表变化 |
| --- | --- | --- |
| `cluster_id` 不匹配 / `pgid` 未知或越界 / `store_id` 非成员 / `raft_id` 不匹配 | 拒绝（`INVALID_ARGUMENT`/`NOT_FOUND`） | 无 |
| 无该 `(pgid,store_id)` 记录 | 接受 | 写入记录 |
| 同 incarnation 且 `report.term < stored.term` | stale | 无 |
| 同 incarnation 且 `term == stored.term` 且 `sequence <= stored.sequence` | stale | 无 |
| 同 incarnation 且其余情况 | 接受 | 覆盖 |
| 不同 incarnation（新代次） | 接受 | 替换记录并更新当前代次 |
| 不同 incarnation（旧代次，非当前记录） | stale | 无 |

### 3.4 Leader 提示推导

- 遍历该 `pgid` 全部成员观测，过滤 `role == LEADER`；
- 取 `term` 最大者；同 `term` 多观测时按 `store_id` 字典序最小者作为确定提示，并可在日志/诊断标注冲突；
- 无 LEADER → `has_leader_hint = false`。

### 3.5 `PgDirectory` API 语义

```cpp
PgLayout Layout() const;                         // 拷贝，不依赖 Store 在线
PgRouteResult GetRoute(std::uint32_t pg_id) const; // 未知 pgid -> kNotFound
ReportResult Report(const PgGroupStatusReport &report); // 见上表
```

线程安全：互斥保护观测表；查询返回拷贝快照。

## 4. 路由与状态上报消息（`proto/view.proto`）

字段级定义见 `contracts/view-pg.proto.contract.md`。实体摘要：

- `PgMemberInfo{store_id, raft_id, data_endpoint, raft_address}`
- `PgLayoutMessage{cluster_id, pg_count, hash_version, map_epoch}`
- `PgLeaderHintMessage{store_id, raft_id, observed_term, observed_at_unix_ms}`
- `GetLayoutRequest/Response`、`GetPGRouteRequest/Response`
- `PgGroupRole{UNSPECIFIED, FOLLOWER, CANDIDATE, LEADER, LEARNER}`
- `ReportGroupStatusRequest/Response`

## 5. Store 侧运行实体（`modules/store/raft/`）

### 5.1 `LocalPgGroupStatus`

| 字段 | 类型 | 来源 |
| --- | --- | --- |
| `pg_id` | `std::uint32_t` | 布局 |
| `group_id` | `raftdemo::GroupId` | `PgGroupHost::GroupIdForPg(pg_id)` |
| `role` | `std::string` | `RaftNode::GetStatusSnapshot().role` |
| `term` | `std::uint64_t` | 同上 |
| `leader_id` | `std::int32_t` | 同上 |
| `leader_address` | `std::string` | 同上 |

### 5.2 `GroupHostDiagnostic`

`{pg_id, phase, message}`：记录单 PG 建组/启动失败的阶段与原因。

### 5.3 占位状态机快照格式（`PgPlaceholderStateMachine`）

不持久化业务数据，仅满足 `IStateMachine` 快照接口：

- 魔数头（如 `"PGPH1"`）+ `last_applied_index` + `last_applied_term` + `apply_count`；
- `GetAppliedBoundary()` 返回自身记录的 `{index, term}`；
- `Apply` 只递增计数并记录边界；`OnInternalEntryApplied` 更新边界；不触碰 ChunkStore。

## 6. Client 路由解析实体（`modules/view/pg_route_resolver.h`）

```cpp
enum class PgResolveStatus : std::uint8_t {
  kOk = 0, kNoLeader = 1, kNotFound = 2, kInvalidResponse = 3, kTransportError = 4,
};
struct PgRouteTarget {
  std::uint32_t pg_id{0};
  std::string store_id;
  std::int32_t raft_id{0};
  std::string data_endpoint;
  std::uint64_t term{0};        // 来自 leader hint
  std::uint64_t map_epoch{0};
  std::vector<PgMemberInfo> members;
};
struct PgRouteResolveResult {
  PgResolveStatus status{PgResolveStatus::kTransportError};
  PgRouteTarget target;
  std::string message;
  bool ok() const { return status == PgResolveStatus::kOk; }
};

PgRouteResolveResult ResolveRouteByChunkId(ViewNodeClient &client,
                                           const std::string &cluster_id,
                                           std::string_view chunk_id,
                                           const PgLayoutMessage &layout);
PgRouteResolveResult ResolveRouteByPgId(ViewNodeClient &client,
                                        const std::string &cluster_id,
                                        std::uint32_t pg_id);
```

**状态映射**：路由 `NOT_FOUND` → `kNotFound`；传输错误 → `kTransportError`；`has_leader_hint == false` → `kNoLeader`；成员为空或 hint 不在成员表 → `kInvalidResponse`；否则 `kOk`。禁止 `members[0]` 冒充 Leader。

## 7. 关系图

```text
ClusterConfig ──BuildFixedPgLayout──▶ PgLayout ──▶ PgGroupConfig[pgid].members
                                         │
                                         ├─view_node_app─▶ PgDirectory ◀─ReportGroupStatus── storage_node_app
                                         │                    │                              └ PgGroupHost ─▶ RaftGroupManager ─▶ DATA/<pgid> RaftNode
                                         │                    ▼
                                         └──────────▶ GetPGRoute ──▶ ViewNodeClient ──▶ PgRouteResolver ──▶ (014) WriteChunk
```

**不变量**：

- 一个 `pgid` ↔ 唯一 `GroupId{DATA, pgid}` ↔ 唯一 `<root>/DATA_<pgid>/{data,snapshots}`；
- PGMap / PGID / `map_epoch` 不因注册、心跳、上报、选举而改变；
- Leader 提示仅观测，不代表写资格。
