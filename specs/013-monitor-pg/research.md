# Research: Monitor 与 PG 寻址（013）

**Feature**: `specs/013-monitor-pg` ｜ **Date**: 2026-12-27 ｜ **来源**: spec.md + 012 已交付现状 + 《CQUPT Object Storage 固定集群优化与接口设计》V1.1

本文件记录规划阶段对关键技术选择的决策、理由与被否决的替代方案。所有 `[NEEDS CLARIFICATION]` 在此关闭。

## R1. ChunkID → PGID 的确定性哈希

- **Decision**: `hash_version = 1` 固定为对 `ChunkID` 原始字节的 **FNV-1a 64-bit**（offset basis `14695981039346656037`，prime `1099511628211`，逐字节 `h ^= byte; h *= prime` 模 2^64），`PGID = H(chunk_id) % pg_count`（`pg_count > 0`）。固定测试向量写入契约与测试：

  | ChunkID | FNV-1a 64 (dec) | hex | %4 | %8 | %16 |
  | --- | --- | --- | --- | --- | --- |
  | `objA~1~0` | 6772712052611240746 | `0x5dfd81ba7de6532a` | 2 | 2 | 10 |
  | `objA~1~1` | 6772713152122868957 | `0x5dfd82ba7de654dd` | 1 | 5 | 13 |
  | `objA~1~2` | 6772709853587984324 | `0x5dfd7fba7de64fc4` | 0 | 4 | 4 |
  | `objB~2~0` | 6273073155100141998 | `0x570e6ecc63c869ae` | 2 | 6 | 14 |

- **Rationale**: 非加密快速哈希，实现十几行、无外部依赖、跨编译器/平台字节级可复现；64 位空间对固定小集群足够；版本号留出未来替换空间。
- **Alternatives considered**:
  - `std::hash<std::string>`：标准未规定算法，跨编译器/版本不稳定 → 否决。
  - MurmurHash3 / xxHash / CRC32：需要第三方或更长实现，收益仅为分布质量，对固定小 `pg_count` 无必要 → 否决。
  - 一致性哈希环：需要虚拟节点与成员变更处理，而本 feature 成员固定、要求“成员变化才变 PGID” → 超出范围 → 否决。

## R2. 固定 PGMap 的生成规则与配置默认值

- **Decision**:
  - 在 `ClusterConfig` 增加可选 `PgRuntimeSection{pg_count, hash_version, map_epoch, data_raft_port_base}`；缺省默认 `pg_count=1`、`hash_version=1`、`map_epoch=1`。
  - 成员来源：`storage_nodes` 按 `node_id` 字典序排序；`raft_id` 优先显式提供，否则按排序下标 `1..N` 分配；`data_endpoint` 取 StorageNode `endpoint`。
  - 每个 PG `p` 的成员：从排序后的 storage 列表按 `(p + offset) % N` 轮转取 `replica_count = chunk_policy.replica_count` 个；要求 `N >= replica_count`，同 PG 无重复成员。
  - `raft_address`：主机取对应 StorageNode `endpoint` 的主机部分；端口 = `data_raft_port_base + p * N + member_sorted_index`（`data_raft_port_base` 缺省由生成器确定一个不冲突的基址，校验须确认不与 view/metadata/storage 端口冲突）。
  - `map_epoch` 仅在布局配置内容（`pg_count/members/hash_version`）变化时由生成器递增；重启/注册/心跳不改变。
- **Rationale**: 只依赖配置输入即可在任意节点复现，避免运行期顺序/心跳/election 影响；轮转分配在 `N == replica_count` 时自然退化为三节点三副本全成员，在 `N > replica_count` 时分布均衡。
- **Alternatives considered**:
  - 按 Storage 注册顺序分配：重启或先启动顺序不同就会不一致 → 否决。
  - 随机/哈希打散成员：不可诊断且“相同输入可复现”要求更强 → 否决。
  - 强制配置必填 PG 字段：破坏现有 JSON 兼容性 → 否决；采用确定默认 + 校验兜底。

## R3. PGID → GroupId 的映射与分层

- **Decision**: 只提供一个集中 helper `storedemo::PgGroupHost::GroupIdForPg(pgid) -> raftdemo::GroupId{kGroupTypeData, pgid}`；其他模块不得自行构造 `GroupId{2, pgid}`。`modules/cluster/pg_layout.*` 本身不 include Raft 头文件（避免 `cluster` 反向依赖 Raft），`PgGroupHost::GroupIdForPg` 落在 `modules/store/raft/pg_group_host.*`。
- **Rationale**: 012 要求 Core 不认识 PG；PG 映射属于装配层。集中一处可 grep 验证唯一性。
- **Alternatives considered**:
  - 在 `raft/group/group_id.h` 加 `PgGroupId`：会让 Core 认识 PG 概念 → 否决。
  - 每处直接写 `{kGroupTypeData, pgid}`：散落难审计 → 否决。

## R4. Monitor 接口与观测表规则

- **Decision**:
  - `proto/view.proto` 的 `ViewNodeService` 仅**追加** 3 个 RPC：`GetLayout`、`GetPGRoute`、`ReportGroupStatus`，既有 7 个 RPC 与消息字段一律不变。
  - 新增 `modules/view/pg_directory.{h,cpp}`：由固定 `PgLayout` 构建；以 `(pgid, store_id)` 保存观测 `{incarnation_id, sequence, role, term, leader_store_id, leader_raft_id, observed_at}`。
  - 上报校验：`cluster_id`、`pg_id` 存在、`store_id` 是成员、`raft_id` 匹配，否则拒绝且不改表。
  - 单调规则：同 `incarnation_id` 下，低 `term` 或（同 `term` 且 `sequence <= 已存 sequence`）→ stale 不覆盖；其余接受。不同 `incarnation_id`：接受并替换（视为该 Store 换代，Term 允许从低位开始），并记住当前 incarnation，之后携旧 incarnation 的迟到上报 stale 拒绝。
  - Leader hint：在所有成员观测中取 `role == LEADER` 且 `term` 最大者；同 term 多个时按 `store_id` 字典序最小确定；没有 LEADER 则 `has_leader_hint=false`。
  - `ViewNodeServiceImpl` 构造注入可选 `PgDirectory`（空 → 新 RPC 返回 `UNSUPPORTED`）；`ViewNodeClient` 追加 3 个方法，沿用 `ViewNodeClientCallResult<T>`。
  - `apps/view_node_app.cpp` 加载配置后 `BuildFixedPgLayout(config)` 注入。
- **Rationale**: 复用现有 View 进程/端口与观测边界，满足 FR-004；term+sequence+incarnation 三重防旧包覆盖 B02；无 Leader 不伪造避免误导写入。
- **Alternatives considered**:
  - 新建独立 Monitor 进程/端口：违反 FR-004 且增加部署面 → 否决。
  - 观测持久化到磁盘：本 feature 不要求（重启后靠 Store 周期重报），且引入新的存储契约 → 推迟。
  - Leader 由 Monitor 指定/选举：违反“Monitor 只做观测汇总” → 否决。

## R5. Store 组托管与监听端口

- **Decision**: 新增 `modules/store/raft/pg_group_host.{h,cpp}` 与 `pg_placeholder_state_machine.{h,cpp}`：
  - 用 `raftdemo::RaftGroupManager`，root=`<storage data_dir>/raft`；对 `layout.groups` 中含本地 `store_id` 的每个 PG 创建 `GroupId{kGroupTypeData, pgid}` 组，`NodeConfig` 使用本地 `raft_id`、`raft_address` 与其余成员的 `{raft_id, raft_address}` peers；`data_dir/snapshot_dir` 留空由 GroupManager 按 GroupId 派生（若显式填写不一致会被拒绝）。
  - `state_machine = PgPlaceholderStateMachine`：`Apply` 仅记录已应用 index 返回 ok；`OnInternalEntryApplied` 更新边界；`SaveSnapshot/LoadSnapshot` 保存/恢复魔数头+index/term+计数；`GetAppliedBoundary` 返回自身边界；不触碰 ChunkStore。
  - `Start()` 逐 PG 创建/启动，单 PG 失败记入 `Diagnostics()`（pg_id、阶段、原因）继续其他；`Stop()` 调 `RaftGroupManager::StopAll()`；`LocalStatuses()` 从 `RaftNode::GetStatusSnapshot()` 映射 role/term/leader_id/leader_address。
- **Rationale**: 直接复用 012 的 Multi-Raft 与目录隔离；040 现状是每组 `RaftNode` 自行监听 `NodeConfig::address`，所以必须给每个 `(pgid, member)` 分配确定地址，不改 Core。
- **Alternatives considered**:
  - 进程内共享监听端口：需要改 Raft Core 传输层 → 明确排除在 013 之外。
  - 所有 PG 共用一个 `RaftNode`：违反“一个 Group = 一个独立共识实例” → 否决。
  - 直接上 `DataStateMachine`：属于 014 范围 → 本阶段占位。

## R6. Store 角色上报

- **Decision**: 在 `apps/storage_node_app.cpp` 现有心跳循环中，既有心跳之后对 `PgGroupHost::LocalStatuses()` 逐项调用 `ViewNodeClient::ReportGroupStatus`，携带 `cluster_id`、`store_id`、本地 `raft_id`、`incarnation_id`、递增 `sequence`、`pg_id`、`role`、`term`、`leader_store_id`（由 `leader_id` 反查 PGMap 成员）、`leader_raft_id`、`observed_at_unix_ms`。单次失败/超时只记日志与计数，不阻塞循环与 Chunk RPC；退出时先 `host.Stop()`。
- **Rationale**: 复用已有心跳节奏与多 endpoint 尝试策略，改动面最小；失败隔离满足 FR-009。
- **Alternatives considered**:
  - 独立上报线程与重试队列：增加线程与风暴风险；本阶段不需要 → 推迟。
  - 由组内 Raft 直接回调 Monitor：让 Core 感知 Monitor 概念 → 否决。

## R7. Client 路由解析

- **Decision**: 新增 `modules/view/pg_route_resolver.{h,cpp}`：`ResolveRouteByChunkId(client, cluster_id, chunk_id, layout)` 与 `ResolveRouteByPgId(client, cluster_id, pg_id)`；流程 `GetLayout`（如未提供）→ `ComputePgId` → `GetPGRoute` → 映射状态：
  - `kOk`：有有效 hint 且 hint 成员在成员表内；返回 `pg_id/store_id/raft_id/data_endpoint/observed_term/map_epoch/members`。
  - `kNoLeader`：成功但 `has_leader_hint == false`。
  - `kNotFound`：路由或布局返回 NOT_FOUND。
  - `kInvalidResponse`：成员表为空、hint 不在成员表内或响应字段不合法。
  - `kTransportError`：传输失败/超时。
  明确禁止 `members[0]` 当 Leader、缺 hint 返回成功。
- **Rationale**: 给 014 一个状态完备的库级入口；不缓存、不改上传流程，范围可控。
- **Alternatives considered**:
  - 返回裸指针/可选目标无状态枚举：调用方难区分“无 Leader”与“传输失败” → 否决。
  - 内置缓存/同 PG 并发合并：当前非验收依赖 → 推迟。

## R8. 测试与验证策略

- **Decision**:
  - 不维护旧测试；新增 `tests/test_pg_layout.cpp` 与 `tests/test_monitor_pg.cpp`，注册到 `tests/CMakeLists.txt`，链接 `storage_modules` + `GTest::gtest_main`（与 012 新测试相同风格）。
  - `test_pg_layout`：哈希向量（%4/%8/%16）、确定性 PGMap、旧配置默认/非法校验、`PgGroupId` 与目录名一致性。
  - `test_monitor_pg`：PgDirectory 单元（无 Leader/旧 term/旧 sequence/旧 incarnation/非成员/同 term 多 Leader/map_epoch 不变）、环回 gRPC（3 新 RPC、未配置返回 UNSUPPORTED、旧 `GetClusterView` 可用）、真实 3 组宿主选举→上报→路由→换主（A14/B02/B03）、单 PG 失败隔离、Resolver 状态闭环、`modules/raft/**` 业务符号 grep=0 与 `raft_core` 依赖检查。
  - 回归：012 的 7 个新测试 62 项；命令统一 `TMPDIR=<repo>/build/tmp taskset -c 0-3 cmake --build ... --parallel 4`。
- **Rationale**: 覆盖 P1–P4 每个故事的独立测试与跨故事集成，同时满足“新测试独立文件、4 核限制”约定。
- **Alternatives considered**:
  - 扩展旧 view 测试文件：违反用户约定 → 否决。
  - 只做单元测试不做真实组集成：无法验证 A14（换 Leader 只变 term/hint）→ 否决。
