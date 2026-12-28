---
description: "Task list for 013 Monitor & PG placement feature"
---

# Tasks: Monitor 与 PG 寻址、固定成员表与角色上报

**Input**: Design documents from `/specs/013-monitor-pg/`
**Prerequisites**: plan.md (required), spec.md (required for user stories), research.md, data-model.md, contracts/, quickstart.md

**Tests**: 测试为**必做项**（spec FR 显式要求验收与回归；项目约定新测试独立文件、不维护旧测试）。

**Organization**: 任务按用户故事（US1–US4）分组，每个故事可独立实现、独立测试。

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: Which user story this task belongs to (e.g., US1, US2, US3, US4)
- 所有任务都必须带精确文件路径；括号内为对应需求/验收编号。

## Path Conventions

- 仓库根：`/home/yangjilei/Code/C++/CQUPT_Raft`
- 业务模块：`modules/cluster/`、`modules/view/`、`modules/store/raft/`
- 协议：`proto/view.proto`
- 入口：`apps/view_node_app.cpp`、`apps/storage_node_app.cpp`
- 测试：`tests/`；构建：`CMakeLists.txt`、`tests/CMakeLists.txt`
- 规格产物：`specs/013-monitor-pg/`
- 编译约束：`TMPDIR=<repo>/build/tmp taskset -c 0-3 cmake --build build --target ... --parallel 4`

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: 建立 013 基线与构建/测试接线认知；不改变任何业务行为。

- [x] T001 Create `specs/013-monitor-pg/baseline.md`: 记录现有 ViewNode 7 个 RPC 契约、旧副本列表 Manifest 语义、`ClusterConfig` 现有字段与生成入口、`view_node_app` / `storage_node_app` 启停方式、4 核构建/测试命令、`raft_core` 仅链接 `raft_proto` 的现状，以及“绝不改变”清单（FR-004, FR-012, SC-008）
- [x] T002 [P] Confirm build and test wiring in `CMakeLists.txt` and `tests/CMakeLists.txt`: 明确新增源文件加入 `RAFT_008_PLANNED_CORE_SOURCES`（经 `raft_collect_existing_sources` 过滤）/`storage_modules` 的方式，以及新测试目标链接 `storage_modules` + `GTest::gtest_main` 的注册写法；确认 `raft_core` 目标依赖保持不变（FR-012）

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: 冻结跨故事契约并追加 Monitor proto；所有用户故事依赖这些契约。

**⚠️ CRITICAL**: No user story work can begin until this phase is complete

- [x] T003 Freeze and record contracts in `specs/013-monitor-pg/baseline.md`（契约节），对照 `spec.md` / `plan.md` / `research.md` / `contracts/`：确认 `StableHash64V1` = FNV-1a 64-bit 及 4 组测试向量、`PGID = H % pg_count`、`PGID -> GroupId{kGroupTypeData, pgid}` 唯一映射位置（`PgGroupHost::GroupIdForPg`）、PGMap 生成与默认规则、`map_epoch` 不变性、Leader hint 仅提示、同 incarnation term/sequence 单调与跨 incarnation 替换规则（FR-001~FR-003, FR-006, FR-007）
- [x] T004 Extend `proto/view.proto`: 在 `ViewNodeService` 追加 `GetLayout`、`GetPGRoute`、`ReportGroupStatus` 三个 RPC 与消息 `PgMemberInfo`、`PgLayoutMessage`、`PgLeaderHintMessage`、`GetLayoutRequest/Response`、`GetPGRouteRequest/Response`、`PgGroupRole`、`ReportGroupStatusRequest/Response`，字段与 `contracts/view-pg.proto.contract.md` 一致；既有 7 个 RPC 与所有既有消息字段一律不变（FR-004~FR-007, SC-003, SC-004）

**Checkpoint**: 契约与 proto 就绪 — US1–US4 可以开始。

---

## Phase 3: User Story 1 - 确定性 PG 寻址与固定 PGMap (Priority: P1) 🎯 MVP

**Goal**: Client 与 Store 对同一 `ChunkID` 算出相同且固定的 PGID；同一 `ClusterConfig` 在全节点生成一致的固定 PGMap 与稳定的 `raft_id`/`raft_address`；旧 JSON 有确定默认或明确校验失败。

**Independent Test**: 运行 `test_pg_layout`：固定向量在 `%4/%8/%16` 下与契约一致；两次 `BuildFixedPgLayout` 逐字段相等；非法 `ChunkID`/`pg_count`/配置被拒绝；旧 JSON 默认生效。

### Tests for User Story 1 ⚠️

- [x] T005 [US1] Create `tests/test_pg_layout.cpp` and register target `test_pg_layout` in `tests/CMakeLists.txt`: 覆盖哈希测试向量（`objA~1~0`/`objA~1~1`/`objA~1~2`/`objB~2~0` 在 `pg_count=4/8/16`、重复调用一致、空/非法 `ChunkID`、`pg_count=0` 拒绝）、确定性 PGMap（成员数 = `replica_count`、无重复、`raft_id/data_endpoint/raft_address` 合法、两次生成及 JSON 往返一致）、旧配置默认与非法校验（storage 不足、重复 `raft_id`/`node_id`、端口冲突）、`GroupId{kGroupTypeData, pgid}` 经 `GroupDirectoryName` 得到合法且互不相同的目录名（使用既有 `modules/raft/group/group_id.h`）（FR-001~FR-003, SC-001, SC-002）

### Implementation for User Story 1

- [x] T006 [US1] Extend `modules/cluster/cluster_config.h` and `modules/cluster/cluster_config.cpp`: 新增 `PgRuntimeSection{pg_count, hash_version, map_epoch, data_raft_port_base}`（全可选，默认 `pg_count=1`、`hash_version=1`、`map_epoch=1`、`data_raft_port_base` 由生成器确定）；扩展 `GenerateDeterministicClusterConfig`（storage 节点按 `node_id` 字典序排序后轮转分配、稳定 `raft_id`、确定性 `raft_address`/端口）、`SerializeClusterConfigToJson`、`LoadClusterConfigFromJsonFile`（旧 JSON 走默认）、`ValidateClusterConfig`（`pg_count>0`、`hash_version==1`、`storage_nodes.size() >= replica_count`、`raft_id`/`node_id` 无重复、成员字段合法、端口不与 view/metadata/storage 冲突并给出 issue code）（FR-003, FR-011, FR-012, SC-002）
- [x] T007 [US1] Create `modules/cluster/pg_layout.h` and `modules/cluster/pg_layout.cpp`, and add them to `RAFT_008_PLANNED_CORE_SOURCES` in `CMakeLists.txt`: 实现 `kPgHashVersionV1`、`StableHash64V1`、`ComputePgId`（校验 ChunkID 与 `pg_count>0`）、`PgMemberConfig/PgGroupConfig/PgLayout`、`BuildFixedPgLayout(const ClusterConfig&, PgLayout*, std::string*)`；只依赖 `cluster_config` 与 `store/common/store_types.h` 的 ChunkID 校验规则，不 include `raft/*` 或 gRPC 头文件（FR-001~FR-003, FR-011, SC-001, SC-002）

**Checkpoint**: `test_pg_layout` 在 4 核下构建并通过；US1 独立可验收。

---

## Phase 4: User Story 2 - Monitor 提供固定布局、PG 路由与角色状态上报 (Priority: P2)

**Goal**: 由 ViewNode 演进的 Monitor 提供 `GetLayout / GetPGRoute / ReportGroupStatus`，布局不依赖 Store 在线、无 Leader 不伪造、上报按 incarnation/term/sequence 防旧包；旧 7 个 RPC 语义不变。

**Independent Test**: `test_monitor_pg` 的 Monitor 部分：纯 `PgDirectory` 规则 + 环回 gRPC（3 新 RPC 与状态码、未注入布局时 `UNSUPPORTED`、旧 `GetClusterView` 仍可用）。

### Tests for User Story 2 ⚠️

- [x] T008 [US2] Create `tests/test_monitor_pg.cpp` and register target `test_monitor_pg` in `tests/CMakeLists.txt` with the Monitor test subset: `PgDirectory` 单元（未知/越界 pgid -> NOT_FOUND、合法上报后路由带成员/map_epoch/leader hint、无 LEADER 时 `has_leader_hint=false`、同 incarnation 低 term/旧 sequence -> stale 不覆盖、旧 incarnation 拒绝、非成员/错误 `raft_id` 拒绝、同 term 多 LEADER 的确定选择、`map_epoch` 不变）与环回 gRPC（`ViewNodeServiceImpl` + `ViewNodeClient` 调 3 个新 RPC；未注入 `PgDirectory` 返回 `UNSUPPORTED`；旧 `GetClusterView` 可用）（FR-004~FR-007, SC-003~SC-005）

### Implementation for User Story 2

- [x] T009 [US2] Create `modules/view/pg_directory.h` and `modules/view/pg_directory.cpp`, and add them to `CMakeLists.txt` (storage_modules source list): 由 `clusterdemo::PgLayout` 构建，实现 `Layout()`、`GetRoute(pgid)`（成员 + `map_epoch` + 最优 Leader hint）、`Report(report)`（拒绝/stale/接受/替换规则见 `data-model.md` §3.3）、Leader hint 推导（最高 term 的 LEADER，同 term 按 `store_id` 字典序）、线程安全快照返回；加入 `storage_modules`（FR-005~FR-007, SC-003~SC-005）
- [x] T010 [US2] Wire `modules/view/view_service_impl.h` and `modules/view/view_service_impl.cpp`: 构造函数追加可选 `std::shared_ptr<PgDirectory>`（默认空保持旧调用方兼容；空时 3 个新 RPC 返回 `UNSUPPORTED`），实现 `GetLayout / GetPGRoute / ReportGroupStatus` 与 proto 字段/状态码映射（`contracts/view-pg.proto.contract.md` §3）（FR-004~FR-007, SC-008）
- [x] T011 [P] [US2] Extend `modules/view/view_client.h` and `modules/view/view_client.cpp`: 追加 `GetLayout / GetPGRoute / ReportGroupStatus` 客户端方法与结果类型，沿用 `ViewNodeClientCallResult<T>` 诊断/超时风格，新增超时配置复用既有 discovery/cluster_view 配置或新增字段但保持默认行为不变（FR-005~FR-007）
- [x] T012 [US2] Wire `apps/view_node_app.cpp`: 加载配置成功后 `BuildFixedPgLayout(config)` 构造 `PgDirectory` 并注入 `ViewNodeServiceImpl`；构建失败时记录诊断并按既有错误路径退出，不改变旧 RPC 装配；确认 `view_node_app` 可构建（FR-004~FR-007, SC-008）

**Checkpoint**: `test_monitor_pg` Monitor 子集在 4 核下通过；`view_node_app` 可构建并同时提供新旧 RPC。

---

## Phase 5: User Story 3 - Store 托管 `DATA/<pgid>` 组并上报角色，路由指向当选 Leader (Priority: P3)

**Goal**: 每个 Store 为所属 PG 用 012 `RaftGroupManager` 建真实 `DATA/<pgid>` 组（占位状态机，不写 ChunkStore），并周期上报角色/term；三 Store 选出 Leader 后 Monitor 路由指向该 Leader，换主只变 term/hint。

**Independent Test**: `test_monitor_pg` 集成用例：3 个环回 `PgGroupHost` + 1 个 Monitor，选举→上报→路由命中 Leader；停 Leader 换主后路由仅 term/hint 变（A14）；旧 term 上报 stale（B02）；额外注册 Store 不改布局（B03）；单 PG 失败隔离；多 PG 目录隔离。

### Tests for User Story 3 ⚠️

- [x] T013 [US3] Extend `tests/test_monitor_pg.cpp` with the Store integration subset: 为 PG 的 3 个成员在环回端口启动 3 个真实 `PgGroupHost` + 1 个 `ViewNodeServiceImpl`；等待选出 Leader 并经 `ViewNodeClient::ReportGroupStatus` 上报 -> `GetPGRoute` 返回该 Leader 的 store/raft id 与 term；停掉 Leader 等新 Leader 并上报 -> 仅 term/hint 变化，PGID/成员/`map_epoch` 不变（A14）；旧 term 上报 stale 不覆盖 hint（B02）；向 Monitor 注册额外未分配 StorageNode 后布局/路由不变（B03）；单 PG 注入非法地址/端口该 PG 失败而后其余 PG 仍能启动选举；同 Store 多 PG 组目录隔离；占位状态机不读写 ChunkStore（FR-006~FR-009, SC-003~SC-006）

### Implementation for User Story 3

- [x] T014 [US3] Create `modules/store/raft/pg_placeholder_state_machine.h` and `modules/store/raft/pg_placeholder_state_machine.cpp`, add to `CMakeLists.txt`: 实现 `raftdemo::IStateMachine`：`Apply` 仅记录已应用 index/term 与计数返回 ok；`OnInternalEntryApplied` 更新边界；`SaveSnapshot/LoadSnapshot` 读写魔数 `PGPH1` + index + term + count；`GetAppliedBoundary` 返回自身边界；不触碰 ChunkStore（FR-008, SC-006）
- [x] T015 [US3] Create `modules/store/raft/pg_group_host.h` and `modules/store/raft/pg_group_host.cpp`, add to `CMakeLists.txt` (storage_modules): 实现 `PgGroupHostOptions`、`LocalPgGroupStatus`、`GroupHostDiagnostic`、`GroupHostStartResult`、`PgGroupHost`（`Start/Stop/LocalStatuses/Diagnostics/GroupIdForPg`）：用 `RaftGroupManager(root=<storage data_dir>/raft)` 为含本地 `store_id` 的每个 PG 建 `GroupId{kGroupTypeData, pgid}` 组，`NodeConfig` 取 PGMap 本地 `raft_id`/`raft_address` 与其余成员 peers，`data_dir`/`snapshot_dir` 留空由 GroupManager 派生；单 PG 失败入诊断继续其他；`Stop()` 调 `StopAll()`；`LocalStatuses()` 从 `GetStatusSnapshot()` 映射（FR-002, FR-008, FR-011, SC-006）
- [x] T016 [US3] Wire `apps/storage_node_app.cpp`: 启动时 `BuildFixedPgLayout(config)` 后按本地 `node_id` 构造并 `Start()` `PgGroupHost`；既有心跳循环中既有心跳之后遍历 `LocalStatuses()` 逐条 `ViewNodeClient::ReportGroupStatus`（`cluster_id`、`store_id`、本地 `raft_id`、`incarnation_id`、单调 `sequence`、`pg_id`、`role` 映射、`term`、`leader_store_id` 反查、`leader_raft_id`、`observed_at_unix_ms`）；单次失败只记日志/计数，不影响心跳/Chunk RPC/组内 Raft；退出先 `host.Stop()`；本地无所属 PG 时按 0 组继续启动既有服务（FR-009, SC-003, SC-004, SC-008）

**Checkpoint**: `test_monitor_pg` Store 集成子集在 4 核下通过；`storage_node_app` 可构建；US3 独立可验收。

---

## Phase 6: User Story 4 - Client 按 ChunkID / PGID 解析当前 Leader 目标 (Priority: P4)

**Goal**: Client 库提供 `PgRouteResolver`，把 `ChunkID` 或 `PGID` 解析为明确状态与 Leader 目标（`store_id/raft_id/data_endpoint/observed_term/map_epoch/members`），绝不把成员首项当 Leader；不修改上传流程。

**Independent Test**: `test_monitor_pg` 的 Resolver 子集：真实 ChunkID 与 Store 侧 PGID 一致；已选举 PG -> `kOk` 指向 Leader；无上报/仅非 Leader -> `kNoLeader`；未知 PG -> `kNotFound`；Monitor 停服 -> `kTransportError`；人工非法响应 -> `kInvalidResponse`；`modules/raft/**` 业务符号 grep=0。

### Tests for User Story 4 ⚠️

- [x] T017 [US4] Extend `tests/test_monitor_pg.cpp` with the Resolver and boundary guard subset: 真实 `ChunkID` 在客户端与 Store 侧 `ComputePgId` 一致；已选举 PG 解析为 `kOk` 且 `data_endpoint`/term 指向 Leader；无上报或仅非 Leader 上报 -> `kNoLeader`；未知 PG -> `kNotFound`；Monitor 停服 -> `kTransportError`；成员为空/hint 不在成员表 -> `kInvalidResponse`；`modules/raft/**` 业务符号 grep 断言（`PgLayout|PgDirectory|PgGroupHost|pg_count` 为 0）与 `raft_core` 链接目标未新增业务 proto 的检查（FR-010, FR-012, SC-001, SC-007）

### Implementation for User Story 4

- [x] T018 [US4] Create `modules/view/pg_route_resolver.h` and `modules/view/pg_route_resolver.cpp`, and add to `CMakeLists.txt` (storage_modules): 实现 `PgResolveStatus`、`PgRouteTarget`、`PgRouteResolveResult`、`ResolveRouteByChunkId`（校验 layout -> `ComputePgId` -> `GetPGRoute`）与 `ResolveRouteByPgId`，按 `contracts/pg-route-resolver-api.md` §3 映射状态；严禁 `members[0]` 冒充 Leader、缺 hint 返回成功；不修改上传/下载流程（FR-010, SC-001, SC-003）

**Checkpoint**: `test_monitor_pg` 全部子集在 4 核下通过；US1–US4 全部独立可验收。

---

## Phase 7: Polish & Cross-Cutting Concerns

**Purpose**: 全量回归验收、文档证据与 014 交接。

- [x] T019 Run 4-core regression and record evidence in `specs/013-monitor-pg/baseline.md`: 构建并运行 `test_pg_layout`、`test_monitor_pg`、`view_node_app`、`storage_node_app`，以及 012 的 7 个新测试（`test_raft_wal_hardstate` 10、`test_raft_replication_concurrency` 7、`test_raft_multi_group` 6、`test_raft_snapshot_stage6` 6、`test_raft_membership_stage7` 6、`test_raft_mock_meta_data` 4、`test_metadata_client_scenario` 23）；把命令、耗时、通过数、已知限制写入 baseline.md 验收段；清理临时测试输出目录（SC-007, SC-008）
- [x] T020 Write 014 Data Raft handoff in `specs/013-monitor-pg/baseline.md`（交接节）: 列出用 `DataStateMachine` 替换 `PgPlaceholderStateMachine`、`WriteChunk` 校验 PG/GroupId/Leader 后向本地 `DATA/<pgid>` 提案并在 commit+本地 Apply 持久化后应答、Follower 只 Apply 已提交条目、Client 用 `PgRouteResolver` 单发、Manifest 新 PG 格式与 Meta `CommitObject` 可见性、011 RDMA 对接点，以及未做项（共享监听端口、动态 PG/迁移、监控持久化）与约束（不改 `raft_core`、新测试独立文件、4 核构建）（FR-012, SC-007）

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: 无依赖，可立即开始
- **Foundational (Phase 2)**: 依赖 Phase 1；阻塞所有用户故事（T003 契约冻结、T004 proto 追加）
- **User Stories (Phase 3–6)**:
  - US1（T005–T007）依赖 Phase 2；完成后可独立验收
  - US2（T008–T012）依赖 Phase 2（T004 proto）+ T006/T007（`BuildFixedPgLayout`）用于 `view_node_app` 接线
  - US3（T013–T016）依赖 US2（T009–T012）与 US1（T006–T007）
  - US4（T017–T018）依赖 US2（T010–T011 客户端方法）与 US3（T013 集成环境）
- **Polish (Phase 7)**: 依赖 US1–US4 全部完成

### User Story Dependencies

- **US1 (P1)**: 仅依赖 Foundational；无其他故事依赖 → 可作为 MVP 单独交付
- **US2 (P2)**: 依赖 Foundational + US1 的布局构建函数
- **US3 (P3)**: 依赖 US1 布局 + US2 Monitor/客户端接口；集成测试复用 US2 的 T008 测试夹具
- **US4 (P4)**: 依赖 US2 客户端方法与 US3 真实组集成环境

### Within Each User Story

- 测试 `T005/T008/T013/T017` 先于或配合实现（TDD 可先写失败断言，但每段测试文件在对应实现完成后必须全绿）
- 契约/配置字段（T006）先于布局实现（T007）
- `PgDirectory`（T009）先于服务/客户端接入（T010–T012）
- `PgPlaceholderStateMachine`（T014）先于 `PgGroupHost`（T015）先于 app 接入（T016）
- 每完成一个故事即 4 核构建 + 跑对应测试，再进入下一个优先级

### Parallel Opportunities

- T001 与 T002 可并行（不同文件）
- T006 → T007 串行；T010 与 T011 可并行（不同文件，均依赖 T004/T009 契约稳定）
- T014 独立于 T009–T012（不同文件），可在 US3 内先写；T015 依赖 T014
- T019 与 T020 都在 Phase 7，建议先回归（T019）再写交接（T020），以免交接引用未验证结果

---

## Parallel Example: User Story 2

```bash
# 并行实现 Monitor 服务端与客户端适配（不同文件，契约已由 T004 固定）
Task: "T010 Wire ViewNodeServiceImpl::GetLayout/GetPGRoute/ReportGroupStatus in modules/view/view_service_impl.{h,cpp}"
Task: "T011 Extend ViewNodeClient with GetLayout/GetPGRoute/ReportGroupStatus in modules/view/view_client.{h,cpp}"
```

## Parallel Example: User Story 3

```bash
# 占位状态机独立于 Monitor 侧，可先实现
Task: "T014 Create modules/store/raft/pg_placeholder_state_machine.{h,cpp}"
```

---

## Implementation Strategy

### MVP First (User Story 1 Only)

1. 完成 Phase 1 Setup（T001–T002）
2. 完成 Phase 2 Foundational（T003–T004）
3. 完成 Phase 3 US1（T005–T007）
4. **STOP and VALIDATE**：`test_pg_layout` 在 4 核下全绿 → 可独立确认寻址与 PGMap 契约成立

### Incremental Delivery

1. Setup + Foundational → 契约与 proto 就绪
2. US1 → 寻址与固定 PGMap 可验收（MVP）
3. US2 → Monitor 可查布局/路由/接收上报
4. US3 → Store 真实组托管并上报，路由指向 Leader
5. US4 → Client 路由解析闭环
6. Phase 7 → 62 + 013 全量回归与 014 交接

---

## Notes

- [P] 任务 = 不同文件且无未完成依赖
- [Story] 标签映射到 spec.md 的 US1–US4
- 每个阶段完成后用 4 核约束构建与测试：`TMPDIR=/home/yangjilei/Code/C++/CQUPT_Raft/build/tmp taskset -c 0-3 cmake --build build --target ... --parallel 4`
- 不修改 `modules/raft/**`；不维护旧测试；新增测试仅写 `tests/test_pg_layout.cpp`、`tests/test_monitor_pg.cpp`
- 需求覆盖对照：FR-001/002/003/011 → T003/T006/T007/T005；FR-004~007 → T004/T009/T010/T011/T012；FR-008 → T014/T015/T016；FR-009 → T016/T013；FR-010 → T017/T018；FR-012 → T001/T002/T006/T009/T015/T017/T019/T020
- 验收覆盖：SC-001/002 → T005/T007/T017；SC-003~005 → T008/T009/T010/T013；SC-006 → T013/T014/T015；SC-007 → T017/T019；SC-008 → T012/T016/T019
