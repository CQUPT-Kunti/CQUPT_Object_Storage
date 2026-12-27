# Implementation Plan: Monitor 与 PG 寻址、固定成员表与角色上报

**Branch**: `013-monitor-pg` | **Date**: 2026-12-27 | **Spec**: [spec.md](spec.md)
**Input**: Feature specification from `/home/yangjilei/Code/C++/CQUPT_Raft/specs/013-monitor-pg/spec.md`

## Summary

在 012 已交付的纯共识内核之上，不改 `raft_core` 一行，在其外围补齐三块：

1. **确定性寻址与固定 PGMap**（`modules/cluster/pg_layout.*` + `cluster_config.*` 扩展）：`PGID = FNV-1a64(ChunkID) % pg_count`，配置生成全节点一致的固定成员表与每 `(pgid, member)` 稳定 `raft_id` / `raft_address`。
2. **Monitor 布局与路由**（`proto/view.proto` 追加 3 个 RPC + `modules/view/pg_directory.*` + `view_service_impl` / `view_client` / `view_node_app`）：`GetLayout`、`GetPGRoute`、`ReportGroupStatus`，按 incarnation / term / sequence 防旧包，Leader 提示仅观测、不伪造。
3. **Store 托管 `DATA/<pgid>` 组与上报 + Client 路由解析**（`modules/store/raft/pg_group_host.*`、`pg_placeholder_state_machine.*`、`modules/view/pg_route_resolver.*`、`apps/storage_node_app.cpp`）：复用 012 `RaftGroupManager` 为所属 PG 建真实 Raft 组并上报角色/term；Client 由 `ChunkID`/`PGID` 解析当前 Leader 目标。

最终可验证：同一 Chunk 在 Client 与 Store 得到同一 PGID，并可按 PGID 找到当前当选 Leader；换主只变 term/hint，不改 PGID/成员/MapEpoch；为 014 Data Raft 直接替换占位状态机接 `WriteChunk` 铺好接口。

**范围外**：DataStateMachine / WriteChunk / ChunkStore 写入、Manifest 新 PG 格式、动态增删 PG、Monitor 选举、共享监听端口优化、Raft Core 修改（见 spec §Non-Goals）。

## Technical Context

**Language/Version**: C++20
**Primary Dependencies**: gRPC, Protobuf, GoogleTest, CMake, standard library；复用 012 `raft_core`（`RaftGroupManager` / `RaftNode` / `IStateMachine` / `GroupId`）
**Storage**: 布局来自 `ClusterConfig`（不新增持久化文件）；Store 侧各组目录由 `RaftGroupManager` 派生 `<root>/DATA_<pgid>/{data,snapshots}`；Monitor 观测表在内存中
**Testing**: GoogleTest + CTest；新增 `tests/test_pg_layout.cpp`、`tests/test_monitor_pg.cpp`（独立文件，不维护旧测试）
**Target Platform**: Linux 为主要验证平台；新增代码只用 C++20 标准库与既有 gRPC/Protobuf，无平台特定 API
**Project Type**: 分布式存储控制面（Monitor + 固定 PG 布局 + Store 侧 Multi-Raft 组装配）
**Performance Goals**: 不设新增吞吐指标；以正确性与回归不退化作为验收（012 的 62 项新测试为基线）；4 核构建约束
**Constraints**:
- `raft_core` 保持只链接 `raft_proto`，源码无 PG/Monitor/Store 业务符号；
- `proto/view.proto` 只增不改既有 RPC/字段；旧 `ClusterConfig` JSON 可加载；
- 旧副本列表 Manifest 读取与 storage 写入路径、Metadata 语义不变；
- 编译/测试 4 核：`taskset -c 0-3`、`--parallel 4`、`TMPDIR=<repo>/build/tmp`
**Scale/Scope**: 固定小集群（`storage_nodes >= replica_count`，默认 `pg_count=1`）；每组每成员一个 Raft 监听地址（见 Complexity Tracking）

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **I. Preserve The Verified Core**: 012 的 `RaftNode/RaftGroupManager/IStateMachine/WAL/Snapshot/Membership` 全部复用不重写；012 的 62 项新测试作为回归底线（SC-007）。通过。
- **II. Durability Contract Before Convenience**: 013 不新增/不修改持久化格式；Store 组持久化由 012 的 WAL/HardState/Snapshot/Membership 负责；占位状态机快照沿用 `IStateMachine` 接口与 012 快照发布/校验流程；Monitor 观测表明确为内存态且重启后靠重报恢复，不产生假 Leader。通过。
- **III. Recovery And Consistency First**: 不改变 leader election、term/vote、log matching、commit/apply 语义；新增的仅是组托管装配、观测表防旧包（incarnation/term/sequence）、固定 PGMap；测试覆盖无 Leader、旧 term、旧 incarnation、换主、单组失败隔离与重启重报。通过。
- **IV/V（跨平台/可观测）**: 新代码平台中立；诊断字段（`GroupHostDiagnostic`、`PgDirectory` 冲突标注、上报计数/日志）覆盖高风险路径。通过。
- **VI. 共用 Raft Core 与组间隔离**: 所有 `DATA/<pgid>` 组经同一 `RaftGroupManager`，目录/共识状态按 GroupId 隔离；Core 不感知 PG。通过。
- **VII. 一致性写入与分阶段确认**: 013 不实现业务写入/确认；仅准备路由与组；占位状态机不写 ChunkStore、不宣称业务可见性。通过。
- **VIII. 模块职责与资源所有权**: 寻址（`cluster`）→ 观测与路由（`view`）→ 组托管与上报（`store`）→ 装配（`apps`），职责单向；新增源文件统一加入 `storage_modules`；不改既有 target 边界。通过。
- **IX. 当前 Feature 授权与增量交付**: 改动范围限于本 feature 列出的文件；`raft_core`、旧测试、旧 manifest 路径明确不动；新测试独立文件。通过。

**Post-design re-check**: 无新增违规；`proto` 为纯追加；无持久化格式变更；无 Core 依赖变化。通过。

## Project Structure

### Documentation (this feature)

```text
specs/013-monitor-pg/
├── spec.md                          # 功能规格（用户故事 P1–P4、FR、SC）
├── plan.md                          # 本文件
├── research.md                      # Phase 0 研究决策 R1–R8
├── data-model.md                    # 实体、字段、校验与状态规则
├── quickstart.md                    # 4 核构建/测试与冒烟路径
├── contracts/
│   ├── view-pg.proto.contract.md    # view.proto 追加与状态码契约
│   ├── pg-layout-api.md             # pg_layout / ClusterConfig 契约
│   ├── store-raft-host-api.md       # PgGroupHost / 占位状态机 / 上报装配
│   └── pg-route-resolver-api.md     # Resolver 状态映射契约
├── checklists/
│   └── requirements.md              # spec 质量校验
├── baseline.md                      # 阶段 0 基线 / 最终验收记录（实现时创建）
└── tasks.md                         # /speckit-tasks 输出
```

### Source Code (repository root)

```text
modules/cluster/
├── pg_layout.h / pg_layout.cpp          # 新增：StableHash64V1、ComputePgId、PgLayout、BuildFixedPgLayout
└── cluster_config.h / cluster_config.cpp # 扩展：PgRuntimeSection、PG 校验/生成/序列化/默认值

proto/
└── view.proto                           # 追加 3 个 RPC + Pg* 消息（既有不变）

modules/view/
├── pg_directory.h / pg_directory.cpp    # 新增：固定 PGMap + 观测表 + GetRoute/Report
├── pg_route_resolver.h / .cpp           # 新增：Client 路由解析
├── view_service_impl.h / .cpp           # 接入：可选注入 PgDirectory，实现 3 个 RPC
└── view_client.h / .cpp                 # 扩展：3 个客户端方法（沿用 ViewNodeClientCallResult<T>）

modules/store/raft/                      # 新增目录
├── pg_group_host.h / .cpp               # Store 侧 DATA/<pgid> 组托管（GroupIdForPg 唯一映射）
└── pg_placeholder_state_machine.h / .cpp # 占位状态机（014 替换）

apps/
├── view_node_app.cpp                    # 接入：构建 PgDirectory 注入服务
└── storage_node_app.cpp                 # 接入：PgGroupHost + ReportGroupStatus

tests/
├── test_pg_layout.cpp                   # 新增（US1）
├── test_monitor_pg.cpp                  # 新增（US2–US4 单元 + 环回 + 集成）
└── CMakeLists.txt                       # 注册两个新测试目标

CMakeLists.txt                           # storage_modules 新增源文件（RAFT_008_PLANNED_CORE_SOURCES 或 RAFT_STORAGE_MODULE_SOURCES）
AGENTS.md                                # SPECKIT 上下文指向本 plan（skill 流程要求）
```

**Structure Decision**: 沿用既有仓库布局。`storage_modules` 已链接 `raft_core / metadata_proto / storage_node_proto / view_proto`，且 `view_node_app` / `storage_node_app` 经 `raft_add_optional_app_target` 链接 `storage_modules`，因此新增 .cpp 只需加入 `storage_modules` 源列表（`RAFT_008_PLANNED_CORE_SOURCES` 当前由 `raft_collect_existing_sources` 过滤，新增文件放这里即可被收录，或加入 `RAFT_STORAGE_MODULE_SOURCES`），无需新建库。两个新测试目标链接 `storage_modules` + `GTest::gtest_main`，沿用 012 新测试的 `gtest_discover_tests` 写法。

## Complexity Tracking

| Violation / Trade-off | Why Needed | Simpler Alternative Rejected Because |
| --- | --- | --- |
| 每个 `(pgid, member)` 一个 Raft 监听地址（端口数 = `pg_count × storage_count`） | 012 每个 `RaftNode` 在 `Start()` 中以 `NodeConfig::address` 自建 gRPC server，本 feature 明确不改 Core | 进程内共享监听端口需要改传输层/Core，超出 013 授权范围；013 用确定性端口分配 + 冲突校验保证可复现，共享端口留后续 Core 演进 |

## 详细设计

技术决策详见 `research.md`（R1–R8）、契约见 `contracts/`、实体见 `data-model.md`。要点：

### D1 寻址与布局（US1）

- `StableHash64V1` = FNV-1a 64-bit；`PGID = H % pg_count`；测试向量见 `contracts/pg-layout-api.md`。
- `PgRuntimeSection` 挂 `ClusterConfig`，全字段可选：`pg_count=1`、`hash_version=1`、`map_epoch=1`、`data_raft_port_base` 由生成器确定。
- 生成规则：`storage_nodes` 按 `node_id` 排序；`raft_id` 显式或 `1..N`；PG `p` 成员按 `(p + offset) % N` 轮转取 `replica_count` 个；`raft_address` 端口 `data_raft_port_base + p*N + i`；校验冲突。
- `PGID -> GroupId` 唯一映射集中在一处：`storedemo::PgGroupHost::GroupIdForPg(pgid)`，其他位置不得自造。

### D2 Monitor（US2）

- `proto/view.proto` 追加 3 个 RPC 与消息（见 `contracts/view-pg.proto.contract.md`）。
- `PgDirectory`：由 `PgLayout` 构建；`GetRoute` 返回成员 + `map_epoch` + 最优 Leader 提示；`Report` 按数据模型状态表执行拒绝/stale/接受/替换；`map_epoch` 永不被上报改变。
- `ViewNodeServiceImpl` 构造函数追加可选 `std::shared_ptr<PgDirectory>`（默认空 → 新 RPC 返回 `UNSUPPORTED`，旧调用方编译不变）。
- `ViewNodeClient` 追加 `GetLayout / GetPGRoute / ReportGroupStatus`，沿用 `ViewNodeClientCallResult<T>`。
- `apps/view_node_app.cpp`：`LoadClusterConfigFromJsonFile` 后 `BuildFixedPgLayout` 构造 `PgDirectory` 注入服务。

### D3 Store 侧组托管与上报（US3）

- `PgGroupHost`：`RaftGroupManager(root=<storage data_dir>/raft)`；对含本地 `store_id` 的 PG 建 `GroupId{kGroupTypeData, pgid}` 组；`NodeConfig` 用 PGMap 本地 `raft_id`/`raft_address` 与其余成员 peers；`data_dir`/`snapshot_dir` 留空由 GroupManager 派生；状态机为 `PgPlaceholderStateMachine`。
- 单 PG 失败入 `Diagnostics()` 继续其他；`Stop()` 调 `StopAll()`；`LocalStatuses()` 从 `GetStatusSnapshot()` 映射。
- `storage_node_app.cpp`：心跳循环既有心跳后逐条 `ReportGroupStatus`（详见 `contracts/store-raft-host-api.md` §5）；失败只记日志/计数；退出先 `host.Stop()`。

### D4 Client 路由解析（US4）

- `PgRouteResolver`：`ResolveRouteByChunkId` / `ResolveRouteByPgId` 状态映射见 `contracts/pg-route-resolver-api.md`；无 hint → `kNoLeader`，绝不取 `members[0]`；不修改上传流程。

### D5 边界与兼容

- 不改 `modules/raft/**`；`raft_core` 依赖不变；旧 manifest / placement / Metadata / Storage 写入路径不变；`view.proto` 纯追加；旧 JSON 可加载。
- 若实现中发现 012 Core 的缺陷，单独记录，不在本 feature 顺手改 Core。

## 测试方案与验收映射

| 需求/故事 | 测试文件与用例 | 验证点 |
| --- | --- | --- |
| US1 / FR-001~003, FR-011 / SC-001, SC-002 | `tests/test_pg_layout.cpp` | 哈希向量、非法输入、确定性 PGMap、旧 JSON 默认、非法配置、`PgGroupId`/目录名 |
| US2 / FR-004~007 / SC-003~005 | `tests/test_monitor_pg.cpp`（单元 + 环回 gRPC） | 布局/路由/上报状态码、无 Leader 不伪造、stale 与旧 incarnation、同 term 确定选择、未注入返回 UNSUPPORTED、旧 RPC 仍可用、注册不改布局 |
| US3 / FR-008~009 / SC-003, SC-004, SC-006, SC-008 | `tests/test_monitor_pg.cpp`（3 真实 `PgGroupHost` + Monitor 集成） | 选 Leader→上报→路由指向 Leader；换主仅 term/hint 变；单 PG 失败隔离；多 PG 目录隔离；占位状态机不写 ChunkStore |
| US4 / FR-010, FR-012 / SC-001, SC-007 | `tests/test_monitor_pg.cpp`（Resolver + 边界守护） | 5 种解析状态；ChunkID 在 Client/Store 一致；`modules/raft/**` 业务符号 grep=0；`raft_core` 依赖不变 |
| 回归 / SC-007, SC-008 | 012 的 7 个新测试 62 项 + app 构建 | 全绿、无退化 |

执行顺序：`tests/test_monitor_pg.cpp` 在 T012/T016/T018 分三段扩展（Monitor → Store 集成 → Resolver/边界），每段完成后 4 核构建并运行通过。

## 阶段与任务映射

| 阶段 | 对应用户故事 / 内容 | 任务（详见 tasks.md） |
| --- | --- | --- |
| Phase 1 Setup | 基线与构建接线确认 | T001–T002 |
| Phase 2 Foundational | 契约冻结 + proto 追加 | T003–T004 |
| Phase 3 | US1 确定性寻址与固定 PGMap | T005–T007 |
| Phase 4 | US2 Monitor 布局/路由/上报 | T008–T012 |
| Phase 5 | US3 Store `DATA/<pgid>` 托管与上报 | T013–T016 |
| Phase 6 | US4 Client 路由解析 | T017–T018 |
| Phase 7 Polish | 回归验收与 014 交接 | T019–T020 |

## 风险与后续交接

| 风险 / 未决点 | 当前处理 |
| --- | --- |
| 每 `(pg, member)` 一个监听端口，端口数 = `pg_count × storage_count` | 固定小集群可用；生成器确定性分配 + `ValidateClusterConfig` 冲突校验；共享端口留后续 Core 演进 |
| Monitor 观测表仅内存 | 重启后无 hint 直到 Store 重报；布局来自配置不丢；不伪造 Leader |
| 同 term 多 LEADER | 确定规则取 `store_id` 字典序最小，可诊断；Client 仍须处理非 Leader 拒绝 |
| 单 PG 启动失败 | 入 `Diagnostics()`；测试覆盖非法端口/地址注入 |
| 014 接入 | 替换占位状态机为 `DataStateMachine`；`WriteChunk` 校验 PG/GroupId/Leader → 本地 `DATA/<pgid>` 提案 → commit+Apply 后应答；Client 用 `PgRouteResolver` 单发；Manifest 新 PG 格式与 Meta `CommitObject` |
| 011 RDMA 对接 | 013 提供成员 `data_endpoint`/`raft_address`；RDMA 地址字段后续按 011 计划扩展，不阻塞 013 |
