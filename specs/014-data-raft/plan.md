# Implementation Plan: Data Raft 写入链路、PG Manifest 与 Client 单发

**Branch**: `014-data-raft` | **Date**: 2026-12-29 | **Spec**: [spec.md](spec.md)
**Input**: Feature specification from `/home/yangjilei/Code/C++/CQUPT_Raft/specs/014-data-raft/spec.md`

## Summary

在 013 已交付的 Monitor/PG 寻址与 `DATA/<pgid>` 占位组之上，不改纯 Raft Core，完成四块：

1. **Data Raft 写入闭环**（US1）：新增 `DataCommand` 二进制命令、`DataStateMachine`（注入 `ChunkStore`，Apply 落盘、快照检查点）、`DataGroupWriteGateway`（Leader 受理/校验/提案/状态映射），替换 `PgGroupHost` 中的占位状态机；Store 的 `WriteChunk` 只在 PG Leader 受理，Raft 提交 + 本地 Apply + `durable` 三条件满足后才成功。
2. **Client 单发上传**（US2）：新增紧凑的 `PgObjectTransfer`（`modules/store/transfer/pg_object_transfer.*`），按 `ChunkID -> ComputePgId -> PgRouteResolver` 找当前 Leader 只发一份 `WriteChunk`，按 `ChunkIndex` 汇总后只发一次 `CommitObject`，替换 `storage_client` 的上传执行入口；旧 `ObjectTransfer` 扇出上传不再被调用。
3. **PG 新格式 Manifest 与双格式读取**（US3）：`proto` 追加 `optional` 字段（`ChunkRef.pg_id`、`ObjectRecord/CommitObjectRequest` 的对象级清单字段）；`metadata_app` 扩展记录、命令编解码、`CommitObject` 结构校验与快照兼容；下载按清单格式分支（旧 `replica_nodes` 原路径保留，新 PG 清单按 `pg_id` 路由到 Leader 读取）。
4. **Data 快照恢复与压缩门禁 + 全量验收**（US4）：`DataStateMachine` 快照含完整 chunk 元数据检查点并核对 `ChunkStore`；不完整/不一致时保存或恢复失败，从而 Core 不压缩 WAL 前缀；4 核回归 014/013/012 并记录证据。

最终可验证：三副本正常上传时每块只发 PG Leader 一份；Chunk 成功前已完成 Raft 提交、本地 Apply 与 `ChunkStore` 持久化；整对象只在 `CommitObject` 应用后可见；新旧清单均可读；`raft_core` 未改动。

**范围外**：015 读写优化（单遍读、并行复制窗口、BufferPool、按偏移并行下载）、011 RDMA 数据通路、动态 PG/迁移、旧扇出代码最终删除（留 015/阶段 8）、旧测试维护。

## Technical Context

**Language/Version**: C++20
**Primary Dependencies**: gRPC, Protobuf, GoogleTest, CMake, standard library；复用 012 `raft_core`（`RaftNode::Propose`/`IStateMachine`/`RaftLimits`/`RaftGroupManager`）与 013 Monitor/Resolver 接口
**Storage**:
- Data 组：012 WAL/HardState/Snapshot（由 `RaftGroupManager` 按 `DATA_<pgid>` 目录派生）；`DataStateMachine` 快照 `PGDS1` 仅存已应用边界 + chunk 元数据检查点，chunk 正文由 `LocalDiskChunkStore` 落盘
- Metadata：沿用现有 Meta Raft 快照文件，新增可选字段（快照版本升级并兼容旧版本）
- Manifest：Proto 追加字段，不新增独立文件
**Testing**: GoogleTest + CTest；新增 `tests/test_data_raft.cpp`（独立文件，不维护旧测试）；014 回归包含 013 的 `test_pg_layout`（8）+ `test_monitor_pg`（22）与 012 的 7 个新测试（62）
**Target Platform**: Linux 为主要验证平台；新增代码平台中立，无平台特定 API
**Project Type**: 分布式对象存储控制面/数据面（Monitor + Metadata + Store + Client）
**Performance Goals**: 不设新吞吐指标；正确性与 SC-001（三副本正常上传有效发送倍数 = 1）为验收
**Constraints**:
- 只使用 4 核：`taskset -c 0-3`、`--parallel 4`、`TMPDIR=<repo>/build/tmp`
- 不改纯 Raft Core（`modules/raft/` 除 `metadata_app/` 外）；`raft_core` 仍只链接 `raft_proto`
- `proto` 仅追加字段且使用 `optional` 表达显式存在性；旧 JSON/旧服务调用兼容
- 旧副本列表清单读取/校验路径保持；不维护旧测试
- 新测试只用独立文件 `tests/test_data_raft.cpp`
**Scale/Scope**: 固定小集群（`storage_nodes >= replica_count`，默认 `pg_count=1`）；`chunk_policy.chunk_size_bytes` 默认 4 MiB，Data 组 `RaftLimits.max_entry_bytes` 配置为 `chunk_size + kDataCommandMaxHeaderBytes`（4096）

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **I. Preserve The Verified Core**: 不改 `modules/raft/core|...` 任何 Core 源码；`RaftNode::Propose` 已同步等待多数派复制、提交、Apply 并返回状态，014 直接复用；012 的 62 项新测试作为回归底线。通过。
- **II. Durability Contract Before Convenience**: 写确认只在“Raft Commit + Apply + ChunkStore durable”三条件全部满足后返回；`DataStateMachine::Apply` 仅在 `WriteChunk` 返回成功且 `durable=true` 时推进边界；快照保存/恢复均核对 `ChunkStore`，不完整检查点不允许 Core 压缩 WAL 前缀。通过。
- **III. Recovery And Consistency First**: 复用 012“快照 + 连续 WAL 后缀重放”；`last_applied_` 不单独作为恢复证据；Apply 失败不推进边界；Follower 只应用已提交条目（由 Core 控制）；重复/旧任期确认由 Core 处理，本 feature 不绕过。通过。
- **IV/V（可观测/跨平台）**: 写响应携带 `pg_id/group_id/log_index/term/durable`；诊断区分网络接收、Raft 提交、本地 Apply 三阶段；不记录 chunk 正文；新代码平台中立。通过。
- **VI. 共用 Raft Core 与组间隔离**: `DATA/<pgid>` 组仍经同一 `RaftGroupManager`；每组独立 `DataStateMachine` 实例/日志/WAL/快照；不共享共识状态。通过。
- **VII. 一致性写入与分阶段确认**: Leader 校验 PG/成员/身份；Follower 拒绝客户端写；Apply 不等待网络/其他副本/Meta；对象可见性仍只由 Meta `CommitObject` 决定。通过。
- **VIII. 模块职责与资源所有权**: 命令/状态机/网关/组托管在 `modules/store/raft/`，服务接入在 `modules/store/node/`，客户端传输编排在 `modules/store/transfer/`，清单业务在 `modules/raft/metadata_app/`；新增源文件加入既有 `storage_modules` / `raft_metadata_app`。通过。
- **IX. 当前 Feature 授权与增量交付**: 改动范围见 project structure；不改 Core、不改旧测试、旧清单读取路径保留；新测试独立文件。通过。

**Post-design re-check**: proto 仅追加 optional 字段；无 Core 依赖变化；Data 快照与 Meta 快照均有前向兼容规则。通过。

## Project Structure

### Documentation (this feature)

```text
specs/014-data-raft/
├── spec.md                             # 功能规格（US1–US4、FR、SC）
├── plan.md                             # 本文件
├── research.md                         # 决策 R1–R8
├── data-model.md                       # 命令/状态机/清单/会话实体与校验规则
├── quickstart.md                       # 4 核构建/测试与冒烟
├── contracts/
│   ├── data-write-api.md               # DataCommand + Gateway + WriteChunk proto 契约
│   ├── data-state-machine-api.md       # DataStateMachine / 快照 PGDS1 / 压缩门禁
│   ├── pg-manifest.md                  # Manifest v2 proto 与校验矩阵
│   └── client-single-flight-api.md     # PgObjectTransfer 上传/下载契约
├── checklists/
│   └── requirements.md                 # spec 质量校验
├── baseline.md                         # 阶段 0 基线/契约冻结/验收（实现时创建）
└── tasks.md                            # /speckit-tasks 输出
```

### Source Code (repository root)

```text
proto/
├── storage_node.proto                  # 追加 WriteChunkRequest.pg_id(optional)、WriteChunkResponse pg_id/group_id/log_index/term/leader_*
├── common.proto                        # 追加 ChunkRef.pg_id(optional)、ObjectRecord manifest_* 字段
└── metadata.proto                      # 追加 CommitObjectRequest manifest_* 字段

modules/store/raft/
├── data_command.h / data_command.cpp             # 新增：DataCommand 编解码（版本化二进制）
├── data_state_machine.h / data_state_machine.cpp # 新增：DataStateMachine（Apply/快照/检查点）
├── data_group_write_gateway.h / .cpp             # 新增：Leader 受理/幂等/Propose 状态映射
├── pg_group_host.h / pg_group_host.cpp           # 扩展：注入 ChunkStore/max_chunk/snapshot 阈值，创建 DataStateMachine，暴露 NodeForPg
└── pg_placeholder_state_machine.h / .cpp         # 保留（013 测试仍引用），不再被 PgGroupHost 使用

modules/store/node/
├── storage_node_service.h / .cpp       # 接入：可选 DataGroupWriteGateway；WriteChunk 走网关并填扩展响应
└── storage_node_client.h / .cpp        # 扩展：解析 WriteChunkResponse 新字段（pg_id/log_index/term/leader hint）

modules/store/transfer/
├── pg_object_transfer.h / .cpp         # 新增：PgObjectTransfer 上传单发 + 下载双格式
├── metadata_transfer_client.h / .cpp   # 扩展：CommitObject/GetObjectManifest/Head 映射 manifest v2 字段
├── storage_transfer_client.h / .cpp    # 扩展：WriteChunk 透传 pg_id、解析 pg_id/group_id/log_index/term/leader hint
└── object_transfer.h                   # 扩展：TransferCommittedChunk/Manifest 增加 pg_id 与 manifest 元数据字段

modules/raft/metadata_app/              # 仅 Metadata 业务层，不触碰纯 Core
├── metadata_records.h                  # 扩展：ChunkRef.pg_id、ObjectRecord manifest_*
├── metadata_command.h / .cpp           # 扩展：命令编解码、ValidateMetadataCommand 清单结构校验
├── metadata_service_impl.cpp           # 接线：CommitObject/Head/List 拷贝新字段
└── metadata_state_machine.cpp          # 扩展：Apply 校验与写入、chunk_ref_index、快照 v3（兼容 v2）

apps/
├── storage_node_app.cpp                # 接线：chunk_store 注入 PgGroupHost，构造 Gateway 注入 Service
└── storage_client.cpp                  # 接线：RunUpload/RunDownload 使用 PgObjectTransfer

tests/
├── test_data_raft.cpp                  # 新增（US1–US4 分阶段扩展）
└── CMakeLists.txt                      # 注册 test_data_raft

CMakeLists.txt                          # storage_modules 新增源文件
AGENTS.md / .specify/feature.json       # SPECKIT 上下文指向 014 plan
```

**Structure Decision**: 沿用既有仓库布局。新增 store 侧源文件加入 `CMakeLists.txt` 的 `RAFT_008_PLANNED_CORE_SOURCES`（`raft_collect_existing_sources` 自动收录）或 `RAFT_STORAGE_MODULE_SOURCES`，随 `storage_modules` 编译；`metadata_app` 改动直接进入既有 `raft_metadata_app` 目标。新测试 `test_data_raft` 链接 `storage_modules` + `raft_metadata_app` + `GTest::gtest_main`，按 `gtest_discover_tests` 注册。

## Complexity Tracking

| Violation / Trade-off | Why Needed | Simpler Alternative Rejected Because |
| --- | --- | --- |
| 新客户端编排 `PgObjectTransfer` 与旧 `ObjectTransfer` 并存（旧上传入口不再被 app 调用） | 旧 `ObjectTransfer` 4400+ 行与扇出语义耦合，直接改造风险高；014 授权不清理旧代码 | 直接改 `ObjectTransfer` 需同时改其计划/校验/多副本状态与测试，改动面与风险远大于新建紧凑模块；旧代码清理留 015/阶段 8 |
| Data 组 `max_entry_bytes = chunk_size + 4 KiB` | 4 MiB 满块编码后略超默认 4 MiB 上限；必须允许满块写 | 改默认 `RaftLimits` 会影响所有组；按组配置是 012 已设计的机制 |
| Flag `pg_id` 使用 proto3 `optional` | 需要区分“未携带”和“PG 0” | scalar 默认 0 无法区分 PG 0 与未填；旧格式兼容也依赖存在性 |
| Meta 快照版本从 v2 升级到 v3，同时读 v2 | 新字段需要持久化；旧快照仍需可恢复 | 只写新字段不改版本会破坏旧快照解析；双版本读取成本低 |

## 详细设计

技术决策详见 `research.md`（R1–R8），契约见 `contracts/`，实体见 `data-model.md`。要点：

### D1 DataCommand 与大小限制（US1）

- 二进制格式：magic `DCMD` + version(1) + type(1=write_chunk) + reserved(2) + 长度前缀字段 + payload 原样字节；固定头 61 字节，头部总长上限 `kDataCommandMaxHeaderBytes = 4096`；payload ≤ `chunk_size`（来自 `ClusterConfig::chunk_policy.chunk_size_bytes`，默认 4 MiB）。
- 解码严格校验 magic/version/type/边界/无尾随字节/字段长度与 payload 长度一致；失败返回错误枚举，不抛异常。
- `PgGroupHost` 为 Data 组设置 `NodeConfig::limits.max_entry_bytes = chunk_size + kDataCommandMaxHeaderBytes`；Core 的 `ResolveRaftGrpcMessageLimitBytes` 自动放宽 Raft gRPC 上限；`storage_node_app` 数据面上限保持 `chunk_size + 1 MiB`。

### D2 DataStateMachine 与写确认（US1/US4）

- 构造注入 `pg_id`、`std::shared_ptr<ChunkStore>`、`max_chunk_bytes`；内部维护 `applied_index/term` 与 `chunk_id -> ChunkCheckpoint{identity, size, checksum, applied_index, applied_term}`。
- `Apply` 解码命令 → 调 `ChunkStore::WriteChunk` → 仅当 `status==kOk && durable`（含 `already_exists=true`）时更新检查点与边界并返回 ok；`kConflict`/IO 错误等返回失败且不改边界。
- `OnInternalEntryApplied` 仅更新边界；`SaveSnapshot` 写 `PGDS1` + 版本 + 边界 + 完整 chunk 检查点（写前逐个 `StatChunk(verify_checksum=true)` 核对，缺失/不符返回失败）；`LoadSnapshot` 解析校验并核对 `ChunkStore`，失败不改边界；旧占位 `PGPH1` 或缺少完整检查点的快照按 `kVersionMismatch`/`kCorruptedData` 拒绝。
- Core 的压缩门禁沿用 012：只有 `SaveSnapshot` 成功且 `GetAppliedBoundary` 与待快照边界一致才压缩 WAL 前缀；本 feature 不修改 Core。

### D3 Leader 受理与 Gateway（US1）

- `DataGroupWriteGateway` 持有 `PgGroupHost*`、`PgLayout`（`pg_count`）、`local_store_id`、`max_chunk_bytes`：
  1. 校验 `chunk_id` 合法、计算 `pg_id = ComputePgId(chunk_id, pg_count)`；若请求带 `pg_id`，必须与计算值及本地组一致。
  2. 取本地 `DATA/<pgid>` 组节点；不存在/非成员 → NOT_FOUND/INVALID_ARGUMENT；`GetStatusSnapshot().role != leader` → `kNotLeader` 并填 `leader_store_id/leader_endpoint`（从 `leader_id` 在 PG 成员表反查）。
  3. 校验 payload 非空、`expected_size`/摘要算法通过 `ChunkStore` 规则（先用 `ChunkStore` 的既有校验逻辑/`VerifyChunkChecksum`）。
  4. 幂等快速路径：`DataStateMachine::FindChunk(chunk_id)`；同 size/checksum → 直接成功 `already_exists=true`（带记录中的 `log_index/term`、`durable=true`）；内容不同 → CONFLICT。
  5. 编码 `DataCommand` 并 `RaftNode::Propose(command)`；映射 `ProposeStatus`：`kOk→kOk`、`kNotLeader→kNotLeader`（带 hint）、`kInvalidCommand→kInvalidArgument`、`kApplyFailed→CONFLICT/IO_ERROR`（按 Apply 失败信息/可判断状态）、`kTimeout→kTimeout`、`kOverloaded→kOverloaded`、其余→`kNodeUnavailable`。
  6. 响应填 `pg_id/group_id/log_index/term/durable=true/already_exists`。
- `StorageNodeService` 构造追加可选 `std::shared_ptr<DataGroupWriteGateway>`；配置了网关时 `WriteChunk` 走网关，未配置时保留既有直写路径（旧单测/旧调用编译与行为不变，`storage_node_app` 始终注入网关）。

### D4 Manifest v2 与 Meta 校验（US3）

- `proto/common.proto`: `ChunkRef` 追加 `optional uint32 pg_id = 6;`；`ObjectRecord` 追加 `optional uint32 manifest_version = 12; optional uint64 chunk_size = 13; optional uint32 hash_version = 14; optional uint64 map_epoch = 15;`。
- `proto/metadata.proto`: `CommitObjectRequest` 追加同 4 个 object-level 字段（10–13）。
- 识别规则：`manifest_version == 1` 为新 PG 格式，要求对象级 4 字段齐全、每个 `ChunkRef` 设置 `pg_id`（可为 0）、不要求 `replica_nodes`；未设置 `manifest_version` 为 legacy，要求 `replica_nodes` 非空（沿用旧规则），忽略新字段。
- `metadata_records`/`metadata_command`: 文本命令追加可选 key（`target_chunk_N_pg_id`、`target_manifest_version`、`target_chunk_size`、`target_hash_version`、`target_map_epoch`）；缺 key 即 legacy；快照 v3 写入可选字段，读取兼容 v2（缺失字段按 legacy/nullopt）。
- `ValidateMetadataCommand` 与状态机 `Apply`：补齐缺块/非连续/重复 `chunk_index`/重复 `chunk_id`/偏移重叠或越界/`chunk_id` 与 `object_id/version/chunk_index` 不一致/尺寸求和≠对象大小/摘要格式非法/非法 v2 字段/legacy 空 `replica_nodes`；状态机额外核对 `object_id/version` 与 PENDING 记录一致；拒绝时不发布对象。
- `MetadataServiceImpl`：CommitObject/Head/List 把新字段在 proto 与业务记录间透传。

### D5 Client 单发上传与双格式下载（US2/US3）

- 新增 `modules/store/transfer/pg_object_transfer.h/.cpp`：
  - `PgObjectTransfer(view_client, metadata_client_seed, storage_client, config)`；
  - 上传：`CreateWritePlan`（沿用 Meta 创建 PENDING 对象与 `object_id/version/chunk_size`）→ 按 `chunk_size`（请求/config）读源文件并逐块算摘要 → 每块 `ComputePgId` + `ResolveRouteByChunkId` → `StorageTransferClient::WriteChunk` 到 `target.data_endpoint`（带 `pg_id`、同 `request_id`/identity 重试）→ 收集成功块按 `ChunkIndex` 排序 → 组装 v2 清单（`manifest_version=1`、`chunk_size` 来自请求、`hash_version`/`map_epoch` 来自 `GetLayout`、每块 `pg_id`）→ 一次 `CommitObject`；空对象零数据日志、空清单提交。
  - 路由/写状态处理：`kNoLeader/kTransportError` 重查/退避；`kNotFound/kInvalidResponse` 失败并诊断；写返回 `kNotLeader` 使用响应 hint 或重查路由重试同一 `request_id`；绝不让 `members[0]` 当 Leader、绝不扇出。
  - 下载：`GetObjectManifest`；若为 legacy 清单，按 `replica_nodes` 经既有 `GetClusterView` 节点表寻址；若为 v2 PG 清单，每块按 `pg_id` 经 `ResolveRouteByPgId` 找 Leader 的 `data_endpoint` 读取；`NotFound`/`kNoLeader` 重查重试，不回落 member[0]；校验每块长度/摘要，全部成功后原子重命名发布目标文件。
  - 状态码复用 `ObjectTransferStatusCode`/新增必要的 `kNoLeader` 映射到 `kDiscoveryUnavailable` 或 `kStorageRejected`（在契约中固定）。
- `apps/storage_client.cpp`: `RunUpload`/`RunDownload` 改用 `PgObjectTransfer`；旧 `ObjectTransfer` 类保留但不再由 app 调用。
- `metadata_transfer_client`: `MetadataTransferCommitObjectRequest`/`TransferCommittedChunk`/`TransferCommittedManifest` 增加 `pg_id` 与对象级清单字段，并在 `CommitObject`/`GetObjectManifest`/`HeadObject` 映射中传递。

### D6 边界与兼容

- 不改 `modules/raft/` 除 `metadata_app/` 外的任何文件；不改 `raft_core` 依赖。
- `proto` 仅追加字段；旧 JSON 配置可加载；旧 manifest 快照/读取路径保持。
- 若实现中发现 Core 缺陷，记录到 baseline 风险，不在 014 顺手改 Core。

## 测试方案与验收映射

| 需求/故事 | 测试文件与用例 | 验证点 |
| --- | --- | --- |
| US1 / FR-001~006 / SC-002, SC-004 | `tests/test_data_raft.cpp`（US1 子集） | DataCommand 编解码/非法输入/满块；DataStateMachine Apply 落盘/失败不推进；网关 Leader 受理、Follower/非成员/错 PG/坏摘要拒绝、幂等与 CONFLICT；3 组真实 `PgGroupHost` + Monitor + `StorageNodeService` 环回：Leader 写成功三副本 ChunkStore 落盘、Follower 无数据且未提交不写、双 PG 同索引隔离 |
| US2 / FR-007~008 / SC-001, SC-003, SC-005 | `tests/test_data_raft.cpp`（US2 子集） | 3 Store + Monitor + Metadata 环回：10 MiB（4/4/2）每块 WriteChunk 调用次数=1 且目标是 Leader；乱序完成按索引提交一次；无 Leader/换主重试复用 request_id 成功不扇出、不取 members[0]；0/1 字节/4 MiB±1/满块校验；上传后未 Commit 不可见，Commit 后可见；Commit 失败不可见 |
| US3 / FR-009~012 / SC-005, SC-006 | `tests/test_data_raft.cpp`（US3 子集） | 新旧 manifest proto/命令/快照往返；PG0 与 PG>0 识别；缺块/重复/重叠/非连续/错版本/非法 PG 字段/legacy 空副本拒绝；legacy 对象读/下载不退化；v2 对象按 pg_id 路由 Leader 读取（含未应用/缺块返回可重试失败）；坏块/坏摘要不发布；旧 Meta 快照兼容 |
| US4 / FR-013~015 / SC-007, SC-008 | `tests/test_data_raft.cpp`（US4 子集） | Data 快照保存/恢复/重启续放；ChunkStore 缺失或摘要不符时 Save/Load 失败且 WAL 前缀不压缩；不完整/旧 PGPH1 快照拒绝；Data 路径 grep 边界守护（Core 无业务符号、`raft_core` 依赖不变）；全量 4 核回归 |
| 回归 / SC-008 | 013 `test_pg_layout`（8）+ `test_monitor_pg`（22）+ 012 的 7 个新测试（62） | 全绿、无退化；app 目标可构建 |

执行顺序：`tests/test_data_raft.cpp` 在 T005/T012/T016/T021 分阶段扩展。

## 阶段与任务映射

| 阶段 | 对应用户故事 / 内容 | 任务（详见 tasks.md） |
| --- | --- | --- |
| Phase 1 Setup | 基线与构建/测试接线确认 | T001–T002 |
| Phase 2 Foundational | 契约冻结 + proto 追加 | T003–T004 |
| Phase 3 | US1 Store 侧 Data Raft 写入闭环 | T005–T011 |
| Phase 4 | US2 Client 单发上传与提交可见性 | T012–T015 |
| Phase 5 | US3 PG Manifest v2 与双格式读取 | T016–T020 |
| Phase 6 | US4 Data 快照恢复、压缩门禁 | T021–T022 |
| Phase 7 Polish | 全量回归验收与 015/RDMA 交接 | T023–T024 |

## 风险与后续交接

| 风险 / 未决点 | 当前处理 |
| --- | --- |
| Data 组按 PG 独立监听端口（013 现状），端口数 = `pg_count × storage_count` | 沿用 013；不扩范围；共享端口留 Core 演进 |
| Meta 快照版本升级 | v3 写入新字段，读取兼容 v2；`test_data_raft` 覆盖旧快照加载 |
| 旧 `ObjectTransfer` 与新 `PgObjectTransfer` 并存 | app 切到新路径；旧类保留到 015/阶段 8 清理，不维护旧测试 |
| Data 快照核对需要读 ChunkStore 校验 | `SaveSnapshot`/`LoadSnapshot` 用 `StatChunk(verify_checksum=true)`；仅快照/恢复边界触发，非每写路径 |
| 满块 4 MiB 写 | Data 组 limits 按组加 4 KiB 头空间；测试覆盖 4 MiB 与 4 MiB±1 |
| 015 读写优化 | 复用 `PgObjectTransfer` 的入口/状态与 `DataCommand`/写响应字段；015 改调度与 BufferPool，不改确认规则 |
| 011 RDMA 复制 | 复用 `data_endpoint`/`raft_address` 与 `DataGroupWriteGateway` 的写入口；本 feature 不验证硬件通路 |
