---
description: "Task list for 014 Data Raft write path, PG manifest and client single-flight feature"
---

# Tasks: Data Raft 写入链路、PG Manifest 与 Client 单发

**Input**: Design documents from `/specs/014-data-raft/`
**Prerequisites**: plan.md (required), spec.md (required for user stories), research.md, data-model.md, contracts/, quickstart.md

**Tests**: 测试为**必做项**（spec FR 显式要求验收与回归；项目约定新测试独立文件、不维护旧测试）。

**Organization**: 任务按用户故事（US1–US4）分组，每个故事可独立实现、独立测试。

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: Which user story this task belongs to (e.g., US1, US2, US3, US4)
- 所有任务都必须带精确文件路径；括号内为对应需求/验收编号。

## Path Conventions

- 仓库根：`/home/yangjilei/Code/C++/CQUPT_Raft`
- 业务模块：`modules/store/raft/`、`modules/store/node/`、`modules/store/transfer/`、`modules/raft/metadata_app/`
- 协议：`proto/storage_node.proto`、`proto/common.proto`、`proto/metadata.proto`
- 入口：`apps/storage_node_app.cpp`、`apps/storage_client.cpp`
- 测试：`tests/test_data_raft.cpp`；构建：`CMakeLists.txt`、`tests/CMakeLists.txt`
- 规格产物：`specs/014-data-raft/`
- 编译约束：`TMPDIR=<repo>/build/tmp taskset -c 0-3 cmake --build build --target ... --parallel 4`

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: 建立 014 基线与构建/测试接线认知；不改变任何业务行为。

- [X] T001 Create `specs/014-data-raft/baseline.md`: 记录 013 已交付现状（`ComputePgId`/`PgLayout`/`PgDirectory`/`PgRouteResolver`/`PgGroupHost`/`PgPlaceholderStateMachine`、Monitor 3 RPC、Store 组上报）、当前 `StorageNodeService::WriteChunk` 直写 `ChunkStore` 行为、`ObjectTransfer` 按 `selected_replica_nodes` 扇出的上传/下载路径、`MetadataStateMachine`/`MetadataCommand` 现有 `ChunkRef/ObjectRecord` 字段与允许宽松校验的现状、`RaftNode::Propose` 同步等待语义、`RaftLimits` 默认值（`max_entry_bytes=4 MiB`）、`ResolveRaftGrpcMessageLimitBytes` 与 `storage_node_app` gRPC 上限、`LocalDiskChunkStore` durable/幂等/冲突语义、4 核构建/测试命令、013（8+22）与 012（62）回归基线、以及“绝不改变”清单（纯 Raft Core、`raft_core` 仅链 `raft_proto`、legacy manifest 读取、旧 JSON 配置、旧测试不维护）（FR-001, FR-015, SC-008）
- [X] T002 [P] Confirm build and test wiring in `CMakeLists.txt` and `tests/CMakeLists.txt`: 确认新增 store 侧源文件加入 `RAFT_008_PLANNED_CORE_SOURCES`（经 `raft_collect_existing_sources` 过滤）或 `RAFT_STORAGE_MODULE_SOURCES` 后随 `storage_modules` 编译；`raft_metadata_app` 既有目标负责 `modules/raft/metadata_app/`；新测试目标 `test_data_raft` 链接 `storage_modules` + `raft_metadata_app` + `GTest::gtest_main` 的注册与 `gtest_discover_tests` 写法；确认 `raft_core` 依赖列表不变（FR-015, SC-008）

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: 冻结跨故事契约并追加 Proto；所有用户故事依赖这些契约。

**⚠️ CRITICAL**: No user story work can begin until this phase is complete

- [X] T003 Freeze and record contracts in `specs/014-data-raft/baseline.md`（契约节），对照 `spec.md` / `plan.md` / `research.md` / `contracts/`：冻结 `DataCommand` 二进制布局与 `kDataCommandMaxHeaderBytes=4096`/满块上限、Data 组 `RaftLimits` 规则、`StorageNodeStatusCode::kNotLeader` 新枚举与 `WriteChunkResponse` 字段编号（`pg_id=7,group_id=8,log_index=9,term=10,leader_store_id=11,leader_endpoint=12`）、`WriteChunkRequest.pg_id=13`（optional）、Manifest v2 判别（`manifest_version=1` + 4 对象字段 + 每块 `pg_id`，PG 0 合法）与 legacy 规则、Meta 校验矩阵、`DataStateMachine` 快照 `PGDS1` 格式与压缩门禁、Client `PgObjectTransfer` 状态映射与重试规则（FR-001~FR-015）
- [X] T004 Extend `proto/storage_node.proto`, `proto/common.proto`, `proto/metadata.proto`: 仅追加字段——`StorageNodeStatusCode` 追加 `STORAGE_NODE_STATUS_CODE_NOT_LEADER = 16`；`WriteChunkRequest` 追加 `optional uint32 pg_id = 13`；`WriteChunkResponse` 追加 `uint32 pg_id = 7; string group_id = 8; uint64 log_index = 9; uint64 term = 10; string leader_store_id = 11; string leader_endpoint = 12`；`ChunkRef` 追加 `optional uint32 pg_id = 6`；`ObjectRecord` 追加 `optional uint32 manifest_version = 12; optional uint64 chunk_size = 13; optional uint32 hash_version = 14; optional uint64 map_epoch = 15`；`CommitObjectRequest` 追加 `optional uint32 manifest_version = 10; optional uint64 chunk_size = 11; optional uint32 hash_version = 12; optional uint64 map_epoch = 13`；既有字段/编号/语义不变，重新生成 proto 后既有目标可编译（FR-002, FR-004, FR-009, SC-005, SC-006）

**Checkpoint**: 契约与 proto 就绪 — US1–US4 可以开始。

---

## Phase 3: User Story 1 - Store 侧 Data Raft 写入闭环 (Priority: P1) 🎯 MVP

**Goal**: `DATA/<pgid>` 组使用真实 `DataStateMachine`；Store `WriteChunk` 只在 PG Leader 受理，经本地组 Raft 提交 + Apply + `ChunkStore` durable 后成功；Follower/非成员/错 PG/坏摘要全部拒绝且不写盘。

**Independent Test**: `test_data_raft` 的 US1 子集：`DataCommand` 编解码与 `DataStateMachine` 单元；3 个真实 `PgGroupHost` + Monitor + `StorageNodeService` 环回：Leader 写成功且三副本落盘、Follower NOT_LEADER 不写、非成员/错 PG/坏摘要拒绝、幂等/CONFLICT、双 PG 隔离。

### Tests for User Story 1 ⚠️

- [ ] T005 [US1] Create `tests/test_data_raft.cpp` and register target `test_data_raft` in `tests/CMakeLists.txt` with the US1 test subset: `DataCommand` 合法往返（含 4 MiB 满块、任意二进制 payload、PG0 无关）/截断/坏 magic/未知版本/未知类型/尾随字节/identity 不一致/超 `max_chunk_bytes` 拒绝；`DataStateMachine` Apply 落盘成功/失败不推进边界/重复写幂等/CONFLICT/`OnInternalEntryApplied` 只推进边界；`PgGroupHost` 3 节点真实组（临时目录 `LocalDiskChunkStore`、低选举超时）+ Monitor：Leader 写成功响应含 `pg_id/group_id/log_index/term/durable=true` 且三副本 ChunkStore 最终有该块；Follower 写返回 NOT_LEADER 且不产生业务日志/不写盘；非成员/未知 PG/`pg_id` 与 `ComputePgId` 不符/空 payload/坏摘要/超长拒绝；同内容重复写 `already_exists=true`、不同内容 CONFLICT；双 PG 同 Store 同索引互不串组；`StorageNodeService` 未注入 gateway 时旧直写行为保留（FR-001~FR-006, SC-002, SC-004）

### Implementation for User Story 1

- [ ] T006 [US1] Create `modules/store/raft/data_command.h` and `modules/store/raft/data_command.cpp`, and add them to `CMakeLists.txt` (`storage_modules`): 实现 `DataCommandType`、常量（`kDataCommandEncodingVersion=1`、`kDataCommandMaxHeaderBytes=4096`、`kDataCommandMaxRequestIdBytes=128`、`kDataCommandMaxChecksumValueBytes=128`）、`DataCommand`、`DataCommandDecodeStatus`、`EncodeDataCommand`/`DecodeDataCommand`/`ToString`，严格按 `contracts/data-write-api.md` §1 与 `data-model.md` §1 校验（magic `DCMD`、小端、长度上限、identity 与独立字段一致、无尾随字节、不解码为文本），返回明确错误枚举（FR-002, FR-005, SC-003）
- [ ] T007 [US1] Create `modules/store/raft/data_state_machine.h` and `modules/store/raft/data_state_machine.cpp`, and add them to `CMakeLists.txt` (`storage_modules`): 实现 `DataChunkCheckpoint`、`DataStateMachine`（`IStateMachine`）：Apply 解码→校验→`ChunkStore::WriteChunk`→仅 `status==kOk && durable` 才更新检查点/边界，失败不改边界并计数；`OnInternalEntryApplied` 只更新边界；`SaveSnapshot`/`LoadSnapshot` 实现 `PGDS1` 格式、检查点完整性与 `ChunkStore::StatChunk(verify_checksum=true)` 核对、失败不改内存、成功原子替换；`GetAppliedBoundary` 返回内存边界；诊断 `FindChunk/ChunkCount/ApplyFailureCount/PgId`（FR-001, FR-006, FR-013, SC-004, SC-007）
- [ ] T008 [US1] Extend `modules/store/raft/pg_group_host.h` and `modules/store/raft/pg_group_host.cpp`: `PgGroupHostOptions` 追加 `std::shared_ptr<ChunkStore> chunk_store`、`std::size_t max_chunk_bytes{4 MiB}`、`std::uint64_t snapshot_log_threshold{30}`；构造组时 `NodeConfig::limits.max_entry_bytes = max_chunk_bytes + kDataCommandMaxHeaderBytes`、`snapshot_config.log_threshold = snapshot_log_threshold`，`state_machine = DataStateMachine(pg_id, chunk_store, max_chunk_bytes)`；`chunk_store==nullptr` 时记诊断跳过该 PG；新增 `NodeForPg(pg_id) -> shared_ptr<RaftNode>` 与 `StateMachineForPg(pg_id) -> DataStateMachine*`（未知/停止返回空，绝不回落其他组）；保留 `GroupIdForPg`/`Start`/`Stop`/`LocalStatuses`/`Diagnostics` 既有行为与 `PgPlaceholderStateMachine` 文件（013 测试仍引用）（FR-001, FR-002, FR-006, SC-007）
- [ ] T009 [US1] Create `modules/store/raft/data_group_write_gateway.h` and `modules/store/raft/data_group_write_gateway.cpp`, and add them to `CMakeLists.txt` (`storage_modules`): 实现 `DataWriteOutcome` 与 `DataGroupWriteGateway`（构造 `PgGroupHost* layout local_store_id max_chunk_bytes`；`WriteChunk(WriteChunkRequest, optional<uint32_t> request_pg_id)`）：按 `data-model.md` §3.2 校验顺序执行（`ValidateChunkId`/`ComputePgId`/request `pg_id` 一致/本地成员/Leader 角色非 Leader 带成员表反查 hint/空 payload 与超长/期望大小与摘要规则）、幂等检查点快速路径（同内容 `already_exists=true`，不同内容 CONFLICT）、编码 `DataCommand` 调 `NodeForPg(pg_id)->Propose(Command{payload})`、按 `data-model.md` §3.3 映射 `ProposeStatus` 到 `StorageNodeStatusCode`（`kNotLeader` 新枚举）、填 `pg_id/group_id(GroupIdToString)/log_index/term/size/checksum/durable`；不在网关直接写 `ChunkStore`（FR-003~FR-006, FR-014, SC-001, SC-002, SC-004）
- [ ] T010 [US1] Extend `modules/store/node/storage_node_service.h`, `modules/store/node/storage_node_service.cpp`, `modules/store/node/storage_node_client.h`, `modules/store/node/storage_node_client.cpp`, `modules/store/common/store_types.h/.cpp`, `modules/store/transfer/storage_transfer_client.h/.cpp`: `StorageNodeStatusCode` 追加 `kNotLeader = 15` 并更新 `ToString`/`IsRetriableStatus`/proto 双向映射；`StorageNodeService` 构造追加可选 `std::shared_ptr<DataGroupWriteGateway>`（默认空保持旧调用方/旧直写路径）；注入时 `WriteChunk` 走网关，把 `DataWriteOutcome` 映射填入 `summary/size/checksum/state/durable/already_exists/pg_id/group_id/log_index/term/leader_store_id/leader_endpoint`；`StorageNodeClient`/`StorageTransferWriteResult` 解析并暴露新字段；`StorageTransferWriteRequest`/`StorageTransferClient::WriteChunk` 透传 optional `pg_id`（FR-003~FR-005, FR-014, SC-001, SC-004）
- [ ] T011 [US1] Wire `apps/storage_node_app.cpp`: 将已创建的 `chunk_store` 与 `cluster_policy.chunk_size_bytes`（缺省 4 MiB）传入 `PgGroupHostOptions`；在 `PgGroupHost::Start()` 后构造 `DataGroupWriteGateway`（`&pg_host`、`pg_layout`、`node_id`、chunk size）并注入 `StorageNodeService`；保持既有心跳/上报/退出顺序（退出先 `pg_host.Stop()` 再 `server->Shutdown()`）与 gRPC 消息上限；确认 `storage_node_app` 可构建（FR-001~FR-004, FR-015, SC-008）

**Checkpoint**: `test_data_raft` US1 子集在 4 核下通过；`storage_node_app` 可构建；US1 独立可验收。

---

## Phase 4: User Story 2 - Client 单发上传与整对象提交可见性 (Priority: P2)

**Goal**: Client 每个 Chunk 只向 PG 当前 Leader 发送一份 `WriteChunk`；按 `ChunkIndex` 汇总乱序确认后只调用一次 `CommitObject`；对象可见性仍只由 Meta 决定。

**Independent Test**: `test_data_raft` 的 US2 子集：3 Store + Monitor + Metadata 环回上传 10 MiB，`write_chunk_attempts` = 块数且每块目标为 Leader；Commit 前不可见、Commit 后可见；换主/无 Leader 重试成功不扇出。

### Tests for User Story 2 ⚠️

- [ ] T012 [US2] Extend `tests/test_data_raft.cpp` with the US2 test subset: 3 个真实 Store（`PgGroupHost`+`StorageNodeService`）、1 个 Monitor（`ViewNodeServiceImpl`+`PgDirectory`）、1 个 `MetadataNode` 环回集成 + 1 次 `CreateBucket`；通过 `PgObjectTransfer::Upload` 上传 10 MiB（4/4/2 MiB）并断言每块 `write_chunk_attempts` 等价值/调用记录恰为每个 Chunk 1 次且目标为当前 Leader、`commit_attempts==1`；用测试包装 `MetadataTransferClient` 记录调用次数与顺序（允许乱序完成但提交清单按 `ChunkIndex` 升序，偏移/长度/摘要正确）；上传后未 Commit 时 `HeadObject`/`ListObjects` 不可见，提交后可见；无 Leader/停 Leader 换主场景按状态重查/提示重试成功（复用同一 `request_id`、不产生重复块、不取 `members[0]`、不扇出）；0/1 字节、4 MiB−1、4 MiB、4 MiB+1、10 MiB 任意二进制（含 `\0`/非 UTF-8）逐字节一致检查；Meta `CommitObject` 失败时不可见且返回失败；空对象零数据日志、空清单提交一次（FR-007, FR-008, FR-011, SC-001, SC-003, SC-005）
  > 依赖 T009/T010/T011/T013/T014/T015 的完成；测试可先写断言后补齐实现。

### Implementation for User Story 2

- [ ] T013 [US2] Extend `modules/store/transfer/object_transfer.h`, `modules/store/transfer/metadata_transfer_client.h`, `modules/store/transfer/metadata_transfer_client.cpp`: `TransferCommittedChunk` 追加 `std::optional<std::uint32_t> pg_id`；`TransferCommittedManifest` 追加 `std::optional<std::uint32_t> manifest_version`、`std::optional<std::uint64_t> chunk_size`、`std::optional<std::uint32_t> hash_version`、`std::optional<std::uint64_t> map_epoch`；`MetadataTransferCommitObjectRequest` 追加同 4 字段；`CommitObject` 映射设置 proto 新 optional 字段（含每块 `pg_id`）；`GetObjectManifest`/`HeadObject` 映射读出 proto 新字段（未设置保持 nullopt）；`ValidateCommitObjectRequest` 允许空块仅当 size==0，不因新字段缺失拒绝 legacy；`ValidateGetObjectManifest`/清单映射兼容 v2（每块可无 `replica_nodes` 而有 `pg_id`）（FR-009, FR-011, SC-005, SC-006）
- [ ] T014 [US2] Create `modules/store/transfer/pg_object_transfer.h` and `modules/store/transfer/pg_object_transfer.cpp` (upload part), and add them to `CMakeLists.txt` (`storage_modules`): 按 `contracts/client-single-flight-api.md` §1–§3 实现 `PgObjectTransferConfig`、`PgUploadRequest`、`PgUploadResult`、`PgObjectTransfer` 构造与 `Upload`：`GetLayout` 校验 `hash_version/chunk_size`；`CreateWritePlan` 创建 PENDING 对象；bounded 逐块读源文件与 SHA256；`MakeChunkId`/`ComputePgId`/`ResolveRouteByChunkId` 找 Leader；`StorageTransferClient::WriteChunk` 带 `pg_id` 与固定 `chunk_request_id`，处理 `kNotLeader`（hint 校验归属或重查）、`kNoLeader`/`kTransportError` 退避重查、可重试状态重试，禁止 `members[0]`/扇出；按 `chunk_index` 收集确认（允许乱序）后组装 v2 清单并调用一次 `CommitObject`；空对象直接空清单提交；统计 `write_chunk_attempts/write_chunk_retries/commit_attempts`；不记录 payload（FR-007, FR-008, FR-011, FR-012, FR-014, SC-001, SC-003, SC-005）
- [ ] T015 [US2] Wire `apps/storage_client.cpp` (`RunUpload`): 构造 `PgObjectTransfer(CreateViewClient(config), CreateMetadataClientSeed(config), CreateGrpcStorageTransferClient(MakeStorageTransferClientConfig(config)), config)` 并调用 `Upload`；`chunk_size = config.chunk_size`、`cluster_id/bucket/object_key/object_id/etag/source_path/request_id` 映射；成功判定仅 `result.ok() && result.committed`；输出沿用 `upload OK/FAILED` 与 `PrintDiagnostics`，追加 `write_chunk_attempts/write_chunk_retries/commit_attempts` 诊断；确认 `storage_client` 可构建（FR-007, FR-008, SC-001, SC-008）

**Checkpoint**: `test_data_raft` US2 子集在 4 核下通过；`storage_client` 上传走单发路径；US2 独立可验收。

---

## Phase 5: User Story 3 - PG Manifest v2 与双格式读取 (Priority: P3)

**Goal**: Manifest 支持旧副本列表与 PG 新格式（显式 optional 字段、PG 0 合法），Meta 完整校验清单结构并保持旧对象可读；下载按格式分支（legacy 按 `replica_nodes`，v2 按 `pg_id` 路由 Leader 读取）。

**Independent Test**: `test_data_raft` 的 US3 子集：新旧 manifest 往返/校验矩阵/PG0；legacy 与 v2 对象环回下载；Leader 未应用时读失败；坏摘要不发布。

### Tests for User Story 3 ⚠️

- [ ] T016 [US3] Extend `tests/test_data_raft.cpp` with the US3 test subset: proto/命令文本/Meta 快照 v3 与 v2 往返断言（legacy 字段逐字段相等且 `has_*==false`；v2 字段齐全；`pg_id=0` 保持 `has_pg_id()==true && pg_id()==0`）；`ValidateMetadataCommand` 校验矩阵（缺块/非连续/重复 chunk_index/重复 chunk_id/偏移重叠或越界/`chunk_id` 与对象版本索引不一致/尺寸求和不符/坏 checksum/错误 manifest_version/缺少或非法对象级字段/v2 块缺 `pg_id`/legacy 空 `replica_nodes`）全部拒绝；Apply 层对象非 PENDING/`object_id` 或 `version` 不一致/大小不一致拒绝且不发布；legacy 对象（手动构造 `ChunkRef{replica_nodes}`）下载不退化；v2 对象（PG0 与 PG>0）上传后经 `PgObjectTransfer::Download` 按 `pg_id` 路由 Leader 读取成功并逐字节一致；Leader 未应用/ChunkStore 缺块返回可重试失败不伪造成功；坏块/坏摘要不发布目标文件；旧 v2 Meta 快照可加载并读 legacy 对象（FR-009~FR-012, SC-005, SC-006）

### Implementation for User Story 3

- [ ] T017 [US3] Extend `modules/raft/metadata_app/metadata_records.h`, `modules/raft/metadata_app/metadata_command.h`, `modules/raft/metadata_app/metadata_command.cpp`: `ChunkRef` 追加 `std::optional<std::uint32_t> pg_id` 与 `HasPgId`；`ObjectRecord` 追加 4 个 `std::optional` 字段；文本命令 `AppendChunkFields`/`ParseChunkList` 与对象字段/`kCommitObject` 分支读写 `target_chunk_N_pg_id`、`target_manifest_version`、`target_chunk_size`、`target_hash_version`、`target_map_epoch`（缺失即 nullopt，非法数字拒绝）；命令相等/指纹/序列化函数纳入新字段；`ValidateMetadataCommand` 的 `kCommitObject` 分支按 `contracts/pg-manifest.md` §3 校验矩阵 V1–V9 实现结构校验（连续性、重复、身份解析一致、偏移连续/无重叠/总和、SHA256 格式、legacy 副本非空、v2 字段完整与每块 `pg_id`）（FR-009, FR-010, SC-005, SC-006）
- [ ] T018 [US3] Extend `modules/raft/metadata_app/metadata_state_machine.cpp` and `modules/raft/metadata_app/metadata_service_impl.cpp`: Apply `kCommitObject` 校验 PENDING 对象存在/bucket 活跃/`object_id` 与 `version` 一致/对象大小一致（V10–V12），通过后写入 `chunks` 与 4 个 manifest optional 字段到 `ObjectRecord`、更新 `chunk_ref_index_`（含 `pg_id`）；快照版本 2→3，`WriteChunkRef/ReadChunkRef/WriteObjectRecord/ReadObjectRecord` 读写新 optional 字段，`LoadSnapshot` 接受 v2（新字段 nullopt）与 v3 并在恢复校验中按 legacy/v2 规则校验；`MakeCommitObjectCommand` 拷贝 `CommitObjectRequest` 新字段与每块 `pg_id`，`CreateObject/CommitObject/HeadObject/ListObjects` 响应透传 `ObjectRecord`/`ChunkRef` 新字段（legacy 不设置 optional）；`Abort/Delete/墓碑/幂等` 既有语义不变（FR-009~FR-011, SC-005, SC-006）
- [ ] T019 [US3] Extend `modules/store/transfer/pg_object_transfer.h` and `modules/store/transfer/pg_object_transfer.cpp` (download part): 按 `contracts/client-single-flight-api.md` §4 实现 `PgDownloadRequest`/`PgDownloadResult`/`Download`：`GetObjectManifest`（require_committed_visible）；按 `manifest_version` 分支校验（legacy 副本非空/偏移连续/size 求和；v2 对象级字段合法/每块 `pg_id` 存在/偏移摘要一致）；legacy 用 `GetClusterView` 节点表按 `replica_nodes` 顺序读取（可重试尝试下一副本）；v2 每块 `ResolveRouteByPgId` 找 Leader `data_endpoint` 只读该 Leader，`kNoLeader/kTransportError/kNotFound` 退避重查有界、`kNotLeader` 用 hint 或重查，禁止回落 `members[0]`/非 Leader/伪造成功；临时文件按偏移写入、逐块长度/摘要校验、对象级校验通过后 `rename` 发布（冲突返回 `kConflict`、失败清理临时文件）；统计 `read_chunk_attempts`（FR-012, SC-006）
- [ ] T020 [US3] Wire `apps/storage_client.cpp` (`RunDownload`): 改用 `PgObjectTransfer::Download`；`destination_path`、`version`、`concurrency`（014 单流/忽略并发优化）、`cluster_id/bucket/object_key/object_id/request_id` 映射；成功判定仅 `result.ok() && result.checksum_verified`；输出沿用 `download OK/FAILED` 与 `PrintDiagnostics`；确认 `storage_client` 可构建（FR-012, FR-015, SC-006, SC-008）

**Checkpoint**: `test_data_raft` US3 子集在 4 核下通过；新旧清单对象均可读；US3 独立可验收。

---

## Phase 6: User Story 4 - Data 快照恢复、压缩门禁与边界守护 (Priority: P4)

**Goal**: Data 组写入后快照保存、重启恢复与连续 WAL 后缀衔接；检查点不完整/ChunkStore 不一致时拒绝快照从而不压缩 WAL 前缀；边界守护与全量回归。

**Independent Test**: `test_data_raft` 的 US4 子集：Data 组写入→快照→关闭/重启→恢复后 ChunkStore 与日志一致；缺块/摘要不符/不完整检查点时 Save/Load 失败且 WAL 首索引未前移；边界 grep 断言。

### Tests for User Story 4 ⚠️

- [ ] T021 [US4] Extend `tests/test_data_raft.cpp` with the US4 test subset: Data 组 3 副本写入若干块并用手动/低阈值触发快照后关闭、重新启动同一目录的真实组，断言从最新快照 + WAL 后缀恢复、已应用边界推进、ChunkStore 数据一致且可继续写新块；向 `DataStateMachine::SaveSnapshot` 场景注入 ChunkStore 缺块/摘要不符（用临时 ChunkStore 删除或替换策略）断言返回失败；`LoadSnapshot` 对缺失块/坏 trailer/截断/尾随字节返回失败且不改内存边界；手工构造合法 `PGDS1` 但 `applied_index>0 && chunk_count==0` 的“只有边界”快照断言 Save/Load 拒绝；旧占位 `PGPH1` 快照断言拒绝；真实的 `RaftNode` 快照失败场景断言 WAL 前缀未被压缩（对比失败前后首日志/WAL 文件/快照元数据边界）；`OnInternalEntryApplied` 不写 ChunkStore；边界守护：grep `modules/raft` 除 `metadata_app` 外无 `DataCommand|DataStateMachine|DataGroupWriteGateway|PgGroupHost|pg_id` 业务符号，`raft_core` 链接目标仅 `raft_proto` 且无新增业务 proto；重复/旧任期/乱序确认不推进错误位置（复用 012 语义断言或数据组仿真）（FR-006, FR-013~FR-015, SC-004, SC-007, SC-008）
- [ ] T022 [US4] Harden `modules/store/raft/pg_group_host.h/.cpp` and `modules/store/raft/data_state_machine.cpp` for snapshot safety and recovery: 确认/补齐 `snapshot_log_threshold` 传入组 `snapshot_config.log_threshold` 与测试可用低阈值触发；`DataStateMachine::SaveSnapshot` 在 `applied_index>0 && chunks_.empty()`、任一检查点 `applied_index>当前边界`、`ChunkStore::StatChunk` 缺失/大小不符/摘要不符/非可读时返回失败且不写文件；`LoadSnapshot` 解析失败/核对失败不改内存、成功才替换；`GetAppliedBoundary` 返回内存实际边界供 Core 核对压缩门禁；不修改 Core（FR-013, SC-007）

**Checkpoint**: `test_data_raft` US4 子集在 4 核下通过；Data 快照恢复与压缩门禁验证完成；US4 独立可验收。

---

## Phase 7: Polish & Cross-Cutting Concerns

**Purpose**: 全量回归验收、文档证据与 015/011 交接。

- [ ] T023 Run 4-core regression and record evidence in `specs/014-data-raft/baseline.md`: 构建并运行 `test_data_raft`、`test_pg_layout`（8）、`test_monitor_pg`（22）、012 的 7 个新测试（62：`test_raft_wal_hardstate` 10、`test_raft_replication_concurrency` 7、`test_raft_multi_group` 6、`test_raft_snapshot_stage6` 6、`test_raft_membership_stage7` 6、`test_raft_mock_meta_data` 4、`test_metadata_client_scenario` 23）以及 `view_node_app`、`metadata_node_app`、`storage_node_app`、`storage_client` 构建；把命令、耗时、通过数、已知限制（如 `membership_stage7` 已知偶发）写入 baseline.md 验收段；记录 A09/B12 有效发送倍数=1 的测试证据；清理临时测试输出目录（SC-001, SC-008）
- [ ] T024 Write 015/011 handoff in `specs/014-data-raft/baseline.md`（交接节）: 列出 `PgObjectTransfer` 入口、`DataCommand`/`DataGroupWriteGateway` 写确认字段、`DataStateMachine` 检查点/快照格式供 015 读写优化（单遍读、并行复制窗口、BufferPool、按偏移并行下载重排）复用；011 RDMA 复用 `data_endpoint`/`raft_address` 与统一写入口；遗留未做项（旧 `ObjectTransfer` 扇出代码清理、共享监听端口、动态 PG/迁移、读屏障）与约束（不改 Core、新测试独立文件、4 核构建）（FR-014, SC-008）

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: 无依赖，可立即开始
- **Foundational (Phase 2)**: 依赖 Phase 1；阻塞所有用户故事（T003 契约冻结、T004 proto 追加）
- **User Stories (Phase 3–6)**:
  - US1（T005–T011）依赖 Phase 2；完成后可独立验收
  - US2（T012–T015）依赖 US1（T009–T011 网关与 Service 接线）+ T013/T014；上传集成需 Monitor + Metadata 既有能力
  - US3（T016–T020）依赖 Phase 2 proto（T004）+ US2（T013/T014 上传产出 v2 清单）+ T017/T018 Meta 扩展
  - US4（T021–T022）依赖 US1（T007/T008/T011）与 US3（v2 对象可用）
- **Polish (Phase 7)**: 依赖 US1–US4 全部完成

### User Story Dependencies

- **US1 (P1)**: 仅依赖 Foundational；无其他故事依赖 → 可作为 MVP 单独交付
- **US2 (P2)**: 依赖 US1（Leader 写入口/StorageTransfer 字段透传）+ T013
- **US3 (P3)**: 依赖 Foundational + US2 上传（用于 v2 对象端到端测试）
- **US4 (P4)**: 依赖 US1 的 `DataStateMachine`/组装配与 US3 的端到端对象

### Within Each User Story

- 测试 T005/T012/T016/T021 先于或配合实现（可先写失败断言，每阶段实现完成后必须全绿）
- T006 → T007 → T008 → T009 → T010 → T011 串行（命令 → 状态机 → 组装配 → 网关 → 服务 → app）
- T013 可与 T014 并行（不同文件）；T014 上传部分先于 T015 接线
- T017 → T018 串行；T018 与 T019 可并行（Meta 记录/校验 vs Client 下载）
- T021 先写断言，T022 补齐门禁后全绿；T023 再全量回归，T024 最后写交接

### Parallel Opportunities

- T001 与 T002 可并行（不同文件）
- T006 与 T007 可并行（不同文件，契约已冻结；T008 依赖两者）
- T013 与 T014 可并行（不同文件）
- T017/T018（metadata_app）与 T019（pg_object_transfer 下载）可在 US3 内部分并行（不同文件，接口已由 T004 冻结）
- T023 与 T024 在 Phase 7，建议先回归后交接

---

## Parallel Example: User Story 1

```bash
# 命令编解码与状态机互不依赖，可并行实现（契约已由 T003/T004 固定）
Task: "T006 Create modules/store/raft/data_command.h/.cpp"
Task: "T007 Create modules/store/raft/data_state_machine.h/.cpp"
```

## Parallel Example: User Story 2 / 3

```bash
# transfer 客户端结构扩展与单发上传实现可并行
Task: "T013 Extend metadata_transfer_client/object_transfer manifest v2 fields"
Task: "T014 Create modules/store/transfer/pg_object_transfer.{h,cpp} upload path"
```

---

## Implementation Strategy

### MVP First (User Story 1 Only)

1. 完成 Phase 1 Setup（T001–T002）
2. 完成 Phase 2 Foundational（T003–T004）
3. 完成 Phase 3 US1（T005–T011）
4. **STOP and VALIDATE**：`test_data_raft` US1 子集在 4 核下全绿 → 可独立确认 Store 侧写闭环

### Incremental Delivery

1. Setup + Foundational → 契约与 proto 就绪
2. US1 → Data Raft 写入闭环可验收（MVP）
3. US2 → Client 单发上传与提交可见性闭环
4. US3 → Manifest v2 + Meta 校验 + 双格式读取
5. US4 → Data 快照恢复与压缩门禁
6. Phase 7 → 014/013/012 全量回归与 015/011 交接

---

## Notes

- [P] 任务 = 不同文件且无未完成依赖
- [Story] 标签映射到 spec.md 的 US1–US4
- 每个阶段完成后用 4 核约束构建与测试：`TMPDIR=/home/yangjilei/Code/C++/CQUPT_Raft/build/tmp taskset -c 0-3 cmake --build build --target ... --parallel 4`
- 不改纯 Raft Core（`modules/raft/` 除 `metadata_app/` 外）；不维护旧测试；新增测试仅写 `tests/test_data_raft.cpp`
- 需求覆盖对照：FR-001 → T007/T008/T011；FR-002 → T004/T006/T008；FR-003 → T009/T010/T011；FR-004 → T004/T009/T010/T014；FR-005 → T006/T007/T009/T010；FR-006 → T007/T009/T021/T022；FR-007 → T012/T014/T015；FR-008 → T012/T014/T015；FR-009 → T004/T013/T017/T018；FR-010 → T017/T018；FR-011 → T012/T015/T018；FR-012 → T016/T019/T020；FR-013 → T007/T021/T022；FR-014 → T009/T010/T011/T014/T024；FR-015 → T001/T002/T004/T022/T023/T024
- 验收覆盖：SC-001 → T009/T012/T014/T023；SC-002 → T005/T009/T011；SC-003 → T006/T012；SC-004 → T005/T007/T009/T010/T021；SC-005 → T012/T013/T016/T017/T018；SC-006 → T013/T016/T017/T018/T019/T020；SC-007 → T007/T008/T021/T022；SC-008 → T002/T011/T015/T020/T021/T023
