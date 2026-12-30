# Baseline: 014 Data Raft 写入链路、PG Manifest 与 Client 单发

**记录时间**: 2026-12-29
**分支**: `014-data-raft`
**基线提交**: `7e12dd7`（013 收官）+ 014 spec-kit 规划产物
**范围**: 实现前现状记录（T001）、构建/测试接线确认（T002）、契约冻结（T003）。本阶段不改业务行为（T004 仅追加 proto 字段）。

---

## 1. 013 已交付现状（T001 / 直接复用，不改）

| 能力 | 位置 | 契约/行为 |
| --- | --- | --- |
| 确定性 PG 寻址 | `modules/cluster/pg_layout.{h,cpp}` | `StableHash64V1`（FNV-1a64）、`ComputePgId(chunk_id, pg_count)`、`BuildFixedPgLayout(config, &layout)`；`PGID = StableHash64V1(ChunkID) % pg_count` |
| 布局配置 | `modules/cluster/cluster_config.{h,cpp}` | `PgRuntimeSection{pg_count, hash_version, map_epoch, data_raft_port_base}`、`StorageNodeConfig::raft_id`；旧 JSON 缺字段有默认/校验 |
| Monitor 路由与上报 | `modules/view/pg_directory.{h,cpp}` | `Layout()`、`GetRoute(pgid)`、`Report(report)`；同 incarnation 低 term/旧 sequence 为 stale；新 incarnation 替换并拒绝旧代次；Leader hint 取最高 term LEADER，同 term 按 `store_id` 字典序 |
| Monitor 3 RPC | `proto/view.proto`、`modules/view/view_service_impl.{h,cpp}`、`view_client.{h,cpp}` | `GetLayout` / `GetPGRoute` / `ReportGroupStatus`；旧 7 个 RPC 不变 |
| Client 路由解析 | `modules/view/pg_route_resolver.{h,cpp}` | `ResolveRouteByPgId` / `ResolveRouteByChunkId`；状态 `kOk / kNoLeader / kNotFound / kTransportError / kInvalidResponse` |
| Store DATA 组托管 | `modules/store/raft/pg_group_host.{h,cpp}` | `GroupIdForPg(pgid) -> GroupId{kGroupTypeData, pgid}` 唯一映射；`RaftGroupManager(<data_dir>/raft)` 建 `DATA/<pgid>` 组；目录 `GroupDirectoryName` 隔离；`Start/Stop/LocalStatuses/Diagnostics` |
| 占位状态机 | `modules/store/raft/pg_placeholder_state_machine.{h,cpp}` | 实现 `IStateMachine`，仅记录 index/term/apply_count；快照 `PGPH1`，不触碰 `ChunkStore` |
| app 接线 | `apps/view_node_app.cpp`、`apps/storage_node_app.cpp` | Monitor 注入 `PgDirectory`；Store 启动 `PgGroupHost`、心跳后逐组 `ReportGroupStatus`、退出先 `host.Stop()` |

---

## 2. 当前 `WriteChunk` 直写路径（014 要改造）

- `StorageNodeService::WriteChunk`（`modules/store/node/storage_node_service.cpp`）：
  1. `TranslateWriteRequest(*request, &store_request)` 将 proto 转为 `storedemo::WriteChunkRequest`；
  2. 若翻译成功直接 `chunk_store_->WriteChunk(store_request)`；
  3. `FillWriteResponse` 填 `summary/size/checksum/state/durable/already_exists`。
- **无 Raft、无 Leader 校验、无 PG 校验**：任何收到请求的 Store（含 Follower/非成员）都会直接写本地 `ChunkStore`。
- `StorageNodeService` 当前构造不接收任何网关/状态机依赖。
- `StorageNodeStatusCode`（`modules/store/common/store_types.h`）：`kOk=0 ... kInvalidArgument=14`，**无 `kNotLeader`**；`IsRetriableStatus` 仅 `kTimeout/kIoError/kOverloaded/kNodeUnavailable` 为 true。
- `proto/storage_node.proto` `StorageNodeStatusCode`：`UNSPECIFIED=0 .. INVALID_ARGUMENT=15`，**无 `NOT_LEADER`**；`WriteChunkRequest` 既有字段 1–12；`WriteChunkResponse` 既有字段 1–6。

---

## 3. 当前 Client 上传/下载路径（014 要替换）

- `apps/storage_client.cpp` 的 `RunUpload` / `RunDownload` 走 `ObjectTransfer`（`modules/store/transfer/object_transfer.{h,cpp}`，约 4400 行）+ `UploadCoordinator`。
- 上传：`MetadataTransferClient::CreateWritePlan` 返回 `selected_replica_nodes`，`ObjectTransfer` / `UploadCoordinator` 校验并**按副本列表把每个 Chunk 扇出写多个 Store**，再 `CommitObject`。
- 下载：按清单每块 `replica_nodes` 寻址。
- 关键点：`selected_replica_nodes` 为空的 write plan 会被旧路径拒绝；路由解析库 `PgRouteResolver` 尚未接入上传/下载。
- 014 处理：新增紧凑 `PgObjectTransfer` 单发上传与双格式下载，`storage_client` 改用它；旧 `ObjectTransfer` 保留但不再由 app 调用（清理留 015/阶段 8）。

---

## 4. Metadata 清单与校验现状（014 扩展）

- `modules/raft/metadata_app/metadata_records.h`：
  - `ChunkRef{chunk_id, offset, size, replica_nodes, checksum}`，`HasReplicaNodes()`；无 `pg_id`。
  - `ObjectRecord{bucket, object_key, object_id, version, size, etag, state, chunks, create_time, commit_time?, delete_time?}`；无 manifest 字段。
- `metadata_command.cpp`：文本 V2 envelope；`target_chunk_N_{chunk_id,offset,size,replicas,checksum}`。`ValidateMetadataCommand` 的 `kCommitObject` 分支当前只校验 `commit_object` 存在与 `bucket/object_key/object_id` 非空（**未校验**连续性/重复/偏移/摘要/副本非空）。
- `metadata_state_machine.cpp`：`Apply(kCommitObject)` 校验 bucket 存在/未删、对象存在、`object_id` 一致、非 COMMITTED、PENDING；随后 `record.state=COMMITTED`、写入 `size/etag/chunks`、更新 `chunk_ref_index_`。快照 magic `MDS2`，`kMetadataStateMachineSnapshotVersion = 2`（**现状是 v2，不是 v3**）；`WriteChunkRef/ReadChunkRef`、`WriteObjectRecord/ReadObjectRecord` 无 optional 字段；`LoadSnapshot` 仅接受 v2。
- `metadata_service_impl.cpp`：`MakeCommitObjectCommand` 构造 `CommitObjectCommandPayload{bucket, object_key, object_id, version, size, etag, chunks, client_time}`；`MakeChunkRefs` 仅复制既有 5 字段。
- 014 契约修正：快照版本按现状冻结为 **v2 → v3**（`SaveSnapshot` 写 v3，`LoadSnapshot` 接受 v2/v3）。

---

## 5. 复用 Raft Core 契约（不改 Core）

- `RaftNode::Propose(const Command &)`（`modules/raft/core/raft_node.h`）：**同步等待**多数派复制 + 提交 + Apply 后返回 `ProposeResult{status, leader_id, term, log_index, message}`。
- `ProposeStatus`（`modules/raft/common/propose.h`）：`kOk / kNotLeader / kInvalidCommand / kNodeStopping / kReplicationFailed / kCommitFailed / kApplyFailed / kTimeout / kOverloaded`。
- `IStateMachine`：`Apply(index, term, payload)`、`OnInternalEntryApplied(index, term)`、`SaveSnapshot(path)`、`LoadSnapshot(path)`、`GetAppliedBoundary()`。
- `RaftLimits`（`modules/raft/common/limits.h`）默认值：
  - `max_entry_bytes = 4 MiB`、`max_append_entries_bytes = 512 KiB`、`max_append_entries_count = 256`、`max_inflight_entries = 512`、`max_inflight_bytes = 8 MiB`、`wal_segment_bytes = 4 MiB`。
  - `ResolveRaftGrpcMessageLimitBytes(limits) = max(max_entry_bytes, max_append_entries_bytes) + 1 MiB`，由 `raft_transport.cpp` 用于 Raft gRPC 收发上限。
- `storage_node_app.cpp`：数据面 gRPC 上限 = `chunk_size_bytes + 1 MiB`（下限 4 MiB），`SetMaxReceiveMessageSize` / `SetMaxSendMessageSize`。
- 压缩门禁：Core 仅在快照保存成功且状态机 `GetAppliedBoundary()` 与待快照边界一致时压缩 WAL 前缀；`SaveSnapshot`/`LoadSnapshot` 失败则前缀保留。

---

## 6. `LocalDiskChunkStore` 现状语义

- `ChunkStore::WriteChunk`（`modules/store/chunk/chunk_store.h`）：输入 `request_id / ChunkIdentity / expected_size? / expected_checksum / payload`；返回 `status / metadata / durable / already_exists`。
- `LocalDiskChunkStore`：
  - 文件 + 目录 fsync 成功后返回 `status=kOk, durable=true`；
  - 相同 identity + size + checksum 重复写返回 `status=kOk, already_exists=true, durable=true`；
  - 同 identity 不同内容/摘要返回 `kConflict`（不覆盖）；摘要不符返回 `kChecksumMismatch`。
- `StatChunk(request_id, chunk_id, include_quarantine, verify_checksum)` 可供快照检查点核对（missing/大小/摘要/state）。

---

## 7. 4 核构建/测试命令与回归基线（T001）

```bash
cd /home/yangjilei/Code/C++/CQUPT_Raft
mkdir -p build/tmp

# 增量构建（4 核）
TMPDIR=$PWD/build/tmp taskset -c 0-3 cmake --build build \
  --target test_data_raft test_pg_layout test_monitor_pg \
           test_raft_wal_hardstate test_raft_replication_concurrency \
           test_raft_multi_group test_raft_snapshot_stage6 \
           test_raft_membership_stage7 test_raft_mock_meta_data \
           test_metadata_client_scenario \
           view_node_app metadata_node_app storage_node_app storage_client \
  --parallel 4

# 运行测试（4 核）
TMPDIR=$PWD/build/tmp taskset -c 0-3 timeout 180 ./build/tests/<target> --gtest_color=no --gtest_brief=1
```

- 013 基线：`test_pg_layout` **8** 项 + `test_monitor_pg` **22** 项 = 30 项。
- 012 基线（7 个目标）：`test_raft_wal_hardstate` 10、`test_raft_replication_concurrency` 7、`test_raft_multi_group` 6、`test_raft_snapshot_stage6` 6、`test_raft_membership_stage7` 6（已知偶发，见 013 baseline §10.3）、`test_raft_mock_meta_data` 4、`test_metadata_client_scenario` 23 = **62** 项。
- 构建配置：`Ninja`、`CMAKE_BUILD_TYPE=Debug`、`BUILD_TESTING=ON`；`/tmp` 仅 10MB tmpfs，必须 `TMPDIR=<repo>/build/tmp`。

---

## 8. “绝不改变”清单（FR-015 / SC-008）

1. 纯 Raft Core：`modules/raft/` 除 `metadata_app/` 外**不修改**；`raft_core` 源文件与依赖保持（PUBLIC 仅 `raft_proto`，PRIVATE `Threads::Threads`）。
2. `modules/raft/**` 与 `raft_core` 不出现 PG/Chunk/Data 业务符号（`DataCommand|DataStateMachine|DataGroupWriteGateway|PgGroupHost|pg_id`）。
3. `proto` 仅追加字段/枚举值：既有字段编号、类型与语义不变；`optional` 表达显式存在性（`pg_id=0` 合法，缺失可区分）。
4. 旧副本列表 Manifest（`ChunkRef{chunk_id,offset,size,replica_nodes,checksum}`）读取/校验/下载语义不变；旧 Meta 快照（v2）可加载。
5. 旧 JSON 配置与旧服务调用保持可用；`StorageNodeService` 未注入网关时保留直写行为。
6. 旧测试不维护；014 新测试只放独立文件 `tests/test_data_raft.cpp`。
7. 4 核构建/测试约束不变（`taskset -c 0-3`、`--parallel 4`、`TMPDIR=build/tmp`）。

---

## 9. T002 构建与测试接线确认

### 9.1 顶层 `CMakeLists.txt`

| 项 | 现状与 014 用法 |
| --- | --- |
| `raft_collect_existing_sources(out_var ...)` | 仅收录 `EXISTS` 的源文件；新增 store 侧源文件（`data_command.cpp`、`data_state_machine.cpp`、`data_group_write_gateway.cpp`、`pg_object_transfer.cpp`）加入 `RAFT_008_PLANNED_CORE_SOURCES` 即可随 `storage_modules` 编译，但必须先把 `.cpp` 落盘再 configure |
| `RAFT_STORAGE_MODULE_SOURCES` | 既有 store 源码（`store_types.cpp`、`local_disk_chunk_store.cpp`、`storage_node_service.cpp`、`storage_node_client.cpp` 等），可直接追加也可继续放 planned 列表 |
| `storage_modules` | `PUBLIC` 链接 `raft_core`、`metadata_proto`、`storage_node_proto`、`view_proto`；`PRIVATE Threads::Threads` |
| `raft_metadata_app` | 既有目标负责 `modules/raft/metadata_app/` 4 个 `.cpp`；新增头/源改动直接进入该目标，无新 target |
| `raft_core` | 依赖不变：`PUBLIC raft_proto`，`PRIVATE Threads::Threads`；014 不新增 Core 源 |
| proto 生成 | `PROTO_FILES` / `GRPC_PROTO_FILES` 已包含 `common.proto`、`metadata.proto`、`storage_node.proto`；修改后自动重新生成 `*.pb.*` / `*.grpc.pb.*`，`protoc` 为 vcpkg `protoc-29.5.0`（支持 proto3 `optional`） |
| app 目标 | `raft_add_optional_app_target`：`view_node_app`（`view_proto`）、`metadata_node_app`（`view_proto metadata_proto`）、`storage_node_app`（`view_proto storage_node_proto`）；`storage_client` 为普通可执行目标，链接 `storage_modules` 等 |

### 9.2 `tests/CMakeLists.txt`

- `cqupt_test_modules`（INTERFACE）= `raft_core + raft_metadata_app + storage_modules`。
- 013 新测试目标写法（014 的 `test_data_raft` 沿用）：

```cmake
add_executable(test_data_raft test_data_raft.cpp)
target_link_libraries(test_data_raft PRIVATE
  storage_modules raft_metadata_app GTest::gtest_main)
target_include_directories(test_data_raft PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(test_data_raft PRIVATE RAFT_SOURCE_ROOT="${CMAKE_SOURCE_DIR}")
gtest_discover_tests(test_data_raft
  DISCOVERY_TIMEOUT 60 DISCOVERY_MODE PRE_TEST
  PROPERTIES LABELS "platform-neutral")
```

- `RAFT_SOURCE_ROOT` 用于边界守护 grep 测试（013 `test_monitor_pg` 已采用）。
- 现有测试目标数量/名称与 §7 基线一致；014 只新增 `test_data_raft`，不改旧目标。

### 9.3 T004 后编译验证（4 核）

```bash
TMPDIR=$PWD/build/tmp taskset -c 0-3 cmake --build build \
  --target common_proto metadata_proto storage_node_proto raft_proto \
           storage_modules raft_metadata_app --parallel 4
```

结果：proto 目标重新生成并编译通过；`storage_modules`/`raft_metadata_app` 增量编译通过；`raft_core` 源码与链接依赖未改动（因 `raft_proto` 重新生成而随依赖重编译通过）。生成代码确认存在 `STORAGE_NODE_STATUS_CODE_NOT_LEADER`、`has_pg_id`、`has_manifest_version`、`leader_store_id` 等访问器。

---

## 10. T003 契约冻结（对照 `spec.md` / `plan.md` / `research.md` / `contracts/`）

以下为跨故事冻结项；详细布局与校验矩阵以 `contracts/*.md`、`data-model.md` 为准，实现不得偏离。

### 10.1 `DataCommand` 二进制布局（FR-002，`contracts/data-write-api.md` §1）

- 常量（`namespace storedemo`）：`kDataCommandEncodingVersion = 1`、`kDataCommandMaxHeaderBytes = 4096`、`kDataCommandMaxRequestIdBytes = 128`、`kDataCommandMaxChecksumValueBytes = 128`。
- 小端布局：`magic("DCMD",4)` | `encoding_version(u8=1)` | `command_type(u8=1=write_chunk)` | `reserved(u16=0)` | `request_id(u16+bytes,1..128)` | `chunk_id(u16+bytes)` | `object_id(u16+bytes)` | `version(u64)` | `chunk_index(u32)` | `offset(u64)` | `expected_size(u64,>0 且 <=max_chunk_bytes)` | `checksum.algorithm(u8,编码=1 sha256)` | `checksum.value(u16+bytes,非空<=128)` | `checksum.size_bytes(u64)` | `payload_len(u64,1..max_chunk_bytes)` | `payload(bytes)`；固定头（不含变长/payload）61 字节；头部总长 ≤ 4096。
- 编解码双侧校验：`chunk_id` 解析出的 `{object_id, version, chunk_index}` 与独立字段一致；`payload.size()==payload_len`；无尾随字节；payload 为任意二进制（含 `\0` / 非 UTF-8），不得做文本转换。
- 解码错误枚举：`kOk=0, kTruncated=1, kBadMagic=2, kUnsupportedVersion=3, kUnsupportedType=4, kInvalidField=5, kTooLarge=6, kTrailingBytes=7`。
- `DataCommand` 不含 `pg_id`；PG 归属由 Gateway 在提案前用 `ComputePgId` 校验。

### 10.2 Data 组 `RaftLimits` 与上层消息上限（FR-002/FR-014）

- Data 组 `NodeConfig::limits.max_entry_bytes = max_chunk_bytes + kDataCommandMaxHeaderBytes`（默认 4 MiB + 4 KiB）；其余 `RaftLimits` 保持默认（`max_append_entries_bytes=512 KiB`；012 Replicator 对首条超预算条目单条放行）。
- Raft gRPC 上限由 Core `ResolveRaftGrpcMessageLimitBytes` 自动变为 `max_entry_bytes + 1 MiB`，不改 Core。
- `storage_node_app` 数据面 gRPC 上限保持 `chunk_size_bytes + 1 MiB`（下限 4 MiB）。
- 满块 4 MiB 必须能通过命令编码、Data 组日志、Raft gRPC 与数据面 gRPC，不得截断。

### 10.3 Proto 追加字段冻结（FR-004/FR-009，T004 已落地）

| 文件 / 消息 | 新成员 | 编号 | 说明 |
| --- | --- | --- | --- |
| `storage_node.proto` `StorageNodeStatusCode` | `STORAGE_NODE_STATUS_CODE_NOT_LEADER` | 16 | 仅追加；C++ `StorageNodeStatusCode::kNotLeader = 15` |
| `storage_node.proto` `WriteChunkRequest` | `optional uint32 pg_id` | 13 | 未设置按 `ChunkID` 计算；设置且不等于计算值 → INVALID_ARGUMENT |
| `storage_node.proto` `WriteChunkResponse` | `uint32 pg_id` / `string group_id` / `uint64 log_index` / `uint64 term` / `string leader_store_id` / `string leader_endpoint` | 7 / 8 / 9 / 10 / 11 / 12 | `group_id = GroupIdToString(GroupIdForPg(pg_id))`，即 `"DATA/<pgid>"` |
| `common.proto` `ChunkRef` | `optional uint32 pg_id` | 6 | PG v2 逐块必填，0 合法；legacy 不设置 |
| `common.proto` `ObjectRecord` | `optional uint32 manifest_version` / `optional uint64 chunk_size` / `optional uint32 hash_version` / `optional uint64 map_epoch` | 12 / 13 / 14 / 15 | `manifest_version=1` 为 PG v2；缺失 = legacy |
| `metadata.proto` `CommitObjectRequest` | 同上 4 个 optional | 10 / 11 / 12 / 13 | 提交时透传 |

### 10.4 Gateway 状态码映射与写确认字段（FR-003~FR-005，`contracts/data-write-api.md` §2–§4）

- C++ 状态码新增 `kNotLeader = 15`；`IsRetriableStatus(kNotLeader)=true`（客户端可重查路由/按 hint 重试）；gRPC 状态恒 OK，业务码在 `summary.code`。
- `ProposeStatus → StorageNodeStatusCode`：`kOk→kOk`；`kNotLeader→kNotLeader`（带 hint）；`kInvalidCommand→kInvalidArgument`；`kApplyFailed`（含 “conflict”）→`kConflict`，否则 `kIoError`；`kTimeout→kTimeout`；`kOverloaded→kOverloaded`；`kNodeStopping/kReplicationFailed/kCommitFailed→kNodeUnavailable`。
- 校验拒绝：非法 chunk_id/ComputePgId 失败/请求 pg_id 不一致/空 payload 或超 `max_chunk_bytes`/期望大小或摘要非法 → `kInvalidArgument`（摘要不符可 `kChecksumMismatch`）；未知 PG 或本地非成员/无该组 → `kNotFound`；非 Leader → `kNotLeader` 且不提案、不写盘。
- 成功 `kOk` 必须 `durable=true`、`log_index>0`、`term>0`、`size/checksum` 非空；幂等同内容 `already_exists=true`（`log_index/term` 取检查点值）；不同内容 `kConflict`。
- Gateway 禁止直接调用 `ChunkStore::WriteChunk`；仅 `DataStateMachine::Apply` 落盘。
- `DataWriteOutcome` 字段冻结：`status, error_detail, pg_id, group_id(string "DATA/<pgid>"), log_index, term, size, checksum, durable, already_exists, leader_store_id, leader_endpoint`。

### 10.5 `DataStateMachine`、快照 `PGDS1` 与压缩门禁（FR-006/FR-013，`contracts/data-state-machine-api.md`）

- 构造 `DataStateMachine(pg_id, std::shared_ptr<ChunkStore>, max_chunk_bytes)`；参数非法抛 `std::invalid_argument`。
- `Apply`：解码失败 → 失败且不推进边界；`ChunkStore::WriteChunk` 仅 `status==kOk && durable` 成功，更新检查点 `{identity, size, checksum, applied_index, applied_term}` 与边界；失败计数且不改边界/检查点；`OnInternalEntryApplied` 仅推进边界。
- 快照 `PGDS1` 小端：`magic("PGDS1",5) | version(u32=1) | applied_index(u64) | applied_term(u64) | chunk_count(u64) | records[chunk_count] | trailer_fnv64(u64)`；单条 record 见 `data-model.md` §2.3。
- `SaveSnapshot`：路径空 `kInvalidArgument`；`applied_index>0 && chunk_count==0` 或任一条 `applied_index>当前边界` → `kCorruptedData`；逐条 `StatChunk({chunk_id, verify_checksum=true})` 核对 size/checksum/state，失败 → `kCorruptedData` 且不写文件；temp+rename，IO 失败 `kIoError`。
- `LoadSnapshot`：文件不存在 `kNotFound`；magic 非 `PGDS1`（含 `PGPH1`）→ `kCorruptedData`；version!=1 → `kVersionMismatch`；截断/字段非法/trailer 不符/尾随字节 → `kCorruptedData`；逐条核对 ChunkStore 失败 → `kCorruptedData` 且不改内存；成功才原子替换。
- `GetAppliedBoundary()` 始终返回内存 `{applied_index_, applied_term_}`，供 Core 核对后决定是否压缩 WAL 前缀；不完整/不一致快照失败 ⇒ Core 不压缩。
- 测试可调 `PgGroupHostOptions.snapshot_log_threshold`（默认 30）以低阈值触发快照。

### 10.6 Manifest v2 判别与 Meta 校验矩阵（FR-009~FR-012，`contracts/pg-manifest.md`）

- 唯一判别：`!manifest_version` → LEGACY；`manifest_version==1` → PG_V2；其他 → INVALID。
- LEGACY：每块 `replica_nodes` 非空；`ChunkRef.pg_id` 若设置忽略；旧偏移/分块语义不变。
- PG_V2：`chunk_size>0`、`hash_version==1`、`map_epoch>=1`；对象 `size>0` 时 `chunks` 非空且每块 `pg_id.has_value()`（0 合法）；不要求 `replica_nodes`；`size==0` 时 `chunks` 必须为空。
- 文本命令新 key：`target_chunk_N_pg_id`、`target_manifest_version`、`target_chunk_size`、`target_hash_version`、`target_map_epoch`（仅有值写入；缺失即 nullopt；旧命令按 legacy 解析）。
- Meta 校验矩阵 V1–V13 按 `contracts/pg-manifest.md` §3（Command 层 V1–V9，Apply 层 V10–V13）；拒绝时对象不发布；`CommitObject` 幂等/Abort/Delete/墓碑语义不变。
- Meta 快照版本冻结为 **v2 → v3**：v3 写新 optional 字段；`LoadSnapshot` 接受 v2（新字段 nullopt）与 v3；其他 `kVersionMismatch`。

### 10.7 Client `PgObjectTransfer` 状态映射与重试规则（FR-007/FR-008/FR-012，`contracts/client-single-flight-api.md`）

- 上传：`GetLayout` → `CreateWritePlan`（PENDING）→ 逐块 bounded 读源文件 + SHA256 → `ComputePgId` + `ResolveRouteByChunkId` → `StorageTransferClient::WriteChunk`（带 `pg_id`，`chunk_request_id = request_id + "/chunk/" + chunk_index` 重试不变）→ 按 `chunk_index` 汇总 → 一次 `CommitObject`（`commit_attempts=1`，正常不重试）；空对象零数据日志、空清单提交。
- 路由状态：`kOk` 发送；`kNoLeader`/`kTransportError` 退避重查（有界）；`kNotFound`/`kInvalidResponse` 失败诊断。**禁止** `members[0]` 冒充 Leader、禁止扇出。
- 写响应：`kOk && durable` 确认；`kNotLeader` 用响应 hint（需校验属于该 PG 成员）或重查；`kTimeout/kOverloaded/kNodeUnavailable` 有界重试；其他失败立即失败不 `CommitObject`。
- 状态码映射：布局/发现失败 → `kDiscoveryUnavailable`；Meta 拒绝 → `kMetadataRejected`/`kMetadataNotLeader`；非可重试 Storage 拒绝 → `kStorageRejected`（摘要 → `kChecksumMismatch`）；可重试耗尽 → `kTimeout`；成功仅 `committed=true`。
- 下载：`GetObjectManifest` 按格式分支——LEGACY 按 `replica_nodes` + `GetClusterView` 节点表；PG_V2 按每块 `pg_id` + `ResolveRouteByPgId` 只读当前 Leader 的 `data_endpoint`；`ReadChunk` 返回 `kNotFound`（Leader 未应用/未持有）重查/退避有界重试，禁止读其他成员；逐块长度/摘要校验、对象级校验通过后 `rename` 发布，失败清理临时文件。
- 统计：`write_chunk_attempts / write_chunk_retries / commit_attempts / read_chunk_attempts`；不记录 chunk 正文。

---

## 11. 验收记录

### 11.1 Phase 3 US1 阶段验收（T005–T011，4 核）

构建（4 核约束）：

```bash
TMPDIR=$PWD/build/tmp taskset -c 0-3 cmake --build build --target test_data_raft storage_node_app --parallel 4
```

测试：

```bash
TMPDIR=$PWD/build/tmp taskset -c 0-3 ./build/tests/test_data_raft --gtest_color=no
# [  PASSED  ] 7 tests.
```

结果：

- `test_data_raft` US1 子集 **7/7 通过**（`DataCommand` 编解码/拒绝矩阵、`DataStateMachine` Apply 落盘与边界、`PGDS1` 快照往返与损坏门禁、3 节点真实 `PgGroupHost` + Monitor + `StorageNodeService` 环回写入/拒绝/隔离、未注入 gateway 旧直写行为保留）。
- `storage_node_app` 构建通过（`PgGroupHost::Start()` → `DataGroupWriteGateway` → `StorageNodeService` 注入顺序）。
- `test_monitor_pg` 回归 **22/22 通过**（`PgGroupHost` 新契约要求注入 `ChunkStore`，两处 `StoreGroupIntegrationTest` 做最小适配：注入临时 `LocalDiskChunkStore`，未改断言与用例数）。
- 已知限制：本阶段覆盖 US1；US2–US4 与全量 4 核回归（T023）待后续 Phase 完成后补充到本节。

### 11.2 Phase 4 US2 阶段验收（T012–T015，4 核；Client 单发上传与整对象提交可见性）

构建（4 核约束）：

```bash
TMPDIR=/media/yangjilei/Elements/yjl/CQUPT_Raft/tmp taskset -c 0-3 \
  cmake --build /media/yangjilei/Elements/yjl/CQUPT_Raft \
  --target test_data_raft storage_client --parallel 4
```

测试（运行前移除 `HTTP_PROXY/http_proxy/HTTPS_PROXY/https_proxy` 等代理环境变量，避免 gRPC 对 `127.0.0.1` 走代理导致 Raft 选举抖动）：

```bash
env -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy \
  TMPDIR=/media/yangjilei/Elements/yjl/CQUPT_Raft/tmp taskset -c 0-3 \
  ./tests/test_data_raft --gtest_color=no
# [  PASSED  ] 12 tests.  (DataCommand 3 + DataStateMachine 2 + US1 2 + US2 5)
```

结果：

- `test_data_raft` **12/12 通过**：US1 子集 7 项保持通过；US2 新增 5 项全部通过（10 MiB 单发上传/单次 Commit/可见性与清单字段、0/1/4 MiB±1/4 MiB 尺寸矩阵与空对象零数据日志、Meta CommitObject 强制失败保持不可见、停 Leader 换主后同 request_id 单飞重试成功、初始无 Leader 上报后退避重查成功）。
- `storage_client` 构建通过，`RunUpload` 已切到 `PgObjectTransfer::Upload`（输出追加 `write_chunk_attempts/write_chunk_retries/commit_attempts`）。
- 实现要点：`PgObjectTransfer` 每块仅调用一次 `StorageTransferClient::WriteChunk` 指向 PG 当前 Leader（`pg_id` 透传、`chunk_request_id = request_id + "/chunk/" + chunk_index`）；`CommitObject` 固定一次并使用 `request_id + "/commit"`（与 CreateWritePlan 的 request_id 隔离，避免 Meta 幂等指纹冲突）；空对象零数据日志、空清单提交；上传先 `GetClusterView` 发现 Metadata endpoint，失败回退种子客户端；`PgDirectory` 路由 kNoLeader/kTransportError 退避重查，kNotLeader 仅用成员校验后的 hint 或重查，不取 `members[0]`、不扇出。
- 测试夹具说明：4 MiB 大块集群使用更宽松的选举/心跳/RPC 超时（election 1200–2000 ms、heartbeat 100 ms、rpc_deadline 3000 ms），数据面 gRPC server 收发上限 `max_chunk_bytes + 1 MiB`。
- 已知限制：Manifest v2 的完整结构校验矩阵（V1–V13）与双格式下载路由属于 US3（T016–T020）；本阶段 `GetObjectManifest` 映射已透传 `pg_id` 与 4 个 manifest 字段但不追加本地校验。

### 11.3 Phase 7 全量回归

_待 Phase 7 全量回归后补充。_

---

## 12. 015 / 011 交接（T024，Phase 7 填写）

_待 Phase 7 完成后补充。_
