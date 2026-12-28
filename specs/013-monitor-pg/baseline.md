# Baseline: 013 Monitor 与 PG 寻址（Phase 1 基线）

**记录时间**: 2026-12-27
**分支**: `013-monitor-pg`
**基线提交**: `449652f`（013 规格与任务拆解）+ `31c9250`（012 阶段 9 收官）
**范围**: 实现前现状记录与构建/测试接线确认（对应 T001 / T002）。不改变任何业务行为。

---

## 1. 现有 ViewNode 7 个 RPC 契约（FR-004：语义保持不变）

`proto/view.proto` 中 `view.ViewNodeService` 现有 7 个 RPC；`ViewNodeServiceImpl` 只做 proto 与 `ViewNodeRegistry` 之间的适配，不是 Raft membership authority，也不保存对象清单。

| RPC | 请求 → 响应 | 现有语义要点（保持不变） |
| --- | --- | --- |
| `RegisterNode` | `RegisterNodeRequest → RegisterNodeResponse` | 只接收 discovery/observation facts；返回 `created / idempotent / conflict / snapshot / warnings`；注册成功不等于加入 Raft membership |
| `HeartbeatNode` | `HeartbeatNodeRequest → HeartbeatNodeResponse` | 刷新观测事实与 liveness；按 `incarnation_id + sequence` 判重/判旧；不改变 quorum 或 leader 归属；返回 `accepted_sequence / applied / idempotent / stale_ignored / snapshot` |
| `DiscoverMetadata` | `DiscoverMetadataRequest → DiscoverMetadataResponse` | discovery candidates + `MetadataLeaderHint`（仅提示）；Client 仍必须处理 Metadata `NOT_LEADER` |
| `DiscoverStorage` | `DiscoverStorageRequest → DiscoverStorageResponse` | 返回 StorageNode endpoint/capacity/health 观测事实；不代表对象可见性 |
| `GetClusterView` | `GetClusterViewRequest → GetClusterViewResponse` | `status / diagnostics / tests` 用的观测快照（view/metadata/storage 节点 + leader hint + warnings） |
| `PullPeerViewSnapshot` | `PullPeerViewSnapshotRequest → PullPeerViewSnapshotResponse` | 只交换 observed registry state |
| `PushPeerViewSnapshot` | `PushPeerViewSnapshotRequest → PushPeerViewSnapshotResponse` | 只交换 observed registry state；不授予 membership authority |

- 现有 `ViewNodeStatusCode`：`OK / IDEMPOTENT_REPLAY / INVALID_ARGUMENT / NOT_FOUND / CONFLICT / STALE_IGNORED / INTERNAL_ERROR / TIMEOUT / OVERLOADED / SERVICE_UNAVAILABLE / UNSUPPORTED`。
- 现有模块规模（参考）：`modules/view/view_service_impl.cpp` 1560 行、`view_client.cpp` 1359 行、`view_registry.cpp` 2210 行。
- `ViewNodeClient` 统一返回 `ViewNodeClientCallResult<T>`（`result` + `rpc` 诊断），超时配置项：`register_timeout / heartbeat_timeout / discovery_timeout / cluster_view_timeout / peer_sync_timeout / wait_for_ready`。
- **013 只新增** `GetLayout / GetPGRoute / ReportGroupStatus` 与对应 `Pg*` 消息；上表 7 个 RPC 及所有既有消息字段不改（T004 执行）。

---

## 2. 旧副本列表 Manifest 语义（保持不变）

- `proto/common.proto`：`ChunkRef{chunk_id, offset, size, repeated replica_nodes, checksum}`；`ObjectRecord` 含 `repeated ChunkRef chunks`；`CommitObjectRequest` 同样以 `repeated ChunkRef chunks` 提交副本列表。
- `MetadataStateMachine`：保存对象记录与 `chunk_ref_index_`（`object → std::vector<ChunkRef>`），CommitObject 应用时写入 `record.chunks` 并更新索引；快照编码/解码与一致性校验均按 `replica_nodes` 逐字段比较（`metadata_state_machine.cpp`）。
- Store 侧清单边界：`modules/store/transfer/object_transfer.h` 的 `TransferCommittedManifest` / `TransferCommittedChunk{identity, size, checksum, replica_nodes}`；下载只接受 MetadataNode 返回的 COMMITTED manifest facts。
- 旧“按副本列表选节点”的 placement：`modules/store/placement/placement_manager.*` + `replica_policy.*`，保持现有行为。
- **013 不修改**：旧副本列表清单读取/校验、Metadata 可见性语义、Storage 写入路径、placement 选择逻辑。

---

## 3. `ClusterConfig` 现状（T006 将扩展）

位置：`modules/cluster/cluster_config.h` / `.cpp`（3191 行）。

现有字段（`clusterdemo::ClusterConfig`）：

- `cluster_id`、`base_dir`
- `view_nodes`（`ViewNodeConfig{node_id?, endpoint, peer_seeds, data_dir}`）
- `metadata_nodes`（`MetadataNodeConfig{node_id, raft_id, endpoint, data_dir, snapshot_dir, initial_role}`）
- `storage_nodes`（`StorageNodeConfig{node_id?, endpoint, data_dir, capacity_bytes, failure_domain}`）
- `initial_raft_membership`（`voter_raft_ids / learner_raft_ids / membership_epoch`）
- `chunk_policy`（`chunk_size_bytes / replica_count / minimum_successful_writes / checksum_algorithm`）
- `timeouts`（`ClusterTimeoutConfig`）
- 各 runtime section：`cluster_runtime / store_runtime / view_runtime / raft_runtime`

现有入口：

| 入口 | 说明 |
| --- | --- |
| `AllocateClusterEndpoints(request)` | 按 `view_port_base / metadata_port_base / storage_port_base + ordinal` 生成 `host:port`，校验端口范围与冲突 |
| `GenerateDeterministicClusterConfig(request)` | 先分配 endpoint，再填充 view/metadata/storage 节点、data_dir、raft_id 等，并返回校验结果 |
| `ValidateClusterConfig(config)` | 现有 issue code：`kMissingClusterId / kInvalidNodeCount / kInvalidNodeType / kInvalidNodeId / kDuplicateNodeId / kInvalidEndpoint / kDuplicateEndpoint / kMissingDataDir / kMissingSnapshotDir / kSharedDataDir / kInvalidCapacity / kInvalidChunkPolicy / kInvalidTimeoutPolicy / kInvalidRaftId / kDuplicateRaftId / kInvalidRaftVoterCount / kInvalidInitialMembership / kIdentityConfigMismatch / kUnsupportedDurabilityMode` |
| `ResolveClusterNodeConfig(config, type, node_id)` | 必须显式命中 role + node_id，不允许静默回落第一个节点 |
| `ComputeInitialRaftQuorum*` | 只按初始 voter 数计算 quorum（诊断/测试用，非运行时 authority） |
| `LoadClusterConfigFromJsonFile(path)` | 读取 JSON、解析、校验 |
| `SerializeClusterConfigToJson(config)` | 输出 JSON |

- 现状**没有任何 PG 字段**（`pg_count / hash_version / map_epoch / data_raft_port_base` 均为 0 处引用）；全仓库 `PgLayout|PgDirectory|PgGroupHost|pg_count` 搜索结果为 0。
- `config.json` 当前不在仓库根（仓库根只有 `CMakePresets.json`、`vcpkg*.json`）；冒烟需通过 `--config <path>` 提供生成的集群配置 JSON。

---

## 4. `view_node_app` / `storage_node_app` 启停方式

### `apps/view_node_app.cpp`（1155 行）

命令行：`view_node_app --config <path> [--node_id <id>] [--data_dir <path>] [--listen <host:port>]`（注意实际参数为下划线 `--node_id`）。

启动顺序：

1. `LoadClusterConfigFromJsonFile(args.config_path)`，失败返回 `kConfigError`；
2. `ResolveStartupConfig`：按 `ResolveClusterNodeConfig(config, kView, node_id)` 解析 endpoint / peer_seeds / data_dir，并计算 registry 配置、自刷新/peer sync 间隔；
3. `EnsureNodeIdentity` → `EnsureProcessIncarnation`（身份/incarnation 持久化）；
4. 创建 `ViewNodeRegistry` 并 `RegisterNode` 自注册；
5. `grpc::ServerBuilder` 监听 `startup.listen_endpoint`，构造 `ViewNodeServiceImpl(registry)` 并注册到 server（`T045 thin startup`）；
6. 启动 `self_refresh_thread`、peer sync 线程、completion queue 线程；
7. 主线程轮询 `g_stop_requested`；收到 `SIGINT`/`SIGTERM` 后 join 线程并 `server->Shutdown()`。

### `apps/storage_node_app.cpp`（1152 行）

命令行：`storage_node_app --config <path> [--node_id <id>] [--data_dir <path>] [--listen <host:port>]`。

启动顺序：

1. `LoadClusterConfigFromJsonFile` → `ResolveStartupConfig`（收集全部 `view_nodes[i].endpoint` 作为 `view_endpoints`，按 `--node_id` 解析本节点 endpoint/data_dir/capacity/failure_domain）；
2. `EnsureNodeIdentity`；创建 `LocalDiskChunkStore` 并 `Initialize()`；
3. `StorageNodeRegistry` 本地 seed → `StorageNodeService`；
4. `ServerBuilder` 绑定 `startup.listen_endpoint` 并注册 `StorageNodeService`（RDMA 仅在 `CQUPT_RDMA=ON` 时装配）；
5. `RegisterWithAnyViewNode(...)` 向任一 View 注册；失败则关闭 server 并返回 `kStartupError`；
6. 启动 `heartbeat_thread`：每 `heartbeat_interval` 调 `SendHeartbeatToViewNode`（`incarnation_id` + 递增 `sequence`；失败则重试 `RegisterWithAnyViewNode`），只上报观测事实，不接管 placement/chunk 业务；
7. 主线程轮询 `g_stop_requested`；退出时 join `heartbeat_thread` → `rdma_server->Stop()`（如启用）→ `server->Shutdown()`。

**013 接入点**：
- `view_node_app`：配置加载后 `BuildFixedPgLayout` → 构造 `PgDirectory` → 注入 `ViewNodeServiceImpl`（T012）；
- `storage_node_app`：按本地 `node_id` 构造并 `Start()` `PgGroupHost`，心跳线程中在既有心跳后逐条 `ReportGroupStatus`，退出先 `host.Stop()`（T016）。

---

## 5. 4 核构建 / 测试命令（必须遵守）

当前 `build/` 已配置：Ninja 生成器、`CMAKE_BUILD_TYPE=Debug`、`BUILD_TESTING=ON`、`VCPKG_MANIFEST_MODE=OFF`、toolchain 为 `/home/yangjilei/vcpkg/scripts/buildsystems/vcpkg.cmake`。

```bash
cd /home/yangjilei/Code/C++/CQUPT_Raft
mkdir -p build/tmp

# 增量构建（4 核）
TMPDIR=$PWD/build/tmp taskset -c 0-3 cmake --build build \
  --target test_pg_layout test_monitor_pg view_node_app storage_node_app \
  --parallel 4

# 运行测试（4 核）
taskset -c 0-3 timeout 180 ./build/tests/test_pg_layout --gtest_color=no
taskset -c 0-3 timeout 180 ./build/tests/test_monitor_pg --gtest_color=no
```

如需重新 configure（依赖缓存不可用时）：

```bash
TMPDIR=$PWD/build/tmp taskset -c 0-3 cmake -S . -B build \
  -DBUILD_TESTING=ON \
  -DCMAKE_TOOLCHAIN_FILE=/home/yangjilei/vcpkg/scripts/buildsystems/vcpkg.cmake \
  -DVCPKG_TARGET_TRIPLET=x64-linux \
  -DVCPKG_MANIFEST_MODE=OFF \
  -DVCPKG_INSTALLED_DIR=/home/yangjilei/vcpkg/installed \
  -DFETCHCONTENT_SOURCE_DIR_GOOGLETEST=/home/yangjilei/Code/C++/ceph/src/googletest
```

- `/tmp` 仅 10MB tmpfs，必须把 `TMPDIR` 指到 `build/tmp`。
- 012 回归基线：`test_raft_wal_hardstate` 10、`test_raft_replication_concurrency` 7、`test_raft_multi_group` 6、`test_raft_snapshot_stage6` 6、`test_raft_membership_stage7` 6、`test_raft_mock_meta_data` 4、`test_metadata_client_scenario` 23，共 62 项。

---

## 6. `raft_core` 链接现状（FR-012：保持不变）

`CMakeLists.txt`：

```cmake
add_library(raft_core ${RAFT_CORE_SOURCES})

target_include_directories(raft_core
  PUBLIC ${PROJECT_INCLUDE_DIR}
  PRIVATE ${GENERATED_DIR})

target_link_libraries(raft_core
  PUBLIC raft_proto
  PRIVATE Threads::Threads)
```

- `raft_core` 只链接 `raft_proto`（+ 私有 `Threads::Threads`），不链接 `metadata_proto / view_proto / storage_node_proto / rdma_proto`。
- 当前 grep：`grep -RInE "PgLayout|PgDirectory|PgGroupHost|pg_count" modules/raft --include=*.cpp --include=*.h` → 0 条。
- 013 不新增/不修改 `raft_core` 源文件与依赖；仅 `storage_modules`、`view_proto`、`apps`、`tests` 层面接线。

---

## 7. “绝不改变”清单（FR-004 / FR-012 / SC-008）

1. `proto/view.proto` 既有 7 个 RPC 与所有既有消息字段/枚举值；新增仅追加。
2. 既有 `ViewNodeRegistry` 注册/心跳/发现/ClusterView/peer sync 语义与 `ViewNodeClient` 现有方法签名与默认行为。
3. 旧副本列表 Manifest（`ChunkRef.replica_nodes`、`ObjectRecord.chunks`、`TransferCommittedManifest`）读取与校验语义。
4. Metadata 语义、对象可见性、Storage 写入路径与 `placement_manager` 旧选点逻辑。
5. `raft_core` 的源文件、链接依赖、业务符号边界（0 PG/Monitor/Store 符号）。
6. 旧 JSON 配置加载：缺少 PG 字段时必须有确定默认或明确校验失败。
7. 012 的 62 项新测试作为回归底线，不退化。
8. 编译/测试 4 核约束（`taskset -c 0-3`、`--parallel 4`、`TMPDIR=build/tmp`）。

---

## 8. T002 构建与测试接线确认

### 8.1 顶层 `CMakeLists.txt`

| 项 | 现状与 013 用法 |
| --- | --- |
| `raft_collect_existing_sources(out_var ...)` | 按 `EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/<file>` 过滤；文件不存在则跳过，存在即收录 |
| `RAFT_008_PLANNED_CORE_SOURCES` | 规划源清单（`cluster_config.cpp`、`node_identity.cpp`、`view_registry.cpp`、`view_service_impl.cpp`、`view_client.cpp`、transfer 等），经 `raft_collect_existing_sources` 变成 `RAFT_008_EXISTING_CORE_SOURCES` |
| `storage_modules` | `add_library(storage_modules ${RAFT_STORAGE_MODULE_SOURCES} ${RAFT_008_EXISTING_CORE_SOURCES})`；`target_include_directories(PUBLIC ${PROJECT_INCLUDE_DIR} PRIVATE ${GENERATED_DIR})`；`target_link_libraries(PUBLIC raft_core metadata_proto storage_node_proto view_proto PRIVATE Threads::Threads)` |
| 新增源文件落点 | `modules/cluster/pg_layout.cpp`、`modules/view/pg_directory.cpp`、`modules/view/pg_route_resolver.cpp` 加入 `RAFT_008_PLANNED_CORE_SOURCES`（已被过滤收录）；`modules/store/raft/pg_placeholder_state_machine.cpp`、`pg_group_host.cpp` 加入 `RAFT_008_PLANNED_CORE_SOURCES` 或 `RAFT_STORAGE_MODULE_SOURCES` 均可（前者若加入即由过滤机制收录） |
| 重新 configure | 编辑 `CMakeLists.txt` 后 Ninja 自动重跑 cmake；新增 `.cpp` 必须先落盘，否则 `raft_collect_existing_sources` 在 configure 时将其滤掉 |
| `view_node_app` / `storage_node_app` | `raft_add_optional_app_target(<name> <source> <extra_libs...>)`：仅当源文件存在时建目标；固定链接 `raft_metadata_app` + `storage_modules`，额外库分别为 `view_proto` 与 `view_proto storage_node_proto` |
| proto 生成 | `proto/view.proto` 已在 `PROTO_FILES` 与 `GRPC_PROTO_FILES` 中；修改后自动触发 protoc/grpc plugin 重新生成，`view_proto` 目标自动包含 `view.pb.*` / `view.grpc.pb.*`；include 目录 `${GENERATED_DIR}` 由 `view_proto` PUBLIC 传递给 `storage_modules` |
| `raft_core` | 013 不改动 `RAFT_CORE_SOURCES` 与 `raft_core` 的 `target_link_libraries` |

`storage_modules` 已 PUBLIC 链接 `raft_core`，因此测试里可使用 `modules/raft/group/group_id.h` 的 `GroupId / GroupType / kGroupTypeData / GroupDirectoryName`（实现在 `raft_core` 的 `group_id.cpp`）与 `RaftGroupManager`。

### 8.2 `tests/CMakeLists.txt`

- 顶部 `FetchContent` googletest + `include(GoogleTest)`；定义了 `cqupt_test_modules`（INTERFACE：`raft_core + raft_metadata_app + storage_modules`）；已有辅助函数 `add_raft_gtest` / `add_raft_gtest_sources`（链接 `cqupt_test_modules + GTest::gtest_main`）。
- 012 阶段新测试采用显式目标写法（本次 013 沿用）：

```cmake
add_executable(test_pg_layout
  test_pg_layout.cpp
)
target_link_libraries(test_pg_layout
  PRIVATE
    storage_modules
    GTest::gtest_main
)
target_include_directories(test_pg_layout
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
)
gtest_discover_tests(test_pg_layout
  DISCOVERY_TIMEOUT 60
  DISCOVERY_MODE PRE_TEST
  PROPERTIES
    LABELS "platform-neutral"
)
```

- 现有子目录中无 `test_pg_layout` / `test_monitor_pg` 目标（0 处）；新增目标名不冲突。
- `test_pg_layout` 链接 `storage_modules`（传递 `view_proto / raft_core` 等）；`test_monitor_pg` 同理（包含 Monitor/Store/Resolver 用例与环回 gRPC，需要 `view_proto`、`storage_node_proto`、`raft_core`，均由 `storage_modules` 传递）。
- 旧测试 `test_raft_core_standalone` 仍指向旧接口，按项目约定不维护、不纳入构建（T019 只跑 012 的 7 个新测试 + 013 的两个新测试）。

**T002 结论**：现有 CMake 过滤机制、`storage_modules` 链接关系、app 可选目标与测试注册写法可直接支撑 013；无需改造构建体系，只需按上表新增文件、注册两个测试目标，并保持 `raft_core` 目标一字不动。

---

## 9. T003 冻结契约（Phase 2 Foundational）

**冻结时间**: 2026-12-27 ｜ **状态**: 已冻结，后续 US1–US4 按此实现，不再改动语义。

### 9.1 确定性寻址（FR-001）

- `StableHash64V1(chunk_id)` = **FNV-1a 64-bit**，对 `ChunkID` 原始字节逐字节计算：offset basis `14695981039346656037`，prime `1099511628211`，模 `2^64`；不判断 `ChunkID` 合法性。
- `PGID = StableHash64V1(chunk_id) % pg_count`；`pg_count > 0`；不得依赖 `std::hash`、时间、IP、Leader、请求顺序或节点注册顺序。
- `ComputePgId(chunk_id, pg_count, &pg_id)`：空/非法 `ChunkID`（沿用 `ValidateChunkId`/`ParseChunkId`）→ `kInvalidChunkId`；`pg_count == 0` → `kInvalidPgCount`；合法输入 → `kOk`。`pg_id` 仅在成功时写入。
- 固定测试向量（已用参考实现复核，dec = 十进制，hex = 十六进制）：

| ChunkID | FNV-1a 64 (dec) | FNV-1a 64 (hex) | `%4` | `%8` | `%16` |
| --- | --- | --- | --- | --- | --- |
| `objA~1~0` | 6772712052611240746 | `0x5dfd81ba7de6532a` | 2 | 2 | 10 |
| `objA~1~1` | 6772713152122868957 | `0x5dfd82ba7de654dd` | 1 | 5 | 13 |
| `objA~1~2` | 6772709853587984324 | `0x5dfd7fba7de64fc4` | 0 | 4 | 4 |
| `objB~2~0` | 6273073155100141998 | `0x570e6ecc63c869ae` | 2 | 6 | 14 |

### 9.2 `PGID -> GroupId` 唯一映射（FR-002）

- 唯一映射 helper：`storedemo::PgGroupHost::GroupIdForPg(pgid) -> raftdemo::GroupId{kGroupTypeData, pgid}`（落在 `modules/store/raft/pg_group_host.*`）。
- 其他位置不得自行构造 `{kGroupTypeData, pgid}`；`modules/cluster/pg_layout.*` 不 include `raft/*`；`raft_core` 不感知 PG。

### 9.3 固定 PGMap 生成与默认值（FR-003 / FR-011）

- `ClusterConfig` 新增可选 `PgRuntimeSection{pg_count, hash_version, map_epoch, data_raft_port_base}`；旧 JSON 缺省：`pg_count=1`、`hash_version=1`、`map_epoch=1`，`data_raft_port_base` 由生成器确定。
- 生成规则：
  1. `storage_nodes` 按 `node_id` 字典序排序为 `S[0..N-1]`；
  2. `raft_id[i] = 显式值 ?: i + 1`；`data_endpoint[i] = S[i].endpoint`；
  3. 对 `p in [0, pg_count)`：`members[j] = S[(p + j) % N]`，`j in [0, replica_count)`；
  4. `raft_address[i]` 主机取 `S[i].endpoint` 主机部分，端口 = `data_raft_port_base + p * N + i`。
- 校验冲突：`pg_count > 0`（上限 1024）、`hash_version == 1`、`map_epoch >= 1`、`storage_nodes.size() >= replica_count`、`node_id`/`raft_id` 无重复、`raft_address` 合法且端口不与 view/metadata/storage 冲突；失败返回明确 issue code。
- 同一配置两次 `BuildFixedPgLayout` 逐字段相同；JSON 往返后仍相同；成员分配不依赖注册/心跳/重启/选举。
- **`map_epoch` 不变性**：仅随固定布局配置内容变化而变；节点注册、心跳、组状态上报、Leader 变化均不得修改 `map_epoch`、PGID 与成员表。

### 9.4 上报防旧包与 Leader 提示（FR-006 / FR-007）

- 上报校验：`cluster_id` 匹配、`pg_id` 合法、`store_id` 是该 PG 成员、`raft_id` 与 PGMap 一致；否则拒绝且不改观测表。
- 同一 `incarnation_id`：`term < stored.term`，或 `term == stored.term && sequence <= stored.sequence` → stale，不覆盖；其余接受。
- 不同 `incarnation_id`：新代次接受并替换该成员记录（Term 可从低位开始），记住当前代次；之后旧代次上报 stale 拒绝。
- Leader hint：仅取 `role == LEADER` 的观测中 `term` 最大者；同 term 多 LEADER 取 `store_id` 字典序最小者（确定性、可诊断）；无 LEADER 则不设置 hint，不得用 `members[0]` 冒充。
- 观测表仅内存态；Monitor 重启后布局仍在，hint 随 Store 重报恢复。

### 9.5 冻结的 proto 追加（FR-004~FR-007，T004 已落盘）

`proto/view.proto` 只追加，既有 7 个 RPC 与既有消息字段不变。追加内容已做简化（避免重复字段/冗余枚举）：

- RPC：`GetLayout`、`GetPGRoute`、`ReportGroupStatus`。
- 消息：`PgMemberInfo{store_id, raft_id, data_endpoint, raft_address}`、`PgLayoutMessage{cluster_id, pg_count, hash_version, map_epoch}`、`PgLeaderHintMessage{store_id, raft_id, observed_term, observed_at_unix_ms}`、`GetLayoutRequest/Response`、`GetPGRouteRequest/Response`、`ReportGroupStatusRequest/Response`、`PgGroupRole`。
- 简化决定：
  - `GetPGRouteResponse` 不设 `pg_id` 回显（请求已携带）与 `bool has_leader_hint`（以 `leader_hint` message 字段 presence 判定，C++ 生成 `has_leader_hint()`）。
  - `PgGroupRole` 仅 `UNSPECIFIED/FOLLOWER/CANDIDATE/LEADER`（与 012 `RaftNode::Role` 一致，删除无对应状态的 `LEARNER`）。
  - `ReportGroupStatusResponse` 仅保留 `summary`（`OK` / `STALE_IGNORED` / `INVALID_ARGUMENT` 已能表达接受、stale 与拒绝，不再重复 `accepted/stale_ignored` 布尔字段）。
- 状态码：`cluster_id` 不匹配或非成员/`raft_id` 不匹配/缺字段 → `INVALID_ARGUMENT`；未知或越界 `pg_id` → `NOT_FOUND`；同 incarnation 旧 term/旧 sequence 或旧 incarnation → `STALE_IGNORED`；未注入 `PgDirectory` → `UNSUPPORTED`；无 Leader 上报 → `OK` 且不设置 `leader_hint`。

**T003/T004 结论**：契约与测试向量已冻结并记录；`proto/view.proto` 追加完成，4 核编译 `view_proto` 通过；US1–US4 可以开始。

---

## 10. T019 全量验收记录（Phase 7）

**验证时间**: 2026-12-28 ｜ **分支**: `013-monitor-pg` ｜ **约束**: 4 核构建（`taskset -c 0-3`、`--parallel 4`、`TMPDIR=<repo>/build/tmp`）

### 10.1 构建

```bash
cd /home/yangjilei/Code/C++/CQUPT_Raft
mkdir -p build/tmp
TMPDIR=$PWD/build/tmp taskset -c 0-3 cmake -S . -B build -DBUILD_TESTING=ON
TMPDIR=$PWD/build/tmp taskset -c 0-3 cmake --build build \
  --target test_pg_layout test_monitor_pg \
           test_raft_wal_hardstate test_raft_replication_concurrency \
           test_raft_multi_group test_raft_snapshot_stage6 \
           test_raft_membership_stage7 test_raft_mock_meta_data \
           test_metadata_client_scenario \
           view_node_app storage_node_app \
  --parallel 4
```

结果：`configure_exit=0`、`build_exit=0`；两个 app（`view_node_app`、`storage_node_app`）与全部 9 个目标构建通过。`raft_core` 目标未改动（仍只链接 `raft_proto`）。

### 10.2 测试结果

运行方式：`TMPDIR=$PWD/build/tmp taskset -c 0-3 ./build/tests/<target> --gtest_color=no --gtest_brief=1`。

| 目标 | 用例数 | 结果 | gtest 耗时 | 说明 |
| --- | --- | --- | --- | --- |
| `test_pg_layout` | 8 | 8/8 PASS | 37 ms（首次）/ 5 ms（复跑） | 013 US1：哈希向量、确定性 PGMap、JSON 往返、非法配置、GroupId 目录名 |
| `test_monitor_pg` | 22 | 22/22 PASS | 3518 ms（首次），复跑 3 次连续 PASS（1809–1908 ms） | 013 US2–US4：Monitor 11 + Store 集成 2 + Resolver 6 + 边界守护 2 + 占位状态机 1 |
| `test_raft_wal_hardstate` | 10 | 10/10 PASS | 1076 ms | 012 回归 |
| `test_raft_replication_concurrency` | 7 | 7/7 PASS | 4611 ms | 012 回归 |
| `test_raft_multi_group` | 6 | 6/6 PASS | 7202 ms | 012 回归 |
| `test_raft_snapshot_stage6` | 6 | 6/6 PASS | 1956 ms | 012 回归 |
| `test_raft_membership_stage7` | 6 | 6/6 PASS（复跑） | 16.3–18.7 s（4 次连续通过） | 012 回归；首次全量运行曾 1 次偶发失败，见 §10.3 |
| `test_raft_mock_meta_data` | 4 | 4/4 PASS | 2388 ms | 012 回归 |
| `test_metadata_client_scenario` | 23 | 23/23 PASS | 9460 ms | 012 回归 |

合计：013 新增测试 **30 项全绿**；012 新测试 **62 项**在复跑中全绿（总计 92 项）。

临时测试输出：`test_monitor_pg` 的临时目录改为进程退出时自动清理（`atexit`），历史遗留的 `build/tmp/cqupt_*` 目录已清理完毕（验收结束时残留 0 个）。

### 10.3 已知限制 / 风险

1. **012 `test_raft_membership_stage7` 时序敏感（未修，属 013 范围外）**：首次全量运行中 `SnapshotInstallCarriesMembershipToJoiningLearner` 因 “lost leadership during membership change” 失败（rc=134，析构阶段 `terminate`）；单独重跑 1 次在 `ProposeText(*leader, "before-join")` 偶发失败；随后连续 4 次单独运行均 6/6 通过。短选举超时下对 CPU 抖动敏感；013 不改 `raft_core` 与 012 测试，留给 Core/测试后续调优。
2. **端口规模**：每个 `(pgid, member)` 一个 Raft 监听端口（`pg_count × storage_nodes`）；共享监听端口未做（见 `plan.md` Complexity Tracking）。
3. **Monitor 观测表内存态**：重启后布局仍在，Leader hint 需 Store 重报恢复，不伪造 Leader。
4. **单 PG 失败隔离**：建组前校验本地 `raft_address` 格式；若端口被占用导致 `RaftNode::Start()` 抛异常，012 Core 的 `Start()` 失败清理路径存在已知析构 `std::terminate` 风险，013 未修改 Core，后续单独修复。

---

## 11. T020 014 Data Raft 交接

**交接时间**: 2026-12-28 ｜ **目标**：把 013 的占位 `DATA/<pgid>` Raft 组升级为真实 Data Raft 写入链路。

### 11.1 接入点

- **状态机替换**：`modules/store/raft/pg_group_host.cpp` 中 `PgPlaceholderStateMachine` → 新的 `DataStateMachine`（实现 `raftdemo::IStateMachine`，构造/持有所在 PG 的 `ChunkStore` 或写入适配器）；`GroupIdForPg(pgid)` 仍是 `PGID -> GroupId{kGroupTypeData, pgid}` 的唯一映射，不改 `raft_core`。
- **`WriteChunk` 链路**：Store 收到写请求后校验 `pg_id == ComputePgId(chunk_id, pg_count)`、本地属于该 PG 且为该组成员；将业务命令（不透明二进制 payload）向本地 `DATA/<pgid>` 组提案；等待 **Raft Commit + 本地 Apply 持久化完成** 后才应答；Follower 只应用已提交条目，且只由该组 Leader 处理写/路由请求。
- **Client 单发路由**：Client 用 `ViewNodeClient::GetLayout` 获取布局 + `viewdemo::ResolveRouteByChunkId` 解析当前 Leader 的 `data_endpoint`（`kOk` 才发；`kNoLeader`/`kNotFound`/`kTransportError`/`kInvalidResponse` 分别重查 Monitor 或退避），按 `data_endpoint` 单发写请求，不再按副本列表猜测节点。
- **状态机持久化**：`DataStateMachine::Apply` 写入 ChunkStore/落盘并保证幂等；`SaveSnapshot/LoadSnapshot` 覆盖 PG 的 chunk 元数据与已应用边界，沿用 012 的“快照 + WAL 后缀”恢复与安全压缩门禁（`last_applied_` 不作为已恢复内存）。

### 11.2 Manifest 与可见性

- 新 PG 格式 Manifest 由 014 定义；旧副本列表 `ChunkRef{replica_nodes}`、`CommitObject`、Metadata 可见性语义保持不变，013 未改 `proto/common.proto` 与 `MetadataStateMachine`。
- 写入应答 ≠ COMMITTED：对象可见性仍由 Metadata `CommitObject` 达成；Client 在上传完成后照旧走 `CommitObject`。

### 11.3 011 RDMA 对接点

- 013 固定 PGMap 已为每个成员提供 `raft_address` 与 `data_endpoint`；`storage_node_app` 保留 `CQUPT_RDMA_ENABLED` 下的 `StorageRdmaService` / `RdmaServer` 启停点。
- 后续 RDMA 地址字段按 011 计划扩展，不改变 013 的 `PgLayout` / `GetLayout` / `GetPGRoute` 契约与 `PgRouteResolver` 状态映射。

### 11.4 未做项与约束

- 未做项：共享监听端口、动态 PG 建删/迁移、Monitor 观测表持久化、`DataStateMachine` / `WriteChunk` / 新 Manifest 格式本身（均属 014 或后续 Core 演进）。
- 约束：不改 `raft_core`（源码无 `PgLayout|PgDirectory|PgGroupHost|pg_count`，链接仅 `raft_proto`，见 `BoundaryGuardTest`）；新测试独立文件（`tests/test_pg_layout.cpp`、`tests/test_monitor_pg.cpp`），不维护旧测试；4 核构建/测试命令见 §5、§10.1。
