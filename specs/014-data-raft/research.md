# Research: Data Raft 写入链路、PG Manifest 与 Client 单发（014）

**Feature**: `specs/014-data-raft` ｜ **Date**: 2026-12-29 ｜ **来源**: spec.md + 013 已交付现状 + 《CQUPT Object Storage 固定集群优化与接口设计》V1.1

本文件记录规划阶段对关键技术选择的决策、理由与被否决的替代方案。所有 `[NEEDS CLARIFICATION]` 在此关闭。

## R1. DataCommand 二进制格式与日志/消息上限

- **Decision**: 新增 `modules/store/raft/data_command.{h,cpp}`，定义唯一写命令 `WriteChunk`（类型 1）的版本化二进制编码：

  | 字段 | 编码 | 说明 |
  | --- | --- | --- |
  | magic | 4 bytes `DCMD` | 固定 |
  | encoding_version | u8 = 1 | 不识别即拒绝 |
  | command_type | u8 = 1 | write_chunk；其他拒绝 |
  | reserved | u16 = 0 | 必须为 0 |
  | request_id | u16 len + bytes | ≤ 128 bytes |
  | chunk_id | u16 len + bytes | 沿用 `ValidateChunkId`，≤ 255 |
  | object_id | u16 len + bytes | 沿用 `ValidateChunkObjectId`，≤ 223 |
  | version | u64 LE | |
  | chunk_index | u32 LE | |
  | offset | u64 LE | |
  | expected_size | u64 LE | 必须 > 0 且 ≤ `max_chunk_bytes` |
  | checksum.algorithm | u8 | 0 unknown / 1 sha256 |
  | checksum.value | u16 len + bytes | ≤ 128 |
  | checksum.size_bytes | u64 LE | |
  | payload_len | u64 LE | 1..=max_chunk_bytes |
  | payload | payload_len bytes | 原样字节 |

  - 固定头（不含变长字段/payload）61 字节；契约固定头部总长上限 `kDataCommandMaxHeaderBytes = 4096`；`payload_len + header ≤ max_entry_bytes`。
  - `PgGroupHost` 为 Data 组 `NodeConfig::limits.max_entry_bytes = chunk_size + kDataCommandMaxHeaderBytes`（`chunk_size` 来自 `ClusterConfig::chunk_policy.chunk_size_bytes`，默认 4 MiB）。Raft gRPC 上限由 Core 内 `ResolveRaftGrpcMessageLimitBytes(limits)` 自动变为 `max_entry_bytes + 1 MiB`；`storage_node_app` 数据面上限已为 `chunk_size + 1 MiB`。
- **Rationale**: 固定长度前缀避免文本/JSON 解析歧义与 UTF-8 假设；payload 原样进入 Raft 日志与 WAL，符合 012 二进制日志契约；满块 4 MiB 需要略超默认 4 MiB 的单条日志上限，按组配置 `RaftLimits` 是 012 已提供的机制；`max_append_entries_bytes` 默认 512 KiB 无需改，因为 012 Replicator 对首条超预算条目的规则是单条放行（`replicator.cpp` 已实现）。
- **Alternatives considered**:
  - 复用 metadata 文本 key=value 命令格式：需要转义 payload 且体积膨胀、UTF-8 假设，二进制 payload 不可接受 → 否决。
  - 改全局默认 `RaftLimits.max_entry_bytes` 到 8 MiB：影响所有 Raft 组与既有 012 测试阈值假设 → 否决。
  - 在 Core 增加大 payload 分片通道：属于 Core 改动，超出 014 授权 → 否决。

## R2. DataStateMachine、快照检查点与压缩门禁

- **Decision**: 新增 `modules/store/raft/data_state_machine.{h,cpp}`，实现 `raftdemo::IStateMachine`：

  - 构造：`DataStateMachine(std::uint32_t pg_id, std::shared_ptr<ChunkStore> chunk_store, std::size_t max_chunk_bytes)`。
  - 状态：`mutex_`、`last_applied_index_/term_`、`std::unordered_map<ChunkId, ChunkCheckpoint>`（`ChunkIdentity identity; uint64 size; ChunkChecksum checksum; uint64 applied_index; uint64 applied_term;`）、`apply_failure_count_`。
  - `Apply(index, term, payload)`: 解码 `DataCommand`；不合法直接 `{false, reason}` 且不推进边界；调 `ChunkStore::WriteChunk`；当且仅当 `status==kOk && durable`（含 `already_exists=true`）时更新检查点与边界并返回 `{true,"ok"}`；其他状态返回 `{false, ...}`，不改边界（Core 会因 Apply 失败停止推进 `last_applied`，`Propose` 返回 `kApplyFailed`）。
  - `OnInternalEntryApplied(index, term)`: 仅推进边界，不写 `ChunkStore`。
  - 快照格式 `PGDS1`（全小端）：
    `magic(5 "PGDS1") | version(u32=1) | applied_index(u64) | applied_term(u64) | chunk_count(u64) | record[chunk_count] | trailer_fnv64(u64)`；
    单条 record：`chunk_id(u16+bytes) | object_id(u16+bytes) | version(u64) | chunk_index(u32) | offset(u64) | size(u64) | checksum_alg(u8) | checksum_value(u16+bytes) | checksum_size(u64) | applied_index(u64) | applied_term(u64)`。
  - `SaveSnapshot`: 取快照副本；若 `applied_index>0` 且记录为空或边界字段不一致，视为不完整检查点返回失败（`kCorruptedData`）；对每条记录调用 `ChunkStore::StatChunk({chunk_id, verify_checksum=true})`，要求 `status==kOk`、`metadata.size==record.size`、`metadata.checksum` 一致且 state 可读，否则返回 `kCorruptedData` 不落盘；全部通过后原子写 temp+rename。
  - `LoadSnapshot`: 校验 magic/version/fnv trailer/完整解析/无尾随字节；逐条与 `ChunkStore::StatChunk(verify_checksum=true)` 核对，任一缺失或不符返回 `kCorruptedData`（不改内存状态与边界）；旧占位 `PGPH1` 或版本不符返回 `kVersionMismatch`/`kCorruptedData`。成功后才替换内存检查点与边界。
  - `GetAppliedBoundary`: 返回自身边界（Core 用于核验 SaveSnapshot 后与待快照边界一致，不一致拒绝压缩）。
  - 诊断访问器：`FindChunk(chunk_id)`、`ChunkCount()`、`ApplyFailureCount()`。
- **Rationale**: 012 Core 的压缩门禁是“`SaveSnapshot` 成功 + 状态机 `GetAppliedBoundary` 等于待快照边界 + 快照元数据匹配”（`raft_snapshot.cpp`），只要 `SaveSnapshot` 发现检查点不完整/ChunkStore 不一致就返回失败，Core 不会压缩 WAL 前缀，满足 M15/B07 且不改 Core；`last_applied_` 仅内存态，恢复时由 `LoadSnapshot` 重建并核对。
- **Alternatives considered**:
  - 在 Core 增加“检查点完整性”专用回调：需要改 Core/接口 → 否决。
  - 快照仅保存应用边界（沿用占位状态机）：会在无数据检查点时压缩 WAL → 违反 M15/B07 → 否决。
  - 每次写后同步快照：性能与语义都不必要；快照由 Core 阈值/定时触发 → 否决。

## R3. Leader 受理与 DataGroupWriteGateway 状态映射

- **Decision**: 新增 `modules/store/raft/data_group_write_gateway.{h,cpp}`：

  ```cpp
  struct DataWriteOutcome {
    StorageNodeStatusCode status{StorageNodeStatusCode::kInvalidArgument};
    std::string error_detail;
    std::uint32_t pg_id{0};
    std::string group_id;          // GroupIdToString(GroupIdForPg(pg_id))，如 "DATA/2"
    std::uint64_t log_index{0};
    std::uint64_t term{0};
    std::uint64_t size{0};
    ChunkChecksum checksum;
    bool durable{false};
    bool already_exists{false};
    std::string leader_store_id;
    std::string leader_endpoint;
  };

  class DataGroupWriteGateway {
   public:
    DataGroupWriteGateway(PgGroupHost *host, clusterdemo::PgLayout layout,
                          std::string local_store_id, std::size_t max_chunk_bytes);
    DataWriteOutcome WriteChunk(const WriteChunkRequest &request,
                                std::optional<std::uint32_t> request_pg_id);
  };
  ```

  - 校验顺序：`pg_id = ComputePgId(chunk_id, layout.pg_count)`（失败 -> INVALID_ARGUMENT）；`request_pg_id.has_value() && *request_pg_id != pg_id` -> INVALID_ARGUMENT；本地组成员检查（`host->NodeForPg(pg_id)` 为空 -> NOT_FOUND/INVALID_ARGUMENT）；`payload` 非空且 `≤ max_chunk_bytes`（0 字节拒绝，INVALID_ARGUMENT）；`expected_size`/checksum 合法（复用 `ChunkStore` 的校验规则，摘要/期望大小不符 -> INVALID_ARGUMENT/CHECKSUM_MISMATCH，按既有 `WriteChunk` translate 规则一致）；Leader 角色检查（`GetStatusSnapshot().role != "leader"` -> NOT_LEADER 并填 hint）。
  - 幂等快速路径：`DataStateMachine::FindChunk` 命中且 `size` 与摘要一致 -> `kOk, already_exists=true, durable=true`，`log_index/term` 取记录值；size/摘要不同 -> `kConflict`。
  - 提案：`DataCommand` 编码后 `node->Propose(Command{payload})`；映射：
    | ProposeStatus | StorageNodeStatusCode |
    | --- | --- |
    | `kOk` | `kOk`（`durable=true`，`log_index/term` 取 ProposeResult） |
    | `kNotLeader` | `kNotLeader`（新增枚举，见下，retryable，带 hint） |
    | `kInvalidCommand` | `kInvalidArgument` |
    | `kApplyFailed` | 按状态机错误判定：包含 conflict -> `kConflict`，否则 `kIoError` |
    | `kTimeout` | `kTimeout`（retryable） |
    | `kOverloaded` | `kOverloaded`（retryable） |
    | `kNodeStopping`/`kReplicationFailed`/`kCommitFailed` | `kNodeUnavailable`（retryable） |

    **NotLeader 状态码**：`StorageNodeStatusCode` 枚举当前没有 `kNotLeader`；为不改变既有枚举编号/语义，`proto/storage_node.proto` 的 `StorageNodeStatusCode` 追加 `STORAGE_NODE_STATUS_CODE_NOT_LEADER = 16;`（纯追加），`store_types.h` 同步追加 `kNotLeader = 15`（C++ 枚举未显式编号连续追加），并在 `ToString/IsRetriableStatus/客户端映射` 补映射；`WriteChunkResponse` 携带 `leader_store_id/leader_endpoint` 供 Client 重试。
  - Leader hint：由 `GetStatusSnapshot().leader_id` 在 `PgLayout.groups[pg_id].members` 中反查 `store_id/data_endpoint`。
- **Rationale**: 所有校验与状态映射集中在一处便于审计；复用了 Core `Propose` 的同步语义（多数派复制 + commit + Apply 后才返回），天然满足三条件；Follower/非成员在提案前拒绝，不产生业务日志、不写盘。
- **Alternatives considered**:
  - 在 `StorageNodeService::WriteChunk` 内直接写校验：服务层会继续膨胀且难以单测 → 否决。
  - 新增 `NOT_LEADER` gRPC 状态码而非业务状态码：既有服务统一用 `StorageNodeResponseSummary.code` 且 gRPC 状态恒 OK，保持风格 → 否决。
  - 在 gateway 中用 `ChunkStore::StatChunk` 做幂等快速路径：需要共享 ChunkStore 且无法拿到 `log_index/term`；由状态机检查点提供更准确 → 否决。

## R4. PG Manifest v2 与旧格式兼容

- **Decision**: 用 proto3 `optional` 表达显式存在性（vcpkg protobuf 支持 proto3 optional）：
  - `common.proto ChunkRef`: 追加 `optional uint32 pg_id = 6;`
  - `common.proto ObjectRecord`: 追加 `optional uint32 manifest_version = 12; optional uint64 chunk_size = 13; optional uint32 hash_version = 14; optional uint64 map_epoch = 15;`
  - `metadata.proto CommitObjectRequest`: 追加 `optional uint32 manifest_version = 10; optional uint64 chunk_size = 11; optional uint32 hash_version = 12; optional uint64 map_epoch = 13;`
  - 判别：
    - `manifest_version` 未设置 → legacy：`replica_nodes` 非空（沿用既有规则），字段语义/读取不变；对象级字段忽略。
    - `manifest_version == 1` → PG v2：`chunk_size>0`、`hash_version==1`、`map_epoch>=1`、每个 `ChunkRef.pg_id` 已设置（0 合法）、不要求 `replica_nodes`（可为空）；其他 `manifest_version` 拒绝。
  - `metadata_records.h`: `ChunkRef` 增加 `std::optional<std::uint32_t> pg_id;`；`ObjectRecord` 增加 `std::optional<ManifestFields>` 或 4 个 optional 字段（与 proto 对齐）；`ChunkRef::IsValid` 扩展：legacy 要求 `replica_nodes` 非空，v2 要求 `pg_id.has_value()`。
  - 文本命令编码（`metadata_command.cpp`）：`AppendChunkFields` 增加 `target_chunk_N_pg_id`（仅当有值）；对象级增加 `target_manifest_version/target_chunk_size/target_hash_version/target_map_epoch`（仅当有值）；解析端缺 key 保持 nullopt（旧命令天然按 legacy 解析）。
  - Meta 快照：版本 `kMetadataStateMachineSnapshotVersion` 从 2 升到 3（现状代码为 v2）；v3 `ChunkRef` 末尾追加 optional 字节标记+值、`ObjectRecord` 末尾追加 4 个 optional；`LoadSnapshot` 接受 v2（按 legacy 字段读，新增字段 nullopt）与 v3（读新字段）。
- **Rationale**: 单字段判别避免“靠 `replica_nodes` 是否为空猜格式”；proto3 optional 精确表达 PG 0 与“未填”；旧命令/旧快照无需迁移即可读；新增字段位置在尾部，读取逻辑兼容成本低。
- **Alternatives considered**:
  - 用 `pg_id=0` 表示未填：无法表达 PG 0 → 否决。
  - 新建独立 `PgManifest` proto 消息/RPC：改动 RPC 集合与所有调用方，超出追加字段的最小兼容策略 → 否决。
  - 新格式拒绝旧字段共存的 `replica_nodes`：兼容期内可能导致旧读取方困惑；v2 允许留空但不强制清空，读取按 v2 判别 → 不额外拒绝非空（仅不要求/不虚构）。

## R5. Meta `CommitObject` 校验位置与规则

- **Decision**:
  - 结构校验在 `ValidateMetadataCommand`（`metadata_command.cpp`）完成纯函数检查：至少 1 块（非空对象）/空清单仅对象大小 0；`chunk_index` 从 0 连续；无重复 `chunk_index`/`chunk_id`；每块 `chunk_id` 合法且 `ParseChunkId` 的 `{object_id, version, chunk_index}` 与命令一致；`offset` 从 0 按 `size` 连续累加无重叠越界；逐块 `size>0`、`checksum` 为合法 sha256 64 hex；累加和 == 对象 `size`；v2 字段完整性（`manifest_version==1` 时 4 字段与每块 `pg_id`）；legacy `replica_nodes` 非空。
  - 状态机 `Apply`（`metadata_state_machine.cpp`）校验与 PENDING 记录一致性：`object_id`/`version` 与 PENDING 对象一致、对象存在且为 PENDING、bucket 活跃、`payload.size == object.size`（`CreateObject` 已写 size 时校验）、`etag` 允许为空/按既有行为。失败返回 `MakeApplyFailure(...)`，不发布对象、不改记录；`CommitObject` 幂等由既有请求指纹/请求记录机制保持。
  - `MetadataServiceImpl::CommitObject` 构造 `MetadataCommand` 时拷贝新字段与 `pg_id`；`HeadObject`/`ListObjects` 响应把 `ObjectRecord` 新字段与 `ChunkRef.pg_id` 填回 proto。
- **Rationale**: 与既有“命令校验纯函数 + 状态机应用校验”分层一致；结构错误在 RPC 入口即明确拒绝（不消耗 Raft 日志），状态相关错误在 Apply 拒绝；列表/快照与 proto 通过记录结构统一。
- **Alternatives considered**:
  - 在 Apply 中重算 `ComputePgId` 校验 `pg_id`：需要 `cluster` 依赖进入 metadata_app，且固定布局变更/对象创建与提交时布局一致性不在权威职责内 → 否决（只校验字段合法与一致性范围）。
  - 在服务层绕过 command 校验直接拒绝：Apply 重放仍需校验，会重复逻辑 → 否决。

## R6. Client 单发上传编排

- **Decision**: 新增紧凑模块 `modules/store/transfer/pg_object_transfer.{h,cpp}`（`PgObjectTransfer`），不复用 4400+ 行的旧 `ObjectTransfer` 上传执行：

  ```cpp
  struct PgUploadRequest {
    std::string request_id, cluster_id, bucket, object_key, object_id;
    std::filesystem::path source_path;
    std::uint64_t chunk_size{0};        // 0 -> layout 不可得时由 caller 传 chunk_policy
    std::uint64_t client_time_unix_ms{0};
  };
  struct PgDownloadRequest {
    std::string request_id, cluster_id, bucket, object_key, object_id;
    std::optional<std::uint64_t> version;
    std::filesystem::path destination_path;
  };
  struct PgUploadResult / PgDownloadResult { ObjectTransferStatusCode status;
    std::string error_detail; TransferSessionSnapshot session;
    std::optional<TransferCommittedManifest> manifest;
    std::vector<ObjectTransferDiagnostic> diagnostics;
    bool committed{false}; bool checksum_verified{false};
    std::vector<TransferCommittedChunk> committed_chunks;
    std::uint32_t write_chunk_attempts{0}; // 用于 A09/B12 发送倍数统计
  };
  class PgObjectTransfer {
   public:
    PgObjectTransfer(std::shared_ptr<viewdemo::ViewNodeClient> view_client,
                     std::shared_ptr<MetadataTransferClient> metadata_seed,
                     std::shared_ptr<StorageTransferClient> storage_client,
                     PgObjectTransferConfig config = {});
    PgUploadResult Upload(const PgUploadRequest &request) const;
    PgDownloadResult Download(const PgDownloadRequest &request) const;
  };
  ```

  - 上传步骤：
    1. `ViewNodeClient::GetLayout` 取 `PgLayoutInfo`（`pg_count/hash_version/map_epoch`；`PgLayoutInfo` 不含分块大小，`chunk_size` 由调用方传入，`storage_client` 使用 `config.chunk_size`，为 0 返回 `kInvalidArgument`）。
    2. 发现 Metadata endpoint（复用既有 `ViewNodeClient::GetClusterView` 或 `metadata_seed` 重定向）；调用 `MetadataTransferClient::CreateWritePlan`（沿用其 `CreateObject` 与 `object_id/version/chunk_size` 生成）；透明处理 `NotLeader` 重定向。
    3. 按 `chunk_size` 从源文件逐块读取（bounded，每块 ≤ chunk_size；空文件零块）、计算每块 sha256；对每块：
       - `ComputePgId(chunk_id, layout.pg_count)`；
       - 解析目标：`ResolveRouteByChunkId(*view_client, cluster_id, chunk_id, layout)`；
       - `ResolveRoute` 状态处理：`kOk` -> 目标 `data_endpoint`；`kNoLeader` -> 退避后重查（上限 N 次/超时），不取 `members[0]`；`kNotFound`/`kInvalidResponse` -> 失败诊断；`kTransportError` -> 退避重查。
       - 调 `StorageTransferClient::WriteChunk`（`request_id` 对同块重试复用：`<upload_request_id>:<chunk_index>`；identity 一致；`pg_id` 透传）；若返回 `kNotLeader`：若响应有 `leader_store_id/leader_endpoint` 可直接用作下一目标（并按契约验证该 endpoint 属于该 PG 成员），否则重查 Monitor；`kNoLeader` 同上；可重试状态（Timeout/Overloaded/NodeUnavailable）重试同目标；重试仍复用同一 request_id 与 identity。
       - 成功块记入 `confirmed[chunk_index]`，允许乱序；`write_chunk_attempts` 计数用于断言正常路径倍数 1。
    4. 全部预期块确认成功后，按 `chunk_index` 排序组装 `TransferCommittedManifest`（`manifest_version=1`, `chunk_size`, `hash_version=1`, `map_epoch`, 每块 `pg_id`、`replica_nodes` 留空）并**只调用一次** `MetadataTransferClient::CommitObject`；`CreateWritePlan` 产生的 `object_id/version/size/etag` 原样使用；空对象空清单。
    5. Commit 前不改变可见性；Commit 失败不返回成功；返回 `committed` 仅在 `CommitObject` 响应明确 COMMITTED（或幂等重放）时置 true；`committed_chunks` 作为 cleanup candidate 诊断保留。
- **Rationale**: 单发语义与重试状态机清晰可控；复用现有 `MetadataTransferClient`/`StorageTransferClient` 适配层与 `PgRouteResolver`；不触碰旧 `ObjectTransfer` 的扇出执行与旧测试；`PgObjectTransfer` 可被 `storage_client` 与测试直接实例化。
- **Alternatives considered**:
  - 在旧 `ObjectTransfer` 内加分支：需要绕过其 `CreateWritePlan` 的 `selected_replica_nodes` 校验/多副本执行/并发预算，改动面大且易回归 → 否决。
  - Client 直接调底层 `MetadataService`/`StorageNodeService` stub：丢失既有重定向/诊断/状态映射 → 否决。
  - 并发上传：014 允许顺序或受控并发；015 再做并行复制窗口调优；先保证每块单发与顺序提交 → 推迟。

## R7. 下载双格式与 Leader 应用确认

- **Decision**: `PgObjectTransfer::Download` 走 `MetadataTransferClient::GetObjectManifest` 取 COMMITTED 清单：
  - 若清单为 legacy（无 `manifest_version`）：按每块 `replica_nodes` 经 `ViewNodeClient::GetClusterView` 节点表解析 `node_id -> endpoint`（与旧路径一致的选节点/重试策略），逐块 `ReadChunk`；保持旧对象可读。
  - 若 `manifest_version == 1`：对每块用 `ResolveRouteByPgId(*view_client, cluster_id, pg_id)` 找当前 Leader 的 `data_endpoint`，只向该 endpoint `ReadChunk`；`kNoLeader`/`kTransportError` 退避重查；`ReadChunk` 返回 `kNotFound`（Leader 尚未 Apply/未持有）时重查路由或退避重试，绝不回落到非 Leader/`members[0]`；`kNotLeader` 采用 hint 或重查。
  - 每块校验返回长度与（若清单带 checksum）摘要；全部块成功后写临时文件、逐块按偏移拼接、对象级校验通过后 `rename` 发布；任一失败清理临时文件并返回对应 `ObjectTransferStatusCode`。
  - `ReadChunk` 侧无需新 proto：Leader 上 `ChunkStore::ReadChunk` 只有在 Apply 写入后才存在，未应用天然返回 `kNotFound`；`verify_checksum=true` 校验内容。
- **Rationale**: 双格式共用同一紧凑下载器，legacy 兼容明确；新格式只依赖 Monitor 路由，不需要 `replica_nodes`；Leader Apply 确认由 ChunkStore 存在性 + 校验保证，无需额外 Core 读屏障（spec 不要求线性一致读）。
- **Alternatives considered**:
  - 让 Follower 也可读（任意副本读取）：偏离“按 PG 路由到当前 Leader 读取”与 Leader 确认语义 → 否决。
  - 扩展 `ReadChunkRequest` 增加 `pg_id` 并在 Store 校验 Leader：需求要求的是“Leader 确认本地已应用/持有”，ChunkStore 读取本身满足；如测试需要严格拒绝 Follower，可加但会增加 proto 面；留作 015 读写优化评估 → 本阶段不做。
  - 复用旧 `ObjectTransfer` 下载：其 `ValidateManifestLayout` 强制每块 `replica_nodes` 非空，需要大改并影响旧路径 → 否决。

## R8. 测试与验证策略

- **Decision**:
  - 不维护旧测试；新增独立 `tests/test_data_raft.cpp`，注册 `test_data_raft` 目标（`storage_modules` + `raft_metadata_app` + `GTest::gtest_main`），按阶段扩展：
    - US1：`DataCommand` 编解码向量/非法输入/满块；`DataStateMachine` Apply/失败不推进/检查点/快照 `PGDS1`（含缺失 chunk 拒绝、`PGPH1` 拒绝）；`PgGroupHost` + 3 节点真实组 + `StorageNodeService`/`StorageNodeClient` 环回：Leader 写/三副本落盘、Follower NOT_LEADER 不写、非成员/错 PG/坏摘要拒绝、幂等/CONFLICT、双 PG 隔离；Gateway 单元（mock/真实节点）。
    - US2：3 Store + Monitor + Metadata（真实 `MetadataNode`/`raft_metadata_app`）环回集成：10 MiB（4/4/2）上传，`write_chunk_attempts` = 每块 1、目标为 Leader；乱序完成/乱序返回仍按 `ChunkIndex` 提交且 `CommitObject` 调用 1 次（通过测试内包装 `MetadataTransferClient` 计数）；无 Leader/换主重试成功不扇出、不取 `members[0]`；0/1 字节、4 MiB−1、4 MiB、4 MiB+1、10 MiB 内容逐字节一致；上传后未 Commit Head/List 不可见，Commit 后可见；Commit 失败不可见。
    - US3：Proto/命令/快照往返（v2 与 legacy、PG 0/PG>0、ObjectRecord/CommitObjectRequest 字段）；`ValidateMetadataCommand` 校验矩阵；legacy 对象下载不退化；v2 对象按 `pg_id` 经 Monitor 读取，Leader 未应用返回可重试失败；坏块/坏摘要不发布。
    - US4：Data 组快照保存/关闭重启/恢复 + WAL 后缀续放；ChunkStore 缺块/摘要不符时 Save/Load 失败且 WAL 前缀未被压缩（检查元数据/WAL 首索引）；边界守护：`modules/raft` 除 `metadata_app` 外 grep `DataCommand|DataStateMachine|PgGroupHost|pg_count` 为 0，`raft_core` 链接目标仍仅 `raft_proto`；4 核全量回归。
  - 回归：013 `test_pg_layout`（8）+ `test_monitor_pg`（22）+ 012 的 7 个测试（62）；命令统一 `TMPDIR=<repo>/build/tmp taskset -c 0-3 cmake --build build --target ... --parallel 4`。
- **Rationale**: 覆盖每个用户故事的独立测试与跨组件集成，全部可环回运行；真实 `MetadataNode`/Store 组确保“每块单发/三条件确认/可见性权威”不是 mock 假象。
- **Alternatives considered**:
  - 扩展旧 `test_storage_*`/`test_storage_upload_integration`：违反用户约定且旧用例依赖扇出语义 → 否决。
  - 只做单元测试：无法验证 A09/B12 与三副本实际落盘 → 否决。
