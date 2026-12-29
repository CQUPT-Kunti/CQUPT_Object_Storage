# Data Model: Data Raft 写入链路、PG Manifest 与 Client 单发（014）

**Feature**: `specs/014-data-raft` ｜ **Date**: 2026-12-29 ｜ **对应**: spec.md FR-001 ~ FR-015、plan.md

本文档描述 014 新增/扩展的数据实体、字段、校验规则与状态语义。所有实体为进程内运行模型、Raft 日志/快照载荷或 Proto 扩展，不新增独立存储文件（Chunk 正文仍由 `LocalDiskChunkStore` 负责）。

## 1. DataCommand（Raft 业务命令，`modules/store/raft/data_command.h`）

### 1.1 内存结构

```cpp
namespace storedemo {
enum class DataCommandType : std::uint8_t { kWriteChunk = 1 };
inline constexpr std::uint8_t kDataCommandEncodingVersion = 1U;
inline constexpr std::size_t kDataCommandMaxHeaderBytes = 4096U;
inline constexpr std::size_t kDataCommandMaxRequestIdBytes = 128U;
inline constexpr std::size_t kDataCommandMaxChecksumValueBytes = 128U;

struct DataCommand {
  std::uint8_t encoding_version{kDataCommandEncodingVersion};
  DataCommandType type{DataCommandType::kWriteChunk};
  std::string request_id;
  ChunkIdentity identity;          // chunk_id/object_id/version/chunk_index/offset
  std::uint64_t expected_size{0};
  ChunkChecksum expected_checksum;
  std::string payload;             // 原样字节，<= max_chunk_bytes
};

enum class DataCommandDecodeStatus : std::uint8_t {
  kOk = 0, kTruncated = 1, kBadMagic = 2, kUnsupportedVersion = 3,
  kUnsupportedType = 4, kInvalidField = 5, kTooLarge = 6, kTrailingBytes = 7,
};
DataCommandDecodeStatus EncodeDataCommand(const DataCommand &command,
                                          std::size_t max_chunk_bytes,
                                          std::string *out);
DataCommandDecodeStatus DecodeDataCommand(std::span<const std::uint8_t> bytes,
                                          std::size_t max_chunk_bytes,
                                          DataCommand *out);
std::string ToString(DataCommandDecodeStatus status);
}
```

### 1.2 编码布局（小端，`EncodeDataCommand` 输出）

| 偏移 | 字段 | 类型 | 约束 |
| --- | --- | --- | --- |
| 0 | magic | 4 bytes `DCMD` | 固定 |
| 4 | encoding_version | u8 | == 1 |
| 5 | command_type | u8 | == 1（write_chunk） |
| 6 | reserved | u16 | == 0 |
| 8 | request_id_len | u16 | 1..=128，非空 |
| 10 | request_id | bytes | UTF-8/ASCII 可打印由调用方保证，解码只查长度 |
| ... | chunk_id_len + chunk_id | u16 + bytes | `ValidateChunkId` 通过 |
| ... | object_id_len + object_id | u16 + bytes | `ValidateChunkObjectId` 通过 |
| ... | version | u64 | |
| ... | chunk_index | u32 | |
| ... | offset | u64 | |
| ... | expected_size | u64 | > 0 且 ≤ max_chunk_bytes |
| ... | checksum_algorithm | u8 | 0/1；编码要求 1（sha256） |
| ... | checksum_value_len + value | u16 + bytes | 非空且 ≤ 128 |
| ... | checksum_size_bytes | u64 | |
| ... | payload_len | u64 | 1..=max_chunk_bytes |
| ... | payload | bytes | 原样 |

- 固定头不含变长字段/payload 共 61 字节；整个头部（payload 前所有字节）≤ `kDataCommandMaxHeaderBytes`（4096）。
- 编码/解码双侧校验：`chunk_id` 解析出的 `{object_id, version, chunk_index}` 必须与独立字段一致；`identity.offset == offset`；`payload.size() == payload_len`；`expected_size` 与 `checksum.size_bytes`（若非 0）在命令层不强制相等（若期望大小与实际摘要 size 不匹配由 `ChunkStore::WriteChunk` 拒绝，保持既有语义）；越界/截断/尾随字节均拒绝。
- 解码为纯函数、不分配超过 `max_chunk_bytes + kDataCommandMaxHeaderBytes` 的缓冲（按长度先校验再读取）。

## 2. DataStateMachine（`modules/store/raft/data_state_machine.h`）

### 2.1 状态与检查点

```cpp
struct DataChunkCheckpoint {
  ChunkIdentity identity;
  std::uint64_t size{0};
  ChunkChecksum checksum;
  std::uint64_t applied_index{0};
  std::uint64_t applied_term{0};
};

class DataStateMachine final : public raftdemo::IStateMachine {
 public:
  DataStateMachine(std::uint32_t pg_id, std::shared_ptr<ChunkStore> chunk_store,
                   std::size_t max_chunk_bytes);
  // IStateMachine
  raftdemo::ApplyResult Apply(std::uint64_t index, std::uint64_t term,
                              std::span<const std::uint8_t> payload) override;
  void OnInternalEntryApplied(std::uint64_t index, std::uint64_t term) override;
  raftdemo::SnapshotResult SaveSnapshot(const std::string &file_path) const override;
  raftdemo::SnapshotResult LoadSnapshot(const std::string &file_path) override;
  std::optional<raftdemo::AppliedBoundary> GetAppliedBoundary() const override;
  // 诊断/网关
  std::optional<DataChunkCheckpoint> FindChunk(const std::string &chunk_id) const;
  std::size_t ChunkCount() const;
  std::uint64_t ApplyFailureCount() const;
  std::uint32_t PgId() const;
};
```

- 每个 `DATA/<pgid>` 组一个独立 `DataStateMachine` 实例；同一进程多个 PG 可共享同一个 `ChunkStore` 实例（chunk_id 全局唯一），但状态机/日志/快照/边界完全独立。

### 2.2 Apply 语义

1. `DecodeDataCommand(payload, max_chunk_bytes)` 失败 → `{false, ToString(status)}`，边界不变，`apply_failure_count_++`。
2. 构造 `WriteChunkRequest{request_id, identity, expected_size, expected_checksum, payload}` 调 `chunk_store_->WriteChunk`。
3. 成功判定：`response.status == kOk && response.durable`（`already_exists=true` 也满足）；记录/覆盖 `chunks_[chunk_id] = {identity, metadata.size, metadata.checksum, index, term}`，`last_applied_index_=index, last_applied_term_=term`，返回 `{true,"ok"}`。
4. 其他（`kConflict`/`kChecksumMismatch`/IO/磁盘满等）→ `apply_failure_count_++`，返回 `{false, response.error_detail}`；**不**更新检查点与边界（Core 不推进 `last_applied` 并令 `Propose` 返回 `kApplyFailed`）。
5. `OnInternalEntryApplied(index, term)`：只更新边界，不触碰 `ChunkStore` 与检查点。
6. 不检查/修改对象可见性；不发起网络/其他副本/Meta 请求。

### 2.3 快照 `PGDS1` 格式（小端）

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| magic | 5 bytes `PGDS1` | 占位符 `PGPH1` 不匹配 |
| version | u32 = 1 | 版本不符返回 `kVersionMismatch` |
| applied_index | u64 | 必须等于检查点/applied 边界 |
| applied_term | u64 | |
| chunk_count | u64 | 检查点条数 |
| records | `chunk_count` 条 | 见下 |
| trailer_fnv64 | u64 | 对前面所有字节的 FNV-1a 64 哈希 |

单条 record：`chunk_id(u16+bytes) | object_id(u16+bytes) | version(u64) | chunk_index(u32) | offset(u64) | size(u64) | checksum_alg(u8) | checksum_value(u16+bytes) | checksum_size(u64) | applied_index(u64) | applied_term(u64)`。

**保存规则（`SaveSnapshot`）**：

- 文件路径为空 → `kInvalidArgument`。
- 若 `applied_index > 0` 但检查点为空（无完整 chunk 元数据检查点）→ 返回 `kCorruptedData`（阻止 Core 压缩 WAL 前缀）。
- 快照内每条 record 的 `applied_index <= applied_index`（若大于则内部不一致，返回 `kCorruptedData`）。
- 对每条记录调 `ChunkStore::StatChunk({request_id="snapshot-check", chunk_id, verify_checksum=true})`；要求 `status==kOk`、`metadata.size==record.size`、`metadata.checksum` 与记录一致且 `IsReadableChunkState(metadata.state)`；任一失败返回 `kCorruptedData` 且不写文件。
- 写临时文件（`<file>.tmp` 由 `std::ofstream` + flush）成功后 rename 到 `file_path`；IO 失败返回 `kIoError`。

**加载规则（`LoadSnapshot`）**：

- 解析 magic/version/长度/字段/trailer，任何不一致返回 `kCorruptedData`（版本不符 `kVersionMismatch`）；旧 `PGPH1` 返回 `kCorruptedData`/`kVersionMismatch`。
- 解析到本地候选集合后，逐条对 `ChunkStore::StatChunk(verify_checksum=true)` 核对；任一缺失或不符返回 `kCorruptedData`，**不改**当前内存状态与边界。
- 全部通过后一次性替换 `chunks_` 与 `last_applied_index_/term_`，返回 `kOk`。
- 不信任传入文件中的 `last_applied` 作为恢复证据；`GetAppliedBoundary` 返回内存中实际恢复出的边界，由 Core 校验与快照元数据一致。

## 3. DataGroupWriteGateway（`modules/store/raft/data_group_write_gateway.h`）

### 3.1 输入/输出

```cpp
struct DataWriteOutcome {
  StorageNodeStatusCode status{StorageNodeStatusCode::kInvalidArgument};
  std::string error_detail;
  std::uint32_t pg_id{0};
  std::string group_id;             // raftdemo::GroupIdToString(GroupIdForPg(pg_id))，如 "DATA/2"
  std::uint64_t log_index{0};
  std::uint64_t term{0};
  std::uint64_t size{0};
  ChunkChecksum checksum;
  bool durable{false};
  bool already_exists{false};
  std::string leader_store_id;
  std::string leader_endpoint;
};
```

> 说明：`group_id` 在 `WriteChunkResponse` 中为字符串，契约固定为 `std::to_string(GroupId.group_id)`（`kGroupTypeData` 类型码由 `GroupId` 定义）；`pg_id` 单独字段已足够定位。实现时以契约 `data-write-api.md` 为准。

### 3.2 校验顺序与拒绝条件

| 步骤 | 条件 | 结果状态 |
| --- | --- | --- |
| 1 | `chunk_id` 非法 (`ValidateChunkId` 失败) | `kInvalidArgument` |
| 2 | `ComputePgId(chunk_id, layout.pg_count)` 失败 | `kInvalidArgument` |
| 3 | 请求显式 `pg_id` 存在且 != 计算的 `pg_id` | `kInvalidArgument` |
| 4 | `layout.groups[pg_id]` 不存在或本地 `store_id` 非成员 / `PgGroupHost` 无该组 | `kNotFound` |
| 5 | 本地节点不是该组 Leader（`role != "leader"`） | `kNotLeader`（带 hint） |
| 6 | `payload.empty()` 或 `payload.size() > max_chunk_bytes` | `kInvalidArgument` |
| 7 | `expected_size` 未设置/为 0/与 `payload.size()` 不符（沿用 ChunkStore 校验规则） | `kInvalidArgument` 或 `kChecksumMismatch`（按既有 translate 规则） |
| 8 | checksum 算法不支持/格式非法/与实际不符（由 ChunkStore 校验/Apply 发现） | `kInvalidArgument` / `kChecksumMismatch` |
| 9 | 幂等已存在且 size/摘要一致 | `kOk`，`already_exists=true`，`durable=true`，`log_index/term` 为检查点记录值 |
| 10 | 幂等已存在但 size/摘要不同 | `kConflict`（不覆盖） |

### 3.3 提案结果映射

| `ProposeStatus` | `StorageNodeStatusCode` | 备注 |
| --- | --- | --- |
| `kOk` | `kOk` | `durable=true`，`log_index/term` 取 `ProposeResult` |
| `kNotLeader` | `kNotLeader` | 填 leader hint（`ProposeResult.leader_id` 或当前状态快照） |
| `kInvalidCommand` | `kInvalidArgument` | |
| `kApplyFailed` | 含 “conflict” → `kConflict`，否则 `kIoError` | message 保留诊断 |
| `kTimeout` | `kTimeout` | retryable |
| `kOverloaded` | `kOverloaded` | retryable |
| `kNodeStopping` / `kReplicationFailed` / `kCommitFailed` | `kNodeUnavailable` | retryable |

### 3.4 写入状态机（单次请求）

```text
Received -> Validate(PG/Identity/Size/Checksum) -> LeaderCheck
   ├─ not member/unknown PG -> Reject(NotFound/InvalidArgument)
   ├─ not leader            -> Reject(NotLeader + hint)
   └─ leader
        ├─ FindChunk same content -> Ok(already_exists=true)
        ├─ FindChunk conflict     -> Reject(Conflict)
        └─ Propose(DataCommand)
             ├─ Ok            -> Ok(durable=true, log_index, term)
             └─ failure       -> MapStatus (Timeout/Overloaded/Conflict/IO/NotLeader...)
```

## 4. Proto 扩展（仅追加字段）

### 4.1 `proto/storage_node.proto`

| 消息 | 新字段 | 编号 | 说明 |
| --- | --- | --- | --- |
| `StorageNodeStatusCode` | `STORAGE_NODE_STATUS_CODE_NOT_LEADER` | 16 | 仅追加；C++ `StorageNodeStatusCode::kNotLeader = 15` |
| `WriteChunkRequest` | `optional uint32 pg_id` | 13 | 请求声明 PG；未设置时按 `ChunkID` 计算；设置时必须与计算值一致 |
| `WriteChunkResponse` | `uint32 pg_id` | 7 | 计算/确认的 PG |
| | `string group_id` | 8 | 组标识字符串（`GroupId` 数值十进制，见契约） |
| | `uint64 log_index` | 9 | 组内 Raft 日志索引 |
| | `uint64 term` | 10 | 提交任期 |
| | `string leader_store_id` | 11 | 非 Leader 时的 Leader 提示 |
| | `string leader_endpoint` | 12 | Leader 数据面 `data_endpoint` 提示 |

既有字段编号与语义不变；`TEXT` 中 `WriteChunkRequest` 既有 1–12。

### 4.2 `proto/common.proto`

| 消息 | 新字段 | 编号 | 说明 |
| --- | --- | --- | --- |
| `ChunkRef` | `optional uint32 pg_id` | 6 | v2 逐块必填；0 合法；legacy 不设置 |
| `ObjectRecord` | `optional uint32 manifest_version` | 12 | 1 = PG 格式；未设置 = legacy |
| | `optional uint64 chunk_size` | 13 | v2 必填，>0 |
| | `optional uint32 hash_version` | 14 | v2 必填，== 1 |
| | `optional uint64 map_epoch` | 15 | v2 必填，>=1 |

### 4.3 `proto/metadata.proto`

| 消息 | 新字段 | 编号 | 说明 |
| --- | --- | --- | --- |
| `CommitObjectRequest` | `optional uint32 manifest_version` | 10 | 同 `ObjectRecord` |
| | `optional uint64 chunk_size` | 11 | |
| | `optional uint32 hash_version` | 12 | |
| | `optional uint64 map_epoch` | 13 | |

## 5. Manifest v2 与 Meta 记录（`modules/raft/metadata_app/`）

### 5.1 业务记录扩展

```cpp
struct ChunkRef {
  std::string chunk_id;
  uint64_t offset = 0;
  uint64_t size = 0;
  std::vector<std::string> replica_nodes;   // legacy 必须非空；v2 可为空
  std::string checksum;                     // 64 hex sha256
  std::optional<uint32_t> pg_id;            // v2 必填，可为 0
};

struct ObjectRecord {
  // ... 既有字段 ...
  std::optional<uint32_t> manifest_version; // 1 = PG v2
  std::optional<uint64_t> chunk_size;
  std::optional<uint32_t> hash_version;
  std::optional<uint64_t> map_epoch;
};
```

### 5.2 格式判别

| 条件 | 解释 | 要求 |
| --- | --- | --- |
| `!manifest_version.has_value()` | legacy 副本列表 | 每块 `replica_nodes` 非空；新字段忽略（若携带也不参与语义） |
| `manifest_version == 1` | PG v2 | `chunk_size>0`、`hash_version==1`、`map_epoch>=1`；对象 `size>0` 时 `chunks` 非空且每块 `pg_id.has_value()`；`replica_nodes` 不要求/不校验；`size==0` 时 `chunks` 必须为空 |
| 其他 `manifest_version` | 非法 | 拒绝 |

### 5.3 `CommitObject` 校验矩阵（`ValidateMetadataCommand` + `MetadataStateMachine::Apply`）

| 编号 | 校验 | 层 | 拒绝结果 |
| --- | --- | --- | --- |
| V1 | bucket/object_key/object_id 非空 | Command | INVALID_ARGUMENT |
| V2 | 对象 `size == 0` 时 `chunks` 必须为空；`size > 0` 时 `chunks` 非空 | Command | INVALID_ARGUMENT |
| V3 | `chunk_index` 必须从 0 连续（`chunks[i].index == i`，由 `chunk_id` 解析或顺序隐含） | Command | INVALID_ARGUMENT |
| V4 | 无重复 `chunk_index` / 无重复 `chunk_id` | Command | INVALID_ARGUMENT |
| V5 | 每块 `chunk_id` 合法且解析出 `{object_id, version, chunk_index}` 与命令对象 `object_id/version` 和顺序索引一致 | Command | INVALID_ARGUMENT |
| V6 | 每块 `size > 0`；`offset` 连续无重叠（首块 offset=0；后块 offset=前块 offset+size）；最后 offset+size == 对象 `size`；`size` 累加 == 对象 `size` | Command | INVALID_ARGUMENT |
| V7 | 每块 checksum 为合法 SHA256（64 位 hex，大小写按既有规则）；若提供了 `ObjectRecord` 校验则按既有规则 | Command | INVALID_ARGUMENT |
| V8 | legacy：每块 `replica_nodes` 非空 | Command | INVALID_ARGUMENT |
| V9 | v2：对象级 4 字段齐全且合法（`chunk_size>0`、`hash_version==1`、`map_epoch>=1`），每块 `pg_id.has_value()`（0 合法） | Command | INVALID_ARGUMENT |
| V10 | 对象存在、未删除、bucket 活跃、状态为 PENDING | Apply | 拒绝（对象不发布） |
| V11 | `object_id` / `version` 与 PENDING 记录一致 | Apply | 拒绝 |
| V12 | 对象大小（若 PENDING 记录非 0）与提交 `size` 一致；`etag` 按既有规则 | Apply | 拒绝 |

- 通过后：`record.state = COMMITTED`，写入 `size/etag/chunks` 与 4 个 manifest optional 字段；`chunk_ref_index_` 记录含 `pg_id` 的完整 `ChunkRef`；旧 legacy 路径字段不变。
- 幂等：相同 `request_id` 重放按既有指纹/请求记录返回 `IDEMPOTENT_REPLAY`，重复提交已 COMMITTED 对象按既有 `STATE_CONFLICT`；`Abort/Delete`/墓碑保持既有语义。

### 5.4 Meta 文本命令与快照兼容

- 文本命令新增可选 key：`target_chunk_N_pg_id`（有值才写）、`target_manifest_version`、`target_chunk_size`、`target_hash_version`、`target_map_epoch`（有值才写）；解析缺失即 nullopt。旧命令文本仍按 legacy 解析。
- Meta 快照版本 `kMetadataStateMachineSnapshotVersion` 3 → 4：
  - v4 写入：`WriteChunkRef` 末尾追加 `u8 has_pg_id` +（有值则 `u32 pg_id`）；`WriteObjectRecord` 末尾追加 `has_manifest_version + u32`、`has_chunk_size + u64`、`has_hash_version + u32`、`has_map_epoch + u64`。
  - 读取：v3 按既有布局读取，新字段保持 nullopt（legacy）；v4 按新布局读取；其他版本 `kVersionMismatch`。
  - 快照写入仍原子 temp+rename；状态机重启测试覆盖 v3 快照加载后 legacy 对象可读。

## 6. Client 单发实体（`modules/store/transfer/pg_object_transfer.h`）

### 6.1 上传会话状态

```text
PrepareLayout (GetLayout)
  -> DiscoverMetadata (GetClusterView / seed 重定向)
  -> CreateWritePlan (CreateObject -> PENDING)
  -> ReadChunk[i] -> ComputeChecksum
  -> ResolveRouteByChunkId (kOk -> target; kNoLeader/TransportError -> backoff+re-resolve; NotFound/InvalidResponse -> fail)
  -> WriteChunk(target, pg_id, request_id, identity)
       ├─ kOk (durable) -> confirm[i]
       ├─ kNotLeader -> use hint (if valid member) or re-resolve; retry same request_id
       ├─ kTimeout/kOverloaded/kNodeUnavailable -> retry same target (bounded) or re-resolve
       └─ other -> fail (no CommitObject)
  -> All chunks confirmed (unordered completion allowed)
  -> Sort by chunk_index -> Build v2 Manifest -> CommitObject (exactly once)
  -> Committed? -> result.committed=true; else fail (object stays invisible)
```

- 空对象：跳过 Chunk 循环，直接空清单 `CommitObject`；`prepared_chunks` 为空。
- `write_chunk_attempts` 统计成功发送次数（用于断言 A09/B12 有效发送倍数 = 1）；正常无重试路径每个 Chunk 仅 1 次。
- 重试复用：同一上传内每个 Chunk 使用固定 `chunk_request_id = request.request_id + "/" + std::to_string(chunk_index)`；重试不改 identity/size/checksum；换 Leader 重试仍复用同一 `chunk_request_id`。
- 源文件 bouded 读取：每次仅持有一个 chunk 的 payload（≤ `chunk_size`），不得把整对象缓存在内存。

### 6.2 下载双格式

| 清单 | 目标解析 | 读取 | 失败处理 |
| --- | --- | --- | --- |
| legacy（无 `manifest_version`） | 每块 `replica_nodes` -> `GetClusterView` 存储节点 endpoint 列表（按既有顺序尝试） | `StorageTransferClient::ReadChunk` | 按既有可重试状态尝试下一副本；无可用目标失败 |
| v2（`manifest_version==1`） | 每块 `pg_id` -> `ResolveRouteByPgId` -> 当前 Leader `data_endpoint` | 只读该 Leader 的 `ReadChunk` | `kNoLeader/kTransportError` 退避重查；`kNotFound`（未应用/未持有）重查或退避重试（有界）；`kNotLeader` 用 hint/重查；绝不回落 members[0]/非 Leader；校验长度与摘要，失败不发布 |

- 输出：写临时文件（同目录），逐块按 `offset` 写入并校验，全部通过且对象级 checksum 验证后 `rename` 到 `destination_path`；失败清理临时文件。
- 返回状态复用 `ObjectTransferStatusCode`（`kOk/kInvalidArgument/kNotFound/kConflict/kDiscoveryUnavailable/kMetadataNotLeader/kMetadataRejected/kStorageRejected/kChecksumMismatch/kIoError/kTimeout/kInternalError`）；`kNoLeader` 归类为 `kDiscoveryUnavailable`（retryable）并在诊断中标明。

## 7. 不变量与状态边界

- `DATA/<pgid>` 组的 `GroupId` 仍只由 `PgGroupHost::GroupIdForPg` 产生；`DataStateMachine` 只服务该组 PG。
- 未提交日志在 Follower 上不写入 `ChunkStore`；`Apply` 只由 Core 在提交后驱动。
- 写成功 ⇒ Raft 提交 ∧ Apply 成功 ∧ `ChunkStore` durable；三者缺一不得返回成功。
- 对象可见性只由 Meta `CommitObject` 应用决定；`WriteChunk` 成功 ≠ 对象可见。
- `pg_id == 0` 是合法 PG；缺失与 0 必须区分（proto3 `optional` / `std::optional`）。
- Data 快照不完整/不一致 ⇒ `SaveSnapshot`/`LoadSnapshot` 失败 ⇒ Core 不压缩 WAL 前缀。
- 旧 legacy 清单/对象/旧配置/旧命令/旧 Meta 快照保持可读且语义不变。
