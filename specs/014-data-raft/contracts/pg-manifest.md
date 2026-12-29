# Contract: PG Manifest v2 与 Meta 校验（014）

**对应**: FR-009 ~ FR-012 ｜ **文件**: `proto/common.proto`、`proto/metadata.proto`、`modules/raft/metadata_app/metadata_records.h`、`metadata_command.{h,cpp}`、`metadata_state_machine.cpp`、`metadata_service_impl.cpp`、`modules/store/transfer/metadata_transfer_client.{h,cpp}`、`object_transfer.h`

## 1. Proto 追加（仅追加，既有字段/编号不变）

```proto
// proto/common.proto
message ChunkRef {
  // existing 1..5 unchanged
  optional uint32 pg_id = 6;
}

message ObjectRecord {
  // existing 1..11 unchanged
  optional uint32 manifest_version = 12; // 1 = PG v2; unset = legacy replica list
  optional uint64 chunk_size = 13;
  optional uint32 hash_version = 14;
  optional uint64 map_epoch = 15;
}

// proto/metadata.proto
message CommitObjectRequest {
  // existing 1..9 unchanged
  optional uint32 manifest_version = 10;
  optional uint64 chunk_size = 11;
  optional uint32 hash_version = 12;
  optional uint64 map_epoch = 13;
}
```

- 设置/读取：C++ `has_manifest_version()`/`manifest_version()`、`has_pg_id()`/`pg_id()`；禁止用默认 0 判别缺失。
- `metadata_transfer_client` 侧结构扩展：
  - `TransferCommittedChunk` 追加 `std::optional<std::uint32_t> pg_id;`
  - `TransferCommittedManifest` 追加 `std::optional<std::uint32_t> manifest_version; std::optional<std::uint64_t> chunk_size; std::optional<std::uint32_t> hash_version; std::optional<std::uint64_t> map_epoch;`
  - `MetadataTransferCommitObjectRequest` 追加同 4 个 object-level optional；
  - `CommitObject` 映射时设置这些 optional 与每块 `pg_id`；`GetObjectManifest`/`HeadObject` 映射时从 proto 读出（未设置保持 nullopt）；`ValidateCommitObjectRequest` 不因新字段缺失拒绝 legacy（允许空 `committed_chunks` 仅当 size==0 且 legacy/v2 合法；非空对象需块）。

## 2. 格式识别规则（唯一）

```text
if !manifest_version.has_value():        LEGACY
elif manifest_version.value() == 1:      PG_V2
else:                                    INVALID
```

- LEGACY：`replica_nodes` 非空（沿用旧语义）；`ChunkRef.pg_id` 若被设置忽略（不参与读取/下载）；`ObjectRecord` 新字段若设置不改变 legacy 解释（或按实现忽略并保留）；读取/校验/偏移/分块语义与 013 前完全一致。
- PG_V2：`chunk_size > 0`、`hash_version == 1`、`map_epoch >= 1`；对象 `size > 0` 时 `chunks` 非空且每块 `pg_id.has_value()`（0 合法）；不要求 `replica_nodes`，也不要求其为空；对象 `size == 0` 时 `chunks` 必须为空。
- 新对象由 014 Client 生成为 PG_V2；旧对象保持 LEGACY。

## 3. Meta `CommitObject` 校验矩阵

| 项 | 校验内容 | 位置 | 失败状态 |
| --- | --- | --- | --- |
| 1 | bucket/object_key/object_id 非空 | Command | INVALID_ARGUMENT |
| 2 | 空对象：`size==0` + `chunks.empty()`；非空对象：`size>0` + `chunks` 非空 | Command | INVALID_ARGUMENT |
| 3 | `chunks` 按 `chunk_index` 从 0 连续（第 i 块 index == i；总数 == 预期块数或仅由偏移累加校验） | Command | INVALID_ARGUMENT |
| 4 | 无重复 `chunk_id`（`chunk_index` 重复由 3 拒绝） | Command | INVALID_ARGUMENT |
| 5 | `chunk_id` 合法且解析出的 `object_id/version/chunk_index` 与对象命令字段/顺序一致 | Command | INVALID_ARGUMENT |
| 6 | 每块 `size > 0`；`offset` 首块 0 且连续（`chunks[i].offset == chunks[i-1].offset + chunks[i-1].size`）；末尾 `offset+size == size` 且 size 累加 == `size` | Command | INVALID_ARGUMENT |
| 7 | 每块 `checksum` 为合法 SHA256 hex（64 位 hex，不区分大小写但必须可解析） | Command | INVALID_ARGUMENT |
| 8 | LEGACY：每块 `replica_nodes` 非空 | Command | INVALID_ARGUMENT |
| 9 | PG_V2：4 个对象级字段齐全合法；每块 `pg_id` 已设置（0 合法） | Command | INVALID_ARGUMENT |
| 10 | 对象存在且为 PENDING、bucket 未删除 | Apply | STATE_CONFLICT / NOT_FOUND |
| 11 | `object_id`、`version`（提交非 0 时）与 PENDING 记录一致 | Apply | STATE_CONFLICT |
| 12 | 提交 `size` 与 PENDING 记录 `size`（非 0 时）一致 | Apply | STATE_CONFLICT |
| 13 | 重复提交：已 COMMITTED 返回既有 STATE_CONFLICT；同 `request_id` 重放返回既有 IDEMPOTENT_REPLAY；`Abort/Delete/墓碑` 语义不变 | Apply/Service | 既有码 |

> Meta 不查询 Monitor、不重算 `ComputePgId`、不校验远端持久化凭证；仅做结构 + PENDING 一致性校验。

## 4. 业务记录与编解码

- `metadata_records.h`：
  - `ChunkRef` 增加 `std::optional<uint32_t> pg_id;`，`HasReplicaNodes()` 保留；新增 `HasPgId()`。
  - `ObjectRecord` 增加 4 个 `std::optional` 字段（名称 `manifest_version/chunk_size/hash_version/map_epoch`）。
- 文本命令（`metadata_command.cpp`，仍为 V2 envelope）：
  - `AppendChunkFields`: 在既有 `target_chunk_N_*` 后追加 `target_chunk_N_pg_id`（仅 `pg_id.has_value()`）。
  - 对象字段（`AppendObjectRecordFields` 与 `kCommitObject` 分支）追加 `target_manifest_version`、`target_chunk_size`、`target_hash_version`、`target_map_epoch`（仅有值）。
  - `ParseChunkList`：`pg_id` key 可选，缺失为 nullopt；存在必须为 u32。
  - 对象解析：4 个 key 可选；解析失败（非数字/溢出）命令非法；缺 key 为 nullopt。
  - 旧命令文本（无新 key）解析结果与 013 完全一致。
- 命令相等/指纹（如实现有比较/序列化指纹）：把新字段纳入，确保幂等指纹区分 v1/v2 清单差异；具体在 `metadata_command.cpp` 现有 `Append*`/比较函数处同步。
- 状态机快照（`metadata_state_machine.cpp`）：
  - `kMetadataStateMachineSnapshotVersion` 2 → 3（现状代码为 v2）。
  - `WriteChunkRef` 末尾追加 `uint8 has_pg_id` + 有值则 `uint32 pg_id`；`ReadChunkRef` 按版本参数读取（v2 不读新字段，v3 读）。
  - `WriteObjectRecord` 末尾追加 4 组 `uint8 has + value`；`ReadObjectRecord` 同理按版本读取。
  - `LoadSnapshot` 接受 v2（新字段 nullopt）与 v3；其他版本 `kVersionMismatch`；`SaveSnapshot` 只写 v3。
  - `chunk_ref_index_` 保存的 `ChunkRef` 包含 `pg_id` 与 v2 字段来源的 ObjectRecord 一致性校验（恢复时既有 `ValidateRestoredState` 逻辑扩展：legacy 允许空 `pg_id`，v2 要求对象 4 字段且块 `pg_id` 已设置；旧 v2 快照按 legacy 校验）。

## 5. 服务层字段透传（`metadata_service_impl.cpp`）

- `MakeCommitObjectCommand`：拷贝 `CommitObjectRequest` 的 4 个 optional 字段与每个 `ChunkRef.pg_id`。
- `CreateObject`/`CommitObject` 响应、`HeadObject`/`ListObjects` 响应：用 `FillObjectRecord`（既有 helper，若存在则扩展）把 `ObjectRecord` 新字段和 `ChunkRef.pg_id` 填回 proto，legacy 对象不设置新 optional（保持 `has_* == false`）。
- 既有旧 RPC/字段行为不变。

## 6. 兼容验收点

1. 013 前生成的 legacy manifest（`ChunkRef{chunk_id,offset,size,replica_nodes,checksum}`）经 proto/命令/快照往返后逐字段相等，且 `has_manifest_version()==false`、`has_pg_id()==false`。
2. PG 0：`ChunkRef.pg_id=0` 经 proto/命令/快照往返保持 `has_pg_id()==true && pg_id()==0`，Meta 校验通过并按 PG 0 记录。
3. 旧 v2 Meta 快照可被 v3 读取加载，legacy 对象下载不退化。
4. 校验矩阵中任一项不满足时 `CommitObject` 拒绝（Command/Service 返回 INVALID_ARGUMENT 或 Apply 拒绝 STATE_CONFLICT），对象保持 PENDING/不可见。
