# Contract: Data 写入命令、Gateway 与 WriteChunk RPC（014）

**对应**: FR-001 ~ FR-006、FR-014 ｜ **文件**: `modules/store/raft/data_command.{h,cpp}`、`data_group_write_gateway.{h,cpp}`、`modules/store/node/storage_node_service.{h,cpp}`、`proto/storage_node.proto`

## 1. DataCommand 二进制契约

见 `data-model.md` §1 与 `research.md` R1。补充固定约束：

- 常量（`namespace storedemo`）：
  - `kDataCommandEncodingVersion = 1`
  - `kDataCommandMaxHeaderBytes = 4096`
  - `kDataCommandMaxRequestIdBytes = 128`
  - `kDataCommandMaxChecksumValueBytes = 128`
- `EncodeDataCommand(command, max_chunk_bytes, out)` 返回 `kOk` 且 `out` 满足 `out->size() <= max_chunk_bytes + kDataCommandMaxHeaderBytes`；任一字段非法返回对应枚举且不修改 `out`。
- `DecodeDataCommand(bytes, max_chunk_bytes, out)` 必须拒绝：magic 不符（`kBadMagic`）、version != 1（`kUnsupportedVersion`）、type != 1（`kUnsupportedType`）、截断（`kTruncated`）、字段非法/长度不一致/identity 不一致（`kInvalidField`）、`payload_len > max_chunk_bytes` 或总长 > `max_chunk_bytes + kDataCommandMaxHeaderBytes`（`kTooLarge`）、解析完还有尾随字节（`kTrailingBytes`）。
- payload 允许含 `\0` 与任意非 UTF-8 字节；`DecodeDataCommand` 不得做文本转换。
- `DataCommand` 不包含 `pg_id` 字段；PG 归属由 Gateway 在提案前用 `ComputePgId` 校验。
- Data 组 `NodeConfig::limits`：`max_entry_bytes = max_chunk_bytes + kDataCommandMaxHeaderBytes`；其余 `RaftLimits` 保持默认；使用 Core 的 `ResolveRaftGrpcMessageLimitBytes` 自动放宽 Raft gRPC 上限。

## 2. `DataGroupWriteGateway`

```cpp
namespace storedemo {
class DataGroupWriteGateway {
 public:
  DataGroupWriteGateway(PgGroupHost *host,
                        clusterdemo::PgLayout layout,
                        std::string local_store_id,
                        std::size_t max_chunk_bytes);
  DataWriteOutcome WriteChunk(const WriteChunkRequest &request,
                              std::optional<std::uint32_t> request_pg_id) const;
};
}
```

- 生命周期：`PgGroupHost` 必须在 Gateway 之前构造并保持存活；Gateway 不拥有 host。
- `WriteChunk` 只读取/操作本地组；线程安全由 `PgGroupHost::NodeForPg` 返回的 `RaftNode`/状态机保证（Gateway 自身无状态）。
- 拒绝响应必须填写 `pg_id`（若 chunk_id 可解析）与明确 `error_detail`；`kNotLeader` 时尽可能填写 `leader_store_id/leader_endpoint`（从 `GetStatusSnapshot().leader_id` 在 `PgLayout` 成员表反查；查不到留空）。
- `kOk` 响应必须 `durable=true`、`log_index>0`、`term>0`、`size/checksum` 非空（来自 `DataStateMachine` 检查点或 `ProposeResult` + 请求校验）。
- 幂等：已存在同内容返回 `kOk, already_exists=true, durable=true`；不同内容返回 `kConflict`。
- 禁止：在 Gateway 内直接调用 `ChunkStore::WriteChunk`；只在 `DataStateMachine::Apply` 中落盘。

## 3. `proto/storage_node.proto` 追加

```proto
enum StorageNodeStatusCode {
  // ...existing 0..15 unchanged...
  STORAGE_NODE_STATUS_CODE_NOT_LEADER = 16;
}

message WriteChunkRequest {
  // ...existing 1..12 unchanged...
  optional uint32 pg_id = 13;
}

message WriteChunkResponse {
  // ...existing 1..6 unchanged...
  uint32 pg_id = 7;
  string group_id = 8;
  uint64 log_index = 9;
  uint64 term = 10;
  string leader_store_id = 11;
  string leader_endpoint = 12;
}
```

- `storage::StorageNodeStatusCode::STORAGE_NODE_STATUS_CODE_NOT_LEADER` ↔ `storedemo::StorageNodeStatusCode::kNotLeader`（C++ 枚举追加 `kNotLeader = 15`）。
- `WriteChunkRequest.pg_id` 未设置（proto3 has bits 为 false）时 Store 按 `ChunkID` 计算 PG；设置时若与计算值不一致返回 INVALID_ARGUMENT。
- `WriteChunkResponse.group_id = raftdemo::GroupIdToString(PgGroupHost::GroupIdForPg(pg_id))`（如 `DATA/2`）。
- `WriteChunkResponse.term` 为组内提交任期；`log_index` 为组内 Raft 日志下标；`durable=true` 仅在三条件（Commit + Apply + ChunkStore durable）满足后出现。
- `StorageNodeService::WriteChunk` 流程：
  1. 若注入 `data_gateway_ != nullptr`：翻译请求基础字段后调用 `data_gateway_->WriteChunk(store_request, request->has_pg_id() ? std::optional(request->pg_id()) : std::nullopt)`；按 `DataWriteOutcome` 填 `summary/status/size/checksum/state/durable/already_exists/pg_id/group_id/log_index/term/leader_*`。
  2. 若未注入（旧调用方/旧单测兼容）：保持原直接 `ChunkStore::WriteChunk` 路径，响应新字段默认 0/空。
  3. 校验错误（null 指针等）仍用既有 `MakeValidationError`/summary 风格。

## 4. 状态码映射（Gateway → RPC）

| Gateway 状态 | `StorageNodeStatusCode` | gRPC `summary.code` | retryable（客户端判断） |
| --- | --- | --- | --- |
| 成功 | `kOk`（`already_exists` 可 true） | `OK` | - |
| 非法参数/PG 不符/空 payload/非成员未知 PG | `kInvalidArgument` / `kNotFound` | `INVALID_ARGUMENT` / `NOT_FOUND` | 否 |
| 非 Leader | `kNotLeader` | `NOT_LEADER` | 是（按 hint/重查路由） |
| 摘要/大小不符 | `kChecksumMismatch` / `kInvalidArgument` | 对应码 | 否（`CHECKSUM_MISMATCH` 不可重试） |
| 幂等冲突 | `kConflict` | `CONFLICT` | 否 |
| Apply/IO 失败 | `kIoError`（含磁盘满等可映射 `kDiskFull`） | `IO_ERROR`/`DISK_FULL` | 否 |
| 提案超时 | `kTimeout` | `TIMEOUT` | 是 |
| 背压 | `kOverloaded` | `OVERLOADED` | 是 |
| 节点停止/复制失败/提交失败 | `kNodeUnavailable` | `NODE_UNAVAILABLE` | 是 |

> `StorageNodeStatusCode::IsRetriableStatus` 需将 `kNotLeader` 视为可重试（客户端会重新路由或按 hint 重试）；gRPC 层状态恒为 OK。

## 5. 可观测性

- 写确认日志/诊断字段：`pg_id`、`group_id`、`log_index`、`term`、`durable`、结果状态；不记录 payload/chunk 正文。
- 诊断需能区分三阶段（网络接收完成、Raft 提交完成、本地 Apply/ChunkStore 持久化完成）：`ProposeResult` 状态与 `DataWriteOutcome` 字段已经表达；如需日志，使用 `log_index/term/durable` 与失败 message。
