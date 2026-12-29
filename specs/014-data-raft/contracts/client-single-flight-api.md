# Contract: Client 单发上传与双格式下载（014）

**对应**: FR-007、FR-008、FR-011、FR-012 ｜ **文件**: `modules/store/transfer/pg_object_transfer.{h,cpp}`、`modules/store/transfer/storage_transfer_client.h`、`metadata_transfer_client.{h,cpp}`、`object_transfer.h`、`apps/storage_client.cpp`

## 1. 模块接口

```cpp
namespace storedemo {
struct PgObjectTransferConfig {
  std::uint32_t max_route_attempts{8};        // 路由/无 Leader 重查次数上限
  std::uint32_t max_write_attempts{4};        // 单块写重试次数上限（含首次）
  std::uint32_t max_read_attempts{4};         // 单块读重试次数上限（含首次）
  std::chrono::milliseconds retry_backoff{20};
  std::chrono::milliseconds route_timeout{200};
  std::uint64_t max_inflight_chunk_bytes{0};  // 0 = 默认（仅单块 bounded；014 不做并行窗口）
  std::string chunk_request_id_suffix{"data-write"};
};

struct PgUploadRequest {
  std::string request_id;
  std::string cluster_id;
  std::string bucket;
  std::string object_key;
  std::string object_id;
  std::string etag;                          // 可选；空则由对象摘要生成/沿用 Meta 既有要求
  std::filesystem::path source_path;
  std::uint64_t chunk_size{0};               // 0 = 使用 layout/cluster 默认 chunk size
  std::uint64_t client_time_unix_ms{0};
};

struct PgUploadResult {
  ObjectTransferStatusCode status{ObjectTransferStatusCode::kOk};
  std::string error_detail;
  TransferSessionSnapshot session;
  std::vector<TransferPreparedChunk> prepared_chunks;
  std::vector<TransferCommittedChunk> committed_chunks;
  std::optional<TransferCommittedManifest> committed_manifest;
  std::vector<ObjectTransferDiagnostic> diagnostics;
  bool commit_attempted{false};
  bool committed{false};
  std::uint32_t write_chunk_attempts{0};    // 实际调用 WriteChunk 的总次数
  std::uint32_t write_chunk_retries{0};
  std::uint32_t commit_attempts{0};         // 正常路径恒为 1
  [[nodiscard]] bool ok() const;
};

struct PgDownloadRequest {
  std::string request_id;
  std::string cluster_id;
  std::string bucket;
  std::string object_key;
  std::string object_id;
  std::optional<std::uint64_t> version;
  std::filesystem::path destination_path;
};

struct PgDownloadResult {
  ObjectTransferStatusCode status{ObjectTransferStatusCode::kOk};
  std::string error_detail;
  TransferSessionSnapshot session;
  std::optional<TransferCommittedManifest> manifest;
  TransferObjectChecksumFacts downloaded_object_checksum;
  std::vector<ObjectTransferDiagnostic> diagnostics;
  bool checksum_verified{false};
  std::uint32_t read_chunk_attempts{0};
  [[nodiscard]] bool ok() const;
};

class PgObjectTransfer {
 public:
  PgObjectTransfer(std::shared_ptr<viewdemo::ViewNodeClient> view_client,
                   std::shared_ptr<MetadataTransferClient> metadata_client,
                   std::shared_ptr<StorageTransferClient> storage_client,
                   PgObjectTransferConfig config = {});
  PgUploadResult Upload(const PgUploadRequest &request) const;
  PgDownloadResult Download(const PgDownloadRequest &request) const;
};
}
```

- `metadata_client` 可为“种子”客户端（与旧 `ObjectTransfer` 约定一致）：当 `cluster_id` 非空时通过 `ViewNodeClient::GetClusterView` 发现 Metadata leader endpoint，失败时回退使用种子客户端；`NotLeader` 响应按 `leader_hint` 重定向（上限次数有界）。
- `view_client` 不得为空（`Upload`/`Download` 均需要 `GetLayout`/`GetPGRoute`/`GetClusterView`）；`storage_client` 不得为空；构造时为空抛 `std::invalid_argument`。

## 2. 上传流程契约

1. **布局**：`view_client->GetLayout(cluster_id)`；失败（传输/状态码）→ `kDiscoveryUnavailable` 或 `kMetadataRejected`（按契约表）。记录 `pg_count/hash_version/map_epoch`；`chunk_size` 由请求提供（`storage_client` 使用 `config.chunk_size`），`chunk_size == 0` 返回 `kInvalidArgument`（`PgLayoutInfo` 不含分块大小）。
2. **创建 PENDING 对象**：调用 `MetadataTransferClient::CreateWritePlan`（`chunk_size`、`desired_replica_count/revision` 按 `layout.replica_count` 或配置默认；本路径不使用其 `selected_replica_nodes`）。请求返回 `object_id/version/chunk_size/object_checksum`；`object_checksum` 若缺省由客户端对源文件流式计算（每块摘要 + 对象 checksum/etag 按既有规则）。
3. **分块**：按 `chunk_size` 顺序读源文件；空文件 0 块；每块 `size ∈ [1, chunk_size]`；计算 `ChunkIdentity{chunk_id = MakeChunkId(object_id, version, index), object_id, version, chunk_index, offset}` 与 `ChunkChecksum(SHA256)`。
4. **单块写入**：
   ```
   for attempt in [0, max_route_attempts):
     layout = (缓存，首次 GetLayout)
     pg_id = ComputePgId(chunk_id, layout.pg_count)
     route = ResolveRouteByChunkId(*view_client, cluster_id, chunk_id, layout)
     switch route.status:
       kOk: target = {route.target.store_id, route.target.data_endpoint}; break
       kNoLeader: sleep(backoff); continue           // 不取 members[0]
       kTransportError: sleep(backoff); continue
       kNotFound / kInvalidResponse: fail(kDiscoveryUnavailable / kMetadataRejected)
   write_request = {request_id = chunk_request_id, target, identity, offset,
                    expected_size = size, expected_checksum = checksum, payload}
   result = storage_client->WriteChunk(write_request)
   attempts++
   if result.ok() && result.durable: confirm
   if result.status == kNotLeader:
       // 响应 hint 若给出，直接下一轮使用该 endpoint（仍校验 endpoint 属于该 PG 成员）；
       // 否则重查路由。重试复用同一 chunk_request_id 与 identity。
       continue (bounded)
   if IsRetriableStatus(result.status) (Timeout/Overloaded/NodeUnavailable/Node...):
       retry same target bounded; exhausted -> re-resolve route
   else: fail (map status)
   ```
   - `chunk_request_id = request.request_id + "/chunk/" + std::to_string(chunk_index)`（重试不变）。
   - `StorageTransferWriteRequest` 需新增 `std::optional<std::uint32_t> pg_id;` 并由 `StorageTransferClient`/`StorageNodeClient` 透传到 `storage::WriteChunkRequest.pg_id`；`StorageTransferWriteResult` 需新增 `pg_id/group_id/log_index/term/leader_store_id/leader_endpoint` 字段供客户端重试/诊断。
   - 任一 Chunk 失败 → 立即返回失败结果（或按实现收集诊断），不调用 `CommitObject`；`committed=false`；已写入成功块进入 `committed_chunks` 仅作 cleanup 候选。
5. **顺序无关确认**：`prepared_chunks`/`committed_chunks` 写入成功表按 `chunk_index` 存放；即使并发/乱序完成，最终按 `chunk_index` 升序整理后提交。
6. **提交**：所有预期块确认成功后组装 `TransferCommittedManifest{bucket,object_key,object_id,version,object_checksum,manifest_version=1,chunk_size,hash_version=layout.hash_version,map_epoch=layout.map_epoch,chunks:[{identity,size,checksum,pg_id,replica_nodes 空}],committed_at...}`，调用 `MetadataTransferClient::CommitObject` **一次**；`commit_attempts=1`；正常不重试 `CommitObject`（仅其内部既有 NotLeader 重定向允许）。成功（`result.ok() && result.committed/visible_for_read` 或幂等重放）→ `committed=true`、`committed_manifest`；否则失败并保留 `committed_chunks` 为 cleanup 候选。
7. 空对象：`prepared_chunks` 为空、跳过第 4–5 步、以 `chunks=[]` 的 v2 清单调用 `CommitObject` 一次；`write_chunk_attempts=0`。
8. 对象可见性：上传成功仅表示 Meta 已应用 `CommitObject`；未提交/提交失败对象保持 PENDING 不可见。

## 3. 上传状态码映射

| 场景 | `ObjectTransferStatusCode` |
| --- | --- |
| 参数/文件不存在/读失败/布局无效 | `kInvalidArgument` / `kNotFound` / `kIoError` |
| `GetLayout`/Discover Metadata 无可用 endpoint | `kDiscoveryUnavailable` |
| Metadata `CreateWritePlan`/`CommitObject` NOT_LEADER 且无可用 hint | `kMetadataNotLeader` |
| Metadata 其他拒绝 | `kMetadataRejected`（按既有 `MapMetadataStatus` 映射） |
| 路由 `kNoLeader`/`kTransportError` 重查耗尽 | `kDiscoveryUnavailable`（诊断标明 no_leader/transport） |
| 路由 `kNotFound`/`kInvalidResponse` | `kDiscoveryUnavailable`（不可重试）或 `kInvalidArgument` |
| Storage 写拒绝（非可重试） | `kStorageRejected`（若为 checksum mismatch → `kChecksumMismatch`） |
| Storage 写重试耗尽（可重试状态） | `kTimeout`（或延续最后一次状态：`kTimeout`/`kStorageRejected`；诊断带 last_status） |
| `CommitObject` 拒绝/失败 | `kMetadataRejected` / `kMetadataNotLeader` |
| 成功 | `kOk`（`committed=true`） |

## 4. 下载流程契约（双格式）

1. `GetObjectManifest`（要求 `require_committed_visible=true`）取 COMMITTED 清单；不可见/失败映射如上。
2. 校验清单基本结构：按 `manifest_version` 判别：
   - LEGACY：每块 `replica_nodes` 非空（既有规则），偏移连续、size 求和 == 对象 size，空对象无块。
   - PG_V2：4 个对象级字段合法（同 Meta 校验 V9）；每块 `pg_id.has_value()`；偏移/size/checksum 一致；空对象无块。
3. 目标解析：
   - LEGACY：使用 `ViewNodeClient::GetClusterView` 的存储节点表，按每块 `replica_nodes` 顺序得到 endpoint 列表（现有 `StorageTransferClient` 接口）；可重试状态按既有策略尝试下一个副本；无任何可用目标 → `kDiscoveryUnavailable`。
   - PG_V2：对每块 `pg_id` 调 `ResolveRouteByPgId(*view_client, cluster_id, pg_id)`：
     - `kOk` → `target.endpoint = route.target.data_endpoint`（`store_id` 用于诊断）；
     - `kNoLeader`/`kTransportError` → 退避后重查（有界）；
     - `kNotFound`/`kInvalidResponse` → 失败诊断；
     - `ReadChunk` 返回 `kNotFound`/`kNotLeader`/可重试状态 → 重查路由或按 hint 重试（有界），**禁止**改读其他成员；重试耗尽返回 `kTimeout`/`kDiscoveryUnavailable`（不可伪造成功）。
4. 读取与写入：写同目录临时文件；按 `chunk_index`/`offset` 顺序 `seekp`/写入并校验每块 `payload.size()==size`、摘要匹配（`verify_checksum=true` 且客户端复核）；更新对象级 checksum；全部成功后 `rename(temp, destination_path)`（目标已存在返回 `kConflict`，不覆盖）；任一失败清理临时文件并返回对应状态。
5. 结果：`checksum_verified=true` 仅当对象级摘要验证通过；`manifest` 返回所读取清单（含 v2 字段/每块 pg_id）。

## 5. 与 `storage_client.cpp` 的接线

- `RunUpload`：构造 `PgObjectTransfer(CreateViewClient(config), CreateMetadataClientSeed(config), CreateGrpcStorageTransferClient(MakeStorageTransferClientConfig(config)))`，调用 `Upload`；输出语义沿用现有 `upload OK/FAILED` 与 `PrintDiagnostics`；仅 `result.ok() && result.committed` 返回成功；诊断输出 `write_chunk_attempts/write_chunk_retries/commit_attempts`。
- `RunDownload`：同上构造并调用 `Download`；仅 `result.ok() && result.checksum_verified` 成功；输出 `download OK/FAILED`。
- `StorageTransferClient` 适配器（`storage_transfer_client.cpp`）与 `StorageNodeClient` 映射新增字段：`WriteChunk` 请求透传 `pg_id`；响应解析 `pg_id/group_id/log_index/term/leader_store_id/leader_endpoint` 到 `StorageTransferWriteResult`。
- 旧 `ObjectTransfer` 类保留（旧测试/调用方编译不变），但 `storage_client` 不再走其上传/下载执行。
