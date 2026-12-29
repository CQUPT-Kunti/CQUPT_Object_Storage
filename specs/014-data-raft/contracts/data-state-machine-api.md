# Contract: DataStateMachine 与快照/压缩门禁（014）

**对应**: FR-001、FR-006、FR-013、FR-014 ｜ **文件**: `modules/store/raft/data_state_machine.{h,cpp}`、`pg_group_host.{h,cpp}`

## 1. 类接口契约

```cpp
namespace storedemo {
struct DataChunkCheckpoint {
  ChunkIdentity identity;
  std::uint64_t size{0};
  ChunkChecksum checksum;
  std::uint64_t applied_index{0};
  std::uint64_t applied_term{0};
};

class DataStateMachine final : public raftdemo::IStateMachine {
 public:
  DataStateMachine(std::uint32_t pg_id,
                   std::shared_ptr<ChunkStore> chunk_store,
                   std::size_t max_chunk_bytes);
  ~DataStateMachine() override = default;

  raftdemo::ApplyResult Apply(std::uint64_t index, std::uint64_t term,
                              std::span<const std::uint8_t> payload) override;
  void OnInternalEntryApplied(std::uint64_t index, std::uint64_t term) override;
  raftdemo::SnapshotResult SaveSnapshot(const std::string &file_path) const override;
  raftdemo::SnapshotResult LoadSnapshot(const std::string &file_path) override;
  std::optional<raftdemo::AppliedBoundary> GetAppliedBoundary() const override;

  std::optional<DataChunkCheckpoint> FindChunk(const std::string &chunk_id) const;
  std::size_t ChunkCount() const;
  std::uint64_t ApplyFailureCount() const;
  std::uint32_t PgId() const;
};
}
```

前置条件：构造时 `chunk_store != nullptr` 且 `max_chunk_bytes > 0`（否则抛 `std::invalid_argument`，与仓库内其他组件风格一致）。

## 2. Apply 契约

- 输入 payload 必须为合法 `DataCommand`；解码失败/字段非法 → `{false, "..."}`，不推进边界，不调用 `ChunkStore`。
- `Apply` 内部按 Core 调用顺序串行执行（Core 在 `apply_mu_` 下调用）；状态机自身用 `mutex_` 保护供外部查询的检查点/边界。
- 成功条件：`ChunkStore::WriteChunk` 返回 `status == kOk && durable == true`（含 `already_exists == true` 且内容一致）；成功后更新 `chunks_[chunk_id]`（覆盖同 chunk 记录同内容）与 `applied_index_/term_`，返回 `{true, "ok"}`。
- 失败（`kConflict`、`kChecksumMismatch`、`kIoError`、`kDiskFull` 等）→ 失败结果；**不得**更新边界或检查点；`apply_failure_count_++`。
- 禁止在 Apply 中发起 Raft 提案、等待网络/其他副本/Meta、修改对象可见性、抛异常。
- `OnInternalEntryApplied`：只更新 `applied_index_/term_`（用于 NoOp/成员变更/快照边界等内部条目），不写 `ChunkStore`。

## 3. 快照 `PGDS1` 契约

完整二进制布局见 `data-model.md` §2.3。

| 场景 | 返回值 |
| --- | --- |
| `file_path` 为空 | `kInvalidArgument` |
| `LoadSnapshot` 文件不存在 | `kNotFound` |
| magic 非 `PGDS1`（含占位 `PGPH1`） | `kCorruptedData`（旧版本号可返回 `kVersionMismatch`） |
| version != 1 | `kVersionMismatch` |
| 截断/字段非法/trailer 不匹配/尾随字节 | `kCorruptedData` |
| `applied_index > 0` 且检查点为空（Save） | `kCorruptedData` |
| 检查点中任一条在本机 `ChunkStore` 缺失、大小不符、摘要不符或 state 非可读（Save/Load） | `kCorruptedData` |
| 写文件/打开失败 | `kIoError` |
| 全部通过 | `kOk` |

- `SaveSnapshot` 不修改内存状态；写临时文件 + rename。
- `LoadSnapshot` 失败时不修改内存中的检查点与边界；成功时一次性替换。
- `GetAppliedBoundary()` 始终返回内存中的 `{applied_index_, applied_term_}`（即使为 `{0,0}` 也返回有值对象），使 Core 能在 `SaveSnapshot` 后核对边界；Core 发现与待快照边界不一致会拒绝压缩。

## 4. 与 `PgGroupHost` 的装配契约

- `PgGroupHostOptions` 追加：
  ```cpp
  std::shared_ptr<ChunkStore> chunk_store;
  std::size_t max_chunk_bytes{4U * 1024U * 1024U};
  std::uint64_t snapshot_log_threshold{30};
  ```
- `Start()` 为每个本地所属 PG 创建 `DataStateMachine(pg_id, chunk_store, max_chunk_bytes)`；若 `chunk_store == nullptr` 则该 PG 记录诊断（阶段 `create` / `config`）并跳过，不创建组。
- `NodeConfig::limits.max_entry_bytes = max_chunk_bytes + kDataCommandMaxHeaderBytes`；其余 limits 默认。
- `snapshot_config.log_threshold = options_.snapshot_log_threshold`（测试可设小值触发快照）；`snapshot_config.enabled` 默认 true。
- `PgPlaceholderStateMachine` 不再被 `PgGroupHost` 使用；文件保留以兼容 013 测试中的独立占位状态机用例，不在 014 删除。
- 新增访问器：
  - `std::shared_ptr<raftdemo::RaftNode> NodeForPg(std::uint32_t pg_id) const;`（无该组/已停止返回空）
  - `DataStateMachine *StateMachineForPg(std::uint32_t pg_id) const;`（无该组返回空）
  - 两者均通过 `manager_->Route(GroupIdForPg(pg_id))` 获取，未知/已停止返回空，绝不回落其他组。
- 既有 `GroupIdForPg` / `Start` / `Stop` / `LocalStatuses` / `Diagnostics` 行为不变；`LocalStatuses` 继续用于 Monitor 上报。

## 5. 压缩门禁验证点（不改 Core）

1. `SaveSnapshot` 成功且边界匹配：Core 保存快照元数据 → `CompactLogPrefixLocked` → `SetSnapshotSafeIndex` → WAL 前缀压缩。
2. `SaveSnapshot` 返回失败（检查点缺失/ChunkStore 不符）：Core 仅记录日志，不调用 `CompactLogPrefixLocked`、不 `SetSnapshotSafeIndex`；WAL 前缀保留，重启可重放。
3. `LoadSnapshot` 在启动时失败：Core 走既有启动恢复失败路径（不信任该快照、不谎报恢复成功）；若 WAL 前缀已被压缩且无可用快照则启动失败（既有 012 行为）。
4. 仅含边界的旧占位快照（`PGPH1`）或手工构造的“只有索引/边界、无完整检查点”的 `PGDS1`（`chunk_count=0` 但 `applied_index>0`）必须失败。
