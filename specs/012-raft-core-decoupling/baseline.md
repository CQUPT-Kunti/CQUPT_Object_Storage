# Feature 012 阶段 0 基线（10 阶段版）

> 生成日期：2026-12-23（T001）。后续 T002 行为快照、T003 回归结果追加在文末。
> 代码基线：提交 `204b404`（`modules/raft` 已按 15 个目录拆分）。
> 本文档是后续每一阶段判断“不退化”的对照依据。

---

## 1. 当前能力清单

### 1.1 Raft 共识能力

| 能力 | 现状 | 位置 |
| --- | --- | --- |
| 角色与任期 | Follower / Candidate / Leader；持久化 `current_term`、`voted_for` | `core/raft_node.h`、`election/raft_election.cpp` |
| 选举 | 随机超时（300–600ms）、`RequestVote`、日志新旧比较、generation 防旧定时器回调 | `election/raft_election.cpp` |
| 心跳 | 80ms 周期、`AppendEntries` 携带 leader_commit | `election/raft_election.cpp` |
| 日志复制 | Leader 逐 Follower 的 `Replicator`；单次最多 256 条 / 512KB；`conflict_term/conflict_index` 回退；传输失败指数 backoff（20ms→500ms） | `replication/replicator.cpp`、`raft_replication.cpp` |
| 日志查询与截断 | `FirstLogIndex/LastLogIndex/TermAtIndex/FirstIndexOfTerm`、`CompactLogPrefix`、`RestoreLogAfterSnapshot` | `log/raft_log.cpp` |
| Commit | 多数派（committed voter）匹配推进 `commit_index`；仅当前任期条目推进 | `replication/raft_replication.cpp` |
| Apply | `apply_mu_` 串行、按 index 严格递增、`IStateMachine::Apply(index, term, command_data)`；失败则停止推进 | `apply/raft_apply.cpp` |
| 提案 | Leader 本地追加日志 → 复制 → 等待提交/应用；`Propose` 返回 `ProposeResult`；`ProposeMetadata` 含请求合并、幂等缓存（上限 4 在途 / 64 完成） | `proposal/raft_proposal.cpp` |
| 快照 | 每 30 条日志或 10 分钟触发；后台 worker 生成；目录式快照（staging + rename）；`InstallSnapshot` 安装；启动加载最新有效快照；保留 5 份 | `snapshot/raft_snapshot.cpp`、`snapshot_storage.cpp` |
| 持久化 | `meta.bin`（原子 tmp+rename）+ `log/segment_*.log`；启动整包加载；旧 `raft_state.bin` 兼容 | `storage/raft_storage.cpp` |
| 成员管理 | `AddLearner` 提案、learner 追平后原子批量提升为 voter、runtime/committed membership 摘要与 quorum 统计 | `core/raft_membership.cpp`、`core/raft_node_internal.cpp` |
| 网络 | gRPC CallbackService：`RequestVote / AppendEntries / InstallSnapshot`；出站 RPC 带 deadline | `service/raft_service_impl.*`、`transport/raft_transport.cpp` |
| 观测 | `GetStatusSnapshot`、`GetMetricsSnapshot`（角色、term、commit/apply、peer next/match、RPC 计数与延迟） | `core/raft_node.cpp` |
| Metadata 业务 | MetadataService 9 个 RPC（Bucket/Object 增删查、JoinMetadataCluster）；`MetadataStateMachine` 与 `StrongConsistencyMetadataStateMachine` | `service/metadata_service_impl.*`、`state_machine/metadata_state_machine.*` |

### 1.2 基础组件

`TimerScheduler`（`runtime/min_heap_timer.*`）、`ThreadPool`（`runtime/thread_pool.*`）、`Command` 文本编解码（`common/command.*`）、`MetadataCommand` 编解码/校验/指纹（`common/metadata_command.*`）、配置与结果类型（`common/config.h`、`propose.h`、`metadata_result.h`）。

### 1.3 目标态能力（当前**不具备**，属于阶段 2–8）

二进制日志 payload 与统一大小限制、增量 WAL/HardState、并行复制与乱序防护、Multi-Raft Group 隔离、通用快照衔接、Joint Consensus、Meta/Data 双业务复用。

---

## 2. 当前测试清单（T003 待执行）

测试定义在 `tests/CMakeLists.txt`（约 154 个 `TEST(...)` 用例），当前构建目录 `BUILD_TESTING=OFF`，基线执行需重新配置 `-DBUILD_TESTING=ON`。

### 2.1 Raft 核心相关

| 测试 target | 源文件 | 关注点 |
| --- | --- | --- |
| `test_raft_election` | `test_raft_election.cpp` | 选举、任期、投票 |
| `test_raft_log_replication` | `test_raft_log_replication.cpp` | 日志复制、冲突回退 |
| `test_raft_commit_apply` | `test_raft_commit_apply.cpp` | 提交、应用、结果返回 |
| `test_raft_split_brain` | `test_raft_split_brain.cpp` | 脑裂与多数派边界 |
| `test_raft_replicator_behavior` | `test_raft_replicator_behavior.cpp` | Replicator 重试/backoff 行为 |
| `test_raft_snapshot_restart` | `test_raft_snapshot_restart.cpp` | 快照 + 重启恢复 |
| `test_raft_snapshot_catchup` | `test_raft_snapshot_catchup.cpp` | 落后副本快照追赶 |
| `test_raft_snapshot_recovery` / `diagnosis` / `test_snapshot_storage_reliability` | 对应文件 | 快照恢复与存储可靠性 |
| `persistence_test` / `persistence_more_test` | 对应文件 | 持久化 |
| `test_raft_segment_storage` | `test_raft_segment_storage.cpp` | segment 存储 |
| `test_raft_integration`（`raft_integration_test.cpp`） | — | 集成 |
| `node_identity_test`、`rdma_transport_contract_test` | — | 节点身份、传输契约 |

### 2.2 Metadata 业务相关

`metadata_state_machine_test`、`metadata_state_machine_query_test`、`metadata_state_machine_snapshot_test`、`metadata_state_machine_concurrency_test`、`metadata_state_machine_legacy_test`、`metadata_command_test`、`metadata_command_types_test`、`metadata_records_test`、`metadata_manifest_test`、`metadata_recovery_stress_test`、`metadata_concurrency_stress_test`、`metadata_failover_test`、`metadata_snapshot_test`、`metadata_client_scenario_test`。

### 2.3 其它（阶段 0 基线不要求全部通过，仅登记）

Store / StorageNode / 集成对象存储 / View / Cluster 等测试（`store_*`、`storage_*`、`integrated_object_storage_*`、`view_*`、`transfer_write_plan_test`、`test_command`、`test_min_heap_timer`、`test_thread_pool` 等）。

### 2.4 阶段 0 基线回归范围（T003 执行列表）

`test_raft_election`、`test_raft_log_replication`、`test_raft_commit_apply`、`metadata_state_machine_test`、`metadata_concurrency_stress_test`、`metadata_failover_test`、`persistence_test`、`test_raft_snapshot_restart`、`test_raft_snapshot_catchup`。

---

## 3. 已知缺陷与差距（B01–B12）

| 编号 | 问题 | 当前证据 |
| --- | --- | --- |
| B01 | 默认构造仍创建 `MetadataStateMachine` 并注册 `MetadataServiceImpl` | `core/raft_node.cpp:35,40`；`core/raft_node.cpp` 内 `InitServer` 注册业务服务 |
| B02 | 公开接口暴露两种 Metadata 状态机访问器，内部 `dynamic_cast` | `core/raft_node.h:225-229,479`；`core/raft_node.cpp:416-423,539-548` |
| B03 | 命令编码只支持 Metadata 文本格式；普通提案与 Metadata 提案两条路径 | `common/command.h`、`common/command.cpp`、`proposal/raft_proposal.cpp:34,164` |
| B04 | Metadata 解析/校验/指纹/合并在途/等待/结果缓存都在 `RaftNode` 内 | `proposal/raft_proposal.cpp:164-605`、`core/raft_node_internal.h` |
| B05 | 快照边界核验依赖具体 Metadata 类型（`dynamic_cast`） | `snapshot/raft_snapshot.cpp`、`core/raft_node.cpp:416-423` |
| B06 | Apply 路径特判成员提升命令；Metadata 状态机识别内部 NoOp | `apply/raft_apply.cpp:34` 起、`state_machine/metadata_state_machine.cpp` |
| B07 | `raft_core` 聚合 Store、Metadata 源码并链接 `metadata_proto`、`storage_node_proto` | `CMakeLists.txt:382-462` |
| B08 | 日志只能是文本型 payload，无二进制协议与统一大小限制 | `common/command.cpp`（`\"META\\|len\\|payload\"`）、`replication/replicator.cpp:18`（512KB 硬编码） |
| B09 | 无增量 WAL/HardState 契约，`IRaftStorage` 仅 `Load/Save` 整包；保存会全量重写 | `storage/raft_storage.h:46`、`storage/raft_storage.cpp` |
| B10 | 复制串行、每 peer 单在途 RPC；无乱序/旧 Term 防护字段（已有 inflight/backoff 雏形） | `replication/replicator.cpp:113-139`、`replication/replicator.h` |
| B11 | 无 `GroupId` 与 Group 隔离；`group/` 仅有 AGENTS.md | `modules/raft/group/AGENTS.md` |
| B12 | 成员变更无 Joint Consensus 等安全协议；现为 AddLearner + 批量提升 | `core/raft_membership.cpp`、`core/raft_node_internal.cpp:262-350` |

---

## 4. Core 与业务耦合点（当前代码定位）

| 位置 | 耦合内容 | 阶段 1 处理 |
| --- | --- | --- |
| `core/raft_node.h:34-37` | 前置声明 `MetadataServiceImpl`、`MetadataStateMachine`、`StrongConsistencyMetadataStateMachine` | 删除前置声明 |
| `core/raft_node.h:225` | `ProposeMetadata(const std::string&)` | 删除，业务侧走 `Propose` |
| `core/raft_node.h:226-229` | `GetMetadataStateMachineV2()` / `GetMetadataStateMachine()` | 删除，应用层自持状态机 |
| `core/raft_node.h:479` | 成员 `std::unique_ptr<MetadataServiceImpl> metadata_service_` | 删除 |
| `core/raft_node.cpp:35,40` | 默认构造 `MetadataStateMachine` | 改为必须外部注入 `IStateMachine` |
| `core/raft_node.cpp:416-423,539-548` | `dynamic_cast` 取业务状态机 | 删除 |
| `core/raft_node.cpp:24`（include）、`raft_membership.cpp:24`、`raft_proposal.cpp:24`、`raft_apply.cpp:24` | 四个 Core/流程文件直接 include `service/metadata_service_impl.h` | 全部移除 |
| `proposal/raft_proposal.cpp:164-605` | `ProposeMetadata` / `ExecuteMetadataProposal` / `WaitForMetadataProposalTracker` / `CompleteMetadataProposal` / `Prune...` | 迁到 `metadata_app/` |
| `core/raft_node.cpp` `InitServer` 内 | 创建并注册 `MetadataServiceImpl` | 服务注册移出 Core |
| `core/raft_node.h` 成员 / `core/raft_node_internal.h:39-40` | `metadata_inflight_proposals_`、`metadata_completed_proposals_`、`kMaxInflightMetadataProposals=4`、`kCompletedMetadataProposalCacheLimit=64` | 迁到业务侧 |
| `state_machine/state_machine_interface.h:44` | `Apply(..., const std::string& command_data)` | 改不透明二进制 payload |
| `common/command.h` / `command.cpp` | `CommandType::kMetadata`、`\"META|len|\"` 文本编码 | 阶段 1 仅移到业务侧作适配，阶段 2 换二进制 `LogEntry` |
| `common/metadata_*`、`metadata/*`、`service/metadata_service_impl.*`、`state_machine/metadata_state_machine.*` | Metadata 业务类型、编解码、RPC、状态机实现 | 迁到 `modules/raft/metadata_app/` |
| `CMakeLists.txt:382-462` | `raft_core` 聚合业务源码并 PUBLIC 链接 `storage_node_proto`、PRIVATE 链接 `metadata_proto` | 阶段 1 拆分 `raft_core` 与 `metadata_app` 目标 |
| `snapshot/snapshot_storage.h/.cpp` | 快照存储路径/目录实现 | 阶段 5 按 Group 命名空间，阶段 6 通用衔接 |
| `core/raft_node_internal.*:262-350` | AddLearner 请求校验字段（`cluster_id/incarnation_id/data_dir_fingerprint`） | 阶段 7 改 Joint Consensus，字段可再生 |

---

## 5. T002 行为快照样本（待生成）

目标：在仓库外临时目录保留 4 类旧路径行为样本，供阶段 1 之后对照恢复边界。

| 样本 | 内容 | 来源用例 | 验收 |
| --- | --- | --- | --- |
| S1 仅日志 | `meta.bin` + `log/segment_*.log`，无快照 | `persistence_test` | 可恢复，未提交尾部无业务效果 |
| S2 快照加尾 | 快照 S + 覆盖点之后的日志尾 | `test_raft_snapshot_restart` | 快照加载后从 S+1 起 Apply |
| S3 落后副本 | Follower 落后于已压缩区间 | `test_raft_snapshot_catchup` | 通过 InstallSnapshot 追上 |
| S4 未完成成员变更 | 已提交 AddLearner、尚未提升 | `test_raft_election` / `metadata_failover_test` 中 learner 场景 | 重启后成员状态与复制行为可继续 |

样本目录约定：`/media/yangjilei/Elements/yjl/CQUPT_Raft_tmp/baseline_samples/`（仓库外，不入 git）。
当前状态：待用基线二进制或最小夹具程序生成并记录校验值；阶段 1 开始前补齐。

## 6. T003 回归执行结果

- 时间：2026-12-23 19:52–19:55
- 构建：`cmake -S . -B /media/yangjilei/Elements/yjl/CQUPT_Raft -DBUILD_TESTING=ON`，随后 `taskset -c 0-5 cmake --build ... -j 6 --target <9 个基线 target>`；构建成功（27 步）。
- 运行：直接执行 `./tests/<target>`（gtest discover 模式下 ctest 名称是 `Suite.Case`，不是 target 名），`taskset -c 0-5`，每个 target `timeout 600`，`-j 1` 顺序执行。
- 日志：`/media/yangjilei/Elements/yjl/CQUPT_Raft_tmp/baseline_t003.log`、`baseline_t003_retry.log`。

| target | 用例数 | 结果 | 备注 |
| --- | --- | --- | --- |
| `test_raft_election` | 4 | 3 过 / 1 失败（稳定复现） | `RaftElectionTest.PendingLearnerCandidateIsExcludedFromRequestVoteAndLeaderElectionQuorum`，`test_raft_election.cpp:548`：`ContainsAll(message, {committed membership log proposal, promote-to-voter})` 期望 true 实得 false（AddLearner 返回 message 文案缺关键字，属已有失败） |
| `test_raft_log_replication` | 4 | 4 过 | 5.0s |
| `test_raft_commit_apply` | 2 | 2 过 | 2.4s |
| `test_metadata_state_machine` | 39 | 39 过 | 0.16s |
| `test_metadata_failover` | 10 | 9 过 / 1 失败（重跑单用例通过，判定为时序抖动） | `MetadataFailoverTest.LeaderWriteTimeoutReturnsTimeoutAndSameRequestIdCanRetry` |
| `test_metadata_concurrency_stress` | 4 | 首次运行崩溃（`Address already in use`，rc=134）；单跑 4/4 过 | 端口冲突型环境抖动，非逻辑失败 |
| `persistence_test` | 12 | 12 过 | 9.4s |
| `test_raft_snapshot_restart` | 11 | 11 过 | 44.1s |
| `test_raft_snapshot_catchup` | 7 | 7 过 | 44.9s |

- 未验证平台：Windows、macOS（本机仅 Linux x64，GCC 13.3）。
- 遗留：运行在构建目录下留下 `raft_test_data/`（测试临时数据，未清理）；`raft_core` 目标仍聚合 Store 与 Metadata 源（B07）。

## 7. 阶段 1（T004–T007）验证记录

- Core（`core/election/log/proposal/apply/replication/transport/snapshot/storage/common/service/state_machine/runtime`）源码搜索 `Metadata / metadata_app / Chunk / Object / PG / OSD` 命中数为 0。
- `raft_core` 目标只含共识源码，PUBLIC 仅链接 `raft_proto`；`raft_metadata_app` 独立承接 Metadata 编解码、幂等、状态机、RPC 与 `MetadataNode`。
- `test_raft_core_standalone` 目标只链接 `raft_core` + GTest（链接命令无 `libraft_metadata_app.a`），2/2 通过：
  - 三节点副本对 3 条非 Metadata 不透明载荷按相同 index/term/顺序应用；
  - 无状态机时 Leader 提案返回 `kInvalidCommand` 且消息含 `state machine`。
- 关键回归（阶段 1 后）：`test_metadata_failover` 10/10、`test_metadata_concurrency_stress` 4/4、`test_metadata_snapshot` 5/5、`test_snapshot_storage_reliability` 14/14、`test_raft_snapshot_restart` 11/11、`test_raft_snapshot_catchup` 7/7、`persistence_test` 12/12、`test_raft_log_replication` 4/4、`test_raft_commit_apply` 2/2、`test_metadata_state_machine` 39/39。
- 已有未修复项：`test_raft_election` 1 例失败与阶段 0 基线相同（`test_raft_election.cpp:547` 消息关键字断言），非本次回归。
- 应用入口：`raft_demo`、`metadata_node_app`、`view_node_app`、`storage_node_app`、`storage_client` 均编译通过；`metadata_node_app` / `raft_demo` 已改用 `MetadataNode` 装配。

## 8. 阶段 2（T008–T009）验证记录

- `LogEntry`（`modules/raft/common/log_entry.h`）：`std::vector<uint8_t> payload`、`encoding_version`（当前仅 1）、`LogEntryType`（business / noop / membership / snapshot_marker）；`Command.payload` 改为二进制 `std::vector<uint8_t>`，0 字节合法。
- Proto `LogEntry`：字段 3 为 `bytes payload`，新增字段 4 `encoding_version`、字段 5 `entry_type`；仅接受当前协议版本。
- 统一限制来源 `modules/raft/common/limits.h`：单条日志默认 4 MiB，AppendEntries 批量预算默认 512 KiB（按 payload 字节计，单条超预算时允许单独一条通过），批量条数默认 256；gRPC 消息上限由 `ResolveRaftGrpcMessageLimitBytes` 推导（内容最大值 + 1 MiB 协议开销），服务端与出站 channel 均引用；配置键为 `max_entry_bytes` 与 `append_entries_max_bytes`（不保留旧键）；`NodeConfig::limits` 每个节点/后续每个 Group 独立配置并校验。
- 存储段格式 v2：新增 `entry_type`/`encoding_version` 并纳入 checksum；只支持 v2，旧 v1 段文件、旧扁平 `raft_state.bin`、旧内部命令文本识别、旧扁平快照（SPM1）已全部移除；重写仍为整包（阶段 3 替换为增量 WAL）。
- Apply：按 `EntryType` 分派，业务条目走 `IStateMachine::Apply(span<const uint8_t>)`；NoOp / 成员变更 / 快照边界不进入业务 Apply，仅通过可选 `OnInternalEntryApplied` 推进已应用边界。
- 编译：`raft_core`、`raft_metadata_app`、`raft_demo`、`metadata_node_app` 编译通过（未修改/未编译旧测试，按约定留待新测试文件）。
- 临时验证程序（仓库外，已清理）结果：三副本对 0 字节 / 非法 UTF-8 / 恰好 4 MiB 载荷按相同顺序应用；4 MiB+1 与 10 MiB 返回 `kInvalidCommand` 且消息包含 `max_entry_bytes`；三节点停止后单节点重启从 v2 段文件重放 3 条二进制条目一致。


## 9. 阶段 3（T010–T011）验证记录

- `IRaftStorage` 重构为增量 WAL 接口：`Load`（恢复报告）、`Append`、`SyncThrough`、`SaveHardState`、`ReadRange`、`TruncateSuffix`、`SetSnapshotSafeIndex` / `CompactPrefix`；错误类型 `RaftStorageErrorKind` 覆盖 `kCorruptedFrame / kCorruptedIndex / kMissingSegment / kNonContiguousLog / kHardStateInconsistent / kCompactUnsafe / kUnsupportedFormat / kInvalidArgument / kIoError`。
- 物理布局：`hard_state.bin` 独立原子保存（CRC + tmp + fsync + rename + dir fsync）；`log/segment_<id>.wal` 按 `RaftLimits::wal_segment_bytes`（默认 4 MiB，每个节点/Group 独立）rollover，帧含显式 `entry_type / encoding_version` 与 CRC32；`log/wal.index` 维护 `Index -> (segment_id, offset)`。
- 恢复语义：尾部未写完帧（torn write）截断到最后一个完整帧并写 `report.diagnostics`；索引缺失/损坏/映射不一致时降级扫描段文件重建索引并标记 `index_rebuilt`；帧 CRC 失败、段缺失、日志 index 不连续、HardState 与 WAL 不一致（含 commit_index 超过最后日志、有 WAL 无 HardState）返回明确错误类型。
- 压缩安全门禁：`CompactPrefix` 仅当 `safe_index > 0` 且 `<= SnapshotSafeIndex` 时允许，否则返回 `kCompactUnsafe` 且不删除任何 WAL；快照持久化后由 `PersistSnapshotCompactedLocked` 登记边界、清理无后缀时的 WAL 尾部、压缩前缀并保存 HardState。
- 删除全量日志重写：`RaftNode` 持久化拆为 `PersistHardStateLocked / PersistLogAppendLocked / PersistLogTruncateLocked / PersistSnapshotCompactedLocked`；`AppendLocalLogUnlocked` 改为单条追加 + `SyncThrough`，失败回滚并截断 WAL 尾部；`OnAppendEntries` 冲突路径先 `TruncateSuffix` 再追加新后缀；`Apply` 不再持久化 `last_applied`（commit_index 在 HardState 中，重启靠快照 + 已提交日志重放重建状态机）；选举/投票/commit 推进只保存 HardState。
- 新增测试 `tests/test_raft_wal_hardstate.cpp`（仅链接 `raft_core + GTest`，10/10 通过）：二进制载荷 round-trip、0 字节、段 rollover（3 段）、torn tail 截断、帧 CRC 失败 `kCorruptedFrame`、HardState 原子保存/损坏 `kHardStateInconsistent`、commit 超过 WAL 拒绝、索引损坏/缺失重建（诊断）、中间段缺失 `kMissingSegment`、`TruncateSuffix` 重写尾部并重新追加、`CompactPrefix` 未满足快照边界拒绝与满足后压缩（单段边界重写、全部清空后再追加）。
- 仓库外临时冒烟（已清理）：单节点提议 3 条二进制载荷 → `hard_state.bin + segment_*.wal + wal.index` → 重启从 WAL 重放 3 条一致并可继续提议；快照场景（threshold=2）生成 snapshot@6 后 WAL 前缀压缩清空，重启加载快照恢复到边界 6 且业务记录一致。
- 编译：`raft_core`、`raft_metadata_app`、`raft_demo`、`metadata_node_app` 通过；未修改旧测试（按约定）。改动未提交。

## 10. 阶段 4（T012–T013）验证记录

- 限制扩展（`modules/raft/common/limits.h`）：新增每 Peer 在途窗口 `max_inflight_entries`（默认 512）与 `max_inflight_bytes`（默认 8 MiB），与 `max_append_entries_count / max_append_entries_bytes` 分开配置并校验；`Replicator::BuildAppendEntriesRequest` 的单批条数/字节预算同时受 AppendEntries 批量预算与在途窗口约束。
- 并行复制与调度解耦：`RaftNode` 新增独立复制线程池 `replication_pool_`（worker 数至少 `peers+2`）与 `replication_workers_` 状态表；`KickReplicationLocked` 为每个 Peer 独立提交复制 worker，同一 Peer 只允许一个 worker（有界在途单批窗口），`heartbeat_requested` 合并心跳请求；`RunReplicationWorker` 只负责该 Peer，退避/冲突重试仅阻塞自身；`ReplicateLogEntryToMajority` 改为唤醒 worker 后在条件变量 `replication_cv_` 等待多数派匹配，不再串行执行各 Peer RPC；`SendHeartbeats` 只把心跳作为复制池任务/标志提交，不再占用 `rpc_pool_`，选举 RequestVote 仍走 `rpc_pool_`；`Propose` 等待在失去 Leader/Stop 时由 `replication_cv_` 立即唤醒。
- 旧 Term / 乱序 / 重复响应防护：
  - `Replicator` 记录 `attempt_id / prev_index / last_sent_index` 与在途 entries/bytes；只处理当前在途 attempt 响应。
  - `HandleAppendEntriesResponse`：`response.term < current_term` 的旧 Term 响应直接忽略；success 的 `match_index` 夹紧到本次实际发送尾部与 Leader 日志尾部，低于 `prev_index` 视为无效；`match_index` 只增不减，`next_index = max(next, match+1)`；拒绝响应只允许确定的冲突回退，且不低于 `match_index+1`、不向前推 `next_index`。
  - `AdvanceCommitIndexUnlocked`：仅当前任期条目可直接按多数派推进 commit，旧任期只能被间接提交；HardState 持久化失败回滚内存 `commit_index`；commit 变化后通知 `replication_cv_`。
  - `OnAppendEntries`：先整批校验条目索引连续紧随 `prev_log_index`（乱序/带洞整批拒绝、不部分写入），并拒绝覆盖 `<= commit_index_` 的冲突条目；重复请求幂等、旧 Term 请求拒绝、`leader_commit` 不回退。
  - `ApplyCommittedEntries`：保持 `last_applied_ + 1` 严格递增、无空洞，`apply_mu_` 串行化并发 Apply；内部条目只走 `OnInternalEntryApplied`。
- 新增测试 `tests/test_raft_replication_concurrency.cpp`（仅链接 `raft_core + GTest`，7/7 通过）：
  1. `SlowFollowerDoesNotBlockFastFollower`：慢 1s 假 Peer 排在配置前面，Propose 仍在 300ms 内成功；
  2. `InflightEntryWindowBoundsAppendEntriesBatch`：`max_inflight_entries=2` 时每批 <=2 条，索引 1..6 连续；
  3. `InflightByteWindowBoundsAppendEntriesBatch`：`max_inflight_bytes=250` 时 batches 受字节窗口约束；
  4. `StaleTermAndOversizedResponsesDoNotAdvanceCommit`：旧 Term 响应被忽略不推进 commit/apply，越界 `match_index` 夹紧且旧未提交条目随之后条目有序提交；
  5. `FollowerRejectsGapOldTermAndCommittedConflict`：重复 AppendEntries 幂等、带洞请求整批拒绝、旧 Term 拒绝、已提交冲突拒绝、`leader_commit` 不回退；
  6. `OnlyCurrentTermEntryAdvancesCommit`：预置 term=1 旧日志 + term=2 HardState，Leader term=3 仅把旧日志匹配到 index 2 时 commit 保持 0，当前任期 no-op(index 3) 匹配后才间接提交并按序 Apply 1、2；
  7. `ConcurrentProposeAppliesStrictlyInOrder`：4 线程并发 20 次 Propose，业务 Apply 索引严格递增 2..21 无重复无空洞。
- 回归：`test_raft_wal_hardstate` 10/10；旧 `test_raft_core_standalone` 等既有测试文件接口已落后于阶段 2 的 `span` 协议变更（按约定不维护旧测试，未修改）。`raft_core` 编译通过。改动未提交。

## 11. 阶段 9（T022–T024）验收记录

- 回归环境：4 核限制（`taskset -c 0-3`），日志见 `build/test_*_stage9.log`。
- 全量回归结果（阶段 3–8 新测试 + 业务场景，共 62 个用例，全部通过；阶段 0/1 旧测试文件沿用阶段 2 前接口或已变更的旧诊断文案，按约定不维护旧测试，其验收点由以下新测试覆盖）：

| target | 用例数 | 结果 | 耗时 |
| --- | --- | --- | --- |
| `test_raft_wal_hardstate` | 10 | 10/10 | 0.57s |
| `test_raft_replication_concurrency` | 7 | 7/7 | 4.46s |
| `test_raft_multi_group` | 6 | 6/6 | 5.26s |
| `test_raft_snapshot_stage6` | 6 | 6/6 | 0.99s |
| `test_raft_membership_stage7` | 6 | 6/6 | 15.98s |
| `test_raft_mock_meta_data` | 4 | 4/4 | 1.07s |
| `test_metadata_client_scenario` | 23 | 23/23 | 7.11s |

- 覆盖范围：恢复测试（WAL/torn tail/索引重建、Snapshot 1000 → WAL 1001–1003 衔接、在线安装失败回滚）、故障注入（旧 Term/乱序/冲突/慢 Follower/不可达 Learner/成员变更中断重启/未知 GroupId 拒绝）、隔离测试（多 Group 状态/存储/快照/成员隔离、A 组故障不影响 B 组、Meta/Data Mock 复用同一 Core）。
- 旧路径清理：
  - 确认 `raft_core` 无 `ProposeMetadata` / `MetadataServiceImpl` 注册 / 全量日志重写 / 文本 `Command` 格式；`Command` 仅为二进制 payload 包装，持久化只走增量 WAL + 独立 HardState。
  - 删除旧 `PromoteReadyLearnerBatch` 批量晋升实现与 `AddLearnerProposalResult::canonical_node_id`、`RuntimeMembershipEntry::canonical_node_id` 死字段；Metadata Join 重复准入且 Learner 已追平时改走 `AddNode` 的 Joint Consensus 晋升，诊断字段统一为 `promotion_policy=joint_consensus`。
  - 旧阶段 1 测试 `test_raft_core_standalone` 仍使用阶段 2 之前的字符串 payload / 旧 Apply 签名，按约定不维护旧测试，未纳入本次构建；纯 Core 独立装配由阶段 3–8 新测试（仅链接 `raft_core`）覆盖。
- 性能基线：见 `perf-baseline.md`（3 节点提议吞吐/延迟、WAL 追加+同步吞吐、重启 WAL 恢复耗时）。
