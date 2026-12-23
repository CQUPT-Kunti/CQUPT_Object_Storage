---
description: "Raft Core 10 阶段重构的有序实施任务"
---

# Tasks: Raft Core 10 阶段重构（阶段 0–9）

**Input**: `specs/012-raft-core-decoupling/spec.md`、`plan.md`、`checklists/requirements.md`

**Scope**: 以 `spec.md` §1 的 10 阶段总纲为准，一个阶段一节任务。
原单组解耦时期的细碎任务（US1–US4、T001–T046）已并入对应阶段，不再单独维护。

**Tests**: 每个阶段的任务自带完成判定，测试随阶段走，不单独再列一套测试任务。

---

## 阶段 0：现有 Raft 基线与现状冻结

- [ ] T001 在 `baseline.md` 记录能力清单、可复跑测试清单、已知缺陷、Core 与 Metadata 的耦合点。依赖：无。完成：四类清单齐全且与源码定位对应。需求：NFR-001、SC-08。
- [ ] T002 记录旧路径行为快照（仅日志、快照加尾、落后副本、未完成成员变更），样本放仓库外临时目录。依赖：T001。完成：样本可由基线程序恢复并继续写入。需求：SC-13、SC-14。
- [ ] T003 执行现有回归，记录摘要、命令、耗时、已有失败与未验证平台（不删不跳失败）。依赖：T001。完成：后续每阶段可对照此基线判断“不退化”。需求：NFR-004、SC-16。

---

## 阶段 1：Raft Core 纯共识化

**目标**：Core 里没有 Metadata 依赖；业务经通用接口接入，原 Metadata 路径经适配仍可用。

- [ ] T004 移除 `core/raft_node.h/.cpp` 的前置声明、`ProposeMetadata`、`GetMetadataStateMachine*`、`metadata_service_` 注册、`dynamic_cast<MetadataStateMachine>`；`RaftNode` 只持有外部注入的 `IStateMachine`，未注入时明确拒绝写入。依赖：T001。完成：Core 源码搜不到 Metadata 业务符号。需求：FR-001、FR-002、SC-01。
- [ ] T005 通用接口：`IStateMachine::Apply` 接收不透明 payload，快照接口只表达成功/失败/损坏；Core 不再解释 payload 内容。依赖：T004。完成：写一个新 `IStateMachine` 不改 Core 即可接入。需求：FR-002、FR-014。
- [ ] T006 建 `modules/raft/metadata_app/`，承接 Metadata 编解码、校验、幂等去重、结果解释、`MetadataService` RPC 注册与 `MetadataStateMachine` 实现。依赖：T004。完成：Core 不持有业务去重表、不注册业务 RPC。需求：FR-012、FR-014。
- [ ] T007 新增 `test_raft_core_standalone`（仅链接 `raft_core`）：三条非 Metadata 载荷按相同顺序在所有副本应用；缺状态机拒绝写入；阶段 0 基线不退化。依赖：T004、T005、T006。完成：独立构建运行通过。需求：SC-01、SC-09。

---

## 阶段 2：二进制日志协议与统一大小限制

- [ ] T008 `LogEntry` 改二进制 payload（0 字节 / 非法 UTF-8 / 任意字节），加 `encoding_version`，`EntryType` 显式区分。依赖：T004。完成：0B / 非法 UTF-8 / 4MiB 通过，4MiB+1 按单条上限拒绝，10MiB 超限拒绝。需求：FR-005、SC-09。
- [ ] T009 单条日志上限与 AppendEntries 批量预算是两个独立限制；gRPC / RDMA / 配置 / Core 准入单一来源；不同 Group 阈值可配。依赖：T008。完成：仓库内无多处硬编码限制。需求：FR-005、NFR-004。

---

## 阶段 3：WAL 与 HardState 完整持久化重构

- [ ] T010 `IRaftStorage` 扩为 `Append / SyncThrough / SaveHardState / ReadRange / TruncateSuffix / CompactPrefix`；WAL 按字节分段、维护 `Index → (段, 偏移)`、单帧校验、HardState 独立原子保存；删除全量日志重写。依赖：T008。完成：重启恢复不丢已提交条目，torn write 可识别并截断。需求：FR-006、SC-10。
- [ ] T011 压缩安全门禁：未满足快照安全条件时拒绝 `CompactPrefix` / 删除 WAL，拒绝路径返回明确错误；覆盖段 rollover、索引失效、帧校验失败。依赖：T010。完成：拒绝场景有明确错误码与测试。需求：FR-006、SC-13。

---

## 阶段 4：复制并发、Commit 与 Apply

- [ ] T012 每 Follower 独立复制状态机、不同 Follower 并行复制、每 Peer 有界在途窗口。依赖：T008。完成：慢 Follower 不阻塞其他 Follower。需求：FR-007、SC-11。
- [ ] T013 防护旧 Term / 乱序 / 重复响应：`next_index/match_index` 不回退、不跨缺口推进；仅当前任期条目按 Raft 规则推进 commit；同组严格按 Index 有序 Apply；心跳与选举独立调度。依赖：T012。完成：注入乱序/旧 Term 后 commit 与 apply 正确、Apply 严格递增无空洞。需求：FR-007、FR-008、SC-11。

---

## 阶段 5：Multi-Raft GroupManager 与 Group 隔离

- [ ] T014 落地 `modules/raft/group/`：`GroupId{type,id}`、`RaftGroupManager`、按 Group 隔离全部共识状态与存储/快照命名空间；未知 GroupId 明确拒绝不回落默认组；进程级资源可共享。依赖：T004。完成：同进程多 Group 并发运行。需求：FR-003、FR-009、SC-12。
- [ ] T015 隔离验证：A 组故障/抖动下 B 组不受影响；同一 OSD 在 A 组为 Leader、B 组为 Follower。依赖：T014。完成：隔离测试覆盖状态、日志、快照、成员。需求：FR-003、SC-12。

---

## 阶段 6：Snapshot、恢复与日志压缩

- [ ] T016 快照生成与加载走通用接口；快照后按安全条件压缩其覆盖的日志前缀。依赖：T010、T014。完成：未满足安全条件拒绝压缩。需求：FR-010、SC-13。
- [ ] T017 重启恢复衔接验证：先加载快照，再从快照覆盖点之后 WAL 衔接 Apply；不得用历史 `LastApplied` 冒充已恢复内存。依赖：T016。完成：Snapshot 1000 → WAL 1001/1002/1003 依次 Apply 到 1003，不跳号不重放。需求：FR-010、SC-13。

---

## 阶段 7：Raft Membership 动态成员管理

- [ ] T018 `AddNode / RemoveNode`、落后节点追赶、快照传输、成员配置持久化；采用 Joint Consensus 或等价安全协议，实现留在 Raft Core。依赖：T017。完成：变更期间不丢已提交数据，同一时刻只允许一个成员变更。需求：FR-011、SC-14。
- [ ] T019 成员变更测试：新节点追赶到一致状态、变更中断/重试、旧配置不生效。依赖：T018。完成：测试覆盖并通过。需求：FR-011、SC-14。

---

## 阶段 8：Meta / Data 通用装配与接口验证

- [ ] T020 `MockMetadataStateMachine` 与 `MockDataStateMachine` 共用同一套 Core，多 Group 隔离运行；本次不接真实 Metadata DB / ChunkStore。依赖：T014、T017。完成：同一 Core 实例化多个 Group 并隔离运行。需求：FR-016、SC-15。
- [ ] T021 接口验证：`IStateMachine` / `IRaftStorage` / 快照 / Application 装配接口可用，新增业务不改 Core。依赖：T020。完成：新增 Mock 业务只需实现接口与装配。需求：FR-016、SC-15。

---

## 阶段 9：全量验收、性能测试与旧路径清理

- [ ] T022 全量回归（含阶段 0 基线）、恢复测试、故障注入、隔离测试。依赖：T021。完成：全部通过，无新增失败。需求：SC-16。
- [ ] T023 性能基准并记录结果（吞吐、延迟、恢复耗时）。依赖：T022。完成：形成可对比基线报告。需求：NFR-004。
- [ ] T024 清理或标记旧路径：旧 `MetadataServiceImpl` 注册、旧 `ProposeMetadata`、全量日志重写、旧 `Command` 文本格式等。依赖：T022。完成：无残留死代码或绕过新 Core 的路径。需求：FR-015、SC-16。

---

## 依赖关系

- 阶段间：0 → 1 → 2 → 3 → 4 → 5 → 6 → 7 → 8 → 9 严格顺序。
- 阶段 1 是全部后续阶段的前置；阶段 2 是阶段 3、4 的前置；阶段 3 是阶段 6 的前置；阶段 5 是阶段 6–8 的前置。
- 每阶段完成后保留验收证据，下一阶段开始前对照阶段 0 基线确认不退化。
