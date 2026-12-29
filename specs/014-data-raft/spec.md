# Feature Specification: Data Raft 写入链路、PG Manifest 与 Client 单发

**Feature Branch**: `014-data-raft`
**Created**: 2026-12-29
**Status**: Draft
**Input**: User description: "按《CQUPT Object Storage 固定集群优化与接口设计》V1.1 第 2.3.4/2.3.5、3.1–3.3、6.2、7、8.2、11（阶段 5）、12 节，在 013 已交付的 Monitor/PG 寻址与 `DATA/<pgid>` 占位组之上，把 Data Raft 变为真实写入链路：`DataStateMachine` 落盘 ChunkStore、Leader 单发受理、Client 汇总提交、PG 新格式 Manifest 与旧格式兼容，为 015 读写优化与后续 RDMA 复制留好接口。"

**定位**：固定节点、固定 PGMap 下打通“每块只发 PG Leader 的一份”的 Data Raft 写入闭环。
最终可验证：**三副本正常上传时 Client 每块只发一份给 PG Leader；Leader 在 Raft 提交 + 本地 Apply + ChunkStore 确认持久化后才返回 Chunk 成功；整对象只有 `CommitObject` 提交并应用后才对外可见**。

**承上**（直接复用 013，不改 Raft Core、不改布局/寻址契约）：
`ComputePgId`/`PgLayout`、`PgDirectory`、`GetLayout`/`GetPGRoute`/`ReportGroupStatus`、`PgRouteResolver`（`ResolveRouteByChunkId`/`ResolveRouteByPgId`）、`PgGroupHost`（`GroupIdForPg`、`DATA/<pgid>` 组生命周期与目录隔离、`LocalStatuses`）、`ClusterConfig`/`PgRuntimeSection`。

**启下**（给 015 读写优化与 RDMA 复制铺接口）：
写确认响应含 `pg_id/group_id/log_index/term/durable`；`DataStateMachine` 通过注入的 ChunkStore 接口落盘；PG Manifest 显式字段（PG 0 可识别）；Client 单发入口与状态映射可复用。015 只做源文件单遍读、并行复制窗口、BufferPool/按偏移下载，011 R4 只把数据复制通道换成 RDMA，不再改寻址、Manifest 与写确认规则。

---

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Store 侧 Data Raft 写入闭环：Leader 提案、状态机落盘、三条件后才应答 (Priority: P1)

每个 Store 的 `WriteChunk` 不再直接写本地 ChunkStore：只有该 PG 当前 Leader 受理客户端写请求，校验 PG、成员、身份、长度与校验后，把不透明二进制写命令提案到本地 `DATA/<pgid>` Raft 组；`DataStateMachine` 替换占位状态机，在日志提交后按组内顺序把写操作交给本地 ChunkStore，并只在 ChunkStore 确认持久化后推进已应用边界。只有 Raft 提交、本地 Apply、ChunkStore 持久化三者全部完成，Leader 才向 Client 返回 Chunk 成功；Follower 拒绝客户端写请求，只应用已提交条目，未提交条目不会写入/发布有效块。

**Why this priority**: 这是“每块只发一份、由 Raft 多数派保证持久化”的核心正确性；没有它，Client 单发和对象可见性都无从谈起。

**Independent Test**: 在环回端口为某 PG 的 3 个成员启动真实 `PgGroupHost`（注入临时目录 `LocalDiskChunkStore`）与 1 个 Monitor；向 Leader 发 `WriteChunk` 成功且三副本 ChunkStore 最终有该块；向 Follower 发写被拒且 Follower ChunkStore 无该块；`pg_id` 与 `ComputePgId` 不一致、校验/长度非法、非成员被拒；重复请求幂等；Apply 失败不返回成功也不推进边界。

**Acceptance Scenarios**:

1. **Given** 某 PG 已选出 Leader，**When** Client 向该 Leader 的 `data_endpoint` 发合法 `WriteChunk`，**Then** Leader 返回成功，响应携带 `pg_id`、组内 `log_index`、`term`、size、checksum 与 `durable=true`，且成功前已完成 Raft 提交、本地 Apply 与 ChunkStore 持久化。
2. **Given** 同一 PG 已选出 Leader，**When** 向某 Follower 发 `WriteChunk`，**Then** 返回 NOT_LEADER（带 Leader 提示），Follower 的 ChunkStore 不产生该块，也不因该请求追加业务日志。
3. **Given** 写请求的 `chunk_id` 按固定哈希属于 PG 2，**When** 请求被发到 PG 1 的 Leader（或请求显式声明不一致的 `pg_id`），**Then** 明确拒绝（INVALID_ARGUMENT），不提案、不写 ChunkStore。
4. **Given** 写请求的 payload 与 `expected_size`/`expected_checksum` 不符或摘要算法不支持，**When** 发到 Leader，**Then** 明确拒绝（INVALID_ARGUMENT），不追加业务日志、不写 ChunkStore。
5. **Given** 同一 chunk 已成功写入，**When** 用相同 `request_id` 或相同身份/内容的写请求重试，**Then** 返回成功且 `already_exists=true`，不产生第二份不同内容；**When** 相同 chunk 身份但内容/摘要不同，**Then** 返回 CONFLICT 且不覆盖已有块。
6. **Given** 三副本组已提交一条写日志，**When** 观察 Follower，**Then** Follower 只在已知 commit 位置推进后 Apply 并写 ChunkStore；提交前其 ChunkStore 不出现该块（A17/B08）。
7. **Given** `DataStateMachine::Apply` 中 ChunkStore 返回 IO 错误或不可用，**When** 该条日志被应用，**Then** Apply 返回失败结果、不推进已应用边界，Leader 的 `WriteChunk` 返回失败（非成功），并保留可定位诊断。
8. **Given** 同一 Store 同时承载两个 PG 的 `DATA/<pgid>` 组，**When** 两组各自写入相同组内索引的不同块，**Then** 各自日志/WAL/状态机/ChunkStore 数据互不串组，`GroupId` 与 `pg_id` 不混淆（A08）。

---

### User Story 2 - Client 单发上传与整对象提交可见性 (Priority: P2)

Client 上传不再按副本列表扇出：每个 Chunk 先按 `ChunkID` 计算 `PGID`，通过 Monitor 的 `GetLayout`/`GetPGRoute` 经 `PgRouteResolver` 解析当前 Leader 的 `data_endpoint`，只向 Leader 发送一份 `WriteChunk`；按 `ChunkIndex` 汇总确认（允许乱序完成），全部预期块确认成功后只发一次 `CommitObject` 提交 PG 新格式清单。对象在提交前保持 PENDING 不可见，`CommitObject` 经 Meta Raft 应用后才可见；`WriteChunk` 成功不等于对象可见。

**Why this priority**: 把“Client 有效发送倍数 3 → 1”落到真实链路，同时保持对象可见性仍只由 Meta 决定（A06/A07/A09）。

**Independent Test**: 3 个真实 Store + Monitor + Metadata 环回集成：上传 10 MiB 多 PG 对象；统计每块 `WriteChunk` 调用次数恰为 1 且目标均为 Leader；人为乱序完成仍按 `ChunkIndex` 提交；提交前 Head/List 不可见，提交后可见；`CommitObject` 只调用一次；无 Leader/换主时按状态重查路由后成功且不扇出。

**Acceptance Scenarios**:

1. **Given** 固定布局与 3 副本固定 PGMap，**When** Client 上传多块对象，**Then** 每个 Chunk 只向该 PG 当前 Leader 发送一次 `WriteChunk`（无重试时有效发送倍数 = 1），不向其余副本扇出。
2. **Given** 某 Chunk 路由解析返回 `no_leader`/`not_found`/`transport_error`/`invalid_response`，**When** 上传继续，**Then** 按状态重查 Monitor 或退避重试，不把 `members[0]` 当 Leader、不伪造成功、不改为多副本扇出。
3. **Given** 上传期间目标 Leader 变化或写出失败返回 NOT_LEADER，**When** Client 收到非 Leader 响应，**Then** 以响应提示或重查路由得到的新 Leader 重试，重试复用同一 `request_id` 与 chunk identity，最终成功且不产生重复块。
4. **Given** 多个 Chunk 属于不同 PG 且完成顺序乱序，**When** 全部预期 Chunk 确认成功，**Then** Client 只发一次 `CommitObject`，清单按 `ChunkIndex` 从 0 连续排序、偏移/长度/摘要正确（A06）。
5. **Given** 所有 Chunk 已写入成功但尚未调用 `CommitObject`，**When** 查询 `HeadObject`/`ListObjects` 或尝试下载，**Then** 对象不可见（PENDING）；**When** `CommitObject` 经 Meta 应用成功，**Then** 对象可见并返回新 PG 格式清单（A07）。
6. **Given** 空文件，**When** 上传，**Then** 零条数据日志、空清单可提交，下载长度为 0（A02）。
7. **Given** 1 字节、4 MiB−1、恰好 4 MiB、4 MiB+1 字节与 10 MiB 任意二进制（含零字节/非法 UTF-8），**When** 上传（单块 4 MiB 必须能通过 Data 组日志与 gRPC 上限），**Then** 落盘实际长度与逐字节内容一致，10 MiB 为 4/4/2 MiB 三块（A03–A05）。
8. **Given** Meta 的 `CommitObject` 失败（拒绝或超时），**When** 上传结束，**Then** 对象仍未发布、保持不可见，Client 返回失败并保留清理候选诊断。

---

### User Story 3 - PG 新格式 Manifest 兼容旧副本列表格式并按 PGID 读取 (Priority: P3)

Manifest 支持两种格式且互不破坏：旧副本列表 `ChunkRef{replica_nodes}` 的读取、校验与偏移语义完全不变；新 PG 格式用显式字段存在性标记（`pg_id` 合法包含 0、对象级分块大小与布局版本），不要求虚构 `replica_nodes`。Meta 校验清单结构（缺块、重复索引、重叠偏移、错误版本、非法新格式字段均拒绝）。下载时旧清单按 `replica_nodes` 寻址，新 PG 清单按 `pg_id` 经 Monitor 路由到当前 Leader 读取，Leader 确认本地已应用数据后才可返回读取成功。

**Why this priority**: 上传单发后 Client 不再知道全部副本实际落盘情况，新清单必须表达 PG 寻址；同时旧对象必须继续可读（A10/B04）。

**Independent Test**: 构造旧副本列表清单与新 PG 清单（含 PG 0、PG > 0）断言格式识别与校验；用真实环回链路分别读取旧对象与新对象；对缺块/重复块/重叠偏移/错误版本/非连续索引清单断言提交被拒绝；Leader 未应用/未持有目标块时读取不返回成功。

**Acceptance Scenarios**:

1. **Given** 旧副本列表清单，**When** Metadata 读取、快照往返与下载，**Then** 行为与 013 前一致：按 `replica_nodes` 寻址，旧对象原有分块大小与偏移不被重新解释（A10）。
2. **Given** 新 PG 格式清单且某块 `pg_id=0`，**When** 序列化/反序列化、Meta 校验与下载，**Then** `pg_id=0` 被正确识别为有效 PG 0，不与“未填写”混淆；对象级 `chunk_size`/`hash_version`/`map_epoch` 被完整保留。
3. **Given** 待提交清单缺少中间块、存在重复 `chunk_index`、偏移重叠、`chunk_id` 与对象/索引不一致、尺寸求和与对象大小不符或 `object_id/version` 与 PENDING 记录不符，**When** `CommitObject`，**Then** 拒绝且对象不发布（B04）。
4. **Given** 新 PG 格式 `ChunkRef` 未设置 `pg_id` 或设置了非法布局版本，**When** `CommitObject`，**Then** 拒绝；**Given** 旧格式 `ChunkRef` 没有 `pg_id` 但 `replica_nodes` 非空，**When** `CommitObject`，**Then** 仍按旧格式接受。
5. **Given** 已提交的新 PG 格式对象，**When** 下载，**Then** 按每块 `pg_id` 经 `PgRouteResolver` 找到当前 Leader 的 `data_endpoint` 读取；若 Leader 尚未应用/未持有该块，不返回读取成功（返回可重试失败或重查路由），不凭成员资格伪造成功（3.3/B08）。
6. **Given** 下载过程中某块内容/长度/摘要不符，**When** 校验，**Then** 不发布目标文件并返回校验失败。

---

### User Story 4 - Data 快照恢复、压缩安全门禁与全量验收 (Priority: P4)

`DataStateMachine` 的快照保存 PG 已应用水位与 chunk 元数据检查点；重启恢复按“快照 + WAL 连续后缀”重建，`last_applied_` 不作为已恢复内存的证据。只有完整检查点（边界与 ChunkStore 数据核对一致）才允许 Core 压缩 WAL 前缀；缺少完整检查点或核对失败时不得自动删除 WAL 前缀。最后在 4 核约束下完成 013 与 012 回归、边界守护与流量/阶段证据记录。

**Why this priority**: 崩溃恢复与日志回收是持久化契约底线；放在数据链路之后独立验证，并为 015/后续交接固化证据。

**Independent Test**: Data 组写入若干块后触发快照 → 关闭并重启同一目录的真实组 → 确认从快照恢复 + WAL 后缀重放后 ChunkStore 与日志一致；构造快照记录缺失/不一致（ChunkStore 缺块）断言恢复/保存失败且 WAL 前缀不被压缩；4 核运行 014/013/012 新测试全绿、`raft_core` 边界守护通过。

**Acceptance Scenarios**:

1. **Given** Data 组已应用若干写日志并触发快照，**When** 快照保存，**Then** 快照包含已应用边界与 chunk 元数据检查点，`GetAppliedBoundary` 与待快照边界一致。
2. **Given** 组重启且存在最新快照与 WAL 后缀，**When** 启动恢复，**Then** 从快照边界继续重放连续 WAL；若后缀不连续则拒绝该快照并走既有 012 恢复失败路径，不谎报成功。
3. **Given** 快照中记录的某 chunk 在本地 ChunkStore 中缺失或校验不符，**When** `LoadSnapshot` 或 `SaveSnapshot` 核对检查点，**Then** 返回失败；**When** 快照不完整或不一致，**Then** 不触发自动 WAL 前缀删除（B07）。
4. **Given** 只有索引/边界、缺少完整 chunk 元数据检查点的 Data 快照，**When** 尝试保存快照，**Then** 视为不完整检查点并拒绝以阻止压缩，而非仅含索引就删除 WAL（M15/B07）。
5. **Given** 重复、旧任期或乱序的复制确认，**When** 推进 CommitIndex，**Then** 不推进错误位置、不提交新写入（B06）；少数组不提交。
6. **Given** 014 全部实现完成，**When** 在 4 核限制下构建并回归，**Then** 014 新测试、013 的 30 项与 012 的 62 项新测试全部通过；`raft_core` 中无 PG/Chunk/Data 业务符号且未新增业务 proto 依赖；模拟账本记录 Client 有效发送倍数从 3 降至 1（A09/B12）。

---

## Current Baseline & Scope Boundaries *(mandatory)*

### Existing Baseline

- 013 已交付：`ComputePgId`/`BuildFixedPgLayout`、`PgDirectory`（布局/路由/上报防旧包）、`GetLayout`/`GetPGRoute`/`ReportGroupStatus`、`PgRouteResolver`（5 种解析状态）、`PgGroupHost`（按 `GroupIdForPg(pgid)` 建 `DATA/<pgid>` 独立组、目录按 GroupId 隔离、`LocalStatuses`）、Monitor 与 Store 上报接线。
- 当前 Store 的 `StorageNodeService::WriteChunk` 直接调用 `ChunkStore::WriteChunk`（无 Raft、无 Leader 校验）；`PgPlaceholderStateMachine` 只记录应用边界，不写 ChunkStore。
- 当前 Client 上传（`ObjectTransfer` / `UploadCoordinator`）按 `CreateWritePlan` 的 `selected_replica_nodes` 把每个 Chunk 扇出写到多个 Store，再 `CommitObject`。
- 当前 `MetadataStateMachine`/`MetadataCommand` 的 `ChunkRef` 仅含 `chunk_id/offset/size/replica_nodes/checksum`；`CommitObject` 校验较宽松（未校验块连续性/重叠/摘要/副本列表非空）；旧副本列表清单读取与对象可见性语义保持自成体系。
- `raft_core`（012）提供 `RaftNode::Propose`（同步等待多数派复制、提交、Apply 并返回 `ProposeStatus`）、`RaftLimits`（默认 `max_entry_bytes=4 MiB`，`ResolveRaftGrpcMessageLimitBytes = max(entry, append) + 1 MiB`）、`IStateMachine`（Apply/SaveSnapshot/LoadSnapshot/OnInternalEntryApplied/GetAppliedBoundary）、快照保存后仅在边界匹配时压缩 WAL 前缀。
- `LocalDiskChunkStore` 已有 durable 写语义：`WriteChunk` 在文件+目录同步后返回 `durable=true`；相同 identity+size+checksum 重复写返回成功 `already_exists=true`，内容冲突返回 `CONFLICT`。
- `storage_node_app` 的 gRPC 消息上限为 `chunk_size + 1 MiB`（下限 4 MiB）；`storage_node_service` 已支持 `WriteChunk/ReadChunk/DeleteChunk/...` 回调。
- 013 的 30 项新测试与 012 的 62 项新测试作为不退化基线；`raft_core` 仍仅链接 `raft_proto`。

### Targeted Gaps Or Risks

- `DATA/<pgid>` 组没有业务状态机与业务命令编码：`WriteChunk` 未经过 Raft，Follower 无副本数据，Leader/Follower 都可能直接写本地盘。
- Client 仍按副本列表扇出写入，与“每块只发 leader 一份”目标相反；路由解析库尚未接入上传/下载流程。
- `ChunkRef` 无法表达“该块在哪一 PG、当前布局版本是什么”，且旧校验要求 `replica_nodes`，新单发模型下会虚构或不满足；Meta 对清单结构的校验也过松。
- Data 组默认 `RaftLimits.max_entry_bytes=4 MiB` 小于“4 MiB chunk + 命令头”，若不配置会出现满块写失败风险（且 gRPC 上限需由 `ResolveRaftGrpcMessageLimitBytes` 自动放宽）。
- 占位状态机快照只存边界，没有数据检查点；若直接把它当 Data 快照，会在无完整检查点时压缩 WAL 前缀，违反 M15/B07。
- 风险：若在非 Leader 或 Follower 提前写 ChunkStore，会破坏“提交前不可发布有效块”；若在 Apply 里等待其他副本/Meta 会阻塞组内 Apply；若把 `WriteChunk` 成功当对象可见会提前暴露 PENDING 对象。

### Non-Goals

- **读写优化**：源文件单遍读取、跨 Chunk 流水线、并行复制窗口参数调优、BufferPool/共享执行器、按偏移并行下载重排（→ 015 读写优化）。
- **RDMA 数据通路**：CM 建连、SEND/RECV/READ/WRITE、Store 间 RDMA 复制（→ 011 R1–R5）；本 feature 仅保留 `data_endpoint`/`raft_address` 与统一写入口，不验证硬件传输。
- **动态 PG 与迁移**：PG 创建/删除/拆分合并/权重/在线扩缩容、EC、跨集群同步（沿用固定 PGMap）。
- **架构改造**：修改 `modules/raft/**`/Raft Core、Process 内共享监听端口、Monitor 持久化观测表、独立 Data Service 进程/端口。
- **旧数据迁移**：旧副本列表对象自动转新格式、旧偏移按新分块大小重新解释（旧格式只做兼容读取）。
- **清理旧扇出代码/旧测试**：旧副本列表读取路径保留；旧扇出上传执行入口是否删除留到 015/阶段 8 清理；不维护旧测试。
- **新业务语义**：新增 PENDING 超时清理、对象版本覆盖规则变更、线性一致读承诺、强一致性跨 Leader 读屏障。

### Platform Scope

- Linux 为主要验证平台（本仓库当前构建/测试路径）；新增测试为平台中立 GoogleTest，不依赖 Linux 专有接口。
- 纯 C++20 标准库 + 既有 gRPC/Protobuf/vcpkg 依赖；不新增平台特定脚本或路径假设。

### Edge Cases

- `WriteChunk` 到达 Follower/候选者/无 Leader 的 PG 组：返回 NOT_LEADER/不可用与提示（可带 `leader_store_id/leader_endpoint`），不写 ChunkStore。
- 同一 chunk 重复写（同内容）：幂等成功 `already_exists=true`；同 identity 不同内容/摘要：CONFLICT，不覆盖。
- 写请求 payload 为 0 字节：拒绝（空对象不产生数据块，见 A02）；不把 0 字节写当合法 chunk。
- 满块 4 MiB：命令编码后略大于 4 MiB，必须通过 Data 组日志与 Raft gRPC 上限，不得静默截断。
- 写提案超时/背压：返回 TIMEOUT/OVERLOADED，Client 可重试；不得报告成功。
- Leader 在提交后、Apply 前崩溃：重启从 WAL 重放已提交条目并 Apply 到 ChunkStore，恢复后 Chunk 才可读。
- Follower 收到已提交条目前的日志：不得提前写 ChunkStore 或对外返回可读。
- Apply 失败（ChunkStore IO 错误、磁盘满、索引冲突）：返回失败、不推进已应用边界、不返回成功。
- 三副本中仅两副本在线：多数派提交成功；离线副本追平后 Apply 写入 ChunkStore。
- 对象提交前 PENDING 不可见；`CommitObject` 幂等重复调用不得重复创建对象/改变版本；失败不发布。
- 新格式 `pg_id=0` 与缺省字段区分；旧格式对象 `replica_nodes` 为空时报错或按旧规则拒绝（按 013 前语义）。
- Data 快照缺少 ChunkStore 数据/元数据检查点：保存/恢复失败或因校验失败不压缩 WAL 前缀。
- 下载新 PG 对象时 PG 无 Leader 或 Leader 未应用该块：返回可重试失败，不回落 `members[0]`。
- Monitor 重启无 Leader 提示：Client 重查后等到 Store 重报或失败重试，不伪造目标。

---

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001** `DATA/<pgid>` 组 MUST 用真实 `DataStateMachine`（实现 `raftdemo::IStateMachine`）替换 `PgPlaceholderStateMachine`；`DataStateMachine` MUST 持有该 PG 的 `ChunkStore`（或其写入适配器）并只服务本组 PG；`PgGroupHost::GroupIdForPg(pgid) -> GroupId{kGroupTypeData, pgid}` 仍是唯一映射；`modules/raft/**` 与 `raft_core` MUST NOT 感知 PG/Chunk/Data 业务。
- **FR-002** 数据写命令 MUST 编码为版本化、带长度上限的不透明二进制 `DataCommand` 进入 Raft（字段至少：encoding version、命令类型、`request_id`、`chunk_id/object_id/version/chunk_index/offset`、`expected_size`、`expected_checksum`、payload 原样字节）；Core 不解释业务命令；非法/截断/超长/未知版本 MUST 拒绝；Data 组的 `NodeConfig::limits` MUST 配置为可容纳“最大 chunk（`chunk_policy.chunk_size_bytes`，默认 4 MiB）+ 命令头”，且 Raft gRPC 消息上限按 `ResolveRaftGrpcMessageLimitBytes` 放宽；不得截断或默默失败。
- **FR-003** Store 的 `WriteChunk` MUST 只在该 `pg_id` 的本地组成员且本地为该 `DATA/<pgid>` 组当前 Leader 时受理；`pg_id` MUST 等于 `ComputePgId(chunk_id, pg_count)`（请求显式携带时还必须一致）；请求身份字段、`expected_size`、摘要/算法 MUST 通过既有 `ChunkStore` 校验规则；非 Leader MUST 拒绝并返回 NOT_LEADER 及 Leader 提示，且 MUST NOT 追加业务日志或写 ChunkStore；未知/非本地 PG 或非成员 MUST 拒绝。
- **FR-004** Leader 受理后 MUST 将 `DataCommand` 提案到本地 `DATA/<pgid>` 组并等待 **Raft 多数派提交 + 本地 Apply 完成 + ChunkStore 确认 `durable`** 三条件全部满足才返回写成功；MUST NOT 在网络接收、仅 WAL 追加、仅多数派复制或仅 Apply 调度时报告成功；响应 MUST 携带 `pg_id`、组内 `log_index`、`term`、size、checksum、`durable`，错误响应 MUST 映射明确 `StorageNodeStatusCode` 并尽可能带 `leader_store_id`/`leader_endpoint`（`contracts/data-write-api.md`）。
- **FR-005** 写请求 MUST 幂等：同一 `request_id` 或同一 chunk identity + size + checksum 的重试 MUST 返回成功（`already_exists=true`），不产生第二份不同内容或使对象状态倒退；同一 identity 但内容/摘要不同 MUST 返回 CONFLICT 且不覆盖；同一已提交条目重复 Apply MUST 安全。
- **FR-006** `DataStateMachine::Apply` MUST 按本组提交顺序逐条把写操作交给 `ChunkStore::WriteChunk`，且只在 ChunkStore 返回成功且 `durable=true`（或已存在同内容）时视为应用成功并推进已应用边界；MUST NOT 在 Apply 内重新提案、等待其他副本/网络/Meta 或修改对象可见性；Apply 失败 MUST 返回失败结果且不推进边界；`OnInternalEntryApplied` 只推进边界不写 ChunkStore；Follower MUST 只应用已提交条目，未提交条目前不得写 ChunkStore。
- **FR-007** Client 上传路径 MUST 改为单发：每个 Chunk 由 `ChunkID` 算 `PGID`，通过 `ViewNodeClient::GetLayout` + `viewdemo::ResolveRouteByChunkId`/`ResolveRouteByPgId` 解析当前 Leader 的 `data_endpoint` 后只发一份 `WriteChunk`；MUST NOT 按副本列表向多个 Store 扇出；路由状态 `kNoLeader/kNotFound/kTransportError/kInvalidResponse` MUST 分别重查 Monitor 或退避重试，MUST NOT 取 `members[0]` 冒充；收到 NOT_LEADER MUST 以提示或重查路由得到的新 Leader 重试，重试复用同一 `request_id` 与 chunk identity；`WriteChunk` 成功后才把该 Chunk 记入确认集合。
- **FR-008** 上传 MUST 按 `ChunkIndex` 汇总确认（允许乱序完成）；只有所有预期 Chunk（从 0 连续、覆盖对象长度）确认成功后才 MUST 发送一次 `CommitObject`；清单按 `ChunkIndex` 排序、偏移/长度/摘要正确且对象身份与 PENDING 记录一致；空对象 MUST 零数据日志并以空清单提交；CommitObject 失败 MUST 不重试出对象可见、不返回上传成功。
- **FR-009** Manifest 新旧格式 MUST 以显式字段存在性区分：`ChunkRef` 追加 `optional uint32 pg_id`（新 PG 格式逐块必填，PG 0 合法可识别；旧格式不设置）与 `ObjectRecord` 追加 `optional uint32 manifest_version`（1 = PG 格式）、`optional uint64 chunk_size`、`optional uint32 hash_version`、`optional uint64 map_epoch`（新 PG 格式必填）；新 PG 格式 MUST NOT 要求/填充虚构 `replica_nodes`；旧副本列表格式 `ChunkRef{chunk_id,offset,size,replica_nodes,checksum}` 的字段语义、读取与旧偏移/分块大小 MUST 保持不变；旧序列化记录/快照缺新字段 MUST 按 legacy 解释（不因新增字段而破坏旧对象）。
- **FR-010** Meta 的 `CommitObject` 校验 MUST 拒绝：缺块/非连续索引、重复 `chunk_index`/`chunk_id`、偏移重叠或超出对象大小、`chunk_id` 与 `object_id/version/chunk_index` 不一致、尺寸求和与对象大小不符、摘要格式非法、`object_id/version` 与 PENDING 记录不符、新格式缺少或非法 `pg_id`/`chunk_size`/`hash_version`/`map_epoch`、旧格式 `replica_nodes` 为空（按既有旧语义）；拒绝时对象 MUST 不发布。Meta 保留“结构校验”角色，不在 Apply 中查询 Monitor 或重算远端持久化凭证；`CommitObject` 幂等语义与 `Abort/Delete`/墓碑语义 MUST 保持。
- **FR-011** 对象可见性 MUST 仅由 Meta 的 `CommitObject` 提交并应用决定：`WriteChunk` 成功只是 Chunk 写入成功；PENDING 对象在 Head/List/下载不可见；`CommitObject` 应用后同一已应用视图可见；`WriteChunk` 成功不等于对象已发布（A07/A17）。
- **FR-012** 下载读取 MUST 兼容两种清单：旧副本列表清单按 `replica_nodes` 寻址（既有路径不变）；新 PG 清单按每块 `pg_id` 经 `PgRouteResolver` 查询当前 Leader 的 `data_endpoint` 读取；Leader MUST 确认本地已应用/持有目标数据后才返回读取成功，未应用/缺失时 MUST 返回可重试失败或 NOT_LEADER/NOT_FOUND（不得仅凭成员资格返回成功）；下载全部块校验通过后才发布目标文件；本阶段不要求按偏移并行/重排窗口优化。
- **FR-013** `DataStateMachine` 快照 MUST 保存 PG 已应用边界 `{index, term}` 与 chunk 元数据检查点（至少覆盖同 PG 已应用 chunk 的身份/size/checksum/状态，供恢复核对）；`LoadSnapshot` MUST 校验格式/边界/ChunkStore 一致性并恢复边界；恢复 MUST 走 012 的“快照 + 连续 WAL 后缀重放”契约；仅完整检查点（边界一致且 ChunkStore 数据核对通过）才允许 Core 压缩 WAL 前缀；不完整/不一致时 MUST 使快照保存或恢复失败从而不压缩，MUST NOT 以仅含索引的快照作为删除 WAL 的依据；`last_applied_` MUST NOT 单独作为已恢复内存证据。
- **FR-014** 诊断与统计 MUST 可区分三个阶段（网络传输完成、Raft 提交、本地 Apply/ChunkStore 持久化完成），写确认/日志携带 `pg_id`、`group_id`、`log_index`、`term` 与结果状态；正常无重试三副本上传时每块 Client 只发一份（A09/B12 记录有效发送倍数=1）；MUST NOT 记录 chunk 正文。
- **FR-015** 兼容与边界：MUST NOT 修改纯 Raft Core（`modules/raft/` 除 `metadata_app/` 外的目录）；`raft_core` 链接目标保持仅 `raft_proto`，源码无 PG/Chunk/Data 业务符号；`proto` 仅追加字段（字段编号不复用/不改既有语义），旧 JSON 配置与旧服务调用保持可用；本 feature 不实现在线 PG 增删/迁移、RDMA 数据通路、共享监听端口、BufferPool/流水线优化。

### Key Entities

- **DataWriteCommand**：版本化二进制业务命令（`request_id`、`ChunkIdentity`、`expected_size`、`expected_checksum`、payload），长度受组 `RaftLimits` 约束。
- **DataStateMachine**：`IStateMachine` 实现，持有所属 PG 的 `ChunkStore`；维护已应用边界与 chunk 元数据检查点；快照含边界 + 元数据。
- **DataGroupWriteGateway**：Store 侧写受理/提案/确认组件（Leader 校验、`Propose` 状态映射、Leader 提示、幂等重试）。
- **WriteChunkResponse 扩展**：`pg_id / log_index / term / leader_store_id / leader_endpoint`（proto 追加字段）。
- **PG Manifest 新格式**：`ObjectRecord.manifest_version/chunk_size/hash_version/map_epoch` + `ChunkRef.pg_id`（显式存在性）；legacy 格式字段不变。
- **ClientUploadSession**：按 ChunkIndex 组装、单发 Leader、按索引汇总、一次 `CommitObject` 的上传编排。
- **DataSnapshotCheckpoint**：`{magic, version, applied_index, applied_term, chunk_meta[]}`，恢复时与 ChunkStore 核对。

---

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: 三副本正常上传（无重试）时，每个 Chunk 的 `WriteChunk` 调用次数 = 1 且目标为该 PG 当前 Leader；Client 有效发送倍数 = 1（A09/B12）。
- **SC-002**: Follower 收到 `WriteChunk` 100% 返回 NOT_LEADER 且不写 ChunkStore；未提交日志在 Follower 的 ChunkStore 中 0 写入；只有 commit 后 Apply 才出现数据（A17/B08）。
- **SC-003**: 4 MiB、4 MiB±1、1 字节、空对象与 10 MiB 任意二进制数据通过 gRPC 上传下载后逐字节一致；满块写不因日志/消息上限失败或截断（A02–A05）。
- **SC-004**: Chunk 成功前必已满足“Raft 提交 + 本地 Apply + ChunkStore durable”三条件；三条件任一未达成时候选成功数为 0；Apply 失败不推进已应用边界（B08）。
- **SC-005**: 提交前 PENDING 对象在 Head/List/下载不可见；`CommitObject` 应用后可见且只提交一次；缺块/重复/重叠/错误版本/非法 PG 字段清单 100% 被拒绝（A01/A07/B04）。
- **SC-006**: 旧副本列表清单读取/校验/下载行为不退化；新 PG 清单 PG 0 与 PG>0 均可正确识别与按 PGID 路由读取；Leader 未应用时读取不谎报成功（A10）。
- **SC-007**: 同一 Store 上两个 `DATA/<pgid>` 组同索引写入互不串组、互不串数据；Data 快照恢复与 WAL 后缀连续衔接；无完整检查点时 WAL 前缀不被自动压缩（A08/B07）。
- **SC-008**: 4 核限制下 014 新测试、013 的 30 项与 012 的 62 项新测试全部通过；`raft_core` 业务符号 grep 计数为 0 且链接目标未新增业务 proto；`view_node_app`、`metadata_node_app`、`storage_node_app`、`storage_client` 可构建。

---

## Assumptions

- 沿用 013 固定集群与固定 PGMap：`pg_count`/`hash_version`/`map_epoch`/成员表来自同一份 `ClusterConfig`；PG 不扩缩容、不迁移。
- 沿用 013“每组 RaftNode 独立监听地址”的现状；本 feature 不改 Raft Core 与传输层，仅调整 Data 组的 `RaftLimits` 配置（`max_entry_bytes` 容纳满块命令）。
- 默认 `chunk_policy.chunk_size_bytes = 4 MiB`（可配置）；Data 组命令头大小固定上限并在契约给出；gRPC 消息上限按 `ResolveRaftGrpcMessageLimitBytes`（Raft）与 `storage_node_app` 的 `chunk_size + 1 MiB`（数据面）自动匹配。
- `ChunkStore` 继续以 `LocalDiskChunkStore` 为默认真实实现，已有 `durable` 语义与幂等/冲突行为；测试可用临时目录或轻量测试实现。
- 对象可见性、PENDING/COMMITTED、Abort/Delete/墓碑规则不变；Meta 仍是唯一可见性权威；Meta 只做清单结构校验，不做远端持久化凭证验证（可信模拟客户端）。
- 下载按新 PG 清单经 Monitor 路由到 Leader 读取；不引入读屏障/线性一致读承诺之外的机制；本阶段不做并行下载重排。
- Monitor 观测表仍为内存态（013）；Store 周期上报角色；换主后 Client 需重查路由或使用响应提示。
- 011 RDMA 仅保留对接点（`data_endpoint`、`raft_address`、统一写入口），本 feature 不验证真实 RDMA 传输。
- 宿主机/CI 为 Linux，4 核构建约束：`TMPDIR=<repo>/build/tmp taskset -c 0-3 cmake --build build --target ... --parallel 4`。
- 旧测试不维护；014 新测试全部放入独立的新测试文件（如 `tests/test_data_raft.cpp`），与 012/013 新测试一样使用独立 GoogleTest 目标。
