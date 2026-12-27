# Feature Specification: Monitor 与 PG 寻址、固定成员表与角色上报

**Feature Branch**: `013-monitor-pg`
**Created**: 2026-12-27
**Status**: Draft
**Input**: User description: "按《CQUPT Object Storage 固定集群优化与接口设计》V1.1 第 2.3、4.2、6.2、7、11（阶段 4）、12 节，在 012 已交付的 Raft Core 之上补齐 Monitor 与 PG 寻址层：确定性 ChunkID→PGID、固定 PGMap、ViewNode 演进的 Monitor 路由/状态上报、Store 侧 DATA/<pgid> 组托管与角色上报、Client 侧路由解析，为 014 Data Raft 铺好接口。"

**定位**：在固定节点、固定 PG 数、固定 PG 成员的前提下，补齐 Monitor 与 PG 寻址层。
最终可验证：**同一 Chunk 在 Client 与 Store 得到同一 PGID，并可按 PGID 找到当前当选 Leader**。

**承上**（直接复用 012，不改 Raft Core 任何一行）：
`GroupId{type,id}`（含 `kGroupTypeData`）、`RaftGroupManager`、`RaftNode`、`IStateMachine`、WAL/HardState、Snapshot、`MembershipConfig`。动态成员能力保留在 Core，本 feature 不用于 PG 扩缩容。

**启下**（给 014 Data Raft 铺好接口）：
Store 侧的 `DATA/<pgid>` 组、路由返回的成员/地址/任期、Client 路由解析、PGID 与 GroupId 的唯一映射。014 只需替换占位状态机、接入 WriteChunk/ChunkStore/Manifest/Meta 提交可见性，不再改布局与寻址契约。

---

## User Scenarios & Testing *(mandatory)*

### User Story 1 - 确定性 PG 寻址与固定 PGMap (Priority: P1)

在固定集群里，任何进程（Client 或 Store）拿到同一个 `ChunkID` 都必须算出同一个 PGID，并且所有节点对“哪个 PG 由哪几个 Store 组成”有一致、可复现的认知。配置生成器据此产出固定成员表、稳定的 `raft_id` 与 Raft 监听地址；旧配置文件缺少 PG 字段时也能得到确定默认值或被明确拒绝。

**Why this priority**: 寻址规则是整个 PG 层的公共契约，没有它就无法定义路由、组归属和后续 Data Raft 的一致性目标，其他故事都依赖它。

**Independent Test**: 用纯库测试直接调用寻址与布局接口：固定 `ChunkID` 测试向量在多个 `pg_count` 下返回固定 PGID；同一配置两次生成的 PGMap 逐字段一致；非法 `ChunkID`/`pg_count`/成员配置被拒绝；旧 JSON 走确定默认。

**Acceptance Scenarios**:

1. **Given** `pg_count=4/8/16` 与固定向量 `objA~1~0`、`objA~1~1`、`objA~1~2`、`objB~2~0`，**When** 任意进程调用寻址接口计算 PGID，**Then** 结果与固定向量一致，重复调用一致，不随进程、时间、Leader、节点注册顺序变化。
2. **Given** 合法三节点 Storage 配置与 `replica_count=3`，**When** 生成固定 PGMap 并序列化/反序列化后再次生成，**Then** 两次结果逐字段一致：每个 PG 成员数等于 `replica_count`、无重复、成员均有合法 `store_id/raft_id/data_endpoint/raft_address`。
3. **Given** `ChunkID` 为空或非法、`pg_count=0`、Storage 数少于 `replica_count`、重复 `raft_id`/`store_id`、端口冲突，**When** 调用寻址或配置校验，**Then** 明确拒绝并返回可定位的问题码。
4. **Given** 旧版 JSON 配置不含 PG 字段，**When** 加载配置，**Then** 使用确定默认（`pg_count=1`、`hash_version=1`、`map_epoch=1`，成员按排序取前 `replica_count` 个；不足则校验失败），不生成不确定布局。
5. **Given** 一个 `pgid`，**When** 映射为 Raft Group 身份，**Then** 唯一得到 `GroupId{type=DATA, id=pgid}`，不同 PG 的组目录名不同且合法。

---

### User Story 2 - Monitor 提供固定布局、PG 路由与角色状态上报 (Priority: P2)

由现有 ViewNode 演进而来的 Monitor，对外提供固定布局查询、单 PG 路由查询与组成员状态上报。布局只来自配置，不依赖 Store 在线；路由包含成员、布局版本与“带任期的 Leader 提示”；上报按任期/序列/进程代次防旧包覆盖。既有 ViewNode 的注册、心跳、发现、ClusterView、peer sync 语义保持不变。

**Why this priority**: Monitor 是 Client 找到 Leader 和 Store 上报状态的汇聚点；没有它，Store 组托管只能自说自话，Client 也无从寻址。

**Independent Test**: 纯单元调用路由/上报组件验证防旧包与无 Leader 不伪造；在环回地址启动 View gRPC 服务，用客户端调用 3 个新接口并确认旧接口仍可用。

**Acceptance Scenarios**:

1. **Given** 已配置的固定布局与尚未有任何 Store 上报的 Monitor，**When** 查询布局与某合法 PG 路由，**Then** 布局成功返回 `cluster_id/pg_count/hash_version/map_epoch`，路由成功返回成员与 `map_epoch` 且不携带 Leader 提示（不伪造）。
2. **Given** 某 PG 的合法成员上报自己为 LEADER（携带 `incarnation_id/sequence/term`），**When** 查询该 PG 路由，**Then** 返回该成员的 store/raft id 与观测任期作为 Leader 提示；上报不改变 PGMap、PGID 与 `map_epoch`。
3. **Given** 已接受某成员的较高任期报告，**When** 同一 incarnation 下收到更低 `term` 或相同 `term` 且不更新 `sequence` 的旧报告，**Then** 返回 stale、拒绝覆盖现有观测。
4. **Given** 某成员换 incarnation 后重新上报（任期可从低位开始），**When** Monitor 收到新 incarnation 报告，**Then** 接受并替换该成员观测；随后迟到的旧 incarnation 报告被拒绝。
5. **Given** 上报来自非该 PG 成员或 `raft_id` 与 PGMap 不一致，或 `pgid` 未知/越界，**When** 调用上报/路由，**Then** 明确拒绝且不改变任何观测表与布局。
6. **Given** 同一任期下多个 Store 都报告自己为 LEADER，**When** 查询路由，**Then** 按确定规则只给出其中一个作为提示（可诊断），客户端仍需处理非 Leader 拒绝。
7. **Given** 向 Monitor 注册一个未出现在固定 PGMap 的 Storage 节点并发送心跳，**When** 再次查询布局与路由，**Then** 所有布局/路由/PGID/成员字段不变。
8. **Given** 未注入布局组件的 View 服务，**When** 调用 3 个新接口，**Then** 返回不支持；**When** 调用既有 `GetClusterView` 等接口，**Then** 行为与原来一致。

---

### User Story 3 - Store 托管 `DATA/<pgid>` 组并上报角色，路由指向当选 Leader (Priority: P3)

每个 Store 依据固定 PGMap 找出自己所属的 PG，用 012 的组管理器为每个 PG 创建并启动真实的 `DATA/<pgid>` Raft 组（占位状态机，不写 ChunkStore），周期或在角色变化时把本地各组角色/任期上报给 Monitor。三个 Store 为同一 PG 启动后能选出 Leader，Monitor 路由返回该 Leader；换主后只更新任期与提示，布局与成员不变。

**Why this priority**: 让“路由”背后有真实选举与真实组，验证 Leader 提示与实际当选者一致，是 014 Data Raft 接入的实体基础。

**Independent Test**: 在环回端口为某 PG 的 3 个成员启动 3 个真实组宿主与 1 个 Monitor，等待选举并上报后查询路由；停掉 Leader 等新 Leader 产生后再次查询。

**Acceptance Scenarios**:

1. **Given** 某 Store 在固定 PGMap 中属于多个 PG，**When** 启动该 Store 的组托管，**Then** 每个所属 PG 都有独立的 `DATA/<pgid>` 组与各自隔离的日志/WAL/快照/成员持久化目录；不属于任何 PG 的 Store 不创建组且不视为错误。
2. **Given** 三个 Store 为同一 PG 启动组，**When** 选出 Leader 并上报 Monitor，**Then** 查询该 PG 路由返回的 Leader 提示指向该当选 Leader 的 store/raft id 与任期，其余成员完整返回。
3. **Given** 已上报 Leader 的 PG，**When** 原 Leader 失联并选出新 Leader 后重新上报，**Then** 路由的 Leader 提示与任期变化，而 PGID、成员集合、`map_epoch` 不变；旧任期报告不能覆盖新提示。
4. **Given** 单个 PG 的组创建失败（非法地址/端口被占用等），**When** 启动该 Store，**Then** 失败项有明确诊断，其他 PG 组与既有存储心跳、Chunk 服务仍正常。
5. **Given** Monitor 不可用或上报超时，**When** Store 继续运行，**Then** 仅记录日志/计数，本地组选举与复制不受影响，既有心跳与 Chunk RPC 不受阻塞。
6. **Given** Store 停止，**When** 关闭进程，**Then** 本地全部 `DATA/<pgid>` 组被停止，不再上报。
7. **Given** 占位状态机运行在该组上，**When** 日志被应用，**Then** 只记录应用边界并支持空快照，不向 ChunkStore 写入任何数据，也不承担业务可见性。

---

### User Story 4 - Client 按 ChunkID / PGID 解析当前 Leader 目标 (Priority: P4)

Client 侧提供库级路由解析：给出 `ChunkID` 或 `PGID`，先按布局计算/校验 PGID，再查询路由，返回明确的解析状态和目标（Leader 的 store/raft id、数据面地址、任期、布局版本与成员列表）。绝不把成员表第一项当作 Leader；没有 Leader 时明确返回“无 Leader”。本故事不接入上传/下载流程。

**Why this priority**: 为 014 Data Raft 的“客户端单发一份数据给 Leader”提供稳定入口；在前三个故事完成后即可独立验证。

**Independent Test**: 对真实环回 Monitor 与真实组宿主跑通解析：已选举 PG 返回 `ok` 且目标为 Leader 地址；无上报返回 `no_leader`；未知 PG 返回 `not_found`；Monitor 停服返回 `transport_error`；`raft_core` 源码无 PG 业务符号。

**Acceptance Scenarios**:

1. **Given** 一个真实 `ChunkID` 与 Monitor 布局，**When** Client 解析路由，**Then** Client 计算出的 PGID 与 Store 侧寻址结果一致，且返回的 Leader 目标 `data_endpoint`/任期指向当前当选 Leader。
2. **Given** 某 PG 尚无任何 Leader 上报或仅有非 Leader 上报，**When** 解析该 PG，**Then** 返回 `no_leader`，不返回成功、不把成员首项当 Leader。
3. **Given** 未知或越界 PGID，**When** 解析，**Then** 返回 `not_found`。
4. **Given** 路由响应中 Leader 提示不在成员表内或成员表为空，**When** 解析，**Then** 返回 `invalid_response`。
5. **Given** Monitor 停服或不可达，**When** 解析，**Then** 返回 `transport_error`。
6. **Given** 013 全部实现完成，**When** 在 4 核限制下构建并回归，**Then** 013 新测试与 012 的 62 项新测试全部通过，`raft_core` 中无 PG/Monitor/Store 业务符号且未新增业务 proto 依赖。

---

## Current Baseline & Scope Boundaries *(mandatory)*

### Existing Baseline

- 012 已交付纯共识内核 `raft_core`：`GroupId{type,id}`、`RaftGroupManager`（按 GroupId 派生 `<root>/<GroupDirectoryName>/data` 与 `snapshots` 并强制隔离）、`RaftNode`（选举/复制/提交/Apply/快照/动态成员）、`IStateMachine`、`IRaftStorage`、WAL/HardState、Snapshot。
- 现有 ViewNode 是纯 discovery/observation：7 个既有 RPC（`RegisterNode / HeartbeatNode / DiscoverMetadata / DiscoverStorage / GetClusterView / PullPeerViewSnapshot / PushPeerViewSnapshot`），不保存对象清单、不授予成员资格。
- `ClusterConfig` 已含 `cluster_id / base_dir / view_nodes / metadata_nodes / storage_nodes / initial_raft_membership / chunk_policy / timeouts / 各 runtime section`，已有确定性生成器、JSON 读写与校验入口。
- `apps/storage_node_app.cpp` 已运行 ChunkStore、StorageNodeService、向 ViewNode 注册/心跳；`apps/view_node_app.cpp` 已承载 ViewNodeService 与观测注册表。
- 旧“按副本列表选节点”的 placement 与旧副本列表 Manifest 语义保持不变，本 feature 不改不删。
- 012 的 7 个新测试共 62 项作为不退化基线。

### Targeted Gaps Or Risks

- 仓库中尚无任何 PG 概念（`PGID / PGCount / PgLayout / PgDirectory` 均为 0 处引用）：缺少公共确定性寻址、固定 PGMap 以及 PGID→GroupId 的唯一映射。
- ViewNode 只能提供节点发现，无法给出“某个 PG 由谁组成、当前 Leader 是谁（带任期）”。
- Store 尚未承载任何 `DATA/<pgid>` Raft 组，也没有角色/任期上报，Monitor 无法观测真实组状态。
- Client 没有 PG 路由解析库，无法为后续 Data Raft 单发写入准备一致目标。
- 风险：若寻址或布局依赖运行期顺序/时间会让各节点不一致；若把成员首项或心跳存活当 Leader 会误导写入；若 `raft_core` 感知 PG 会破坏 012 解耦边界。

### Non-Goals

- **Data Raft 业务写入**：`DataStateMachine`、`WriteChunk` gRPC/RDMA、ChunkStore 落盘、Client 单发上传、`CommitObject` 可见性（→ 014）。
- **Manifest 新旧格式改造**：保持旧副本列表清单读取/校验语义不变；新 PG 格式清单字段与 Meta 校验（设计 6.2）放 014。
- 动态增删 PG、PG 权重、PG 拆分合并、数据迁移、在线扩缩容、EC。
- Monitor 选举或任命 Leader、代理 Chunk、保存对象清单、把心跳存活当作写资格。
- 修改 Raft Core 内部实现，或让 Core 出现 PG / Monitor / Store / Chunk 概念。
- 进程内共享监听端口（沿用 012 每组独立监听地址，按配置确定性分配）。
- 哈希算法可替换/可热切换；运行时按负载重算 PG。

### Platform Scope

- Linux 为主要验证平台（本仓库当前构建/测试路径），所有新增测试为平台中立的 GoogleTest，不依赖 Linux 专有接口。
- 跨平台约束与 012 一致：纯 C++20 标准库 + 既有 gRPC/Protobuf 依赖；不新增平台特定脚本或路径假设。

### Edge Cases

- 未知/越界 `pgid`：路由显式 `NOT_FOUND`；布局查询不受影响。
- 尚无任何 Store 上报 Leader：路由成功但无 Leader 提示；解析返回 `no_leader`，不得回落成员首项。
- Monitor 重启：布局来自配置不丢失；观测表在内存中清空，直到 Store 重新上报；期间不报假 Leader。
- Store 重启后 `incarnation_id` 变化：旧 incarnation 报告一律 stale；新 incarnation 可从当前持久化 Term 继续上报。
- Store 数据目录被清空导致 Term 回落：新 incarnation 允许重新建立观测，不永久锁死旧 Term 提示。
- 同 term 多个 LEADER 观测（分区/脑裂）：确定规则只给一个提示并可诊断；客户端仍须处理非 Leader 拒绝。
- 上报来自非 PG 成员或 `raft_id` 不匹配：拒绝且不改观测表。
- Monitor 不可用或上报超时：Store 记日志/计数继续运行；不重试风暴、不影响 Chunk RPC。
- 某 `DATA/<pgid>` 组尚未选出 Leader（成员离线）：该 PG 无 Leader 提示，其他 PG 路由正常。
- 单个 PG 组创建失败（端口占用、目录不可写等）：明确诊断；其他 PG 与既有存储服务继续工作。
- 旧 JSON 缺 PG 字段：按确定默认推导或明确校验失败，不静默生成不确定布局。
- `ChunkID` 为空、超长、非法字符：拒绝（沿用既有 `ValidateChunkId` / `ParseChunkId` 规则）。

---

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001** 公共寻址 MUST 是确定性的：`hash_version=1` 采用固定实现的 64 位非加密哈希（对 `ChunkID` 原始字节计算，FNV-1a 64-bit），`PGID = H(ChunkID) % pg_count`；`pg_count > 0`。MUST NOT 依赖 `std::hash`、时间、IP、Leader、请求顺序或节点注册顺序；Client 与 Store MUST 使用同一实现并共享固定测试向量。
- **FR-002** `PGID -> GroupId` 映射 MUST 唯一且稳定：`GroupId{type=DATA, id=pgid}`；除集中 helper 外不得在其他位置自造映射；`raft_core` MUST NOT 感知 PG 类型或概念。
- **FR-003** 固定 PGMap MUST 来自配置/生成器并在全节点一致：含 `pg_count / hash_version / map_epoch / groups[pgid].members`；每个 PG 成员数 MUST 等于 `replica_count` 且无重复，成员 MUST 均有合法 `store_id / raft_id / data_endpoint / raft_address`；同一配置生成结果 MUST 可复现；成员分配 MUST NOT 依赖节点注册顺序、心跳先后或进程重启。
- **FR-004** Monitor MUST 由现有 `ViewNodeService` / `ViewNodeRegistry` / `ViewNodeClient` 扩展承担，不新增独立进程或端口；既有 `RegisterNode / HeartbeatNode / DiscoverMetadata / DiscoverStorage / GetClusterView / Pull/PushPeerViewSnapshot` 语义 MUST 保持不变；未配置布局时才调用新接口 MUST 返回不支持而不崩溃。
- **FR-005** `GetLayout` MUST 返回 `cluster_id / pg_count / hash_version / map_epoch`，且不依赖任何 Store 在线状态。
- **FR-006** `GetPGRoute(pgid)` MUST 返回该 PG 的成员（`store_id / raft_id / data_endpoint / raft_address`）、`map_epoch` 与 Leader 提示（`store_id / raft_id / observed_term / observed_at`）；未知或越界 `pgid` MUST 显式返回 NOT_FOUND；尚无 Leader 报告时 MUST 返回成功且不伪造提示。
- **FR-007** `ReportGroupStatus` MUST 携带 `cluster_id / store_id / raft_id / incarnation_id / sequence / pgid / role / term / leader_store_id / leader_raft_id / observed_at`；Monitor MUST 仅接受该 PG 成员且 `raft_id` 一致的上报；同一 incarnation 内较低 term 或相同 term 且旧 sequence MUST 标记 stale 且不覆盖已有状态；旧 incarnation 的上报 MUST 被拒绝，新 incarnation MUST 替换该成员观测；Leader 提示 MUST 取最高 term 的 LEADER 观测，同 term 冲突按确定规则处理；上报 MUST NOT 修改 PGMap/PGID/MapEpoch。
- **FR-008** Store 启动时 MUST 为自身所属的每个 PG 通过 `RaftGroupManager` 建立并启动 `DATA/<pgid>` 组；各组日志/WAL/HardState/Snapshot/Membership 目录 MUST 按 GroupId 隔离；单 PG 组启动失败 MUST 记录诊断且不影响其他 PG 与既有 ChunkStore 服务；停止 Store MUST 停止全部本地组；本阶段的组 MUST 使用占位状态机，MUST NOT 写 ChunkStore。
- **FR-009** Store MUST 周期或状态变化时上报各本地组的角色/term；上报失败或 Monitor 不可用 MUST NOT 阻塞或改变现有存储心跳、Chunk RPC 与组内 Raft 运行；MUST NOT 把心跳存活当作 Leader 选举或写资格。
- **FR-010** Client 侧 MUST 提供库级路由解析：由 `ChunkID`（或 `PGID`）得到当前 Leader 目标地址、任期与成员，并区分 `ok / no_leader / not_found / invalid_response / transport_error`；MUST NOT 把成员表首项当 Leader，无 Leader 时 MUST NOT 返回成功；按需查询；本阶段 MUST NOT 修改上传/下载流程。
- **FR-011** 配置生成器 MUST 为每个 `(pgid, member)` 稳定分配 `raft_address`（监听地址/端口），重启可复现且互不冲突，且不与 view/metadata/storage 已分配端口冲突；本阶段沿用 012“每组 RaftNode 独立监听地址”的现状，MUST NOT 修改 Raft Core。
- **FR-012** 兼容与边界：本 feature MUST NOT 改变既有 Metadata 语义、对象可见性、Storage 写入路径与旧副本列表清单读取；`raft_core` 目标 MUST 仍只链接 `raft_proto`，源码中 MUST 无 PG/Monitor/Store 业务符号；配置校验与运行时 MUST NOT 进行在线 PG 增删/迁移；旧格式持久化与重启恢复路径 MUST NOT 被本 feature 引入的崩溃窗口破坏（新增的仅是内存观测与配置字段，默认值向后兼容）。

### Key Entities

- **PGID**：`uint32`，范围 `[0, pg_count)`，由 `ChunkID` 经固定哈希求得。
- **PGLayout**：`cluster_id / pg_count / hash_version / map_epoch`。
- **PGMember**：`store_id / raft_id / data_endpoint / raft_address`。
- **PGGroup**：`pgid / members[replica_count]`。
- **PGRoute**：`pgid / map_epoch / members[] / leader_hint?`；`leader_hint = {store_id, raft_id, observed_term, observed_at}`。
- **PGGroupStatusReport**：`cluster_id / store_id / raft_id / incarnation_id / sequence / pgid / role / term / leader_store_id / leader_raft_id / observed_at`。
- **PgDirectory**：Monitor 内的固定 PGMap 与各 PG 成员的观测状态表。
- **PgGroupHost**：Store 内管理 `DATA/<pgid>` 组生命周期与状态读取的组件。
- **PgRouteResolver**：Client 侧寻址解析组件（ChunkID → PGID → Monitor → Leader 目标）。

---

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: 固定测试向量（`objA~1~0`、`objA~1~1`、`objA~1~2`、`objB~2~0` 在多个 `pg_count` 下）在 Client 与 Store 库上结果一致；非法 `ChunkID` / 越界 PGID 被拒绝（100% 向量通过）。
- **SC-002**: PGMap 生成 100% 可复现：成员无重复、每 PG 数量正确；注册顺序、心跳与重启都不改变 PGMap、PGID、成员、MapEpoch。
- **SC-003**: 路由返回实际当选 Leader 的 store/raft id 与 term；换 Leader 后仅 term/hint 变化，PGID、成员、MapEpoch 不变（A14）。
- **SC-004**: 同 incarnation 旧 term/sequence 上报 100% 返回 stale 且不覆盖；旧 incarnation、非成员、未知 PG 上报被拒绝；同 term 冲突确定处理（B02）。
- **SC-005**: 向 Monitor 注册未分配地址的 Storage 节点不改变 `GetLayout` / `GetPGRoute` / PGMap / MapEpoch（B03）。
- **SC-006**: Store 为所属每个 PG 启动 `DATA/<pgid>` 组并可选出 Leader；各组目录/状态隔离；单个 PG 失败不串扰其他 PG；未知 GroupId 仍拒绝。
- **SC-007**: 013 新增测试与 012 新测试（10+7+6+6+6+4+23 = 62 项）在 4 核限制下全部通过；`raft_core` 业务符号 grep 计数为 0，`raft_core` 链接目标未新增业务 proto。
- **SC-008**: `view_node_app`、`storage_node_app` 可构建并启动；既有 View 发现/心跳与 Storage 服务行为不退化。

---

## Assumptions

- 集群为固定节点、固定 `pg_count`、固定 PG 成员；PG 成员调整不进入本 feature，012 动态成员能力保留但不用于 PG 扩缩容。
- 同一份 `ClusterConfig` 是布局的唯一权威：`view_node_app` 与每个 `storage_node_app` 读取同一配置生成同一 PGMap。
- 沿用 012 现状：每个 `RaftNode` 各自监听 `NodeConfig::address`，因此每个 `(pgid, member)` 需要一个确定性分配的监听地址；进程内共享端口优化不进入本 feature。
- 每个 Store 只为自己在 PGMap 中出现的 PG 启动组；不在任何 PG 中的 Store 不启动组。
- Monitor 的观测状态只在内存中；Monitor 重启后暂时无 Leader 提示，直到 Store 重新上报，布局不丢。
- 宿主机/CI 为 Linux，构建使用 4 核约束：`taskset -c 0-3`、`--parallel 4`、`TMPDIR=<repo>/build/tmp`。
- 旧测试不维护；013 新测试全部新建独立测试文件（`tests/test_pg_layout.cpp`、`tests/test_monitor_pg.cpp`），与 012 新测试一样采用独立 GoogleTest 目标。
