# Feature Specification: RDMA 跨线程异步流水线传输

**Feature Branch**: `015-rdma-pipeline`
**Created**: 2027-01-01
**Status**: Draft（仅文档，未开始实现）
**Input**: 用户要求：把 RDMA 部分做成流水线式，参考 `/home/yangjilei/下载/rdma_pipeline_design.md`，并接续 011 未完成的 T005（真实 `librdmacm`/`libibverbs` 后端）。

## Problem Statement

011 已完成 `modules/rdma/` 的接口、SlotPool、`RemoteSlotMap`、回退矩阵与异步 RPC 骨架（T004/T006/T007 及 Stage 2–5），但：

1. `modules/rdma/rdma_transport_linux.cpp` 仍是 17 行占位，只声明后端可用；`RdmaConnection::Connect/SubmitFramedRequest/SubmitWrite`、`RdmaServer::Start/SubmitFramedResponse` 仍返回"未实现"。所有硬件门控契约测试在当前环境只能 skip。
2. 现有骨架的"异步"是**单步投递**而非**流水线**：没有入队等待、SQ/RQ credit、READ outstanding 限制、等待队列、请求状态机、超时与延迟回收，也没有把网络线程的 CQ 处理与业务执行分开。按流水线设计 md，提交 WR 与等待 completion 必须分离，任何请求都不应阻塞网络线程等待自身完成，多个请求可同时处于不同阶段。

本 feature 的目标是把 RDMA 传输升级为**单连接单 owner 的跨线程异步流水线**，并以此完成 T005 的真实后端实现。

## Current Baseline & Scope Boundaries

### Existing Baseline

- `CQUPT_RDMA` ON/OFF 开关（默认 OFF）、`rdma_proto`/`rdma_core` 目标、portable unavailable backend。
- `RdmaConnection : google::protobuf::RpcChannel`：`CallMethod()` 分配 `request_id`、登记 `PendingRpc`、提交请求帧后立即返回；`OnRpcResponse()` 解析响应、更新 controller、`done` 恰好一次；`PushChunk()` 通过 `SubmitWrite` 回调在 WRITE 完成后发 READY（`SubmitWrite` 目前未实现）。
- `RdmaServer`：单 `google::protobuf::Service*`、descriptor 方法查找、`ServerRpcContext` 跨 `Service::CallMethod()` 存活、service closure 触发响应提交；`Start`/`SubmitFramedResponse` 未实现。
- `RdmaMemoryRegion` 按需 `malloc → ibv_reg_mr → ibv_dereg_mr → free`；`ClientSlotPool` / `RemoteSlotMap`（每 client 隔离、有界、世代校验）；`StorageRdmaService` 的 Pull/Ready 业务语义与 `StorageRdmaReadBackend` seam；`StorageRdmaWriteTransport` 五态回退矩阵。
- 契约测试 `tests/rdma_transport_contract_test.cpp`：进程内 fake 通道覆盖异步 RPC、生成 Stub、服务端闭包与回退矩阵；硬件门控用例在 `HasRdmaDevice()` 为假时 skip。

### Targeted Gaps Or Risks

- **G-1 T005 未实现**：无真实 CM 连接生命周期、无 verbs 资源与 CQ 完成线程、无预投递/重投递 RECV、无 stop/join。
- **G-2 无有界流水线**：`submit_q`、`pending_wr_q`、`ready_q`、`done_q`、`completion_q` 缺失；请求不能等待资源；`submit`/`done` 没有容量约束。
- **G-3 无流控与状态推进**：无 SQ credit、RQ 低水位、`max_rd_atomic`、`bad_wr` 前缀语义、多 WR 计数。
- **G-4 无超时与延迟回收**：超时直接失败会误释放仍被在途 WR 访问的 MR/buffer。
- **G-5 网络线程与业务/回调耦合**：`OnRpcRequest` 与 CQ 路径直接调用业务与 `done`，不满足"不在 CQ poll 中执行用户回调"与慢业务隔离。
- **G-6 真实 ReadBackend 缺失**：`StorageRdmaService` 的 `StorageRdmaReadBackend` 仅有测试替身，Pull 在真实后端上不可用。
- **G-7 无精确 WR 提交账本**：批量 post 失败时（`bad_wr`）没有"已接受前缀"的精确计数与逐 WR 状态，credit 可能在整批失败时泄漏或误扣；缺少"准备一次、提交后缀"的分离。
- **G-8 无 attempt 级去重与迟到过滤**：没有 connection epoch + 完整 key 的一致性校验与最近完成 key 记忆，无法区分迟到响应/重复请求/旧连接残留事件。
- **G-9 逻辑完成与物理退休未分离**：超时、业务迟到完成、响应已发/重发缺少 `replied`/`result_emitted` 仲裁；MR 只有"延迟释放"的笼统说法，没有 `local_wr_refs`/`remote_lease_refs`/`worker_refs` 三类引用。

### Non-Goals

- 不改变业务逻辑、chunk 格式、对象可见性、`CommitObject`、Metadata/Raft/View 语义、持久化格式与公共 API 行为。
- 不把读路径切到 RDMA；不引入自动重连（断连判定与回退矩阵保持 011 语义）。
- 不引入跨连接共享 CQ runtime、全局 request manager、通用 task scheduler、优先级调度、独立 timeout wheel 线程、自动重连框架、operation registry、WR-id bit packing、通用 async runtime、SPDK/FastBlock poller。
- 不把 `modules/rdma/` 依赖到 ChunkStore/Metadata/Raft/View。
- 不做 benchmark/stress 验收；不做多网络 owner/多线程共享队列扩展。
- 不新增独立 metrics 平台；只保留轻量诊断计数与明确错误文本。
- 不做跨连接/跨重启的业务 exactly-once：不引入持久化 operation key、服务端幂等结果表、响应结果缓存持久化、断点续传 chunk bitmap；不引入 `WRITE_WITH_IMM` finish/lease 协议或对称大包 READ 协议（沿用 011 的控制帧 + Pull READ / Push WRITE+PUSH_READY）。
- 不做连接级自动重连与 epoch 迁移（epoch 只用于过滤迟到/旧连接事件，不用于重建连接后自动重放）。

### Platform Scope

- Linux `librdmacm + libibverbs` 是首个真实平台；`CQUPT_RDMA=OFF` 与其它平台继续走 portable unavailable backend，禁止静默降级。
- 当前开发机无 RDMA 设备（`/sys/class/infiniband` 为空），硬件用例依赖 RDMA 设备或 `rdma_rxe`（soft-RoCE）；无设备时硬件门控用例 skip，流水线核心由确定性 fake 后端测试覆盖。
- 硬件门控用例只在 ON 构建且设备存在时运行，属于 Linux 专项验证，需在任务清单中显式标注。

### Edge Cases

- 未连接/已关闭连接上的 `CallMethod()`、`PushChunk()`、`SubmitFramedResponse()`。
- `submit_q`/`done_q`/`ready_q`/`completion_q` 满：已接收任务不得丢弃；未接收任务需明确拒绝/失败。
- SQ credit 或 READ outstanding 耗尽：请求停在 `pending_wr_q`，不得忙等、不得阻塞 CQ 轮询。
- `ibv_post_send` 部分前缀成功（`bad_wr` 非空）：已提交前缀与未提交后缀必须分别处理，不能整批重试。
- 失败 WC（`wc.status != IBV_WC_SUCCESS`）不得读取未定义的 opcode 等字段；需走错误路径并 flush 剩余 WR。
- 重复/迟到的 completion（同一 request_id 已完成）：忽略或进入清理，不得二次 `done->Run()`。
- 用户回调（`done->Run()`）内重入 `Close()`、再次 `CallMethod()` 或销毁对象。
- 超时发生时 WR 仍在访问 MR：先逻辑失败、回调至多一次，物理释放延后到 WR 完成与业务引用归零。
- 服务端 `Stop()` 时仍有在途请求/业务执行：确定性失败剩余请求，不崩溃、不泄漏。
- 控制帧超过固定 RECV buffer 容量：明确拒绝并报告，不得截断后继续解析。
- RECV buffer 被业务线程直接引用期间：不得立即 repost 覆盖。
- `bad_wr` 指向不在本批链表中的位置（provider 契约异常）：提交状态未知，必须进入 drain，禁止整批重试。
- 旧连接（旧 epoch）的 CQE/FINISH/迟到帧到达新连接或新 generation：必须被忽略，不能删除新请求或释放新 MR。
- 同一请求重复到达（重复首片/重复小包）或同一响应迟到：业务不得二次执行，`done` 不得二次调用，长度/计数不得重复累加。
- 超时后业务才完成（迟到 done）：只允许一次终态通知，不得再发第二份响应；业务对象存活到 worker 归还引用。
- 请求已超时/连接已 drain，但源 MR 仍被远端 READ 或本地 WR 引用：不得复用或回池。

## User Scenarios & Testing

### User Story 1 — 真实 librdmacm/libibverbs 单 RC QP 异步 RPC 往返 (Priority: P1)

作为开发者，我在 `CQUPT_RDMA=ON` 下用 `RdmaServer::Start` 监听、`RdmaConnection::Connect` 建连，经生成 Stub 调用 `Probe`，请求投递后 `CallMethod` 立即返回，CQ 完成线程完成响应匹配并让 `done` 恰好执行一次。

**Why this priority**: 没有真实后端，011 所有数据面与硬件契约测试都停留在 skip；流水线也没有可驱动的真实 completion 来源。

**Independent Test**: 在具备 RDMA 设备的 Linux 环境运行 `rdma_transport_contract_test` 的硬件门控用例（`AsyncProbeCallReturnsBeforeServerCompletes`、`OutOfOrderResponsesMatchTheirRequestIds`、`ManyPendingCallsKeepRequestResourcesAlive`、`DuplicateResponseForCompletedRequestIsIgnored`、`ControllerErrorCompletesDoneExactlyOnce`、`CallOnClosedConnectionFailsWithoutHanging`、`CloseFailsPendingCallsDeterministically`、`ConnectionUsesExactlyOneRcQp`、`SequentialCallsReuseConnectionReceivePath`、`StoppedServerFailsPendingCallsWithoutCrash`），并检查 `qp_count()==1`、`bound_address()` 可被客户端解析重连；无设备时 `CQUPT_RDMA=ON` 构建/链接必须通过。

**Acceptance Scenarios**:

1. **Given** `CQUPT_RDMA=ON` 且存在 RDMA 设备，**When** 调用 `RdmaServer::Start("", "0")` 与 `RdmaConnection::Connect()`，**Then** 服务端 `bound_address()` 返回可连接的 `host:port`，连接进入 ESTABLISHED，`qp_count()==1`。
2. **Given** 已建立连接，**When** 通过生成 Stub 调用 `Probe`，**Then** `CallMethod` 返回时 `done` 尚未执行（`pending_rpc_count()==1`），服务端异步完成 closure 后客户端 CQ 命中响应、`done` 恰好执行一次、controller 无失败。
3. **Given** 连接上有 3 个并发请求，服务端乱序完成，**When** 响应全部返回，**Then** 每个响应用 `request_id` 匹配到正确调用，`done` 各一次。
4. **Given** 服务端收到重复/迟到响应或请求已完成，**When** 该响应到达，**Then** 被忽略，`done` 不二次执行。
5. **Given** 调用方 `Close()`，**When** 仍有 pending 调用或重复 `Close()`，**Then** pending 调用确定性失败且 `done` 恰好一次，重复 `Close()` 幂等。
6. **Given** 无 RDMA 设备但 `CQUPT_RDMA=ON`，**When** 构建 `rdma_core` 与 `rdma_transport_contract_test`，**Then** 编译/链接通过，硬件用例 skip 而不是崩溃。
7. **Given** `CQUPT_RDMA=OFF`，**When** 调用 `QueryRdmaBackendInfo()`/`Connect()`/`Start()`，**Then** 返回明确 unavailable 错误，不链接 RDMA 库。

### User Story 2 — 有界队列驱动的单连接 owner 主循环 (Priority: P2)

作为开发者，我希望每个连接由一个 owner 线程按固定阶段驱动：CQ 分发 → 完成回传 → 新任务入队 → RECV 补充 → 待发 WR → 超时/连接检查，队列有界、资源等待停放而不是阻塞或忙等，从而多个请求可同时处于不同阶段。

**Why this priority**: 这是"流水线式"的核心，决定吞吐与尾延迟形态，也是 T005 真实 op 的承载框架。

**Independent Test**: 用确定性 fake 后端驱动 owner 主循环（可控制 CQ 事件、credit 与 post 结果），验证阶段顺序、队列有界语义、`pending_wr_q` 等待与释放、批量 post 与 `bad_wr` 前缀处理、RECV 低水位补充、以及关闭时所有在途 WR 被 flush 并释放。

**Acceptance Scenarios**:

1. **Given** SQ credit=0，**When** 新 WRITE/SEND 提交，**Then** 请求进入 `pending_wr_q` 而非阻塞调用线程或 owner；credit 归还后在下一次 `flush_pending_wr` 中投递。
2. **Given** `submit_q` 已达上限，**When** 调用线程继续 `CallMethod()`，**Then** 调用立即返回明确失败（controller 失败、`done` 一次），队列不增长。
3. **Given** `ibv_post_send` 返回失败且 `bad_wr` 指向第 k 个 WR，**When** 处理返回，**Then** 前 k-1 个已提交 WR 继续等待 completion 并回收，后段未提交请求回退到 `pending_wr_q` 或标记失败，不整批重试。
4. **Given** 一个 RPC 需要 N 个 WR，**When** 前 N-1 个完成且第 N 个未完成，**Then** 请求仍处于 WAIT 状态，不提前推进到下一阶段；全部完成才推进。
5. **Given** RECV 完成数低于低水位，**When** 主循环运行，**Then** 在 `replenish_recv_buffers` 阶段补足至预投递数量，且不超过 `max_recv_wr`。
6. **Given** owner 空闲，**When** 无 CQ 事件也无新任务，**Then** 在 completion channel + 唤醒机制上阻塞等待并在唤醒前正确 re-arm，不丢唤醒、不忙等。

### User Story 3 — 请求状态机与业务/回调分离 (Priority: P3)

作为系统维护者，我希望服务端请求按状态机推进（`WAIT_RESOURCE → WAIT_READ/READY → PROCESSING → RESPONSE_READY → WAIT_WRITE/WAIT_SEND → FINISHED`），业务执行不阻塞网络线程，用户回调不在 CQ 轮询循环内执行。

**Why this priority**: 保证慢业务（`ChunkStore::WriteChunk()` 等）不会拖垮 CQ 处理形成队头阻塞，并让状态可诊断。

**Independent Test**: 用 fake 业务执行器与 fake 后端：提交服务端 RECV 帧后，验证请求先进入 `ready_q`，业务线程完成经 `done_q` 返回，owner 再投递响应 SEND；验证 `done->Run()` 不在 `ibv_poll_cq` 调用栈内执行；验证小包直接 READY、Pull 类请求经历 READ/WRITE 分支。

**Acceptance Scenarios**:

1. **Given** 服务端收到小包控制请求，**When** owner 解析完成，**Then** 请求进入 `ready_q` 且状态为 READY；业务执行器调用 `Service::CallMethod()` 后经 `done_q` 返回结果，owner 才投递响应 SEND。
2. **Given** 服务端请求需要 RDMA READ，**When** 业务提交 READ，**Then** 请求进入 `WAIT_READ`，READ completion 到达后进入 `ready_q`（或直接进入业务），不依赖阻塞等待。
3. **Given** 业务执行器耗时较长，**When** owner 继续处理其他连接的 CQ 事件，**Then** owner 不被业务阻塞，其他请求仍可推进。
4. **Given** 客户端收到响应帧，**When** 该响应被处理，**Then** 完成回调经 `completion_q` 在独立阶段/执行器中运行，不在 CQ 轮询循环体内直接调用 `done->Run()`。
5. **Given** 请求处于任意活动状态时收到连接失败/stop，**When** 进入 FAILED/DRAINING，**Then** 逻辑失败立即可见，但物理资源在在途 WR 与业务引用归零后才释放。

### User Story 4 — 超时、失败传播与安全资源回收 (Priority: P4)

作为可靠性负责人，我希望超时只让 RPC 逻辑失败（回调至多一次），不提前释放仍被在途 WR 访问的 MR/buffer；连接异常、Stop、Close 都能确定性 flush 并完整清理。

**Why this priority**: 错误路径最容易出现 use-after-free 与二次回调；这是把流水线做"可交付"的必要条件。

**Independent Test**: fake 后端注入超时、失败 WC、断连与 Stop，检查：回调恰好一次、MR 在 WR 未完成前不 deregister、所有 WR completion/flush 处理后释放、线程 join 成功、重复 Close 幂等、无泄漏。

**Acceptance Scenarios**:

1. **Given** 请求超时但 READ/WRITE 未完成，**When** 超时处理运行，**Then** controller 失败、`done` 一次，但对应 MR/buffer 的释放延后到 WR completion。
2. **Given** QP 报错误 WC，**When** 清理开始，**Then** 未完成请求按失败收尾，其余 WR completion/flush 全部回收后再销毁 QP/CQ/PD/MR。
3. **Given** 服务端 `Stop()` 时有在途请求，**When** 停止流程执行，**Then** 请求被确定性失败/完成，owner 线程 join，无崩溃。
4. **Given** 同一 RPC 同时遭遇超时与 completion，**When** 两者竞争，**Then** `done` 仍只执行一次。

### User Story 5 — 重传与去重：不重发已提交 WR、不重复执行业务 (Priority: P5)

作为可靠性负责人，我要求错误恢复分层清晰：RC 链路丢包由 RNIC 处理；本地批量 post 失败只补提交 `bad_wr` 之后未接受的后缀并精确扣还 credit；超时/断连只做 attempt 级逻辑失败，迟到响应/重复请求/旧 epoch 事件不触发二次业务或二次回调，MR 只有在本地 WR、远端访问许可与业务引用全部归零后才回收。

**Why this priority**: 错误恢复最容易造成静默数据损坏（重复写、提前回池、旧 DMA 覆盖新请求）；没有这套约束，前面四层流水线里的"成功路径"不可信。

**Independent Test**: fake 后端注入 `bad_wr=2` 再 `bad_wr=4`、`bad_wr=0`、失败 WC、超时后迟到 done、重复/迟到响应、旧 epoch CQE 与 FINISH；验证每个 WR 恰好被 provider 接受一次、credit 不泄漏、业务执行与 `done` 各至多一次、MR 在引用归零前不回收。

**Acceptance Scenarios**:

1. **Given** 5 个 SEND WR 的批次，第一次 post 在 `bad_wr` 指向第 2 个时失败，**When** 下一轮重试，**Then** 只提交第 2 个及之后的后缀，第 0、1 个不重投，SQ credit 只按实际接受数扣减。
2. **Given** 第一次 post 即 `bad_wr=0`（无任何 WR 被接受），**When** 重试，**Then** 允许从 0 重新提交，不消耗 credit。
3. **Given** 同一批次第二次 post 仍在 `bad_wr` 指向第 4 个时失败，**When** 再次重试，**Then** 提交起点为 4，已接受前缀的 completion 不丢失。
4. **Given** `bad_wr` 指向不在本批链表中的 WR（provider 契约异常），**When** 处理返回，**Then** 连接进入 drain，禁止整批重试。
5. **Given** 同一请求帧（相同 epoch + 完整 key）重复到达，**When** 服务端处理，**Then** 返回既有结果或忽略，业务不二次执行，长度/计数不重复累加。
6. **Given** 客户端已超时的请求随后收到迟到响应，**When** 响应到达，**Then** 被忽略，`done` 不再执行。
7. **Given** 服务端业务在超时之后才完成，**When** 迟到 done 到达，**Then** 不再发送第二份响应，业务对象在最后一个引用归还后才释放。
8. **Given** 旧连接 epoch 的 CQE/FINISH 到达新连接或新 generation，**When** 校验 key，**Then** 不匹配即忽略，不删新请求、不释放新 MR。
9. **Given** 一个被远端 READ 的源 MR 已收到逻辑超时但尚未确认远端访问结束，**When** 该 MR 被放入回收候选，**Then** 在所有引用归零前不得回池或被新请求复用。

## Requirements

### Functional Requirements

- **FR-001**: `CQUPT_RDMA=ON` 的 Linux 后端 MUST 用 `librdmacm` 完成 connect/listen/accept 与 CM 生命周期（event channel、id、resolve addr/route、connect/listen、accept、disconnect、错误事件），并用 `libibverbs` 完成 PD/CQ/RC QP/MR/SEND/RECV/READ/WRITE/completion。每个 Client–StorageNode 对 MUST 恰有一个 `RdmaConnection` 和一个 RC QP。
- **FR-002**: `CQUPT_RDMA=OFF` MUST 保持 portable unavailable 行为不变：`QueryRdmaBackendInfo().available == false`、`backend_name == "unavailable"`，`Connect()/Start()` 返回明确错误，不依赖 RDMA 头文件/库。
- **FR-003**: 每个连接 MUST 由一个 owner 线程独占管理连接状态、SQ/RQ credit、`inflight_wr`/`inflight_rpc` 索引、RPC 网络状态、QP/CQ 操作；MUST NOT 跨连接共享 CQ runtime 或共享 owner 线程。
- **FR-004**: 流水线 MUST 采用五类逻辑队列：`submit_q`（调用线程 → owner）、`pending_wr_q`（owner 等待资源）、`ready_q`（owner → 业务执行）、`done_q`（业务 → owner）、`completion_q`（owner → 回调消费）；并维护 `inflight_wr`（`wr_id` → `WrContext`）与 `inflight_rpc`（`request_id` → `RequestContext`）两类索引表。所有队列 MUST 有界。
- **FR-005**: owner 主循环 MUST 按固定阶段顺序执行并带每阶段预算：`poll_cq_and_dispatch → drain_done_queue → drain_submit_queue → replenish_recv_buffers → flush_pending_wr → check_timeouts_and_connections`；空闲等待 MUST 使用 completion channel 与可唤醒机制，并在阻塞前执行 arm/recheck 以避免丢失唤醒。单个阶段 MUST NOT 长期占用线程。
- **FR-006**: CQ 分发 MUST 先检查 `wc.status`，失败时只走错误路径且不读取未定义字段；成功时按 opcode 分派 RECV、RDMA_READ、RDMA_WRITE、SEND（`RECV_RDMA_WITH_IMM` 若出现 MUST 明确处理为不支持或走既有语义，不得静默误处理）。
- **FR-007**: 每个 WR 的 `wr_id` MUST 指向 lifetime-safe 的 `WrContext { type, request_id, slot_id }` 加连接/引用信息；MUST NOT 使用 WR-id bit packing 或 operation registry；`WrContext` MUST 存活到其 CQE 被处理。
- **FR-008**: 一个请求 MAY 拆为多个 WR。提交前 MUST 记录实际成功 post 的 WR 数量；`ibv_post_send` 失败 MUST 用 `bad_wr` 区分已提交前缀与未提交后缀，MUST NOT 整批重试；只有全部必要 WR 完成且无错误才推进请求状态。
- **FR-009**: 服务端请求 MUST 使用状态机 `WAIT_RESOURCE → WAIT_READ → READY → PROCESSING → RESPONSE_READY → WAIT_WRITE/WAIT_SEND → FINISHED`；小包/无输入数据可直接 READY；任意活动状态可进入 FAILED/DRAINING。逻辑失败 MUST NOT 等同于物理资源可释放。
- **FR-010**: 客户端请求 MUST 使用状态机 `SUBMITTED → WAIT_SEND → WAIT_RESPONSE → COMPLETED`；`RdmaConnection::CallMethod()` MUST 在提交后立即返回，不等待响应。
- **FR-011**: `Service::CallMethod()` 及可能耗时的存储/IO 操作 MUST NOT 在 owner 线程的 CQ 处理或新任务入队阶段执行；业务执行 MUST 经 `ready_q` 交给业务执行器（`RdmaServer` MUST 支持注入业务执行器；未注入时保持与 011 兼容的默认执行方式）。`done->Run()` 与 controller 更新 MUST NOT 在 `ibv_poll_cq` 循环体内直接执行，MUST 经 `completion_q` 在独立阶段或回调执行器中运行。
- **FR-012**: 每条连接的 RECV buffer MUST 在连接期间保持注册并预投递；处理完成后 MUST 重投递或从池中补充，使 RQ 不低于低水位且不超过 `max_recv_wr`。若业务线程直接引用接收 buffer，MUST NOT 立即 repost 同一 buffer（先复制后归还，或移交所有权并补充新 buffer）。
- **FR-013**: 流控 MUST 遵守 QP 协商上限：在途 SEND/READ/WRITE 不超 `max_send_wr`，READ outstanding 不超 `max_rd_atomic`；`pending_wr_q` 按资源类型等待并在有 credit 时按序投递；`done_q` 等下游队列 MUST 为已接收任务预留容量，不得因满丢弃结果。
- **FR-014**: 每个 RPC MUST 有超时（deadline 可配置，默认值在文档中给出）；超时 MUST 先标记逻辑失败并保证回调至多一次；已被提交的 WR 仍在访问的 MR/buffer MUST 延后释放到 WR completion 或连接清理完成之后。
- **FR-015**: 连接关闭/失败/服务端 `Stop()` MUST 按以下顺序确定性执行：停止接收新任务 → 标记失败 → flush/等待在途 WR 与业务引用 → 失败剩余 pending RPC（`done` 恰好一次）→ join owner 线程 → 销毁 verbs 资源。重复 `Close()` MUST 幂等；在 owner 线程回调内重入 `Close()` MUST 不死锁。
- **FR-016**: 并发与锁策略 MUST 遵循 plan.md 的锁表：owner 独占状态不加锁；跨线程队列使用最小互斥 + 唤醒；持锁期间 MUST NOT 调用用户回调（`done->Run()`、`SetFailed()`）或业务代码；队列/索引发布 MUST 以 release/acquire 或互斥建立 happens-before。
- **FR-017**: 本 feature MUST 保持 `RdmaConnection`/`RdmaServer` 公共 API 行为：`CallMethod` 投递后立即返回、`done` 恰好一次、`RdmaServer` 单 `google::protobuf::Service*`、无 service registry、`bound_address()` 供 `LoopbackPair` 以 `host:port` 切分后能建连。
- **FR-018**: `RdmaServer::Start(host, service)` MUST 绑定并监听给定地址（空 host 表示通配、service `"0"` 表示临时端口），`bound_address()` 返回实际绑定地址并满足测试解析约定（IPv4 为 `host:port`；IPv6 客户端解析需支持方括号形式）。
- **FR-019**: MUST 提供真实 `StorageRdmaReadBackend` 实现（在 `modules/store/node/` 侧接线）使 `StorageRdmaService::Pull` 的 READ 路径可用；Push 的真实 `SubmitWrite`/READY 路径 MUST 通过流水线打通；`ChunkStore::WriteChunk()` 持久化语义与 durable ACK 边界 MUST 不变。
- **FR-020**: 在用户明确授权下，本 feature MUST 更新 `modules/rdma/AGENTS.md` 与 `module-notes.md`：允许本 feature 的单连接 owner 逻辑流水线与平台无关的流水线源码文件；继续禁止跨连接共享 CQ runtime、全局 request manager、通用 task scheduler、优先级调度、独立 timeout wheel 线程、自动重连框架、operation registry、WR-id bit packing、通用 async runtime、SPDK/FastBlock poller。
- **FR-021**: 流水线核心 MUST 与 verbs/CM 实现解耦，允许使用确定性 fake 后端在无 RDMA 硬件环境运行队列、状态机、credit、`bad_wr`、超时与关闭用例；硬件门控用例保持 `HasRdmaDevice()` 判定并只在 ON 构建运行。
- **FR-022**: 诊断 MUST 至少提供明确错误文本与轻量 per-connection 计数（队列深度、SQ/RQ 可用 credit、READ outstanding、CQ 批量大小、每阶段耗时/次数为可选增量）；MUST NOT 引入独立 metrics 框架或指标平台。
- **FR-023**: 本 feature MUST NOT 引入 `WRITE_WITH_IMM` 业务语义、SRQ、选择性 signaling、多网络 owner、共享 CQ、自动重连、读路径 RDMA、benchmark/stress 门禁。
- **FR-024**: 任何 Linux 专项实现 MUST 在文档中标注，并保留 `CQUPT_RDMA=OFF` 的既有可运行路径；不得删改、跳过或弱化既有测试断言。
- **FR-025**: 错误恢复 MUST 按三层职责区分，不得混用：RC 链路丢包由 RNIC 处理（应用不因为一次丢包就重发 RPC）；本地批量 post 失败只补提交 `bad_wr` 之后未被 provider 接受的后缀；RPC/业务重试只作为新的 attempt 或显式失败返回，并按总 deadline 与次数约束。本 feature MUST NOT 引入自动重连框架或后台重试线程。
- **FR-026**: 每个多 WR 批次 MUST 维护精确账本（`next_unposted` / `accepted` / `completed`）：credit 只按 provider 实际接受的 WR 数扣减，completion 只按实际退休数归还；不得在 post 失败时按整批 `n_wrs` 记账。`bad_wr` 无法对应到本批链表节点（provider 契约异常）时 MUST 进入连接 drain，严禁整批重试。
- **FR-027**: 错误分类 MUST 区分：预分配/MR 池不足、超过容量上限（`too_large`）不走后缀重试；post 返回 `ENOMEM`/`EAGAIN` 时保留批次等待 SQ credit；post 返回其它错误时进入 drain；WC 失败（`RETRY_EXC`/`RNR_RETRY_EXC` 等）视为连接级失败，停止提交并进入收尾，不把失败 WR 当作"完全未执行"重发。不得依据错误文本决定是否拆分连接。
- **FR-028**: 所有跨连接/跨事件关联 MUST 使用完整键 `(connection_generation/epoch, request_id)` 匹配，MUST NOT 仅用低 32 位或低位索引匹配；旧 epoch 的 CQE、FINISH、迟到响应/请求 MUST 被忽略，不得删除新请求或释放新 MR。每个连接维护有界"最近完成键"环形集合（默认容量 4096，可配置），用于丢弃迟到响应与重复请求；环满时按最旧淘汰，重复写入不得误删仍在环内的同一键。
- **FR-029**: 服务端对重复请求（同一 epoch + 完整键的重复首帧、重复小包或重放帧）MUST 不得二次调用业务：若请求仍在处理中按协议返回进行中/忽略；若已完成且结果仍可提供则返回缓存结果，否则返回明确过期/未知；任何情况下不得重复增加分片计数、长度或再次触发 READ 提交。
- **FR-030**: 终态通知 MUST 由 owner 仲裁且至多一次：每个请求有 `result_emitted`（服务端另有 `replied`）标志，超时、连接失败、正常完成、业务迟到完成相互竞争时只允许第一次生效。服务端业务在超时之后完成时 MUST NOT 再发送第二份响应；业务对象与输入 buffer MUST 保留到 worker 归还引用。
- **FR-031**: MR/缓冲区回收 MUST 依据三类引用计数：`local_wr_refs`（本端已接受未退休 WR）、`remote_lease_refs`（已公布 addr/rkey、对端仍可能访问的租约）、`worker_refs`（业务/队列/调用方引用）；三者全部归零并确认无待处理 CQ/队列项后才可 `ibv_dereg_mr`/释放/复用。MUST NOT 用固定 quarantine 时间窗作为 DMA 安全保证；若无法证明安全，隔离对象不得被新请求复用。
- **FR-032**: 必须为控制/响应帧保留最小 SQ 与 RQ 额度，避免数据流量或失败重试耗尽资源导致控制消息（含 READY/关闭）永久饿死；CQ 深度 MUST 覆盖共享该 CQ 的潜在 CQE（含错误/flush）。重试等待必须有退避与总 deadline，MUST NOT 在每轮 poll 中重复 post 同一失败批次。
- **FR-033**: READ 数据就绪 MUST 以每个 READ WR 的成功 completion 计数为准；MUST NOT 用固定 tag/sentinel 字节作为数据就绪或释放 MR 的依据（tag 只能作为诊断辅助，不能替代 completion 计数）。
- **FR-034**: 业务幂等边界 MUST 明确：传输层只做到 attempt 级去重与终态一次；chunk 业务幂等继续由既有 `ChunkStore::WriteChunk()` 的 identity/checksum 语义承担。跨连接/跨重启的业务 exactly-once、持久化 operation key、响应结果持久缓存与断点续传 chunk bitmap 属于非目标。

### Key Entities

- **ConnectionOwner**：每条连接一个，独占连接状态、credit、inflight 索引与主循环；持有固定的一组逻辑队列与 release/acquire 同步点。
- **RequestContext**：`request_id`、`connection_generation`、`state`、输入/输出 buffer 引用、`outstanding_wr`、业务引用计数、`deadline`、`error`、完成回调。
- **WrContext**：`type (SEND/RECV/READ/WRITE)`、`request_id`、`slot_id`、所属连接/引用计数；由 `wr_id` 直接引用。
- **SubmitQueue / PendingWrQueue / ReadyQueue / DoneQueue / CompletionQueue**：五类有界逻辑队列，分别为 MPSC / owner 私有 / owner→业务 / 业务→owner / owner→回调。
- **InflightWrIndex / InflightRpcIndex**：`wr_id → WrContext` 与 `request_id → RequestContext` 索引（非 FIFO）。
- **CreditState**：`sq_available`（≤ `max_send_wr`）、`rq_available`（≤ `max_recv_wr`）、`read_outstanding`（≤ `max_rd_atomic`）。
- **TransportBackend**：平台抽象（CM 连接 + verbs 资源 + post/poll + 唤醒），Linux 实现在 `rdma_transport_linux.cpp`，OFF 后端实现 unavailable。
- **ServerRequestState / ClientRequestState**：FR-009/FR-010 的状态集合。
- **RdmaRpcHeader / PendingRpc / ServerRpcContext**：沿用 011 现有实体，不改变帧语义。
- **ConnectionEpoch / AttemptKey**：连接建立时的代号与 `(epoch, request_id)` 完整键，用于过滤旧连接/迟到事件；不持久化。
- **CompletedKeyRing**：每连接有界最近完成键集合（默认 4096），支持 `contains`/`remember` 与最旧淘汰，用于丢弃迟到响应与重复请求。
- **TxBatch / WrLedger**：批量 WR 账本（`next_unposted` / `accepted` / `completed` / `retired`），按 provider 接受数扣 credit、按 retirement 归还。
- **MrLease**：MR 引用分类计数（`local_wr_refs` / `remote_lease_refs` / `worker_refs`）与租约标识（epoch + lease_id），三者归零才允许回收。
- **TerminalArbitration**：`result_emitted`（客户端/通用）与 `replied`（服务端）标志，保证终态通知至多一次。

## Success Criteria

### Measurable Outcomes

- **SC-001**: `CQUPT_RDMA=ON` 下 `rdma_core` 与 `rdma_transport_contract_test` 构建/链接通过（本机无 RDMA 硬件也必须通过编译链接）。
- **SC-002**: 在具备 RDMA 设备或 `rdma_rxe` 的 Linux 环境，011 的 10 个硬件门控契约用例（US1 所列）全部 PASS，`ConnectionUsesExactlyOneRcQp` 断言 `qp_count()==1`。
- **SC-003**: 确定性 fake 后端测试（无硬件）覆盖并通过：队列有界拒绝、`pending_wr_q` 等待/释放、`bad_wr` 前缀处理、多 WR 计数、状态机迁移、超时延迟释放、Close/Stop 幂等与 `done` 恰好一次。
- **SC-004**: `CQUPT_RDMA=OFF` 下 `rdma_transport_contract` 及 011 既有回归测试通过（通过只报 PASS，不吞失败）。
- **SC-005**: 代码结构检查通过：每连接不共享 CQ、不新增跨连接共享 runtime/task scheduler/独立 timeout wheel；流水线核心不 include verbs/CM 头文件（可由 fake 后端编译）。
- **SC-006**: 真实后端下 `StorageRdmaService` Pull（READ）与 Push（WRITE→READY）路径在硬件测试中可执行并返回 durable 结果（无设备时记录为待环境验证项，不伪造通过）。
- **SC-007**: fake 后端故障注入测试覆盖并通过 FR-025~FR-033 的验收矩阵：`bad_wr=2` 再 `bad_wr=4` 时 5 个 WR 各被接受一次且提交起点依次为 0/2/4、credit 不泄漏；`bad_wr=0` 从头重试且不扣 credit；`bad_wr` 未知节点进入 drain；重复/迟到帧不二次执行业务或二次回调；超时后迟到 done 不二次响应；旧 epoch 事件被忽略；MR 在 `local_wr_refs`/`remote_lease_refs`/`worker_refs` 未归零前不回收。

## Assumptions

- 本 feature 只在 Linux 上实现真实后端；Windows/macOS 继续通过 `rdma_transport.cpp` 返回 unavailable，不新增适配任务。
- 一个 Client–StorageNode 对在 MVP 中仍为一个连接、一个 RC QP、一个 owner 线程；多网络 owner/共享 CQ 留待后续 feature。
- 控制帧长度有界且不超过可配置的固定 RECV buffer 大小（默认值在 plan 中给出，可按 `GetSlotPoolResponse` 上限调大）。
- 业务执行器可通过 `RdmaServer` 可选注入；未注入时默认行为与 011 兼容（由 owner 主循环的独立 `ready_q` 处理阶段执行），不影响既有接口行为。
- 当前开发机无 RDMA 设备；硬件验证需要 `rdma_rxe` 或其它具备 RDMA 的机器，硬件用例 skip 不代表缺陷。
- 本 feature 不修订 011 的任务勾选；T005 的完成以本 feature 的实现与验证为准（在 tasks.md 中显式记录与 T005 的对应关系）。
