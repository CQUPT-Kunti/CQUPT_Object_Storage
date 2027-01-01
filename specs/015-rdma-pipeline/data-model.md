# Data Model: RDMA 跨线程异步流水线传输

本文件描述 `modules/rdma/` 内部的运行时状态模型（队列、上下文、索引、credit、生命周期）。所有类型都是传输/运行时状态，不改变 chunk 持久化、manifest、Metadata、Raft、View 或协议帧格式。

## Relationship Overview

```text
RdmaConnection ──owns──> ConnectionOwner
RdmaServer ──owns──> Listener + N × ConnectionOwner(accepted)

ConnectionOwner
├── queues: submit_q / pending_wr_q / ready_q / done_q / completion_q
├── indexes: inflight_wr[wr_id] -> WrContext*
│             inflight_rpc[request_id] -> RequestContext*
├── credits: sq_available / rq_available / read_outstanding
└── timers: RequestContext.deadline（有界集合，随请求创建/结束）

RequestContext
├── input/output buffer references（MR / RECV buffer / response bytes）
├── outstanding_wr / completed_wr
├── business_ref（业务执行器持有）
└── callback/closure 引用（controller / response / done）

WrContext
├── type: SEND / RECV / READ / WRITE
├── request_id / slot_id
└── owner: RequestContext* / connection_generation
```

## `ConnectionOwner`

每连接一个 owner 实例，独占地修改下列状态（无锁）：

| 字段 | 类型 | 含义 |
|---|---|---|
| `state` | `DISCONNECTED / CONNECTING / READY / CLOSING / CLOSED` | 连接生命周期（由 owner 推进，跨线程只通过 `std::atomic` 读已发布状态） |
| `connection_generation` | `uint64` | 连接建立时分配的运行时代号，用于拒绝迟到事件（不持久化） |
| `sq_available` | `uint32` | 可用 SEND slot 数（≤ `max_send_wr`） |
| `rq_available` | `uint32` | 已投递未完成 RECV WR 数（≤ `max_recv_wr`） |
| `read_outstanding` | `uint32` | 已投递未完成 RDMA READ 数（≤ `max_rd_atomic`） |
| `inflight_wr` | `unordered_map<uintptr, WrContext*>` | `wr_id` → WR 上下文（非 FIFO） |
| `inflight_rpc` | `unordered_map<uint64, shared_ptr<RequestContext>>` | `request_id` → 请求上下文（非 FIFO） |
| `deadlines` | 有界集合（按 deadline 排序或线性扫描） | 到期检查，不创建独立线程 |
| `stop` | `std::atomic<bool>` | 停止标志 |

## Logical Queues

| 队列 | 结构 | 默认容量 | 持有内容 |
|---|---|---|---|
| `submit_q` | `std::deque<SubmitItem>` + mutex + 唤醒 | 256 | `SubmitItem { kind: kRpcSend / kWrite / kResponseSend / kClose, request_id, slot_id, std::string frame 或 RdmaWriteRequest + completion, buffer ownership }` |
| `pending_wr_q` | `std::deque<PendingWr>`（owner 私有，无锁） | ≤ 512（受请求上限约束） | `PendingWr { kind: SEND / READ / WRITE, request_id, WrContext*, buffer ref, prebuilt sge/wr 描述 }` |
| `ready_q` | `std::deque<ReadyItem>` + mutex/cv 或注入 executor | 64 | `ReadyItem { shared_ptr<RequestContext>, request bytes (owned by context) }` |
| `done_q` | `std::deque<DoneItem>` + mutex + 唤醒 | 64 | `DoneItem { request_id, ok/error, response bytes（服务端）或 store 结果 }` |
| `completion_q` | `std::deque<CompletionItem>` + mutex（+可选 executor） | 256 | `CompletionItem { request_id, PendingRpc / controller+response+done 引用, ok/error, response bytes }` |

容量与预留规则：`ready_q` 入队前必须确认 `done_q` 未达预留上限；`completion_q` 满时请求保留在 `inflight_rpc`（状态 `WAIT_COMPLETION`），下一轮再转出；`done_q` 满说明下游异常，owner 停在本阶段而非丢弃。

## `RequestContext`

| 字段 | 说明 |
|---|---|
| `request_id` | 连接内唯一（客户端由 `next_request_id_` 原子递增，1 起；服务端由请求帧携带） |
| `connection_generation` / `epoch` | 连接建立时分配的运行时代号；用于迟到事件过滤与完整键 `(epoch, request_id)` |
| `state` | 客户端：`SUBMITTED / WAIT_SEND / WAIT_RESPONSE / COMPLETED / FAILED / DRAINING`；服务端：`WAIT_RESOURCE / WAIT_READ / READY / PROCESSING / RESPONSE_READY / WAIT_WRITE / WAIT_SEND / FINISHED / FAILED / DRAINING` |
| `expected_wr` / `accepted_wr` / `completed_wr` / `outstanding_wr` | 多 WR 账本（`accepted_wr` 按 provider 实际接受计；`completed_wr == expected_wr && outstanding_wr == 0` 才推进） |
| `deadline` | `steady_clock::time_point`，默认创建时 + 5000 ms |
| `error` | 首次失败原因（不可变，后续仅置位一次） |
| `result_emitted` / `replied` | 终态仲裁（客户端/通用 `result_emitted`；服务端 `replied`），保证 `done`/响应至多一次 |
| `finished` | `std::atomic<bool>`，兼容 011 语义的完成标志（与 `result_emitted` 等价或由后者派生） |
| `business_ref` / `worker_refs` | 业务执行器/闭包/队列项持有的引用计数（归零前不得销毁 buffer/MR） |
| `lease_refs` | 本请求持有的 MR 租约（`MrLease`）：`local_wr_refs` / `remote_lease_refs` |
| `input_buffer` / `output_buffer` / `response_bytes` | 数据引用（MR、RECV buffer 所有权或帧字节） |
| `controller` / `response` / `done` | 客户端由 `PendingRpc` 提供；服务端由 `ServerRpcContext` 提供；只在回调执行阶段使用 |
| `slot_id` / `pool_generation` | Push 场景的世代信息（沿用 011 字段） |

状态迁移校验（实现必须拒绝非法迁移并走错误路径）：
- 客户端：`SUBMITTED → WAIT_SEND → WAIT_RESPONSE → COMPLETED`；任意 → `FAILED`；`FAILED → DRAINING → (释放)`。
- 服务端：`WAIT_RESOURCE → WAIT_READ → READY` 或 `WAIT_RESOURCE → READY`；`READY → PROCESSING → RESPONSE_READY`；`RESPONSE_READY → WAIT_WRITE → WAIT_SEND → FINISHED` 或 `RESPONSE_READY → WAIT_SEND → FINISHED`；任意活动 → `FAILED → DRAINING`。

## `WrContext`

| 字段 | 说明 |
|---|---|
| `type` | `SEND / RECV / READ / WRITE` |
| `request_id` | 关联的请求（RECV 控制帧尚未解析时可为 0） |
| `slot_id` | Push 场景槽位号，否则 0 |
| `owner` | 所属 `RequestContext*`（可为空；控制 RECV 可能先于请求上下文） |
| `generation` | 连接代号，用于忽略迟到 CQE |

| `epoch` | 所属连接代号（记录在 `WrContext` 中，用于忽略迟到 CQE） |
| `owner` | 所属 `RequestContext*`（可为空；控制 RECV 可能先于请求上下文） |
| `tx_batch` / `batch_index` | 所属 `TxBatch` 与批内下标（重试时据此定位 `bad_wr` 与前缀） |

`wr_id = reinterpret_cast<uintptr_t>(WrContext*)`，不做位打包、不建 operation registry。CQE 处理路径按 `wc.status` 判定成功/失败，成功后按 `wc.opcode`（`IBV_WC_RECV / RDMA_READ / RDMA_WRITE / SEND / RECV_RDMA_WITH_IMM`）分派；`RECV_RDMA_WITH_IMM` 明确标记不支持/按既有语义处理。

## `TxBatch`（精确 WR 账本）

一次批量提交（控制帧链、READ 链等）共用一份账本；WR 只构造一次且不移动，重试只重建后缀链接。

| 字段 | 说明 |
|---|---|
| `wrs` | 固定数组/vector，构造后不 reallocate；每个元素持对应 buffer/MR 的 `local_wr_refs` |
| `next_unposted` | 下一个尚未被 provider 接受的 WR 下标 |
| `accepted` | 已被 provider 接受（含失败前前缀）的 WR 总数 |
| `completed` / `retired` | 已收到 CQE（成功/失败/flush）并完成退休的 WR 数 |
| `category` | `control / response / data`（用于保留额度与控制优先） |

规则：`ibv_post_send` 失败时用 `bad_wr` 在 `[begin, end)` 内定位后缀起点；`bad_wr` 不在本批链表 → `drain` 且不重试；`ENOMEM`/`EAGAIN` → 保留 `next_unposted`，等 credit 后从该处续投；其它错误 → `drain`。credit 只按 `accepted` 增量扣减，按 `retired` 归还。

## `CompletedKeyRing`

每连接有界最近完成键集合（默认容量 4096）。

| 操作 | 说明 |
|---|---|
| `contains(epoch, request_id)` | 判断是否已终态（用于迟到响应/重复请求） |
| `remember(epoch, request_id)` | 先去重再写入；覆盖最旧槽位时只删除该位置的旧键（不得误删仍在环内的同一键） |
| 满时 | 覆盖最旧（FIFO 环形），不扩展、不阻塞 |

用途：客户端丢弃迟到/未知响应；服务端拒绝重复请求触发二次业务（命中 `inflight_rpc` 未完成 → 忽略/进行中；命中 `completed_keys` → 返回缓存结果或明确过期/未知）。`remember` 必须先于任何状态/计数修改的判定使用。

## `MrLease`（MR 三类引用）

| 字段 | 说明 |
|---|---|
| `lease_id` / `epoch` | 租约标识与连接代号；FINISH/确认必须匹配 |
| `local_wr_refs` | 本地已接受未退休的 WR 数（SEND 源 / READ 目标 / WRITE 源） |
| `remote_lease_refs` | 已公布 addr/rkey 的对端访问许可（Pull 源 MR；Push Slot MR 由 Store 管理） |
| `worker_refs` | 业务/队列/回调引用数 |
| `state` | `ACTIVE / DRAINING / QUARANTINED / RELEASABLE` |

只有三类计数都为 0 且无待处理 CQ/队列引用时才可 `ibv_dereg_mr`/释放/回池；`QUARANTINED` 表示无法证明 DMA 安全（如连接异常后）而**不得复用**，只能延后到安全时机或进程退出前释放；不设固定 quarantine 时间作为安全依据。

## `CreditState` 规则

```text
post SEND/READ/WRITE 前需 sq_available > 0（READ 还需 read_outstanding < max_rd_atomic）
以 TxBatch 批量 post：只按 bad_wr 之前 provider 实际接受的 WR 数逐个扣减 sq_available
  （READ 另按接受数加 read_outstanding）
WR CQE（成功或失败/flush）：按退休的 WR 逐一归还 sq_available / read_outstanding
post RECV 前需 rq_available < max_recv_wr；RECV CQE：rq_available--
replenish_recv_buffers：当 rq_available < low_water 时补足到 pre_posted 数量
控制/响应批次优先于数据批次竞争 sq_available；为控制/响应预留最小额度，不得被数据/重试耗尽
```

默认常量：`kRecvPrePosted = 8`、`kRecvBufferBytes = 64 * 1024`、`kRecvLowWater = 4`、`kDefaultRpcTimeoutMs = 5000`、`kCqPollBudget = 32`、`kPostBatchBudget = 16`、`kSubmitBudget = 16`、`kDoneBudget = 16`、`kRecvBudget = 8`、`kCallbackBudget = 16`、`kCompletedKeyRingSize = 4096`、`kMaxPostFailuresInRow = 8`。

## `TransportBackend`（平台无关接口，详见 contracts/transport-backend.md）

| 能力 | 说明 |
|---|---|
| `Connect(host, port)` / `Listen(host, port)` / `Accept()` | CM 连接管理（`librdmacm`） |
| `PostSend / PostRecv / PostRead / PostWrite` | SQ/RQ 投递（`libibverbs`）；返回成功前缀/失败点（`bad_wr`） |
| `PollCq(max, out[])` | 批量拉取 CQE，返回带 `wr_id / status / opcode / byte_len` 的结果 |
| `NotifyCq` / `WaitForWork(timeout_ms)` / `Notify()` | completion channel 布防、休眠与唤醒 |
| `RegisterRegion / DeregisterRegion` | MR 注册/注销（供 `RdmaMemoryRegion` 与接收区、SlotPool 使用） |
| `BoundAddress()` | 监听后实际地址（`host:port`） |
| `Teardown()` | 安全销毁 QP/CQ/comp channel/PD/CM id |

Linux 实现：`rdma_transport_linux.cpp`；`CQUPT_RDMA=OFF` 实现：`rdma_transport.cpp`（所有操作返回明确 unavailable 错误，`QueryRdmaBackendInfo().available == false`）。

## 生命周期与回收表

| 资源 | 创建 | 释放条件 | 备注 |
|---|---|---|---|
| `RequestContext` | 提交/接收时 | `finished` 已置位且 `outstanding_wr == 0` 且 `business_ref == 0` 且已从 `inflight_rpc` 移除 | 由 `shared_ptr` 跨线程保活 |
| `WrContext` | 每个 WR post 前 | 对应 CQE 处理完成后（含失败/flush） | `inflight_wr` 持有唯一所有权 |
| SEND 缓冲 | 请求入队时 | SEND completion | 不能提前释放 |
| RECV buffer | 连接建立前 | 连接停止且无在途 RECV WR | 协议资源，非通用内存池 |
| Pull 客户端源 MR | Pull 发起前 | `local_wr_refs`（SEND 完成）+ `remote_lease_refs`（最终响应确认 server READ 完成）+ `worker_refs` 全部归零 | 011 规则不变；租约用 `MrLease` 表达 |
| Pull 服务端目标 MR | Pull 处理时 | READ WR 退休（`local_wr_refs==0`）+ checksum/store 消费结束（`worker_refs==0`） | 011 规则不变 |
| Push Slot MR | 连接建池时 | 槽位回收且世代失效后，`Worker/lease` 引用归零 | Store 权威（`ClientSlotPool` 管理） |
| 隔离中的 MR | 连接失败/无法证明安全时 | 不复用；安全时机或进程退出前释放 | 不用固定 quarantine 时间当安全依据 |
| owner 线程 | `Connect`/接受连接 | `Close`/`Stop` 且 `join` 完成 | 事件循环退出前完成队列清理 |
| QP/CQ/PD/MR | 建连 | owner 线程 join 后按序销毁 | 顺序见 plan D9 |

## 终态仲裁与迟到事件

- **客户端**：`pending_rpcs_` / `inflight_rpc` 命中 → 按响应完成；`completed_keys` 命中但不在 inflight → 忽略迟到响应；两者都不命中 → 记录未知事件并丢弃（不拆连接）。
- **服务端**：请求到达时按 `(epoch, request_id)` 依次查 `inflight_rpc`（处理中）→ `completed_keys`（已完成，返回缓存结果或过期/未知）→ 新建 `RequestContext`。查重必须先于任何长度/分片计数/解析状态修改。
- **迟到 done**：服务端业务在超时/关闭后才回调 `done_q`；owner 若已 `replied`/已终态则丢弃响应构造，仅释放业务引用。
- **竞争**：超时线程与 CQE/done 都在 owner 线程内串行仲裁（`result_emitted`/`replied` 只允许一次 CAS/置位成功），不跨线程竞争。

## 持久化影响

无。所有状态均为运行时内存；`ConnectionGeneration`、`RequestContext`、`WrContext` 不写入磁盘，不进入 `rdma.proto` 帧格式。`ChunkStore::WriteChunk()` 的持久化语义与 durable ACK 边界保持不变。
