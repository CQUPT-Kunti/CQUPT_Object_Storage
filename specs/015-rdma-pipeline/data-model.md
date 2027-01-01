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
| `connection_generation` | 迟到事件过滤 |
| `state` | 客户端：`SUBMITTED / WAIT_SEND / WAIT_RESPONSE / COMPLETED / FAILED / DRAINING`；服务端：`WAIT_RESOURCE / WAIT_READ / READY / PROCESSING / RESPONSE_READY / WAIT_WRITE / WAIT_SEND / FINISHED / FAILED / DRAINING` |
| `expected_wr` / `completed_wr` / `outstanding_wr` | 多 WR 计数（`completed_wr == expected_wr && outstanding_wr == 0` 才推进） |
| `deadline` | `steady_clock::time_point`，默认创建时 + 5000 ms |
| `error` | 首次失败原因（不可变，后续仅置位一次） |
| `finished` | `std::atomic<bool>`，保证完成回调至多一次 |
| `business_ref` | 业务执行器/闭包持有的引用计数（释放后才允许销毁 buffer/MR） |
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

`wr_id = reinterpret_cast<uintptr_t>(WrContext*)`，不做位打包、不建 operation registry。CQE 处理路径按 `wc.status` 判定成功/失败，成功后按 `wc.opcode`（`IBV_WC_RECV / RDMA_READ / RDMA_WRITE / SEND / RECV_RDMA_WITH_IMM`）分派；`RECV_RDMA_WITH_IMM` 明确标记不支持/按既有语义处理。

## `CreditState` 规则

```text
post SEND/READ/WRITE 前需 sq_available > 0（READ 还需 read_outstanding < max_rd_atomic）
post 成功：sq_available--（READ 另加 read_outstanding++）
WR CQE（成功或失败/flush）：sq_available++（READ 另加 read_outstanding--）
post RECV 前需 rq_available < max_recv_wr；RECV CQE：rq_available--
replenish_recv_buffers：当 rq_available < low_water 时补足到 pre_posted 数量
```

默认常量：`kRecvPrePosted = 8`、`kRecvBufferBytes = 64 * 1024`、`kRecvLowWater = 4`、`kDefaultRpcTimeoutMs = 5000`、`kCqPollBudget = 32`、`kPostBatchBudget = 16`、`kSubmitBudget = 16`、`kDoneBudget = 16`、`kRecvBudget = 8`、`kCallbackBudget = 16`。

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
| Pull 客户端源 MR | Pull 发起前 | 最终响应确认 server READ 完成，或安全清理 | 011 规则不变 |
| Pull 服务端目标 MR | Pull 处理时 | READ 完成且 checksum/store 消费结束 | 011 规则不变 |
| Push Slot MR | 连接建池时 | 槽位回收且世代失效后 | Store 权威 |
| owner 线程 | `Connect`/接受连接 | `Close`/`Stop` 且 `join` 完成 | 事件循环退出前完成队列清理 |
| QP/CQ/PD/MR | 建连 | owner 线程 join 后按序销毁 | 顺序见 plan D9 |

## 持久化影响

无。所有状态均为运行时内存；`ConnectionGeneration`、`RequestContext`、`WrContext` 不写入磁盘，不进入 `rdma.proto` 帧格式。`ChunkStore::WriteChunk()` 的持久化语义与 durable ACK 边界保持不变。
