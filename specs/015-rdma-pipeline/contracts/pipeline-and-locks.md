# Contract: RDMA 流水线、锁与生命周期

本契约约束 `modules/rdma/` 内部实现，不改变 011 的 `rdma-control-and-data.md`、`durability-and-fallback.md`、`transport-selection.md`（它们继续有效）。所有"必须"条目是可验证的不变量。

## 1. 拓扑

- 一个 Client–StorageNode 对 MUST 只有一个 `RdmaConnection`、一个 RC QP、一个 owner 线程。
- `RdmaServer` MUST 为每个 accepted connection 创建独立 owner；MUST NOT 跨连接共享 CQ 或 owner 线程。
- `RdmaServer` MUST 仍只持有一个 `google::protobuf::Service*`；MUST NOT 新增 service registry / 多 service 映射。
- `CallMethod()` 语义保持不变：分配 `request_id` → 序列化 → 登记 `PendingRpc` → 入队（或旧的直接投递钩子）→ 立即返回；`done` MUST 恰好执行一次。

## 2. 队列契约

| 队列 | 生产者 → 消费者 | 满时契约 | 数据所有权 |
|---|---|---|---|
| `submit_q` | 任意线程 → owner | 入队返回 false；调用方立即失败（controller 设置失败、`done` 一次），不阻塞 | 入队项持有帧字节（`std::string`/`std::vector<char>` 移动） |
| `pending_wr_q` | owner → owner | 不设独立上限（受请求上限约束） | owner 独占 `PendingWr` 描述 |
| `ready_q` | owner → 业务执行器 | owner 停止本轮生产；不阻塞 CQ 阶段 | `shared_ptr<RequestContext>` 保活请求数据 |
| `done_q` | 业务执行器 → owner | 容量必须在请求进入 `ready_q` 前预留；禁止满时丢弃 | `DoneItem` 持有请求结果与请求引用 |
| `completion_q` | owner → 回调阶段/执行器 | 满时请求保留在 `inflight_rpc`，下一轮转出；不丢 RPC | `CompletionItem` 持有 `PendingRpc` 引用 |

- 所有队列 MUST 有界（默认容量见 data-model.md）。
- 队列项 MUST NOT 持有指向栈对象的指针。
- `submit_q` 的"满"判定 MUST 在锁内完成，入队成功与容量检查必须原子。
- `done_q`/`ready_q` 的预留关系：`ready_q` 入队前检查 `done_q.size() + ready_q.size() < kDoneQueueDepth`（或等价预留计数）。

## 3. owner 主循环契约

每个 loop iteration MUST 按下列阶段顺序执行，且每个阶段有独立预算：

1. `poll_cq_and_dispatch`：批量 `ibv_poll_cq`（默认 32）；先判 `wc.status != IBV_WC_SUCCESS` 走错误路径，再按 opcode 分派；成功 CQE 归还 credit、更新计数、推进状态。
2. `drain_done_queue`：处理业务结果，推进 `RESPONSE_READY → WAIT_SEND`（或 `WAIT_WRITE → WAIT_SEND`）。
3. `drain_submit_queue`：处理新 RPC/响应投递/写入请求，分配 `RequestContext`，能直接 post 的进入 post，否则进入 `pending_wr_q`。
4. `replenish_recv_buffers`：低于低水位时补足到预投递数量（≤ `max_recv_wr`）。
5. `flush_pending_wr`：按 FIFO 与资源可用性批量 post；处理 `bad_wr` 前缀/后缀。
6. `check_timeouts_and_connections`：过期 RPC 逻辑失败、连接事件传播、失败收尾推进。

- 回调执行（`done->Run()`、controller 更新）MUST NOT 在 `ibv_poll_cq` 的调用栈内发生；默认在独立的 `drain_completion_queue` 阶段（位于 `check_timeouts_and_connections` 之后）执行，或在注入的回调执行器中执行。
- 空闲等待 MUST 使用 `WaitForWork(timeout)`；进入等待前 MUST 先布防通知（`ibv_req_notify_cq`）并重查队列/停止标志（arm/recheck），唤醒后 `ibv_get_cq_event` → `ibv_ack_cq_events` → 重新布防。
- 任一阶段 MUST NOT 无界循环；单阶段达到预算后让出给下一阶段。

## 4. 锁与并发契约

1. **owner 独占**：连接状态、credit、`inflight_wr`、`inflight_rpc`、`pending_wr_q`、QP/CQ/PD/MR 调用 MUST 只在 owner 线程执行，不加锁；其它线程 MUST NOT 直接访问。
2. **队列互斥**：`submit_q`/`done_q`/`completion_q` 使用 `std::mutex`；`ready_q` 由注入执行器或 `mutex + condition_variable` 管理。
3. **叶子锁**：持有任何队列 mutex 或 `pending_mutex_` 时，MUST NOT 调用平台后端 I/O、业务方法、`done->Run()`、`controller->SetFailed()` 或 `Notify()` 之外的回调逻辑。
4. **无嵌套**：`pending_mutex_` 与队列锁、`RdmaServer::mutex_` 与队列锁 MUST NOT 同时持有；需要两步时先释放前者。
5. **回调无锁**：`done->Run()`、`controller` 更新 MUST 在无锁上下文执行。
6. **重入**：`Close()`/`Stop()` 在 owner 线程（用户回调内）被调用时 MUST NOT `join` 自身；只置停止标志并失败 pending，`join` 由外部调用者完成。外部线程 `Close()` 在置标志后 MUST 等待 owner 退出并 `join`。
7. **发布语义**：跨线程队列数据以 mutex 建立 happens-before；`stop`/`closed`/`failed` 等原子标志使用 release/acquire；不得以引用计数替代数据发布同步。
8. **不持锁等待**：`ibv_poll_cq`、`ibv_post_send/recv`、`poll()`/`WaitForWork` 均在锁外执行。

## 5. 流控与 WR 契约

- 在途 SQ WR（SEND+READ+WRITE）数 MUST ≤ `max_send_wr`；`sq_available` 按 `TxBatch` 中 provider 实际接受的 WR 数扣减、按已退休 CQE 归还（精确账本与 `bad_wr` 语义见 `retry-and-dedup.md` §2）。
- `read_outstanding` MUST ≤ `min(max_rd_atomic, 配置上限)`；只由 RDMA READ 占用/归还。
- RQ 投递数 MUST ≤ `max_recv_wr`；低于低水位时补充。
- 一个请求 MAY 有多个 WR；`RequestContext` 记录 `expected_wr`/`completed_wr`/`outstanding_wr`；仅当 `completed_wr == expected_wr && outstanding_wr == 0` 才允许推进到下一状态。
- 批量 post 返回错误时 MUST 用 `bad_wr` 判定已提交前缀与未提交后缀：前缀继续按正常 completion 路径回收；后缀 MUST 回到 `pending_wr_q` 或标记失败，MUST NOT 整批重试。
- 每个 WR MUST 有独立 `WrContext`；`wr_id` MUST 直接引用它；CQE 处理完成后 MUST 从 `inflight_wr` 移除并释放。

## 6. 请求状态机契约

客户端（`RequestContext`）：

```text
SUBMITTED --(post SEND 成功)--> WAIT_SEND --> WAIT_RESPONSE --> COMPLETED
   |                              |               |
   +----------- 失败/关闭 ---------+---------------+--> FAILED --> DRAINING
```

服务端（md §8）：

```text
WAIT_RESOURCE --> WAIT_READ --(READ 完成)--> READY --> PROCESSING --> RESPONSE_READY --+--> WAIT_WRITE --> WAIT_SEND --> FINISHED
         \--(小包/无输入)---------------->/                                          \---------------------/
任意活动状态 --> FAILED --> DRAINING
```

- 状态迁移 MUST 只在 owner 线程（或业务执行器 `done_q` 经 owner 处理）发生。
- 非法迁移 MUST 被拒绝并走错误路径（失败原因明确）。
- `FAILED` MUST 不直接释放任何可能仍被在途 WR/业务引用的资源；释放由 `DRAINING` 在引用归零后完成。
- 服务端 `Service::CallMethod()` 返回 MUST NOT 被视为 RPC 完成；只有 service closure 被调用（经 `done_q` 返回）才允许序列化并投递响应。

## 7. 超时与回收契约

- 每个请求 MUST 有 deadline（默认 5000 ms）。过期后 MUST 先标记 `FAILED` 并转入 `completion_q`，保证 `done` 至多一次。
- 超时后的 MR/buffer MUST 延迟到对应 WR completion（含 flush）与业务引用归零之后释放；MUST NOT 提前 `ibv_dereg_mr`/`free`。完整的三类引用（`local_wr_refs`/`remote_lease_refs`/`worker_refs`）、终态仲裁（`result_emitted`/`replied`）与重复/迟到过滤见 `retry-and-dedup.md` §4–§6。
- `Close()` / `Stop()` MUST 按以下顺序执行并可在重复调用下幂等：
  1. 置停止标志并拒绝新任务（后续 `CallMethod`/`Submit` 立即失败）；
  2. 停止/断开连接，触发 QP flush；
  3. owner 处理所有 flush/剩余 CQE，失败剩余 pending RPC（`done` 一次）；
  4. join owner 线程；
  5. 按序销毁 QP → CQ → comp channel → PD → MR → CM id/event channel。
- `RdmaServer::Stop()` MUST 关闭所有 accepted connections 并等待它们的 owner 退出；`in_flight_` 归零后才返回。
- 在 owner 线程回调中重入 `Close()` MUST 不死锁（见 §4.6）。

## 8. RECV buffer 契约

- 接收 buffer MUST 在连接期间保持注册；MUST 先预投递后接受第一个 SEND。
- 默认处理路径 MUST 在解析/复制完成后才重投递同一 buffer。
- 若业务路径直接引用接收 buffer，MUST 先从空余列表取新 buffer 补充 RQ 并移交所有权；业务释放后才归还。
- 帧长超过 buffer 容量 MUST 明确失败（错误文本包含原因），MUST NOT 截断解析。
- 连接停止 MUST 确认所有在途 RECV WR 处理完毕后才 deregister/free 接收区。

## 9. 与既有公共行为兼容

- `RdmaConnection::CallMethod` 返回前 `done` 不执行；返回后对同一 `request_id` 的响应 MUST 调用 `done` 恰好一次。
- `RdmaConnection::OnRpcResponse` 与 `RdmaServer::OnRpcRequest` 保持 public 与既有语义（供测试）。
- `RdmaServer::Start`/`bound_address()` 的 `host:port` 约定不变。
- `RdmaConnection::PushChunk` 在 WRITE 成功后经同一连接发送 READY 的语义不变；WRITE completion 与 READY 都不是 durable 成功。
- `CQUPT_RDMA=OFF` 时 `Connect`/`Start` MUST 返回明确 unavailable 错误，`QueryRdmaBackendInfo().available == false`。
