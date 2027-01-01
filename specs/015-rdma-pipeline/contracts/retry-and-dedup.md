# Contract: 重传、去重与资源退休

来源：`/home/yangjilei/下载/fastblock_rdma_retry_reliability.md` 的源码分析与跨线程建议，结合 015 `spec.md` FR-025~FR-034 与 `plan.md` D14~D17。本契约与 `pipeline-and-locks.md`、`transport-backend.md` 同等约束；冲突时以本契约为准（仅限重试/去重/退休部分）。

## 1. 三层恢复职责（禁止混用）

| 层 | 触发 | 行为 | 禁止 |
|---|---|---|---|
| L1 RC 链路 | 硬件丢包/重发/PSN 校验 | 交给 RNIC；应用只等有效 WC 或 deadline | 因一次丢包就重发 RPC；用应用 key 替代 PSN |
| L2 本地提交 | `ibv_post_send` 返回错误 | 只补提交 `bad_wr` 之后未被接受的后缀；重新建链不修改已提交 WR | 整批重试；修改已 post WR/SGE 指向的内容 |
| L3 RPC/业务 | 超时、明确失败 | 结束当前 attempt（逻辑失败/成功），由上层决定是否发起新 attempt | 自动重连；后台重放线程；同一操作无限并发 attempt（本 feature 不引入跨连接重试） |

- `ibv_post_send` 成功返回只代表本地 provider 接受 WR；不等于对端收到、不等于 RPC 完成。
- `app-level retry` 在本 feature 只体现为既有 `StorageTransferAttemptState` 的判定与 gRPC 回退；不在传输层自动重发。

## 2. 精确 WR 账本与 credit

```text
TxBatch { wrs[]; next_unposted; accepted; completed; retired; category; }
```

- WR 构造一次、链内地址稳定；重试只重建 `[next_unposted, end)` 的链接。
- `end = min(len(wrs), next_unposted + sq_available)`；`sq_available == 0` 时不 post，批次留在 `pending_wr_q` / `pending_suffix` 等待。
- `rc != 0`：`bad_wr` 必须在 `[begin, end)` 内，`accepted_end = index(bad_wr)`；`sq_available -= (accepted_end - begin)`；否则视为 provider 契约异常 → `drain`，禁止重试。
- `sq_available` / `read_outstanding` 只按实际接受/退休数量增减；不得按 `wrs.size()` 记账。
- 全部发送 WR 使用 `IBV_SEND_SIGNALED`（本 feature 不做 selective signaling）。

## 3. 错误分类矩阵

| 条件 | 分类 | 动作 |
|---|---|---|
| 预分配/`ibv_reg_mr` 失败 | 资源不可用 | 立即失败并返回明确原因；不重试 |
| 请求超过系统/池上限（`too_large`） | 输入非法 | 立即失败；不由 RDMA 层重试/拆分 |
| `ibv_post_send` 返回 `ENOMEM`/`EAGAIN` | 瞬时 SQ 资源不足 | 保留批次，更新 `next_unposted` 到已接受前缀之后，等 credit 续投 |
| `ibv_post_send` 返回其它错误 | 提交失败 | 进入连接 `drain`，失败在途请求 |
| `bad_wr` 不在本批链表 | provider 契约异常 | 进入 `drain`，不重试 |
| WC 状态 `RETRY_EXC`/`RNR_RETRY_EXC` 等连接级错误 | 连接失败 | 停止提交 → flush/等待退休 → 失败 pending |
| WC 状态其它错误 | 请求失败 | 归还 credit、标记该 WR 对应请求失败；按是否连接级决定是否 drain |
| 解析/参数/权限/校验错误 | 应用错误 | 失败返回，不重复提交原请求；不拆 QP |
| 超时 | 结果不确定 | 逻辑失败并结束 attempt；不改写远端；不自动重试 |

- 不以错误字符串决定拆连接（使用明确的错误分类枚举/码）。
- 立即失败路径（如资源不足、队列满）也 MUST 保证 `done` 恰好一次。

## 4. epoch、完整键与完成键环

- 连接建立时生成 `connection_epoch`（单调递增，运行时可选择复用现有 `connection_generation` 计数）；所有索引/事件匹配使用完整键 `(epoch, request_id)`。
- 禁止仅按低 32 位或位域匹配请求/响应（帧格式仍是 64 位 `request_id`，不改协议字节）。
- 每连接 `completed_keys` 有界环（默认 4096，FIFO 覆盖最旧）：
  - `contains(epoch, request_id)` 判断是否已终态；
  - `remember` 先去重再写入；覆盖时只移除被覆盖槽位的旧键。
- 客户端响应处理：`inflight_rpc` 命中 → 完成；仅 `completed_keys` 命中 → 忽略迟到响应；都不命中 → 丢弃并记录未知事件计数。
- 服务端请求处理（查重在**任何状态修改之前**）：
  1. `inflight_rpc` 命中且未完成 → 按协议忽略或返回进行中，不重启业务；
  2. `completed_keys` 命中且响应仍缓存 → 返回缓存结果（不二次 `Service::CallMethod`）；缓存不可用 → 明确返回过期/未知；
  3. 都未命中 → 新建 `RequestContext` 并进入正常流水线。
- 旧 epoch 的 CQE / 帧 / FINISH / 响应：不匹配即忽略，不得删除新请求或释放新 MR。

## 5. 逻辑终态与物理退休

- 终态通知（`done` 至多一次、服务端响应至多一次）由 owner 仲裁，使用 `result_emitted`（客户端/通用）与 `replied`（服务端）标志；超时、连接失败、CQE、业务回调都在 owner 串行路径上竞争置位，只有第一个成功者产生终态输出。
- 服务端业务晚于超时完成：`done_q` 迟到项只清理上下文/引用，不再构造或发送响应。
- 物理退休条件：`WrContext` 全部收到 CQE（成功/失败/flush）→ `local_wr_refs == 0`；业务/队列/回调引用归零 → `worker_refs == 0`；远端许可撤销或确认结束 → `remote_lease_refs == 0`；且无待处理 CQ/队列项。
- 逻辑失败不会跳过上述条件直接释放 MR/buffer；`FAILED → DRAINING → RETIRED` 才进入释放。

## 6. MR 三类引用与不回池规则

- `local_wr_refs`：每个已接受、未退休的 WR 持一份（SEND 源 buffer、READ 目标、WRITE 源）。
- `remote_lease_refs`：对外公布 addr/rkey 的期间持一份（Pull 客户端源 MR：收到最终响应确认 server READ 完成后归零；Push Slot MR：由 Store 槽位世代与回收规则管理）。
- `worker_refs`：业务执行器、`ready_q`/`done_q`/`completion_q` 项、用户回调持有。
- 三者不都归零不得 `ibv_dereg_mr`/释放/复用。**不设固定 quarantine 时间窗作为 DMA 安全保证**；无法证明安全（如 QP 错误后状态未知）时该对象进入隔离（`QUARANTINED`）且不得被新请求复用，直到可安全释放（本 feature 无通用 MR 池，隔离即延迟释放）。
- READ 数据就绪以每个 READ WR 的成功 CQE 计数（`completed_wr == expected_wr`）为准；禁止用固定 tag 字节判断就绪或释放 MR。

## 7. 资源保留与防风暴

- 为控制/响应类别保留最小 SQ/RQ 额度：控制/响应批次在 credit 竞争时优先于数据批次；`replenish_recv_buffers` 优先保证 RQ 低水位供应控制帧。
- CQ 深度必须覆盖该连接可能出现的最大 CQE 数（含错误/flush），至少不小于在途 WR 上界并留余量。
- post 失败后的重试必须有退避与总 deadline；同一失败批次不得在每轮 poll 中重复 post（等价不产生空转日志/CPU 风暴）。连续 post 失败达到阈值（默认 `kMaxPostFailuresInRow = 8`）→ 连接 `drain`。
- 不新增后台重试线程/定时轮；超时与退避判断都在 owner 主循环的超时检查/连接检查阶段完成，不 sleep。

## 8. 非目标（明确不做）

- 自动重连与旧 epoch 自动重放；跨连接共享 CQ/owner。
- 业务 exactly-once：持久化 operation key、服务端幂等结果表、持久响应缓存、断点续传 chunk bitmap（chunk 幂等仍由 `ChunkStore::WriteChunk()` 的 identity/checksum 语义承担）。
- `WRITE_WITH_IMM` finish/lease 协议、对称大包 READ 响应（沿用 011 的控制帧 + Pull READ / Push WRITE+READY）。
- 选择性 signaling（全部 WR signaled，先保证正确性）。
- 固定 tag 检查作为数据完成/释放判据。

## 9. 故障注入验收（SC-007 对应用例）

| 注入 | 期望 |
|---|---|
| 5 个 SEND WR，第一次 `bad_wr` 指向下标 2，第二次指向下标 4 | provider 依次接受 `[0,2)`、`[2,4)`、`[4,5)`；每 WR 只接受一次；credit 无泄漏 |
| READ 批量 post 仅前缀成功 | 只补后缀；前缀 CQE 不丢；READ 未完成前不交付业务 |
| 第一次 post 即 `bad_wr` 指向下标 0 | 无已接受前缀；从头重试；credit 不扣 |
| `bad_wr` 不在本批链表 | 连接进入 drain，不重试 |
| 重复首帧/重复小包/重放帧 | 不二次执行业务；长度/计数不重复累加；返回缓存或明确过期/未知 |
| 超时后迟到响应 | 忽略；`done` 不二次调用 |
| 超时后业务迟到 done | 不二次发送响应；业务对象在引用归零后才释放 |
| 旧 epoch CQE/FINISH 到新连接 | 不匹配即忽略；不删新请求/不释放新 MR |
| 源 MR 超时但远端仍可能 READ | `local/remote/worker` 引用未全零前不得回池或复用 |
| 队列满 / SQ credit 耗尽 / 慢 worker | 有界背压；控制/响应保留额度可推进；不死锁、不无限堆积 |
