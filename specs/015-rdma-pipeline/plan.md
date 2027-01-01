# Implementation Plan: RDMA 跨线程异步流水线传输

**Branch**: `015-rdma-pipeline` | **Date**: 2027-01-01 | **Spec**: `specs/015-rdma-pipeline/spec.md`
**Input**: `specs/015-rdma-pipeline/spec.md`，参考 `/home/yangjilei/下载/rdma_pipeline_design.md` 与 `specs/011-rdma-fast-path/*`
**Planning mode**: 仅创建文档（spec / plan / research / data-model / contracts / quickstart / tasks），不进入实现。

## Summary

在 `modules/rdma/` 内实现**单连接单 owner 的跨线程异步流水线**：每个连接一个 owner 线程驱动 `poll_cq_and_dispatch → drain_done_queue → drain_submit_queue → replenish_recv_buffers → flush_pending_wr → check_timeouts_and_connections`，以五类有界逻辑队列（`submit_q`、`pending_wr_q`、`ready_q`、`done_q`、`completion_q`）和两个索引表（`inflight_wr`、`inflight_rpc`）解耦"提交 WR / 等待 completion / 业务执行 / 响应发送 / 用户回调"。同时以此框架落地 011 遗留的 T005：真实 `librdmacm` 连接管理 + `libibverbs` PD/CQ/RC QP/MR/WR/completion。

平台边界保持正交：流水线核心（`rdma_pipeline.*`）平台无关、不 include verbs/CM；Linux CM/verbs 实现在 `rdma_transport_linux.cpp`；`CQUPT_RDMA=OFF` 的 portable unavailable 后端在 `rdma_transport.cpp`。Durable 边界不变：RDMA completion / READY 只是传输完成，durable ACK 仍只来自 `ChunkStore::WriteChunk()`。

## Technical Context

- **Language/Version**: C++20，root `CMakeLists.txt`，CMake presets，Ninja。
- **Primary Dependencies**: `librdmacm`、`libibverbs`（仅 `CQUPT_RDMA=ON` 链接，PRIVATE）、Protobuf（`rdma_proto`）、GoogleTest/CTest。`rdma_core` 不依赖 ChunkStore/Metadata/Raft/View。
- **Platform**: Linux 为真实后端平台；`CQUPT_RDMA=OFF` 与非 Linux 走 unavailable。
- **Testing**: `tests/rdma_transport_contract_test.cpp`（既有契约 + 新增流水线契约）、`ctest --test-dir /media/yangjilei/Elements/yjl/CQUPT_Raft --output-on-failure -j 1`。构建目录 `/media/yangjilei/Elements/yjl/CQUPT_Raft`，运行测试前清代理（`env -u HTTP_PROXY ...`）。
- **Constraints**: 不改变既有公共 API 行为、帧格式、持久化语义；不新增跨连接共享 CQ runtime、task scheduler、timeout wheel、自动重连；每 Client–StorageNode 对恰好一个 RC QP。
- **Hardware**: 当前开发机无 RDMA 设备（`/sys/class/infiniband` 为空）；硬件门控用例在 `CQUPT_RDMA=ON` 且 `HasRdmaDevice()` 为真时运行，否则 skip；流水线核心逻辑由确定性 fake 后端覆盖。

## Constitution Check

*GATE: 实现前通过；设计完成后复核（见文末 Post-Design Re-check）。*

- **I. Preserve The Verified Core**: 复用 011 已验证的 `RdmaConnection`/`RdmaServer`/`RdmaMemoryRegion`/`SlotPool`/`RemoteSlotMap`/五态回退与 gRPC 路径；本 feature 只补 T005 与流水线编排，不重写数据面/持久化语义。
- **II. Durability Contract Before Convenience**: 不触碰 WAL/快照/MR 持久化格式；durable 仍只由 `ChunkStore::WriteChunk()` 决定；`CQUPT_RDMA=OFF` 显式 unavailable，不静默降级。
- **III. Recovery And Consistency First**: 不改 Raft/election/replication/commit/apply；RDMA 侧的状态机只影响传输层生命周期，不改任何一致性边界。
- **IV. Cross-Platform By Default**: Linux 代码只放进 `rdma_transport_linux.cpp`；流水线核心不依赖平台头文件，`OFF` 构建与测试保持可运行。
- **V. Observability And Minimal Surface**: 头文件改动最小化（新增 `rdma_pipeline.h`、`rdma_transport_backend.h`；既有 `.h` 只在必要时增补接口）；错误文本明确、计数轻量。
- **VI. 共用 Raft Core 与组间隔离**: 无涉及。
- **VII. 一致性写入与分阶段确认**: 不改变传输完成 ≠ 持久化完成的边界；Pull/Push 的 durable ACK 路径保持不变。
- **VIII. 模块职责与资源所有权**: 每类资源显式 owner、移交点与释放条件（见 Resource Ownership）；队列有界并预留容量、不忙等、持锁不跑业务。
- **IX. 当前 Feature 授权与增量交付**: 本 feature 经用户明确授权流水线化；不擅自扩大范围，连续禁止项保留（FR-020）。公共 API 只做向后兼容增补（业务执行器注入、controller 连接上下文），既有签名与默认行为保留。
- **Engineering Boundaries**: 高风险变更涉及 `modules/rdma/` 的并发资源与连接生命周期；按阶段记录不变量与回归证据；不删除/跳过既有测试。
- **Planning And Quality Gates**: 各阶段给出可观察验收与验证方法；硬件验证与无硬件验证分开记录，无设备不伪造通过。

## Settled Architecture Decisions

### D1. 平台无关流水线核心 + 平台后端

```text
modules/rdma/
├── rdma_transport.h            # 既有：QueryRdmaBackendInfo()
├── rdma_transport.cpp          # 既有：CQUPT_RDMA=OFF 的 portable unavailable 后端
├── rdma_transport_linux.cpp    # 既有：CQUPT_RDMA=ON 的 librdmacm + libibverbs 实现（T005）
├── rdma_transport_backend.h    # 新增：平台后端接口（平台无关声明）
├── rdma_pipeline.h / .cpp      # 新增：owner 循环、五队列、inflight 索引、credit、状态机（平台无关）
├── rdma_connection.h / .cpp    # 既有：客户端 channel；默认 SubmitFramedRequest/SubmitWrite 委托流水线
├── rdma_server.h / .cpp        # 既有：监听/接受连接；默认 SubmitFramedResponse 委托流水线
├── rdma_memory_region.h / .cpp # 既有：按需 MR
├── rdma_rpc_controller.h / .cpp# 既有：RpcController（增补连接上下文访问）
└── rdma_slot_pool.h / .cpp     # 既有：ClientSlotPool / RemoteSlotMap
```

- `rdma_pipeline.h/.cpp` 不得 include `<infiniband/verbs.h>`、`<rdma/rdma_cma.h>` 或 `rdma_transport_linux.cpp` 内部类型；平台后端由 `rdma_transport_backend.h` 的窄接口提供（见 contracts/pipeline-backend.md）。
- 该划分满足 011 的"Linux 平台代码集中在 `rdma_transport_linux.cpp`"，同时让无硬件的 fake 后端可编译、可单测。
- 新增 `rdma_core` 源文件时的 CMake 改动仅限 root `CMakeLists.txt` 两个分支的源列表（ON/OFF 各加 `rdma_pipeline.cpp`；`CQUPT_RDMA=ON` 继续只加 `rdma_transport_linux.cpp`）。

### D2. 单连接单 owner 的五队列与两索引表

每条连接（Client `RdmaConnection`、Server 每个 accepted connection）有一个 `ConnectionOwner`，独占连接状态并运行主循环：

| 逻辑队列 | 生产者 | 消费者 | 内容 | 有界策略 |
|---|---|---|---|---|
| `submit_q` | 任意调用线程（`CallMethod`、`PushChunk`、响应提交） | owner | 新 RPC/数据操作/控制任务 | 满 → 明确失败（不阻塞调用线程） |
| `pending_wr_q` | owner | owner | 等待 SQ/READ credit 或资源的 WR 描述 | 受 RPC/连接上限约束；不无界 |
| `ready_q` | owner | 业务执行器 | 数据完整的服务端请求 / 就绪业务任务 | 满 → owner 停在该阶段（不阻塞 CQ 路径） |
| `done_q` | 业务执行器 | owner | 业务结果与响应数据 | 容量预留，满不丢结果 |
| `completion_q` | owner | 回调执行阶段/执行器 | RPC 最终结果（成功响应或失败原因） | 满 → 延后完成（不影响已接收 RPC） |

- 索引表：`inflight_wr`（`uintptr wr_id` 或 `WrContext*` → WR 上下文）与 `inflight_rpc`（`request_id` → `RequestContext`），均为 owner 私有哈希表，非 FIFO。
- 五队列是**逻辑划分**，不是五个线程或跨连接共享实例；每连接独立实例，内部为固定容量环形/双端队列（std::deque + 计数上限）。
- 与 md 的偏差仅在默认执行位置：md 建议 `completion_q` 交给调用线程/回调执行器；本 MVP 默认复用 owner 在非 CQ-poll 阶段 drain，并支持注入独立回调执行器（避免新增默认线程）。

### D3. owner 主循环与唤醒

```text
while (!stop):
    poll_cq_and_dispatch(cq_budget)        // 先判 wc.status 再按 opcode 分派
    drain_done_queue(done_budget)          // 业务结果 → 推进 RESPONSE_READY/WAIT_SEND
    drain_submit_queue(submit_budget)      // 新 RPC/WRITE → 分配状态/入 pending_wr_q 或投递
    replenish_recv_buffers(recv_budget)    // 补足 RQ 至预投递数量（≤ max_recv_wr）
    flush_pending_wr(send_budget)          // 有 credit 时批量 post，处理 bad_wr 前缀
    check_timeouts_and_connections()       // 到期 RPC 逻辑失败、连接失败传播
    drain_completion_queue(callback_budget)// 非 CQ-poll 栈内执行 done/controller 更新
```

- 每阶段有独立预算（默认：CQ 32、done 16、submit 16、recv 8、wr 16、callback 16；均为常量，不做运行时调优）。
- 空闲等待：平台后端提供 `WaitForWork(timeout)`，内部同时等待 `ibv_comp_channel` fd 与连接唤醒 fd（eventfd/pipe）。进入阻塞前执行 **arm/recheck**：先 `ibv_req_notify_cq`（或等价的"通知已布防"标志），再检查队列/停止标志，仍有工作则不阻塞；唤醒后 `ibv_get_cq_event` → `ibv_ack_cq_events` → 重新布防 → poll。任何入队/关闭操作都要 `Notify()` 唤醒 owner。
- `ibv_get_cq_event` 返回 EINTR 等需重试；stop 时通过唤醒 fd 或关闭事件通道打断等待。

### D4. 线程所有权与锁设计（本 feature 的锁计划）

**无锁（owner 独占，仅 owner 线程可访问）**：连接状态、`sq_available`/`rq_available`/`read_outstanding`、`inflight_wr`、`inflight_rpc`、`pending_wr_q`、QP/CQ/PD/MR 句柄操作、WR 提交与回收。

**有锁（跨线程边界）**：

| 共享点 | 生产/消费 | 同步原语 | 持锁范围与规则 |
|---|---|---|---|
| `submit_q` | 任意线程 → owner | `std::mutex` + `Notify()` | 持锁只做容量检查、移动入队、计数；满则立即返回 false；**不**在锁内投递 WR、不调业务 |
| `ready_q` | owner → 业务执行器 | 注入执行器内部队列 / `mutex+cv` | owner 入队前确认 `done_q`/响应容量已预留；满则本轮停止生产 |
| `done_q` | 业务 → owner | `std::mutex` + `Notify()` | 持锁只入队；业务线程不得在此持锁调用 `done->Run()` |
| `completion_q` | owner → 回调阶段/执行器 | `std::mutex`（+注入执行器） | 满则延后从 `inflight_rpc` 转出，不丢 RPC |
| `RdmaConnection::pending_rpcs_` | 调用线程插入；owner/`OnRpcResponse` 取出 | 既有 `pending_mutex_` | 持锁仅查找/插入/erase；`FailPendingRpc`/`done->Run()` 必须在锁外执行 |
| `RdmaServer::in_flight_` / `idle_cv_` | 业务/owner 增减；`Stop()` 等待 | 既有 `mutex_` + `idle_cv_` | 保持不变；`Stop()` 先断连并失败请求，再等待 `in_flight_==0` |
| 跨线程对象存活 | 多线程 | `std::shared_ptr` 引用计数 | completion 回调、业务闭包、队列项各自持 `shared_ptr`；最后一个引用释放即析构 |

**锁顺序与禁令**：

1. **队列 mutex 是叶子锁**：持有任何队列锁时，禁止调用平台后端、业务代码、`done->Run()`、`controller->SetFailed()`、`Notify()` 之外的外部逻辑。
2. **禁止嵌套**：`pending_mutex_` 与队列 mutex、`RdmaServer::mutex_` 与队列 mutex 不得同时持有；需要两步时先释放前者再取后者。
3. **回调无锁**：所有 `done->Run()` 与 `controller` 更新在无锁上下文执行（`completion_q` 的消费侧）。
4. **重入安全**：若 `Close()` 在 owner 线程的回调中被调用，`Close()` 只置停止标志并失败 pending，不 `join` 自身；`join` 由外部调用者完成。owner 线程退出前确保 `completion_q` 已处理完或已转交。
5. **发布语义**：跨线程数据经队列 mutex 或 `release/acquire` 原子标志发布，不依赖引用计数替代 happens-before。
6. **不持锁做 I/O 等待**：任何 `ibv_poll_cq`/`ibv_post_*`/`poll` 都不在锁内。

### D5. 请求状态机

客户端（每个 `RequestContext`，`inflight_rpc` 索引）：

```text
SUBMITTED --(取到 SQ credit 并 post SEND 成功)--> WAIT_SEND --> WAIT_RESPONSE --> COMPLETED
     |                                               |                |
     +-- 资源/提交失败 ----------> FAILED <----------+----------------+
```

- `CallMethod()` 只做序列化 + `RegisterPendingRpc` + 入 `submit_q` 后返回；未连接/队列满在入队前直接失败（`done` 一次）。
- SEND 完成只表示请求字节已发出；响应 RECV 才推进到 `COMPLETED`，经 `completion_q` 更新 controller 并 `done->Run()`。

服务端（md §8）：

```text
WAIT_RESOURCE --> WAIT_READ --(READ 完成)--> READY --> PROCESSING --> RESPONSE_READY --> WAIT_WRITE --> WAIT_SEND --> FINISHED
       |                                                      ^
       +---(小包/无输入数据)-----------------------------------+
任意活动状态 --> FAILED / DRAINING
```

- `READY` 在进入 `ready_q` 时置位；`PROCESSING` 由业务执行器取走；业务结果经 `done_q` 返回后 `RESPONSE_READY`；需要 RDMA WRITE 的响应先 `WAIT_WRITE` 再 `WAIT_SEND`；否则直接 `WAIT_SEND`。
- `FAILED` 仅代表逻辑失败；物理资源（MR/buffer/WrContext/业务引用）在所有在途 WR 完成且业务引用归零后才释放（`DRAINING`）。

### D6. WrContext 与 inflight_wr

- 每个 WR 分配一个堆上 `WrContext { Type type; uint64_t request_id; uint32_t slot_id; RequestContext* owner; uint32_t connection_generation; }`，`wr_id` 直接存放其指针，不做位打包、不建 operation registry。
- `WrContext` 由 `inflight_wr` 持有唯一所有权；CQE 处理（成功或失败）时从表移除并释放；连接清理时对残留 WR 先等待 flush completion 再释放。
- 每个请求记录 `outstanding_wr`（已 post 未完成）与 `expected_wr`（须完成的总数）；仅当 `outstanding_wr == 0 且 completed == expected` 才推进状态。

### D7. 流控、批量 post 与 bad_wr

- `sq_available` 初值 = QP `max_send_wr` 的可用上限；每次 post 减 1，SEND/READ/WRITE 的 completion（含失败/flush）归还 1。
- `read_outstanding` 上限 = `min(qp max_rd_atomic, 配置上限)`；仅 RDMA READ 消耗，READ completion 归还。
- `rq_available` = 已投递未完成的 RECV WR 数；`replenish_recv_buffers` 在低于低水位（预投递数量的一半）时补足到预投递数量。
- `flush_pending_wr` 按 FCFS 从 `pending_wr_q` 取可投递项并组批 `ibv_post_send`；返回失败时用 `bad_wr` 区分已提交前缀与未提交后缀：前缀照常等待 completion 并按计数回收，后缀保留在队列/标记失败，**禁止整批重试**。
- 队列容量为已接收任务预留完成路径容量：`ready_q` 入队前确认 `done_q` 有空位；`completion_q` 满时 RPC 仍保留在 `inflight_rpc` 等下一轮转出。

### D8. RECV buffer 生命周期

- 每连接固定 `kRecvBufferCount`（默认 8）× `kRecvBufferSize`（默认 64 KiB，需覆盖最大控制帧，如 `GetSlotPoolResponse` 1024 槽位；可按配置调大）的已注册接收区；连接建立前预投递。
- RECV completion 后：
  - 控制路径默认**先解析/复制**到请求上下文，再立即重投递同一 buffer（不长期持有）；
  - 若某业务路径需要直接引用接收 buffer（零拷贝场景），则移交该 buffer 所有权并从未投递池中取新 buffer 补充 RQ，直到业务释放后才回池。
- RQ 永不超投；stop/关闭时先确认所有在途 RECV WR 已 flush/完成再 deregister/free 接收区。
- 帧长超过接收 buffer 时：明确失败（`RDMA control frame exceeds receive buffer`），不截断解析。

### D9. 超时与确定性清理

- 每个 RPC 记录 `deadline`（默认 5000 ms，协议/配置项，非帧字段）；`check_timeouts_and_connections` 将过期 RPC 标记 `FAILED`，从 `inflight_rpc` 转入 `completion_q`（保证回调至多一次），但**不释放**其 MR/buffer（`DRAINING` 直到 WR 完成）。
- 关闭顺序（`Close()`/`Stop()`/连接错误）：置停止标志 → 停止接收新任务（后续调用直接失败）→ `rdma_disconnect`/`rdma_destroy_qp` 触发 flush → owner 主循环处理完 flush CQE → 失败剩余 pending RPC（`done` 一次）→ join owner → 销毁 CQ/comp channel/PD/MR → 销毁 CM id/event channel。
- 重复 `Close()` 幂等（`closed_` 原子交换）；服务端 `Stop()` 幂等且可重复调用。

### D10. 真实 Linux 后端（T005）

- 客户端 CM：`rdma_create_event_channel` → `rdma_create_id` → `rdma_resolve_addr`（等待 `ADDR_RESOLVED`）→ `rdma_resolve_route`（等待 `ROUTE_RESOLVED`）→ `ibv_alloc_pd` / `ibv_create_comp_channel` / `ibv_create_cq` / `rdma_create_qp`（RC）→ 注册并预投递 RECV → `rdma_connect`（等待 `ESTABLISHED`）。
- 服务端：`rdma_create_event_channel` → `rdma_create_id` → `rdma_bind_addr` → `rdma_listen` → 事件循环处理 `CONNECT_REQUEST`（建每连接 PD/CQ/QP + 预投递 RECV → `rdma_accept`）与 `ESTABLISHED`/`DISCONNECTED`。
- `bound_address()`：监听后取实际绑定地址格式化。IPv4 为 `host:port`；IPv6 为 `[host]:port`，客户端 `Connect` 解析时剥离方括号（`LoopbackPair` 的 `rfind(':')` 切分对 IPv4 成立）。
- verbs 资源：PD/CQ/comp channel/RC QP/接收 MR；每个连接一个 CQ（不共享）。
- completion 通道由平台后端实现 `WaitForWork` 封装（`poll` 同时等 CM fd、comp channel fd、唤醒 fd）。
- `rdma_transport_backend.h` 的接口由 `rdma_transport_linux.cpp`（ON）与 `rdma_transport.cpp`（OFF）实现；OFF 的工厂返回明确 unavailable 错误，不引用 verbs 头。
- `QueryRdmaBackendInfo()` 在 ON 下保持 `kind=kLinuxVerbs, available=true, backend_name="librdmacm+libibverbs"`，detail 文案更新为已实现（去掉"not implemented yet"）。

### D11. 服务端多连接与每连接资源

- `RdmaServer` 对每个 accepted connection 建立独立 `ConnectionOwner`；仍只持有一个 `google::protobuf::Service*`、无 service registry / 多 service 分发。
- 每连接资源（Pull 用的 `StorageRdmaReadBackend`、Push 用的 `ClientSlotPool`）的解析：在 `RdmaRpcController` 上增补只读的 `connection_context()`（由 `RdmaServer` 在构造 `ServerRpcContext` 时设置），`StorageRdmaService` 在构造参数为空时从 controller 取用当前连接上下文；构造参数非空时保持既有行为（测试替身可用）。
- 业务执行器注入：`RdmaServer` 增补可选 `SetBusinessExecutor(std::function<void(std::function<void()>)>)`；未设置时由 owner 在 `ready_q` 独立阶段调用 `Service::CallMethod()`（与 011 现状兼容）；设置后由注入执行器执行（`storage_node_app` 可接入既有 `BoundedStorageExecutor`）。
- 客户端 `RdmaConnection` 增补可选 `SetCallbackExecutor`（同签名）；未设置时由 owner 的 `drain_completion_queue` 阶段执行。

### D12. 与 011 既有接口/测试的兼容

- 保留 `RdmaConnection::SubmitFramedRequest` / `SubmitWrite` 与 `RdmaServer::SubmitFramedResponse` 作为 `protected virtual` 钩子；默认实现委托流水线，测试子类（`InProcessConnection` / `InProcessServer` / `PushWriteConnection`）的 override 继续生效，不改变既有测试。
- `RdmaConnection::OnRpcResponse`、`RdmaServer::OnRpcRequest` 保持 public 与既有语义（供测试直接调用）。
- `RdmaConnection::CallMethod` 的失败路径、controller 文案与 `done` 恰好一次行为不变；新增失败原因（队列满/连接关闭/资源不足）只影响未连接或真实后端路径。
- `RdmaServer::Start("", "0")`、`bound_address()` 的 `host:port` 约定与 `LoopbackPair` 兼容。
- 不修改 `proto/rdma.proto` 字节格式与字段编号；如确需新增配置字段，只走常量/构造参数，不新增协议消息。

### D13. 文档与 AGENTS 范围修订

- 更新 `modules/rdma/AGENTS.md` 第 6、13 条与结构说明：明确本 feature 授权单连接 owner 逻辑流水线（五队列、inflight 索引、阶段循环、超时检查、`rdma_pipeline.*`）；保留对跨连接共享 CQ runtime、全局 request manager、通用 task scheduler、优先级队列、独立 timeout wheel 线程、自动重连、operation registry、WR-id bit packing、SPDK/FastBlock poller 的禁止。
- 更新 `modules/rdma/module-notes.md`：补流水线拓扑、锁表、队列/索引表、状态机、RECV buffer 池、真实后端、`RdmaRpcController` 连接上下文与配置默认值。
- 更新 `specs/011-rdma-fast-path/tasks.md` 的 T005 状态说明（在本 feature 验证通过后回填"由 015 完成"）。

### D14. 三层重传与精确 WR 账本（参考 fastblock_rdma_retry_reliability.md §4–§5）

错误恢复分三层，互不替代：

| 层 | 范围 | 本项目做法 |
|---|---|---|
| L1 RC RNIC | 链路丢包/重复/硬件重试 | 交给 RNIC；不因一次丢包重发 RPC；`RETRY_EXC`/`RNR_RETRY_EXC` 视为连接级失败，进入 drain |
| L2 本地 WR 部分提交 | `ibv_post_send` 返回 `ENOMEM`/`EAGAIN` 或 `bad_wr` | 只补提交未被接受的**后缀**；已接受前缀不再重投，等待其 completion 退休 |
| L3 RPC/业务重试 | 超时、显式可重试错误 | 不自动重连、不自动重放；本 feature 只做 attempt 终态（失败/成功），回退由既有 `StorageTransferAttemptState` 决定 |

精确账本（修正 D7 的"每次 post 减 1"粗略说法）：

```text
TxBatch { wrs[]; next_unposted; accepted; completed; retired; }
submit_suffix(batch):
    if next_unposted == wrs.size(): return AllPosted
    begin = next_unposted
    end   = min(wrs.size(), begin + sq_available)      // 只取可用 credit 的范围
    if begin == end: return WaitCredit
    head = build_range(wrs, begin, end)                // 只链接 [begin,end)，不修改已 post 的 WR
    rc = ibv_post_send(qp, head, &bad)
    accepted_end = (rc == 0) ? end : index_of(wrs, begin, end, bad)
    if accepted_end == INVALID: drain("post state unknown"); return Fatal   // bad 不在本批链表：绝不能整批重试
    sq_available -= (accepted_end - begin)             // 只按真正被接受的 WR 扣减
    next_unposted = accepted_end
    if rc != 0 && rc != ENOMEM && rc != EAGAIN: drain("post failed"); return Fatal
    return next_unposted == wrs.size() ? AllPosted : WaitCredit
```

- WR 只构造一次，链内节点地址稳定；重试不改写已被 RNIC 使用的 WR/SGE 内容。
- 每个成功提交的 WR 进入 `inflight_wr` 并在 completion 时 `retired++`、`sq_available++`（READ 另归还 `read_outstanding`）。
- `accepted == wrs.size()` 只代表本地 provider 接受，不代表对端收到或 RPC 完成；请求推进仍须等 completion 与响应。
- 错误分类（不得一刀切）：
  - 预分配/MR 注册失败、超过系统/池上限（`too_large`）：直接失败，不进入后缀重试；
  - `ENOMEM`/`EAGAIN`：保留批次在 `pending_wr_q`，等 credit（退避/预算），下轮从 `next_unposted` 续投；
  - 其它 post 错误、`bad_wr` 无法定位：连接进入 drain（不重试）；
  - WC 失败：归还 credit、标记对应请求失败；`RETRY_EXC`/`RNR_RETRY_EXC` 等连接级 WC 触发连接 drain。
- 本 feature 全部发送 WR 使用 `IBV_SEND_SIGNALED`；不做选择性 signaling（与 md/011 约束一致）。

### D15. Attempt 键、epoch 与重复/迟到过滤（参考 §6、§8）

- 每个连接建立时分配 `connection_epoch`（单调递增的运行时代号，可复用现有 `connection_generation` 概念，不持久化）。
- 所有跨事件关联必须用完整键 `(epoch, request_id)` 匹配；禁止只用低 32 位或低位索引匹配（帧格式保持 011 的 64 位 `request_id` 不变，`epoch` 为本地状态，不写入帧）。
- 每连接维护有界 `completed_keys` 环（默认 4096）：记录已终态请求的完整键。
  - 客户端收到响应：在 `inflight_rpc` 找不到但 `completed_keys` 命中 → 丢弃；否则按未知/迟到记录诊断并丢弃（不拆连接）。
  - 服务端对重复请求（重复首帧/重复小包/重放帧）：若在 `inflight_rpc` 命中且未完成 → 按协议忽略或返回进行中（不重启业务）；若在 `completed_keys` 命中且结果仍缓存 → 返回缓存结果（`result_emitted` 语义保证不重复执行 `Service::CallMethod`）；否则明确返回过期/未知。**判定必须先于任何状态修改**（不得先累加长度/计数再检查重复）。
  - 环的 `remember` 先去重再写入；淘汰只删除被覆盖位置的旧键，避免重复键误删仍在环内的同一键。
- `request_id` 在同连接内单调递增（现有 `NextRequestId` 已保证唯一）；连接重建使用新 epoch，旧连接事件即使 `request_id` 撞车也不匹配。
- 迟到/未知事件只做计数与诊断，不触发重连，不影响其它请求。

### D16. 逻辑终态 vs 物理退休；`replied` 仲裁；MR 三类引用（参考 §8、§9）

- 每个请求有两个独立维度：
  - **终态通知**（对外可观察）：`done->Run()` / controller 更新，至多一次，由 `result_emitted` 原子标志仲裁（客户端）；服务端由 `replied` 标志仲裁。
  - **物理退休**（资源可释放）：所有 `WrContext` 已处理、`worker_refs == 0`、`remote_lease_refs == 0`、无队列/CQ 待处理引用。
- 服务端业务在超时之后完成：超时已发响应则迟到 done 只移出上下文不再发第二份响应；业务/请求/响应对象必须存活到 worker 归还引用（`done_q` 或 closure 的最后引用）。
- MR/缓冲区回收按三类引用计数（FR-031）：
  - `local_wr_refs`：本地已接受未退休 WR（SEND 源、READ 目标、WRITE 源、Pull 目标等）各持 1；
  - `remote_lease_refs`：已向对端公布 addr/rkey 的区间（Pull 客户端源 MR、Push Slot MR）在协议确认前持 1；Pull 源 MR 在收到最终响应后归零；Push Slot 由 Store 权威释放；
  - `worker_refs`：业务线程、`ready_q`/`done_q`/`completion_q` 项与回调持有。
  - 三者归零且无待处理 CQ 项时才 `ibv_dereg_mr`/释放；**不以固定 quarantine 时间窗作为 DMA 安全保证**；连接 drain 后若无法证明安全，该 MR 标记隔离、不参与复用（本 feature 无通用 MR 池，隔离等价于延后释放）。
- READ 数据就绪以每个 READ WR 的成功 completion 计数为准（`completed == expected`），不使用固定 tag 字节；`recv` 控制帧就绪以 `wc.byte_len` 与解析校验为准。

### D17. 控制/响应资源保留与防风暴

- 为控制面保留最小额度：`submit_q` 入口或 `pending_wr_q` 投递时区分类别（控制/响应/数据），控制与响应批次优先于数据批次的 credit 竞争；RQ 低水位补充优先服务控制帧，避免数据流量或失败重试导致 `READY`/响应/关闭控制帧饿死。
- 重试等待采用退避与总 deadline，不在每轮 poll 重复 post 同一失败批次；连续 post 失败达到阈值进入 drain 并给出明确错误。
- CQ 深度覆盖该连接可能的最大在途 CQE（含错误/flush completion，深度 ≥ `max_send_wr + max_recv_wr` 的上界或至少留有余量）。
- 不新增后台重试线程/定时轮；超时与退避在当前 owner 主循环 `check_timeouts_and_connections` 阶段处理（到期扫描），不 sleep。

## Delivery Stages

### Stage 0 — 文档与边界修订

- 落地 `modules/rdma/AGENTS.md` 与 `module-notes.md` 的修订（D13）；固定当前基线记录（T005 未实现、`CQUPT_RDMA=OFF`）。
- 验收：文档可核对；不改代码。

### Stage 1 — 真实 Linux 后端（T005 收口）

- 实现 `rdma_transport_backend.h` 接口与 `rdma_transport_linux.cpp`（CM 流程、verbs 资源、接收 MR、`WaitForWork`、`bound_address()`）。
- `RdmaConnection::Connect/SubmitFramedRequest/SubmitWrite`、`RdmaServer::Start/SubmitFramedResponse` 默认实现接到后端 + 单 owner 线程（可用最小主循环，队列后续阶段替换）。
- 验收：`CQUPT_RDMA=ON` 编译链接（无设备）；有设备/`rdma_rxe` 时 011 的 10 个硬件门控用例 PASS；`CQUPT_RDMA=OFF` 行为不变。

### Stage 2 — 流水线核心与有界队列

- 新增 `rdma_pipeline.h/.cpp`：五队列（有界）、`inflight_wr`/`inflight_rpc`、owner 主循环六阶段 + 唤醒 arm/recheck、fake 后端接口。
- 把默认 `SubmitFramedRequest/SubmitWrite/SubmitFramedResponse` 切换为入队路径；服务端/客户端路径在 fake 后端上跑通 `Probe` 往返。
- 验收：新增 fake 后端流水线测试（无硬件）：有界拒绝、阶段顺序、唤醒不丢、RECV 低水位补充。

### Stage 3 — 状态机、流控、重传/去重、超时与 teardown

- 状态机迁移、多 WR 计数、SQ/READ credit 与 `pending_wr_q`、精确 WR 账本（`next_unposted`/`accepted`/`completed`）、批量 post + `bad_wr` 前缀、错误分类、超时逻辑失败 + 延迟释放、Close/Stop 幂等与重入。
- epoch + 完整键过滤、每连接 `completed_keys` 环、重复请求不二次业务、迟到响应不二次回调、`replied`/`result_emitted` 仲裁、MR 三类引用（`local_wr_refs`/`remote_lease_refs`/`worker_refs`）。
- 验收：fake 后端测试覆盖 FR-008/009/010/013/014/015/025~FR-033 的每条验收场景与 SC-007 故障注入矩阵；011 既有契约测试（OFF 与 ON 非硬件）仍 PASS。

### Stage 4 — 业务/回调分离与真实 Pull/Push 接线

- `RdmaServer::SetBusinessExecutor`、`RdmaConnection::SetCallbackExecutor`；`RdmaRpcController` 连接上下文；`ready_q`/`done_q`/`completion_q` 接通 `StorageRdmaService`。
- 实现真实 `StorageRdmaReadBackend`（基于连接上下文注册目标 MR、投递 READ、completion 回调）与 Push 所需的服务端连接操作；`storage_node_app` 装配（可注入既有执行器）。
- 验收：fake 后端验证业务线程与 owner 分离、`done->Run()` 不在 `ibv_poll_cq` 调用栈；有设备时 Pull/Push 端到端 durable 用例；无设备时记录为待环境验证项（如实标注，不算通过）。

## Validation Strategy

| Stage | 聚焦证据 | 运行方式 |
|---|---|---|
| 0 | 文档/范围修订可核对 | 人工核对 `modules/rdma/AGENTS.md`、`module-notes.md` |
| 1 | `CQUPT_RDMA=ON` 编译链接；OFF 行为；硬件 10 用例 | `cmake --build ... --target rdma_transport_contract_test` + `env -u HTTP_PROXY ... ./tests/rdma_transport_contract_test`（设备可用时） |
| 2 | fake 后端：队列满、阶段顺序、唤醒、RECV 补充 | 新增 `tests/rdma_pipeline_transport_test.cpp`（或并入 `rdma_transport_contract_test.cpp`） |
| 3 | 状态机、精确 WR 账本/`bad_wr`、错误分类、epoch/去重、`replied` 仲裁、MR 三类引用、超时延迟释放、Close/Stop | 同上（fake 后端可确定性注入，含 SC-007 故障注入矩阵） |
| 4 | 业务/回调分离、真实 Pull/Push | fake 测试 + 设备环境硬件用例；`CQUPT_RDMA=OFF` 全量 `ctest` 回归 |

- 测试入口：`tests/CMakeLists.txt` 既有 `rdma_transport_contract_test` + 新增流水线测试 target（若新文件）。
- 通过只报 PASS + 耗时；失败只报失败摘要、关键断言、分类、最后 50 行与完整日志路径（`tmp/test-logs/`）。
- 不把硬件 skip 计为通过；在阶段验收中分别记录"已运行通过"与"环境缺失待验证"。

## Constitution Check — Post-Design Re-check

- **授权边界**: 本 feature 明确新增的平台无关文件仅两个（`rdma_pipeline.h/.cpp`）与接口头 `rdma_transport_backend.h`；既有文件改动集中在内部接线与向后兼容增补（业务/回调 executor、controller 连接上下文）。不修改 `proto/` 帧格式与公共存储 API。
- **未越界项**：仍保持 1 connection = 1 RC QP = 1 owner；无共享 CQ runtime、无全局 request manager、无 task scheduler、无 timeout wheel 线程、无自动重连。
- **可核对不变量**：`CallMethod` 立即返回；`done` 恰好一次；持锁不回调；`pending_rpcs_`/队列容量有界；durable 仍由 `ChunkStore::WriteChunk()`。
- **剩余风险**：无 RDMA 设备的本地开发环境只能验证编译链接与 fake 后端测试；真实 CM/verbs 行为需硬件或 `rdma_rxe` 验证（已在 tasks 标注）。
- **模板差异**：`AGENTS.md` 的 SPECKIT 上下文指针由 `specs/014-data-raft/plan.md` 更新为 `specs/015-rdma-pipeline/plan.md`。

## Project Structure Changes

```text
modules/rdma/
├── rdma_transport_backend.h        # 新增（平台后端接口）
├── rdma_pipeline.h/.cpp            # 新增（平台无关流水线核心）
├── rdma_transport_linux.cpp        # T005：真实 CM/verbs
├── rdma_transport.cpp              # OFF 后端（unavailable）
├── rdma_connection.h/.cpp          # 默认提交路径接流水线；可选回调执行器
├── rdma_server.h/.cpp              # 默认响应路径接流水线；业务执行器；接受连接 owner
├── rdma_rpc_controller.h/.cpp      # 增补连接上下文访问
├── rdma_memory_region.*            # 不变（MR 注册语义不变；三类引用计数在 pipeline 层）
└── rdma_slot_pool.*                # 不变
modules/store/node/storage_rdma_service.*  # 真实 ReadBackend 接入 + controller 取连接资源
apps/storage_node_app.cpp           # 装配业务执行器 / 连接资源（最小改动）
proto/rdma.proto                    # 不改帧格式
tests/rdma_transport_contract_test.cpp    # 既有契约保持；硬件门控用例
tests/rdma_pipeline_transport_test.cpp    # 新增（或并入既有契约测试文件）
CMakeLists.txt                      # 源列表增删（ON/OFF）
tests/CMakeLists.txt                # 如新增测试文件则加 target
modules/rdma/AGENTS.md + module-notes.md  # 范围修订与结构说明
specs/011-rdma-fast-path/tasks.md   # T005 状态回填（本 feature 完成后）
AGENTS.md                           # SPECKIT 上下文指向 015 plan
```

## Complexity Tracking

| Violation / Divergence | Why Needed | Simpler Alternative Rejected Because |
|---|---|---|
| 放宽 `modules/rdma/AGENTS.md` 的"禁止超范围设施"约束（有限授权单连接五队列/状态机/超时检查） | 用户明确要求按 `rdma_pipeline_design.md` 流水线化；无队列/流控/状态机无法支持多 WR 并发与慢业务隔离 | 只补 T005 的最小同步 + CQ 线程会让业务与回调阻塞 CQ，无法满足流水线目标与 md 的核心思想 |
| 新增 `rdma_pipeline.h/.cpp` 与 `rdma_transport_backend.h` | 平台无关核心需可被 fake 后端在无硬件环境测试，且满足"平台代码集中在 `rdma_transport_linux.cpp`" | 把流水线塞进 `rdma_transport_linux.cpp` 会使核心与 verbs 头强耦合，无硬件无法编译/测试 |
| `RdmaServer` 增补可选业务执行器 / `RdmaConnection` 增补可选回调执行器 | 业务与用户回调不得在 owner/CQ 路径执行；需可注入现有执行器而不新建通用线程池 | 只能默认在 owner 内联执行会使 `ChunkStore::WriteChunk()` 等慢操作阻塞 CQ，违背 md §4 |
| `RdmaRpcController` 增补连接上下文 | 单 `Service*` 模型下需要每连接的 ReadBackend/SlotPool，不引入 service registry/factory | 每连接创建 service 实例需要工厂/注册机制，违 011 单 service 约束；全局共享资源会破坏 per-client 隔离 |
| 新增 `TxBatch` 账本、`completed_keys` 环与 MR 三类引用计数 | 错误恢复必须避免重投已接受 WR、重复执行业务、提前回收仍被 DMA 访问的 MR | 仅靠整批重试/单桶延迟释放会出现 credit 失真与 use-after-free；固定 quarantine 时间窗不能证明 DMA 安全 |
