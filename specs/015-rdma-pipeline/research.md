# Research and Settled Decisions: RDMA 跨线程异步流水线传输

本文件记录在阅读 `/home/yangjilei/下载/rdma_pipeline_design.md`、`specs/011-rdma-fast-path/*`、`modules/rdma/*` 与现有代码后确定的设计取舍。所有"代码事实"均来自当前仓库；所有"建议/默认值"均为可调参数，不是协议语义。

## Decision 1: 单连接单 owner 内部实现逻辑流水线，不引入跨连接共享 runtime

**Decision**: 每条 RDMA 连接（Client 的 `RdmaConnection`、Server 每个 accepted connection）由一个 owner 线程运行固定阶段主循环；五类逻辑队列（`submit_q`、`pending_wr_q`、`ready_q`、`done_q`、`completion_q`）与两个索引表（`inflight_wr`、`inflight_rpc`）都是**每连接实例**，不是进程级共享结构。不做多网络 owner、不做共享 CQ、不新增通用线程池。

**Why**:
- `modules/rdma/AGENTS.md` 禁止共享 CQ runtime、request manager、通用 task scheduler、timeout wheel、通用 async runtime；但 md 的"五类是逻辑划分，不代表必须只有五个队列实例，服务端可省略 `submit_q`，客户端可省略 `completion_q`"提供了合法的单 owner 落地方式。
- 单 owner 能完整实现 md 的核心思想：提交 WR 与等待 completion 分离、网络线程不被单个请求阻塞、多请求处于不同阶段、资源不足时入等待队列而不是忙等。
- 与 011 的 `1 connection = 1 RC QP` 拓扑完全一致。

**Repository fact**: `modules/rdma/rdma_connection.cpp` 与 `rdma_server.cpp` 目前是"调用方线程直接同步进入传输方法"的结构；`OnRpcRequest` 在调用线程里直接 `service_->CallMethod()`；测试通过 `InProcessConnection`/`InProcessServer` 覆盖虚拟钩子，所以流水线必须是**默认实现内部的编排**，不能改掉这些虚函数接口。

**Rejected**: 进程级共享 CQ runtime；跨连接共享 owner 线程；引入 C++20 协程/通用 executor；为流水线单独建一个 `rdma_runtime` 线程池。

## Decision 2: 平台无关流水线核心 + 平台后端接口

**Decision**: 新增 `rdma_pipeline.h/.cpp`（平台无关：队列、索引表、状态机、credit、超时调度、主循环）与 `rdma_transport_backend.h`（平台后端接口声明）。Linux 的 `librdmacm`/`libibverbs` 实现放 `rdma_transport_linux.cpp`；`CQUPT_RDMA=OFF` 的实现放 `rdma_transport.cpp`。`rdma_pipeline.*` 不得 include `<infiniband/verbs.h>` 或 `<rdma/rdma_cma.h>`。

**Why**: 本机没有任何 RDMA 设备（`/sys/class/infiniband` 为空），如果流水线核心与 verbs 头文件耦合，就无法在不具备硬件的环境下编译测试队列、状态机、credit、`bad_wr` 和关闭语义；把平台差异收进后端接口后，可用 fake 后端做确定性测试（011 已有同风格的 `InProcess*` 假实现）。

**Repository fact**: `modules/rdma/AGENTS.md` 要求"Linux 平台代码集中在 `rdma_transport_linux.cpp`；`rdma_transport.cpp` 只提供 portable unavailable 行为"；`modules/rdma` 没有 module-local `CMakeLists.txt`，源列表在根 `CMakeLists.txt` 的 ON/OFF 两个 `add_library(rdma_core ...)` 分支中。

**Rejected**: 把流水线核心与 verbs 代码一起放进 `rdma_transport_linux.cpp`（无硬件则无法测试核心）；引入模块级 CMake。

## Decision 3: 队列语义、容量与预留

**Decision**: 五类队列均为有界结构，默认容量如下（常量，不做运行时调优）：

| 队列 | 默认容量 | 满时行为 |
|---|---|---|
| `submit_q` | 256 | 入队测失败，`CallMethod`/`PushChunk`/响应提交立即失败（controller 失败、`done` 一次） |
| `pending_wr_q` | 与 in-flight 请求上限同阶（≤ 512） | 不另设上限，由 RPC 上限与 credit 约束 |
| `ready_q` | 64 | owner 在本阶段停止生产（不阻塞 CQ 处理），下轮继续 |
| `done_q` | 64 | **预留容量**：请求进入 `ready_q` 前先确认 `done_q` 有空位，避免业务完成时无处提交 |
| `completion_q` | 256 | 满时 RPC 留在 `inflight_rpc`，下一轮再转出，不丢弃 |

**Why**: md §9 明确"ready_q、done_q、submit_q 有界；为已接收任务预留完成容量，不能因为 done_q 满而丢弃结果"。`submit_q` 是入口背压点，满了直接拒绝最符合 011 "`CallMethod()` 返回后不等待"的语义；`ready_q` 满时阻塞 owner 会让 CQ 停转，所以改为延迟生产。

**Rejected**: 无界 `std::deque`；队列满时阻塞调用线程；队列满时丢弃已接收的 `done_q` 结果。

## Decision 4: 锁设计 —— owner 独占状态无锁，跨线程仅经队列互斥与唤醒

**Decision**: 见 plan.md D4 锁表。要点：
1. owner 独占状态（credit、inflight 表、pending 队列、QP/CQ/MR 操作）完全不加锁；
2. `submit_q`/`done_q`/`completion_q` 用 `std::mutex` 保护入队/出队，节点数据移动在锁内完成，容量检查也在锁内；
3. 持有任何队列锁时禁止调用用户回调、业务代码、平台后端 I/O 与 `controller` 方法；
4. `pending_mutex_`（现有）与队列锁不嵌套；`done->Run()` 与 `controller->SetFailed()` 必须在锁外执行；
5. `Close()` 在 owner 线程回调中重入时不做 `join`（自 join 会死锁），只置停止标志，`join` 由外部调用者完成；
6. 跨线程发布使用队列 mutex 或 `std::atomic` 的 release/acquire，不用引用计数替代 happens-before（md §4）。

**Why**: 011 已经因为"调用方线程插入 pending、完成路径删除并回调"需要 `pending_mutex_`；流水线增加了跨线程队列，若不固定锁层级就会死锁（例如 owner 持 `pending_mutex_` 调 `done->Run()`，而回调里再次 `CallMethod`）。md §4 也把"不在 CQ poller 中执行耗时业务或用户回调"列为硬约束。

**Rejected**: 单把大锁保护整个连接（持锁做 I/O，拖慢所有操作且阻塞回调）；无锁 MPSC 环形队列（实现与验证成本高，当前目标是正确性）。

## Decision 5: 状态机沿用 md 状态名，但不改变对外 RPC 语义

**Decision**: `RequestContext` 采用 md §8 的状态集合；客户端状态为 `SUBMITTED → WAIT_SEND → WAIT_RESPONSE → COMPLETED`（失败为 `FAILED`，需要等待资源释放时为 `DRAINING`）。`PendingRpc` 的对外行为（`pending_rpc_count()`、`done` 一次、响应解析）保持不变。

**Why**: 状态机让"逻辑失败"与"物理可回收"分离，是超时/断连安全回收的前提。状态只在 `modules/rdma/` 内部可见，不进入 Proto，不影响 `RemoteSlotMap`/回退矩阵。

**Mapping**:
- `PendingRpc` = 客户端 `RequestContext` 的对外投影（`request_id`、controller、response、done）。
- `ServerRpcContext` = 服务端 `RequestContext` 的对外投影（已有字段）。

**Rejected**: 把状态写入协议帧（会改变帧格式语义，违反约束）。

## Decision 6: RECV buffer 生命周期：默认复制后重投递，零拷贝引用需移交所有权

**Decision**: 连接建立前预注册固定数量接收 buffer（默认 8 × 64 KiB）并全部投递；RECV CQE 处理时，控制帧默认复制进 `RequestContext` 后立即重投递同一 buffer；若业务路径需要直接引用接收内存，则把该 buffer 移交给请求上下文并从空余列表取一块新的补充投递，待业务释放再回池。控制帧超过 buffer 大小直接报错，不截断解析。

**Why**: md §7 专门说明"业务线程直接引用接收 buffer 时不能立即 repost，否则 RNIC 可能覆盖业务正在读取的数据"；011 也把固定 RECV buffer 列为协议资源例外。`GetSlotPoolResponse` 最多 1024 个槽位描述，64 KiB 足够覆盖（可按配置调大）。

**Rejected**: 接收 buffer 直接交给业务并立刻 repost（竞争覆盖）；为接收数据建通用内存池。

## Decision 7: 超时只做逻辑失败，物理释放延迟到 WR 完成且业务引用归零

**Decision**: 请求超时（默认 5000 ms，可由配置/构造参数覆盖）时，`check_timeouts_and_connections` 把 RPC 标为 `FAILED` 并转入 `completion_q` 触发 `done`（至多一次），但其 MR/buffer/WrContext 保留在 `DRAINING`，直到对应 WR 收到 completion（成功或 flush）且业务引用计数为 0 才释放。

**Why**: md §10 明确"已经提交的 WR 可能仍在访问 MR，不能直接 free 或 deregister"；011 的 `RdmaMemoryRegion` 生命周期同样要求"最后一次使用完成后再释放"。

**Rejected**: 超时即释放 MR；超时后重发请求（会改变幂等/回退语义）。

## Decision 8: 唤醒机制 = completion channel + poll 多路复用 + arm/recheck

**Decision**: owner 空闲时通过平台后端 `WaitForWork(timeout_ms)` 阻塞；Linux 实现用 `poll` 同时等待 `ibv_comp_channel->fd`、CM 事件通道 fd（若同线程/同后端需要）与一个连接唤醒 fd（eventfd 或 pipe）。阻塞前先 `ibv_req_notify_cq` 并重查队列/停止标志（arm/recheck），避免"检查完队列为空、事件又在 arm 前到达"的丢唤醒。所有入队与 `Close()` 都调用 `Notify()` 写唤醒 fd。

**Why**: md §5 "空闲时可使用 completion channel 和线程唤醒机制，注意 arm/recheck 防止丢失唤醒"。011 要求普通 `std::thread` completion，`ibv_get_cq_event` 阻塞等待无法感知新入队与停止。

**Rejected**: 纯 `ibv_get_cq_event` 阻塞（无法唤醒入队/停止）；短超时忙轮询（浪费 CPU，违反 md）。

## Decision 9: 与 011 既有接口/测试兼容

**Decision**:
- 保留 `RdmaConnection::SubmitFramedRequest`、`SubmitWrite` 与 `RdmaServer::SubmitFramedResponse` 为 `protected virtual`；默认实现入流水线，测试子类的 override 继续生效。
- `RdmaConnection::OnRpcResponse`、`RdmaServer::OnRpcRequest` 保持 `public` 与现有语义（测试直接调用）。
- `RdmaServer::Start("", "0")` 与 `bound_address()` 返回 `host:port` 的约定保持（`LoopbackPair` 用 `rfind(':')` 切分）。
- 新增能力以向后兼容方式增补：`RdmaServer::SetBusinessExecutor(...)`、`RdmaConnection::SetCallbackExecutor(...)`、`RdmaRpcController` 连接上下文访问器；不设置时行为与 011 一致。

**Repository fact**: `tests/rdma_transport_contract_test.cpp` 大量用例通过继承并 override 上述虚函数构造进程内往返；修改签名或语义会破坏这些用例（且规则禁止削弱测试）。

**Rejected**: 把提交方法改为非虚；把 `OnRpcResponse` 改为异步完成（会破坏 `InProcessConnection` 的同步断言）。

## Decision 10: 每连接资源的解析用 `RdmaRpcController` 连接上下文，而不是 service factory

**Decision**: 在 `RdmaRpcController` 上增加只读的 `ConnectionContext* connection_context()`（由 `RdmaServer` 在构造 `ServerRpcContext` 时写入当前连接上下文）。`StorageRdmaService` 在构造参数 `read_backend`/`slot_pool` 为空时从 controller 取用当前连接对应的资源；构造参数非空时保持既有行为（测试替身不受影响）。

**Why**: 011 固定 `RdmaServer` 只持有一个 `google::protobuf::Service*`，禁止 service registry/插件机制；而 SlotPool 与 `StorageRdmaReadBackend` 是**每 Client 连接**的资源（011 合同要求每 Client 独立 SlotPool）。`StorageRdmaService::Pull/PushReady` 的签名已经带 `RpcController*`，是天然且不新增 public API 的传递点。`storage_node_app` 当前以 `nullptr` 构造 `StorageRdmaService`，正好用此路径接入真实资源。

**Rejected**: 每连接创建独立的 `StorageRdmaService`（需要工厂/注册机制，违反 011 单 service 约束）；全局共享 `ClientSlotPool`/单个 ReadBackend（违反 per-client 隔离与 generation 校验）。

## Decision 11: 验证阶梯 —— fake 后端覆盖核心，硬件门控覆盖真实后端

**Decision**:
- 无硬件（本机）用 fake 后端/假传输验证：队列有界、阶段顺序、唤醒、状态机、credit、`bad_wr` 前缀、多 WR 计数、超时延迟释放、Close/Stop 幂等、`done` 一次。
- 硬件门控（`HasRdmaDevice()`）用例沿用 011 的 10 个契约用例并新增流水线用例；`CQUPT_RDMA=ON` 必须能编译链接（无设备）。
- `CQUPT_RDMA=OFF` 下既有测试全量回归通过。

**Why**: 011 的硬件用例在无设备时直接 skip，无法作为日常门禁；把核心逻辑放到 fake 后端之上才能持续验证。但 fake 不能替代真实 `librdmacm`/`libibverbs` 行为验证，所以硬件证据单列，且不能把 skip 当通过。

**Rejected**: 只依赖硬件门控测试；在测试里 mock `ibv_*` 符号（比 fake 后端接口更脆弱，且不验证真实调用顺序缺陷）。

## Decision 12: 重传分层与精确 WR 账本（来自 fastblock_rdma_retry_reliability.md）

**Decision**: 明确三层恢复，互不混用：L1 RC 链路丢包由 RNIC 处理；L2 本地 `ibv_post_send` 失败只补提交 `bad_wr` 之后的后缀；L3 RPC 超时/失败只是 attempt 终态，不自动重放。引入 `TxBatch` 精确账本（`next_unposted`/`accepted`/`completed`/`retired`），credit 只按 provider 实际接受数扣减，completion 按退休数归还。

**Why**: 源码分析指出两个真实风险：① 整批失败就重试会重复提交已被接受的前缀（重复 SEND/READ 甚至错位）；② 按 `n_wrs` 而非实际接受数记账会让 credit 失真。`ibv_post_send(3)` 的 `bad_wr` 语义正好给出"已接受前缀 / 未接受后缀"的边界。另外该文档的"建议实现"指出 WR 构造一次后不移动，SGE/next 指针保持稳定——重试只重建待提交后缀的链接，不改写已被 RNIC 使用的 WR/MR 内容。

**事实核对（本项目）**: 当前 `RdmaConnection::SubmitWrite` 单 WR 无批量，`RdmaServer::SubmitFramedResponse` 单帧单 SEND；流水线把"批量"引入后才会出现部分提交。当前 `RdmaMemoryRegion` 在 post 之后不迁移语义，`RdmaSlotPool` 由 Store 持有 MR。

**Rejected**: 整批重试（会重复提交已接受前缀）；失败即整批丢回队列；把 `accepted == wrs.size()` 当作 Request 完成；按 `n_wrs` 扣 credit。

## Decision 13: epoch + 完整键 + 完成键环做迟到/重复过滤

**Decision**: 每连接建立时分配 `connection_epoch`（运行时代号）；所有跨事件关联使用完整键 `(epoch, request_id)`，不引入低 32 位/位域匹配（保持 011 的 64 位 `request_id` 帧格式不变，epoch 只在本地状态）。每连接维护有界 `completed_keys` 环（默认 4096）判断迟到/重复。重复帧的判定必须先于任何状态修改（不得先累加长度/计数再查重）。

**Why**: 源码分析显示 Fastblock 的 ring/位图在"重复首片/重复小包"和"先累加再查重"上存在可被利用的缺口；本项目的 `RdmaConnection::OnRpcResponse` 目前对未知 `request_id` 直接忽略（`TakePendingRpc` 失败即返回），但没有 epoch 概念，也没有"最近完成键"来区分迟到响应与未知帧。补 epoch 后，即便连接重建后 `request_id` 从 1 重来，旧连接事件也不会误配。

**事实核对**: `PendingRpc` 在 `pending_rpcs_` 中按 `request_id` 匹配；`RdmaServer::OnRpcRequest` 目前对重复 `request_id` 没有检测（直接新建 `ServerRpcContext` 并调用业务）。本 feature 需增加服务端在 `inflight_rpc`/`completed_keys` 的命中处理（返回缓存/忽略/进行中，不得二次 `CallMethod`）。011 的 `OnRpcRequest` 面对 in-process 测试直接调用，未传 epoch；兼容做法：in-process 路径 epoch 固定为本连接默认值，测试不受影响。

**Rejected**: 只按低位索引匹配；无界完成集合；发现重复就关闭连接；为了去重而改动 `rdma.proto` 字段（不必要，key 由本地状态补充）。

## Decision 14: 逻辑终态与物理退休分离；MR 三类引用

**Decision**: 终态通知（`done`/controller / 服务端响应）由 `result_emitted`/`replied` 仲裁，至多一次；物理退休（WR 全部完成、`worker_refs==0`、`remote_lease_refs==0`、队列/CQ 无引用）独立判断。MR/缓冲区回收以 `local_wr_refs` + `remote_lease_refs` + `worker_refs` 三类计数归零为准；不用固定 quarantine 时间窗充当 DMA 栅栏；无法证明安全时隔离不重用。

**Why**: 源码分析指出"超时回调完毕只是逻辑结束，原 QP 可能尚有 WR、对端仍在 READ 暴露 MR"，并给出 Fastblock 中 `enqueue_reply` 提前 `forget_rpc_task`、deregister 前未等远端 finish 的风险示例；同时其 `timeout_inflight_task` 保留原 task 到 `handle_rpc_done` 并靠 `replied` 防二次响应，是值得借鉴的"逻辑完成与生命周期分离"。

**事实核对**:
- 现有 `StorageRdmaService` 已有 `PullContext`/`PushContext` 与 `finished` 原子标志，`done` 调用后释放对象；本 feature 的 `replied` 语义需要在超时/迟到路径上也成立（超时由 owner 发起，业务 `done` 经 `done_q` 迟到）。
- 现有 `RdmaConnection::PushChunk` 的 WRITE completion 回调直接调 `CallMethod` 发 READY；流水线后该回调改由 owner 在 CQE 处理中触发，仍同一 RC QP。
- `RdmaMemoryRegion` 的 `Release()` 目前只看自身状态；本 feature 不改其状态机，引用计数在 pipeline 侧维护（`MrLease`）。

**Rejected**: 超时即释放 MR；固定 1 秒 quarantine 当安全保证；由业务线程直接释放仍被硬件访问的 MR；把 `replied` 放业务侧（会与 owner 的超时竞争）。

## Decision 15: 错误分类、控制资源保留与防风暴

**Decision**:
- 错误分类：预分配/MR 注册失败、`too_large` → 立即失败，不重试；post `ENOMEM`/`EAGAIN` → 保留批次等 credit（从 `next_unposted` 续投）；其它 post 错误或 `bad_wr` 无法定位 → 连接 drain；WC `RETRY_EXC`/`RNR_RETRY_EXC` 等 → 连接级失败，停止提交、进入收尾。
- 为控制/响应帧保留最小 SQ 与 RQ 额度；数据批次与失败重试不得耗尽控制资源。
- 重试等待有退避与总 deadline；不在每轮 poll 重复 post 同一失败批次；不新增后台重试线程（本 feature 不自动重连）。
- READ 就绪以每个 READ WR 的 completion 计数为准，不用固定 tag 作为数据就绪/释放依据；成功/失败 WC 都先检查 `status`，失败 WC 不读未定义 opcode（现有 FR-006）。

**Why**: 源码分析对照表给出"RC 瞬时丢包、ENOMEM、池不足、太多、timeout、业务超时、WC 失败、迟到/未知 key、解析/参数错误"的不同处理；并指出 SELECTIVE SIGNALING 与失败 WC 过滤的不安全做法。我们的设计已经采用"全部 signaled"与"先 status 后 opcode"，此处把错误分类和资源保留补成契约。

**事实核对**: 现有 `RdmaConnection::CallMethod` 的失败路径有"序列化失败 / request_id 耗尽 / 注册失败 / SubmitFramedRequest 失败"几类；`RdmaServer` 当前对任何请求都直接走 descriptor+prototype；`OnRpcRequest` 在 `stopped_` 时直接 return（不回响应）。本 feature 新增"队列满/资源不足/连接 drain"三类后必须保持既有行为：未连接或关闭时 `done` 立即一次。

**Rejected**: 一个 `if (error == ENOMEM) retry` 式统一处理；为每种错误都建独立重试队列；错误字符串匹配判断是否拆连接。

## Remaining Tuning Decisions

- 默认超时时间（当前建议 5000 ms）、队列容量、RECV buffer 大小与数量可在实现后按压测调整，不作为协议语义。
- 多网络 owner / 共享 CQ 属于后续 feature，不在本次范围。
- `CheckTimeouts` 的扫描粒度（每轮或周期性）与 deadline 容器形式（小根堆 vs 线性扫描有界集合）留给实现按常量规模选择，不引入独立 timeout wheel 线程。
