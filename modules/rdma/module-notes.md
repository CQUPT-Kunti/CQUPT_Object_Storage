# RDMA 模块说明

## 模块职责

`modules/rdma/` 是 011 阶段的 RDMA Fast Path 通用传输模块，负责：

- 基于 `librdmacm` + `libibverbs` 的 Client / Server 连接生命周期
- 实现 `google::protobuf::RpcChannel` 的异步控制通道
- 同一 RC QP 上的 SEND/RECV、RDMA READ、RDMA WRITE、READY/COMMIT
- 按需注册的临时 `RdmaMemoryRegion` 与 per-client `SlotPool`

本模块不负责 chunk 持久化、identity/checksum/conflict 判定、metadata/Raft/View；这些仍由现有组件与 Store 适配层负责。

## 文件布局（与 plan 一致）

```text
modules/rdma/
├── AGENTS.md
├── module-notes.md
├── rdma_connection.h/.cpp
├── rdma_server.h/.cpp
├── rdma_transport.h/.cpp
├── rdma_transport_linux.cpp
├── rdma_transport_backend.h      # 015：平台后端接口
├── rdma_pipeline.h/.cpp          # 015：平台无关流水线核心（接口骨架）
├── rdma_memory_region.h/.cpp
└── rdma_slot_pool.h/.cpp
```

> 标注"015"的文件属于 `specs/015-rdma-pipeline` 的实现范围：Phase 2 已落地 `rdma_transport_backend.h` 与 `rdma_pipeline.h/.cpp` 接口骨架，owner 主循环与平台实现随后续阶段补齐。

## 核心类及职责

```text
RdmaConnection
    Client 连接、异步 RpcChannel

RdmaServer
    Server 监听和接受连接

RdmaServerConnection
    服务端连接和异步 completion

RdmaMemoryRegion
    临时 MR 注册与释放

RdmaSlotPool
    Store 为每个 Client 分配的 SlotPool

RemoteSlotMap
    Client 缓存属于自己的远端 Slot
```

- `RdmaConnection`：Client 侧连接与异步 `RpcChannel`。`CallMethod()` 分配 `request_id`、序列化请求、登记 `PendingRpc`、投递 SEND 后立即返回；CQ completion 按 `request_id` 匹配响应、解析、更新 controller、移除 pending，并执行 `done` 恰好一次。
- `RdmaServer`：Server 监听/accept 边界，只持有恰好一个 `google::protobuf::Service*`；按 descriptor 查找方法，不引入 service registry、插件机制或通用异步 dispatcher。
- `RdmaServerConnection`：服务端每个 accepted connection 的连接上下文（随 `rdma_server.h/.cpp` 落地），复用与 Client 相同的单 CQ completion-thread 模式；负责 RECV、请求解析、`ServerRpcContext` 与响应 SEND 的资源生命周期。`Service::CallMethod()` 返回不代表 RPC 完成，只有 service closure 被调用后才序列化并投递响应。
- `RdmaMemoryRegion`：按需 `malloc → ibv_reg_mr → post WR → ibv_dereg_mr → free` 的临时 MR 包装；无通用 pool/cache/reuse。
- `RdmaSlotPool`：Store 为单个 Client connection 创建、注册并独占的固定有界 slot 池；slot 状态为 `FREE → WRITING → READY → FLUSHING → FREE`，带 pool/slot generation。
- `RemoteSlotMap`：Client 侧只镜像自己从 Store 获得的 slot 描述（`slot_id`、`remote_addr`、`rkey`、`capacity`、`generation`、`state` 及 pool/connection generation）；不发起 per-chunk 所有权请求，Store 始终是权威。
- `rdma_transport.h/.cpp/.linux`：平台边界。Linux 提供 CM/verbs 实现；其他平台提供 portable unavailable backend。

## 异步 RPC 流程

```text
Protobuf Stub
    ↓
RdmaConnection::CallMethod()
    ↓
Serialize + post SEND
    ↓
立即返回
    ↓
CQ completion thread
    ↓
匹配 request_id
    ↓
Parse Response
    ↓
done->Run()
```

- 每个 WR 使用 lifetime-safe `WrContext { type, request_id, slot_id }`，通过 `wr_id` 区分 SEND/RECV/READ/WRITE，不做 bit packing。
- 请求 SEND buffer 存活到 SEND completion；调用方保证 `controller`、`response`、`done` 存活到异步完成。
- 连接关闭时停止并 join completion thread，确定性地失败/完成剩余 pending RPC 并释放资源。

## Pull 模式

```text
Client 注册 MR
    ↓
发送 addr/rkey
    ↓
Store RDMA READ
    ↓
ChunkStore::WriteChunk()
    ↓
durable ACK
```

- Client 按需注册源 MR，发控制请求（identity、checksum、length、addr/rkey、generation）。
- Server 按需注册目标 MR，投递 RDMA READ 后从业务方法返回；READ completion 后才校验并交给 Store 适配层。
- 响应 closure 只在 durable 结果产生后投递；Client 收到最终响应后才可释放源 MR。

## Push 模式

```text
Store 为 Client 分配 SlotPool
    ↓
Client 获取自己的 RemoteSlotMap
    ↓
RDMA WRITE
    ↓
WRITE completion
    ↓
同一 RC QP 发送 READY
    ↓
Store WriteChunk
    ↓
durable ACK
```

- Store 在连接初始化/建池时把属于该连接的 slot descriptors 返回给 Client。
- Client 只从自己的 `RemoteSlotMap` 选择本地 `FREE` slot 并标记 `WRITING`，投递 RDMA WRITE 后返回。
- WRITE completion 回调在同一 RC QP 上投递 READY/COMMIT；Store 校验 connection/pool/slot generation，经 `ChunkStore::WriteChunk()` 持久化后才 ACK，并仅在可安全复用时把 slot 还原为 `FREE`。
- WRITE completion 与 READY 都不是 durable 成功。

## 异步回调与生命周期规则

- `CallMethod()` 只负责分配 `request_id`、序列化、登记 `PendingRpc`、投递 SEND 并立即返回；业务线程不等待网络响应。
- 每个连接一个普通 CQ completion 线程；响应按 `request_id` 在互斥保护的 pending map 中匹配，解析后更新 `RpcController`、移除 pending，并调用 `done->Run()` 恰好一次（响应与关闭竞争时也只能一次）。
- 调用方必须保证 `controller`、`response`、`done` 存活到异步完成；请求 SEND buffer 存活到 SEND completion；`WrContext` 存活到其 CQE 被处理。
- 服务端 `Service::CallMethod()` 返回不代表 RPC 完成；只有 service closure 运行后才序列化并投递响应，请求/响应/上下文存活到 closure 运行。
- 关闭连接时停止并 join completion thread，确定性失败/完成剩余 pending RPC 并释放连接资源；不在业务线程阻塞等待 CQ。

## 内存生命周期

按需分配/注册、用完释放：

- 控制请求/响应等普通 scratch buffer 使用 `RdmaMemoryRegion`：`malloc → ibv_reg_mr → post WR → ibv_dereg_mr → free`，从对应 SEND completion 或最终响应清理路径释放。
- Pull 的 Client 源 MR 存活到最终响应证明 server READ 完成；Server 目标 MR 存活到 READ completion 且 checksum/store 消费结束。
- 每个 `WrContext` 存活到其 CQE 被处理。

必须在有效期内保持注册（协议要求的两个例外）：

- 每个连接固定的一组 RECV buffer：SEND 要求预投递接收；处理完成后重投递，连接停止且确认无未完成 RECV WR 后才释放。
- Push SlotPool 的 MR：在对外发布的 `addr/rkey` descriptor 有效期间保持注册，属于协议状态而非通用内存池。

除上述例外，不存在通用 `RdmaMemoryPool`、buffer cache、可复用 MR allocator 或动态扩容。

## 客户端 RemoteSlotMap 约束

- `RemoteSlotMap` 每个实例绑定一个 `client_id`，只接受该 Client 当前被分配的池；拒绝其他 Client 或无归属的池。
- 有界：最多 `kMaxRemoteSlotMapNodes = 64` 个 StorageNode，单池最多 `kMaxRemoteSlotMapSlotsPerPool = 1024` 个槽位（`ClientSlotPool::Create` 同样拦截超限）。
- 校验：池非空、槽位 `slot_id` 唯一、`capacity > 0`、`generation == pool_generation`、状态合法。
- 同 connection/pool generation 重发：描述符一致时保留本地槽位状态（不会把 `WRITING` 覆盖回 `FREE`）；同世代内 `rkey/addr/capacity` 或槽位集合变化立即拒绝并使缓存失效。
- 新连接或新池世代替换旧缓存；迟到的旧世代响应被拒绝，不覆盖新缓存。
- 失效后通过 `SetPoolFetcher` + `EnsurePool` 按需重新拉取分配池；池有效时不再触发 RPC。`InvalidateSlot` 处理服务端显式拒绝单个槽位，清空后整池失效。
- `ValidateGenerations` 保持只读校验；Store 的 per-client SlotPool 始终是池创建/销毁/MR/世代权威。

## RDMA 完成与持久化完成的边界

- CQ completion（SEND/RECV/READ/WRITE）只代表**传输完成**；WRITE completion 和随后的 READY/COMMIT 都不等于 durable 成功。
- durable 成功只在 `ChunkStore::WriteChunk()` 返回持久化成功并收到 Store 的 durable ACK 后才成立；在此之前 slot 不得复用，`CommitObject` 可见性边界不变。
- Preferred RDMA 仅在 `not_started` / `rejected_before_transfer` 回退 gRPC；`remote_state_uncertain`、`failed`、`durable_success` 直接返回，禁止盲目回退。
- 读路径不启用 RDMA，始终走 gRPC fallback。

## 015 流水线设计（规划先落结构，实现阶段补证据）

> 本节对应 `specs/015-rdma-pipeline/`（`spec.md`、`plan.md`、`contracts/pipeline-and-locks.md`、`contracts/retry-and-dedup.md`）。Phase 2/3 已落地接口骨架与真实 Linux 后端首版；完整六阶段主循环、五队列状态机与重传/去重仍属后续实现目标。

### 拓扑与线程

- 每连接一个 owner 线程；1 Client–StorageNode = 1 `RdmaConnection` = 1 RC QP = 1 owner。服务端每个 accepted connection 一个 owner；不跨连接共享 CQ。
- owner 独占状态（连接状态、`sq_available`/`rq_available`/`read_outstanding`、`inflight_wr`/`inflight_rpc`、`pending_wr_q`、QP/CQ/PD/MR 调用）不加锁；跨线程只经有界队列 mutex + 唤醒。

### 五类逻辑队列与索引表

| 队列 | 生产者 → 消费者 | 默认容量 | 满时 |
|---|---|---|---|
| `submit_q` | 调用线程 → owner | 256 | 入口拒绝（controller 失败、`done` 一次） |
| `pending_wr_q` | owner → owner | 受请求上限约束 | —（等 SQ/READ credit） |
| `ready_q` | owner → 业务执行器 | 64 | owner 停止本轮生产 |
| `done_q` | 业务 → owner | 64 | 入 `ready_q` 前预留容量，不丢结果 |
| `completion_q` | owner → 回调阶段/执行器 | 256 | 保留在 `inflight_rpc` 下轮转出 |

- 索引表：`inflight_wr`（`wr_id`/`WrContext*`）、`inflight_rpc`（`(epoch, request_id)` → `RequestContext`）；均非 FIFO，owner 私有。
- 完成键环：每连接 `completed_keys`（默认 4096，FIFO 覆盖）用于迟到响应/重复请求过滤。

### owner 主循环（带每阶段预算）

```text
poll_cq_and_dispatch → drain_done_queue → drain_submit_queue → replenish_recv_buffers
→ flush_pending_wr → check_timeouts_and_connections → drain_completion_queue
```

- 空闲等待 `WaitForWork(timeout)`（completion channel fd + 唤醒 fd 的 poll）；阻塞前 arm/recheck 防丢唤醒。
- `done->Run()`/controller 更新不在 `ibv_poll_cq` 栈内执行。

### 状态机

- 客户端：`SUBMITTED → WAIT_SEND → WAIT_RESPONSE → COMPLETED`；任意 → `FAILED → DRAINING → (释放)`。
- 服务端：`WAIT_RESOURCE → WAIT_READ → READY` 或 `WAIT_RESOURCE → READY`；`READY → PROCESSING → RESPONSE_READY → WAIT_WRITE → WAIT_SEND → FINISHED`（无 WRITE 时 `RESPONSE_READY → WAIT_SEND`）；任意活动 → `FAILED → DRAINING`。
- 逻辑终态（`result_emitted`/`replied` 仲裁，`done`/响应至多一次）与物理退休（WR 全退休、引用归零）分离。

### 锁规则（详见 plan D4）

1. 队列 mutex 是叶子锁：持锁不调用平台 I/O、业务、`done->Run()`、`SetFailed()`。
2. `pending_mutex_` 与队列锁、`RdmaServer::mutex_` 与队列锁不嵌套。
3. 回调无锁执行；`Close()` 在 owner 回调内重入时不 `join` 自身。
4. 跨线程发布用队列 mutex 或 release/acquire 原子标志。

### RECV buffer 生命周期

- 每连接固定 8 × 64 KiB（默认，可配置）已注册接收区，建连前预投递；低于低水位（4）时在 `replenish_recv_buffers` 补足。
- 控制帧默认复制后重投递同一 buffer；业务直接引用时移交所有权并从空余池补新 buffer；超长帧明确失败，不截断解析。
- 停止时确认无在途 RECV WR 后才 deregister/free。

### 重传/去重/资源退休要点

- 三层恢复：RC 丢包由 RNIC；本地 post 失败只补 `bad_wr` 之后的后缀并按实际接受数记 credit；RPC/业务不自动重放。
- `ENOMEM`/`EAGAIN` 续投；`too_large`/预分配失败立即失败；`bad_wr` 无法定位或连接级 WC 进入 drain。
- 重复请求/迟到响应/旧 epoch 事件按 `(epoch, request_id)` 与 `completed_keys` 过滤；查重先于任何状态修改。
- MR/缓冲区按 `local_wr_refs`/`remote_lease_refs`/`worker_refs` 三类引用归零才释放；不用固定 quarantine 时间当安全保证；READ 就绪只认 CQE 计数（不用固定 tag）。

### 默认参数（可调，非协议）

| 参数 | 默认 |
|---|---|
| RECV 预投递数 / 单块大小 / 低水位 | 8 / 64 KiB / 4 |
| RPC 超时 | 5000 ms |
| `submit_q` / `ready_q` / `done_q` / `completion_q` | 256 / 64 / 64 / 256 |
| 完成键环容量 | 4096 |
| CQ poll / post 批量 | 32 / 16 |
| 连续 post 失败阈值 | 8 |

## 构建、配置与当前实现状态

- 构建开关：`-DCQUPT_RDMA=ON/OFF`（默认 `OFF`）。`OFF` 使用显式 unavailable backend，不依赖 RDMA 库；`ON` 直接链接 `ibverbs`/`rdmacm`，缺库时配置/编译/链接显式失败，不静默降级。
- 相关目标：`rdma_proto`、`rdma_core`、`rdma_transport_contract_test`；`storage_node_app` 与 `storage_client` 链接 `rdma_core`，Raft core 不引入 RDMA 依赖。
- 客户端配置键（`storage_client` 的 `store` 段）：`rdma_preferred`（bool，默认 false）与 `rdma_port_offset`（uint16，范围 0..65535，越界拒绝）。
- endpoint 规则（临时 MVP）：RDMA endpoint = 现有 gRPC data endpoint 的 host + 配置端口偏移；支持 `host:port`、IPv4、方括号 IPv6；无法解析的目标地址或端口越界时跳过 RDMA 直接回退 gRPC，不修改 View/Metadata/Raft 契约，也不做动态发现。
- 当前实现状态（2027-01-02 复核）：011 的 Stage 0/2/3/4/5 已完成并通过契约测试；015 Phase 3 已落地真实 `librdmacm`/`libibverbs` 后端（客户端/服务端 CM、PD/CQ/comp channel/RC QP/MR、SEND/RECV/READ/WRITE 批量 post 与 `bad_wr` 前缀结果、comp channel + eventfd 的 `poll` 多路复用、`RdmaConnection` 与每连接 `ConnectionOwner` 线程、`RdmaServer` listener + 每 accepted connection owner）。无 RDMA 设备环境下 10 个硬件门控用例仍为"待环境验证"；`CQUPT_RDMA=OFF` 保持显式 unavailable 与 gRPC 回退。
- 015 流水线进度：Phase 1（文档与边界）、Phase 2（接口与骨架）、Phase 3（US1 真实 Linux 后端，T009–T017）已按 `specs/015-rdma-pipeline/tasks.md` 完成；owner 主循环目前为首版最小路径（poll CQ → dispatch → drain submit → replenish RECV），六阶段完整主循环、五队列状态机与超时/重传仍在后续 Phase 4–6。
- 验证证据（2027-01-02，无 RDMA 设备）：`CQUPT_RDMA=OFF` 下 `rdma_pipeline_transport_test` 7/7 PASS（`tmp/test-logs/rdma-015-phase3-pipeline.log`）、`rdma_transport_contract_test` 139 PASS / 24 SKIP / 0 FAIL（`tmp/test-logs/rdma-015-phase3-contract.log`）；`CQUPT_RDMA=ON` 构建（独立目录 `/media/yangjilei/Elements/yjl/CQUPT_Raft-on`）通过，`rdma_pipeline_transport_test` 7/7 PASS（`tmp/test-logs/rdma-015-phase3-on-pipeline.log`）、`rdma_transport_contract_test` 138 PASS / 28 SKIP（含 10 个硬件门控）/ 0 FAIL（`tmp/test-logs/rdma-015-phase3-on-contract.log`）。
- 基线证据（2027-01-02，`CQUPT_RDMA=OFF`，无 RDMA 设备）：`rdma_transport_contract_test` 163 项，139 PASS / 24 SKIP（硬件门控与待 T005/T012/T013 用例）/ 0 FAIL，日志 `tmp/test-logs/rdma-015-phase1-baseline.log`。

## 与其他模块的边界

- Storage 适配（descriptor → 写请求、调用 `ChunkStore::WriteChunk()`）在 `modules/store/node/storage_rdma_service.*`，不在本模块。
- `storage_node_app` 直接链接 `rdma_core` 承载 server/adapter 路径；`storage_client` 链接 `rdma_core` 承载 client 路径；Raft core 不引入 RDMA 依赖。
- endpoint 规则：MVP 由现有 host + 配置端口偏移推导，不改动 View、Metadata、Raft 契约。
