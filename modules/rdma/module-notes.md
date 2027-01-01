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
├── rdma_memory_region.h/.cpp
└── rdma_slot_pool.h/.cpp
```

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

## 构建、配置与当前实现状态

- 构建开关：`-DCQUPT_RDMA=ON/OFF`（默认 `OFF`）。`OFF` 使用显式 unavailable backend，不依赖 RDMA 库；`ON` 直接链接 `ibverbs`/`rdmacm`，缺库时配置/编译/链接显式失败，不静默降级。
- 相关目标：`rdma_proto`、`rdma_core`、`rdma_transport_contract_test`；`storage_node_app` 与 `storage_client` 链接 `rdma_core`，Raft core 不引入 RDMA 依赖。
- 客户端配置键（`storage_client` 的 `store` 段）：`rdma_preferred`（bool，默认 false）与 `rdma_port_offset`（uint16，范围 0..65535，越界拒绝）。
- endpoint 规则（临时 MVP）：RDMA endpoint = 现有 gRPC data endpoint 的 host + 配置端口偏移；支持 `host:port`、IPv4、方括号 IPv6；无法解析的目标地址或端口越界时跳过 RDMA 直接回退 gRPC，不修改 View/Metadata/Raft 契约，也不做动态发现。
- 当前实现状态（2027-01-01）：Stage 0/2/3/4/5 已完成并通过契约测试；`modules/rdma/rdma_transport_linux.cpp`（T005：真实 `librdmacm`/`libibverbs` 连接、CQ 线程与 SEND/RECV 生命周期）仍为占位，默认 `CQUPT_RDMA=OFF` 构建下 `storage_client` 在 `rdma_preferred=true` 时以空 preferred 传输按 `not_started` 显式回退 gRPC；真实硬件 smoke 与 `CQUPT_RDMA=ON` 运行待 T005 后补。

## 与其他模块的边界

- Storage 适配（descriptor → 写请求、调用 `ChunkStore::WriteChunk()`）在 `modules/store/node/storage_rdma_service.*`，不在本模块。
- `storage_node_app` 直接链接 `rdma_core` 承载 server/adapter 路径；`storage_client` 链接 `rdma_core` 承载 client 路径；Raft core 不引入 RDMA 依赖。
- endpoint 规则：MVP 由现有 host + 配置端口偏移推导，不改动 View、Metadata、Raft 契约。
