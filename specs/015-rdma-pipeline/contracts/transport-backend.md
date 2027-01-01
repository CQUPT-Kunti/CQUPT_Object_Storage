# Contract: 平台传输后端（Linux verbs / unavailable）

本契约定义 `modules/rdma/` 的平台后端边界：`rdma_transport_backend.h` 声明接口，`rdma_transport_linux.cpp` 在 `CQUPT_RDMA=ON` 实现 Linux `librdmacm + libibverbs`，`rdma_transport.cpp` 在 OFF 或非 Linux 实现显式 unavailable。流水线核心（`rdma_pipeline.*`）只依赖本接口，不包含任何平台头文件。

## 1. 接口形状（概念契约）

```cpp
namespace rdma::detail
{
    enum class WrOp : uint8_t { kSend, kRecv, kRead, kWrite };

    struct Completion
    {
        uintptr_t wr_id = 0;            // 即 WrContext*
        int status = 0;                 // IBV_WC_SUCCESS 或失败码的抽象值
        WrOp opcode = WrOp::kSend;      // 仅 status 成功时有效
        uint32_t byte_len = 0;          // RECV 有效字节数
    };

    struct SendResult
    {
        bool ok = false;
        uint32_t posted = 0;            // 成功提交的 WR 数量（前缀）
        std::string error;              // ok=false 时的原因；含 bad_wr 位置说明
    };

    class TransportBackend
    {
    public:
        virtual ~TransportBackend() = default;
        // 连接生命周期
        virtual bool Connect(std::string host, std::string port, std::string* error) = 0;
        virtual bool Listen(std::string host, std::string port, std::string* error) = 0;
        virtual std::unique_ptr<ConnectionBackend> Accept(std::string* error) = 0;  // 或回调式
        // 每个连接：
        //   PostSend / PostRecv / PostRead / PostWrite
        //   PollCq(max, out) / NotifyCq() / WaitForWork(timeout_ms) / Notify()
        //   RegisterRegion / DeregisterRegion / Teardown
    };
}
```

> 最终函数名与参数以实现时 `rdma_transport_backend.h` 为准；本契约固定的是**职责与语义**，不是逐字签名。

## 2. Linux 后端职责（`CQUPT_RDMA=ON`）

- **`librdmacm`**：event channel / id 创建，connect/listen/accept，地址与路由解析，CM 事件与错误传播，连接断开处理。
- **`libibverbs`**：PD、CQ、comp channel、RC QP、MR、SEND / RECV / RDMA READ / RDMA WRITE / completion。
- 每连接 MUST 有一个 RC QP 和一个独立 CQ；MUST NOT 共享 CQ。
- 客户端流程：

```text
rdma_create_event_channel -> rdma_create_id
-> rdma_resolve_addr -> RDMA_CM_EVENT_ADDR_RESOLVED
-> rdma_resolve_route -> RDMA_CM_EVENT_ROUTE_RESOLVED
-> ibv_alloc_pd / ibv_create_comp_channel / ibv_create_cq / rdma_create_qp
-> 注册并预投递固定 RECV buffer
-> rdma_connect -> RDMA_CM_EVENT_ESTABLISHED
```

- 服务端流程：

```text
rdma_create_event_channel -> rdma_create_id -> rdma_bind_addr -> rdma_listen
-> RDMA_CM_EVENT_CONNECT_REQUEST
   -> 每连接上下文：PD / comp channel / CQ / RC QP / 接收区 + 预投递 RECV
   -> rdma_accept -> RDMA_CM_EVENT_ESTABLISHED
-> RDMA_CM_EVENT_DISCONNECTED / DEVICE_REMOVAL / 错误事件 -> 通知 owner 失败
```

- `bound_address()` MUST 在 `rdma_listen` 后返回实际绑定地址：IPv4 为 `host:port`；IPv6 为 `[host]:port`（客户端解析支持方括号）。
- `WaitForWork(timeout_ms)` MUST 用 `poll` 等多路复用同时等待 completion channel fd 与唤醒 fd；`Notify()` 写入唤醒 fd。`NotifyCq()` 对应 `ibv_req_notify_cq(cq, 0)`。
- `PollCq` MUST 返回 `wc.status`、`wc.opcode`、`wc.wr_id`、`wc.byte_len`；失败 CQE 不得让上层读取未定义字段。
- `PostSend`/`PostRead`/`PostWrite` 批量提交时 MUST 报告成功前缀（`bad_wr`），语义见 `pipeline-and-locks.md` §5。
- `RegisterRegion`/`DeregisterRegion` 只做 `ibv_reg_mr`/`ibv_dereg_mr`（`RdmaMemoryRegion` 包装保留）。
- `Teardown` 顺序 MUST 安全：qp → cq → comp channel → pd → mr/接收区 → cm id / event channel；调用前 owner 已停止 poll。

## 3. Unavailable 后端（`CQUPT_RDMA=OFF` 或非 Linux）

- `QueryRdmaBackendInfo()` MUST 返回 `available == false`、`kind == kUnavailable`、`backend_name == "unavailable"`、非空 `detail`。
- 后端工厂 MUST 返回 nullptr 或返回一个所有操作都失败并给出明确错误（`RDMA support is disabled (CQUPT_RDMA=OFF)` 等）的对象。
- MUST NOT 引用 `<infiniband/verbs.h>` / `<rdma/rdma_cma.h>`；OFF 构建不链接 `ibverbs`/`rdmacm`。
- `RdmaConnection::Connect`、`RdmaServer::Start` 在 OFF 下 MUST 快速失败且不崩溃；`CallMethod` 的既有失败语义不变。

## 4. 失败语义

| 场景 | 必须行为 |
|---|---|
| CM 事件超时/对端拒绝/路由失败 | 返回明确错误文本；清理已分配 verbs 资源；不留下半初始化连接 |
| `ibv_post_*` 返回错误 | 返回成功前缀 + `bad_wr` 说明；未提交部分不重试整批 |
| CQE 状态非成功 | 走失败路径：归还 credit、标记对应请求失败、释放 `WrContext`；不读取未定义 opcode |
| `ibv_reg_mr` 失败 | 明确错误；不登记到已注册列表；`RdmaMemoryRegion` 状态保持 `ALLOCATED` |
| `WaitForWork` 被 `Notify()` 唤醒 | 返回"有工作"并可立即检查队列/停止标志 |
| 对端断开 | 通知 owner 进入失败收尾；所有在途请求失败（`done` 一次） |

## 5. 兼容性约束

- `rdma_transport.h` 的 `QueryRdmaBackendInfo()` 签名与语义保持不变；`RdmaBackendKind::kLinuxVerbs` 在 ON 构建返回 `available == true`。
- `rdma_transport_linux.cpp` 与 `rdma_transport.cpp` 二选一进入 `rdma_core`（root `CMakeLists.txt` ON/OFF 分支），不得同时编译。
- `rdma_transport_backend.h` 只声明接口/结构，不含平台实现；流水线核心可独立编译并链接 fake 后端测试。
