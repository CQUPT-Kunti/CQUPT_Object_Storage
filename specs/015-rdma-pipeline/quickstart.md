# Quickstart: 015 RDMA 流水线开发与验证

本文件说明如何在当前仓库构建、运行既有契约测试与新增流水线测试；仅用于开发/评审，不改变业务代码。构建目录固定为 `/media/yangjilei/Elements/yjl/CQUPT_Raft`（系统盘空间有限，禁止在源码目录 `build/`）；构建与测试统一低并发并移除代理环境（代理会让 loopback gRPC 抖动）。

```bash
BUILD_DIR=/media/yangjilei/Elements/yjl/CQUPT_Raft
export TMPDIR=$BUILD_DIR/tmp
```

## 当前状态（规划完成时）

- 本 feature 只产出文档（`specs/015-rdma-pipeline/`），代码尚未实现。
- `CQUPT_RDMA=OFF` 为当前构建默认配置；`modules/rdma/rdma_transport_linux.cpp`（T005）仍为占位。
- 本机无 RDMA 设备（`/sys/class/infiniband` 为空），硬件门控测试会 skip。

## 构建（OFF，默认）

```bash
cmake --preset debug-ninja-low-parallel -DCQUPT_RDMA=OFF
TMPDIR=$BUILD_DIR/tmp taskset -c 0-3 cmake --build --preset debug-ninja-low-parallel --parallel 4 \
  --target rdma_transport_contract_test
```

预期：OFF 不依赖 `ibverbs`/`rdmacm`；`QueryRdmaBackendInfo()` 返回 `available=false`、`backend_name="unavailable"`。

## 构建（ON，真实 Linux 后端）

```bash
cmake --preset debug-ninja-low-parallel -DCQUPT_RDMA=ON
TMPDIR=$BUILD_DIR/tmp taskset -c 0-3 cmake --build --preset debug-ninja-low-parallel --parallel 4 \
  --target rdma_transport_contract_test
```

预期：直接链接 `ibverbs` 与 `rdmacm`（缺库时 configure/compile/link 明确失败，不静默降级）；无设备也可编译链接。实现完成后 `QueryRdmaBackendInfo()` 返回 `kind=kLinuxVerbs`、`available=true`、`backend_name="librdmacm+libibverbs"`。

## 运行既有契约测试

```bash
env -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy \
  TMPDIR=$BUILD_DIR/tmp taskset -c 0-3 \
  "$BUILD_DIR/tests/rdma_transport_contract_test" --gtest_color=no \
  > tmp/test-logs/rdma-contract.log 2>&1
```

或：

```bash
env -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy \
  ctest --test-dir "$BUILD_DIR" -R '^rdma_transport_contract$' --output-on-failure
```

- 无 RDMA 设备时，10 个 `HasRdmaDevice()` 门控用例会 `GTEST_SKIP`，属预期；不算通过。
- 有设备（或加载 `rdma_rxe` soft-RoCE）时它们是真实后端证据。

## 运行新增流水线测试（实现后）

新增 fake 后端测试（无硬件可跑，建议独立文件以避免改动既有契约测试）：

```bash
env -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy \
  "$BUILD_DIR/tests/rdma_pipeline_transport_test" --gtest_color=no \
  > tmp/test-logs/rdma-pipeline.log 2>&1
```

覆盖项（对应 spec 的 SC-003）：

- `submit_q` 满拒绝（`CallMethod` 立即失败、`done` 一次、队列不增长）
- `pending_wr_q` 等待与 credit 归还后投递
- 批量 post `bad_wr` 前缀保留、后缀不整批重试
- 多 WR 计数（N-1 完成不推进）
- 客户端/服务端状态机迁移
- 超时后逻辑失败但 MR/buffer 延迟到 WR 完成后释放
- `Close()`/`Stop()` 幂等、回调重入不死锁、`done` 恰好一次
- 业务执行器与回调执行器：`done->Run()` 不在 `ibv_poll_cq` 调用栈内

## 硬件验证（设备可用时）

1. 确认设备存在：`ls /sys/class/infiniband` 非空；`/dev/infiniband` 存在。
2. 以 `CQUPT_RDMA=ON` 构建 `rdma_transport_contract_test` 与 `rdma_pipeline_transport_test`。
3. 运行 `rdma_transport_contract_test`：10 个硬件门控用例应 PASS（不 skip）。
4. 单节点 smoke：启动 `storage_node_app`（RDMA 端口）、`storage_client` 以 `store.rdma_preferred=true` 上传，确认 `CallMethod` 先于响应返回、CQ 线程驱动回调、Pull/Push 走真实 READ/WRITE、drain 后临时 MR 释放、客户端只在 durable ACK 后记录成功。
5. 无设备时在 `tasks.md` 对应任务与 `specs/011-rdma-fast-path/tasks.md` 中如实标注"待环境验证"，不得标为通过。

## 全量回归（OFF）

```bash
mkdir -p tmp/test-logs
env -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy \
  CTEST_PARALLEL_LEVEL=1 ctest --test-dir "$BUILD_DIR" --output-on-failure -j 1 \
  > tmp/test-logs/rdma-pipeline-full-ctest.log 2>&1
```

通过只报 PASS + 总耗时；失败按根 `AGENTS.md` 规则输出失败摘要、关键断言、失败分类、最后 50 行与完整日志路径。

## 关键参数与默认值（实现后可调，非协议）

| 参数 | 默认 | 说明 |
|---|---|---|
| 每连接 RECV buffer 数 | 8 | 预投递数量，受 `max_recv_wr` 限制 |
| 每 RECV buffer 大小 | 64 KiB | 需覆盖最大控制帧（如 `GetSlotPoolResponse` 1024 槽） |
| RQ 低水位 | 4 | 低于该值在 `replenish_recv_buffers` 补足 |
| RPC 超时 | 5000 ms | 可配置；到期逻辑失败、延迟释放 |
| `submit_q` 容量 | 256 | 满则入口拒绝 |
| `ready_q` / `done_q` 容量 | 64 / 64 | `done_q` 必须在 `ready_q` 入队前预留 |
| `completion_q` 容量 | 256 | 满则留 `inflight_rpc` 下轮转出 |
| CQ poll 批量 | 32 | `ibv_poll_cq` 批量 |
| post 批量 | 16 | `flush_pending_wr` 批量 |
| 完成键环容量 | 4096 | 每连接 `completed_keys`（最近终态键，去重/迟到过滤） |
| 连续 post 失败阈值 | 8 | 超过则连接进入 drain，不无限重试 |

## 重传/去重/故障注入（SC-007）

新增契约 `contracts/retry-and-dedup.md`；对应 fake 后端用例应能确定性注入以下场景（无硬件）：

| 场景 | 注入方式 | 期望 |
|---|---|---|
| 部分提交 `bad_wr` 前缀续投 | fake 后端对 5 WR 批次依次返回 `bad_wr=idx2`、`bad_wr=idx4` | 每 WR 只被接受一次（提交起点 0→2→4），credit 无泄漏 |
| `bad_wr` 指向 0 | 第一次 post 返回错误且 `bad_wr`=首节点 | 从头重试，credit 不扣减 |
| `bad_wr` 不在链表 | 返回错误且 `bad_wr` 非本批 | 连接进入 drain，不重试 |
| `ENOMEM`/`EAGAIN` | fake 返回对应错误 | 批次留在 pending，等 credit 后续投 |
| 重复首帧/重复小包 | 同 `(epoch, request_id)` 再送入一帧 | 不二次 `Service::CallMethod`；计数不重复；返回缓存或过期/未知 |
| 迟到响应 | 响应到达前令请求超时 | `done` 不二次调用；迟到帧被 `completed_keys` 吸收 |
| 迟到业务 done | 业务回调在超时/stop 之后才到达 | 不发送第二份响应；对象在引用归零后释放 |
| 旧 epoch 事件 | 用旧 `connection_generation` 构造 CQE/FINISH | 忽略，不删新请求、不释放新 MR |
| 远端 READ 未确认 | 请求超时但 `remote_lease_refs > 0` | MR 不回池、不复用 |
| 控制资源竞争 | 数据流量占满 SQ，另发控制响应 | 控制/响应预留额度可推进；无饿死 |

实现落地后这些用例放在 `tests/rdma_pipeline_transport_test.cpp`（fake 后端），运行方式见上文。
