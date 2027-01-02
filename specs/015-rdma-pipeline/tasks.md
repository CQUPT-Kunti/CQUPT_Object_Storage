# Tasks: RDMA 跨线程异步流水线传输

**Input**: `specs/015-rdma-pipeline/spec.md`、`plan.md`、`research.md`、`data-model.md`、`contracts/`
**Prerequisites**: 011 的 `rdma_core` / `rdma_proto` / `rdma_transport_contract_test` 已存在（T005 未实现）
**Organization**: 按阶段与用户故事分组；每个阶段完成并验证后再进入下一阶段。`[P]` 表示不同文件、可并行。
**T005 对应**: 本 feature 的 T015–T021（Stage 1）完成 011 T005 的真实 `librdmacm`/`libibverbs` 后端；完成后回填 `specs/011-rdma-fast-path/tasks.md` 的 T005 状态。

## Format: `[ID] [P?] [Story] Description`

- 文件路径相对仓库根 `modules/` 与 `tests/`。
- 测试先行：每个阶段先写/扩展测试（可用 fake 后端）再实现。

---

## Phase 1: Setup（文档与边界）

**Purpose**: 固定基线、修订范围声明、接线文档指针

- [X] T001 记录基线：确认 `git status` 干净、当前 `CQUPT_RDMA=OFF` 构建与 `rdma_transport_contract` 通过；记录 T005 未实现与无 RDMA 设备事实（不改代码）
- [X] T002 修订 `modules/rdma/AGENTS.md`：按 plan D13 授权单连接 owner 逻辑流水线（五队列/inflight 索引/阶段循环/超时检查/`rdma_pipeline.*`），保留跨连接共享 CQ、全局 request manager、task scheduler、timeout wheel 线程、自动重连、operation registry、WR-id bit packing、SPDK/FastBlock poller 的禁止条款
- [X] T003 [P] 更新 `AGENTS.md` 的 `<!-- SPECKIT START/END -->` 指向 `specs/015-rdma-pipeline/plan.md`；确认 `.specify/feature.json` 指向 `specs/015-rdma-pipeline`（规划阶段已写入）
- [X] T004 [P] 更新 `modules/rdma/module-notes.md`：补充流水线拓扑、五队列/索引表、锁表、状态机、RECV buffer 生命周期、配置默认值章节（结构先落，实现后补证据）

**Checkpoint**: 文档与范围授权清晰，可开始代码阶段

---

## Phase 2: Foundational（接口与骨架）

- [X] T005 新增 `rdma/rdma_transport_backend.h`：声明平台后端接口（`Connect/Listen/Accept`、`PostSend/PostRecv/PostRead/PostWrite` 带前缀结果、`PollCq`、`NotifyCq/WaitForWork/Notify`、`RegisterRegion/DeregisterRegion`、`BoundAddress`、`Teardown`）与 `Completion` 结构（不带 `WrContext` 语义，仅 `wr_id/status/opcode/byte_len`）
- [X] T006 [P] 新增 `rdma/rdma_pipeline.h`：Owner、五队列接口、`RequestContext`/`WrContext` 前置声明、状态枚举、`CreditState`、owner 主循环签名骨架（`.cpp` 后续填实现）
- [X] T007 在根 `CMakeLists.txt` 的 `rdma_core` ON/OFF 两个源列表加入 `modules/rdma/rdma_pipeline.cpp`（不改其他 target）
- [X] T008 [P] 在 `tests/rdma_pipeline_transport_test.cpp` 建立 fake 后端夹具与测试注册（`tests/CMakeLists.txt` 新增 target，label 与其他 RDMA 测试一致）

**Checkpoint**: 头文件与构建接线就绪，可并行开发后端与流水线核心

---

## Phase 3: User Story 1 — 真实 Linux 后端（T005 收口，Priority P1）

**Goal**: `CQUPT_RDMA=ON` 下真实 `librdmacm`/`libibverbs` 连接与异步 RPC 往返；10 个硬件门控契约用例可通过（有设备时）

**Independent Test**: 有设备：`rdma_transport_contract_test` 的 10 个硬件门控用例 PASS；无设备：`CQUPT_RDMA=ON` 编译链接通过 + OFF 行为不变

### Tests for User Story 1

- [X] T009 [P] [US1] 复核 `tests/rdma_transport_contract_test.cpp` 既有 10 个硬件门控用例与 `HasRdmaDevice()` 逻辑，确认无需修改即可在真实后端起效（不改断言）
- [X] T010 [P] [US1] 在 `tests/rdma_pipeline_transport_test.cpp` 添加可用 fake 验证的"连接生命周期不变量"用例骨架（`bound_address` 解析、重复 Close、关闭后调用失败）

### Implementation for User Story 1

- [X] T011 [US1] `modules/rdma/rdma_transport_linux.cpp`：实现 `rdma_transport.h`/`rdma_transport_backend.h` 的 Linux 后端客户端 CM 流程（`rdma_create_event_channel/id`、`rdma_resolve_addr` 等 `ADDR_RESOLVED`、`rdma_resolve_route` 等 `ROUTE_RESOLVED`、`rdma_connect` 等 `ESTABLISHED`，`WaitCm` 带超时/可打断）
- [X] T012 [US1] `modules/rdma/rdma_transport_linux.cpp`：实现服务端 CM（`rdma_bind_addr`、`rdma_listen`、事件循环处理 `CONNECT_REQUEST` 建每连接上下文并 `rdma_accept`、`ESTABLISHED`/`DISCONNECTED`/错误事件）、`BoundAddress()`
- [X] T013 [US1] `modules/rdma/rdma_transport_linux.cpp`：实现 verbs 资源（`ibv_alloc_pd`/`ibv_create_comp_channel`/`ibv_create_cq`/`rdma_create_qp` RC/接收 MR）、`PostSend`/`PostRecv`/`PollCq`、`NotifyCq`/`WaitForWork`/`Notify`（comp channel fd + 唤醒 fd 的 `poll` 多路复用）、`Teardown` 顺序
- [X] T014 [US1] `modules/rdma/rdma_transport.cpp`：实现 unavailable 后端对同一接口的工厂（返回明确 `"RDMA support is disabled (CQUPT_RDMA=OFF)"` 错误；`QueryRdmaBackendInfo()` 语义不变）
- [X] T015 [US1] `modules/rdma/rdma_connection.cpp`：`Connect/connected/qp_count/Close` 接后端与 owner 线程；`SubmitFramedRequest`/`SubmitWrite` 默认实现接入首版投递路径；保留 `protected virtual` 钩子与 `OnRpcResponse` public 语义
- [X] T016 [US1] `modules/rdma/rdma_server.cpp`：`Start/Stop/bound_address/SubmitFramedResponse` 接 listener 与每连接 owner；保留 `OnRpcRequest` public 语义与单 service 约束
- [X] T017 [US1] 验证：`CQUPT_RDMA=ON` 构建链接 `rdma_core`、`rdma_transport_contract_test`（无设备可编译）；`CQUPT_RDMA=OFF` 行为不变；有设备/`rdma_rxe` 时运行 10 个硬件门控用例并记录结果（无设备则标注"待环境验证"）。本轮记录：ON/OFF 构建均通过；无 RDMA 设备，10 个硬件门控用例保持"待环境验证"

**Checkpoint**: T005 真实后端可编译并在设备环境跑通 10 个用例

---

## Phase 4: User Story 2 — 有界队列与 owner 主循环（Priority P2）

**Goal**: 五队列 + `inflight_wr`/`inflight_rpc` + 六阶段主循环 + 唤醒 arm/recheck，请求可等待资源而不阻塞 owner

**Independent Test**: fake 后端测试覆盖队列有界拒绝、阶段顺序、`pending_wr_q` 等待/释放、唤醒不丢、RECV 低水位补充

### Tests for User Story 2

- [ ] T018 [P] [US2] `tests/rdma_pipeline_transport_test.cpp`：`submit_q` 满拒绝 + 队列不增长；`pending_wr_q` credit=0 等待、归还后投递；`ready_q`/`done_q` 预留不丢结果
- [ ] T019 [P] [US2] `tests/rdma_pipeline_transport_test.cpp`：主循环阶段顺序/预算（fake 后端记录调用序列）、空闲阻塞与 `Notify()` 唤醒不丢事件、RECV 低于低水位补充且不超 `max_recv_wr`

### Implementation for User Story 2

- [ ] T020 [US2] `modules/rdma/rdma_pipeline.cpp`：实现有界队列（`submit_q` MPSC、`pending_wr_q` owner 私有、`ready_q`、`done_q`、`completion_q`）与 `WrContext`/`inflight_wr`/`inflight_rpc` 管理
- [ ] T021 [US2] `modules/rdma/rdma_pipeline.cpp`：实现 owner 主循环六阶段（`poll_cq_and_dispatch → drain_done_queue → drain_submit_queue → replenish_recv_buffers → flush_pending_wr → check_timeouts_and_connections`）+ 预算 + `drain_completion_queue`
- [ ] T022 [US2] `modules/rdma/rdma_pipeline.cpp`：实现 CQ 分发（先 `wc.status` 后按 opcode）、credit 归还、`WaitForWork` 的 arm/recheck 循环
- [ ] T023 [US2] `modules/rdma/rdma_connection.cpp` / `rdma_server.cpp`：默认路径改为入队（`submit_q`/`pending_wr_q`/`ready_q`），保留测试 override 路径
- [ ] T024 [US2] `modules/rdma/rdma_pipeline.cpp`：实现 RECV buffer 池（预投递/低水位补充/复制或移交所有权、超长帧明确失败）

**Checkpoint**: fake 后端下 owner 主循环与队列语义全部通过

---

## Phase 5: User Story 3 — 状态机、流控与超时（Priority P3）

**Goal**: 请求状态机、多 WR 计数、`bad_wr` 前缀、超时逻辑失败与延迟释放、Close/Stop 确定性清理

**Independent Test**: fake 后端注入 credit、`bad_wr`、失败 CQE、超时、Stop/重入，验证状态迁移与回调恰好一次

### Tests for User Story 3

- [ ] T025 [P] [US3] `tests/rdma_pipeline_transport_test.cpp`：客户端/服务端状态机合法/非法迁移；多 WR 计数（N-1 完成不推进）；`bad_wr` 部分前缀成功与后缀不整批重试
- [ ] T026 [P] [US3] `tests/rdma_pipeline_transport_test.cpp`：超时后逻辑失败但 `RdmaMemoryRegion` 未提前 deregister、WR 完成后释放；失败 CQE 走错误路径；Close/Stop 幂等与回调重入不死锁；`done` 恰好一次

### Implementation for User Story 3

- [ ] T027 [US3] `modules/rdma/rdma_pipeline.cpp`：实现请求状态机与迁移校验（客户端/服务端，含 `DRAINING`）
- [ ] T028 [US3] `modules/rdma/rdma_pipeline.cpp`：实现 SQ/RQ/READ credit 管理、`pending_wr_q` 排队与批量 post、`bad_wr` 前缀/后缀处理、多 WR 计数
- [ ] T029 [US3] `modules/rdma/rdma_pipeline.cpp`：实现 deadline 扫描（`check_timeouts_and_connections`）与延迟释放；`Close()`/`Stop()`/断连的确定性清理与幂等（含 owner 线程重入不 `join` 自身）
- [ ] T030 [US3] `modules/rdma/rdma_connection.cpp` / `rdma_server.cpp`：把失败传播、Close/Stop 与 pending RPC 失败对齐 `pipeline-and-locks.md` §7；保持 `pending_rpc_count()` 与 `done` 语义

**Checkpoint**: FR-008/009/010/013/014/015 的验收场景全部由 fake 测试覆盖并通过

---

## Phase 6: User Story 4 — 业务/回调分离与真实 Pull/Push 接线（Priority P4）

**Goal**: 业务执行不阻塞 owner、`done->Run()` 不在 CQ poll 栈内；真实 `StorageRdmaReadBackend` 与 Push 路径可用

**Independent Test**: fake 测试验证业务执行器/回调执行器分离；有设备时 Pull/Push 端到端 durable 用例

### Tests for User Story 4

- [ ] T031 [P] [US4] `tests/rdma_pipeline_transport_test.cpp`：`ready_q` 交给注入执行器、慢业务不阻塞 owner 处理其他请求；`done->Run()` 不在 `ibv_poll_cq` 调用栈；`completion_q` 满时延后完成不丢 RPC
- [ ] T032 [P] [US4] `tests/rdma_transport_contract_test.cpp`（或独立测试）：`RdmaRpcController` 连接上下文可见性；`StorageRdmaService` 在 `read_backend/slot_pool` 为空时从 controller 取资源、非空时行为不变

### Implementation for User Story 4

- [ ] T033 [US4] `modules/rdma/rdma_server.h/.cpp`：新增 `SetBusinessExecutor(std::function<void(std::function<void()>)>)`；`ready_q`/`done_q` 接线（未注入时 owner 阶段执行，保持默认兼容）
- [ ] T034 [US4] `modules/rdma/rdma_connection.h/.cpp`：新增 `SetCallbackExecutor(...)`；`completion_q` 经回调阶段/执行器消费
- [ ] T035 [US4] `modules/rdma/rdma_rpc_controller.h/.cpp`：增补只读连接上下文访问 + `RdmaServer` 在构造 `ServerRpcContext` 时写入
- [ ] T036 [US4] `modules/store/node/storage_rdma_service.cpp/.h`：从 controller 解析当前连接的 `StorageRdmaReadBackend` 与 `ClientSlotPool`（构造参数非空时优先/保持原行为）
- [ ] T037 [US4] `modules/store/node/`：实现真实 `StorageRdmaReadBackend`（基于连接上下文注册目标 MR、`SubmitRead` 走同一 RC QP、completion 回调一次）并接线
- [ ] T038 [US4] `apps/storage_node_app.cpp`：装配业务执行器（可复用既有 `BoundedStorageExecutor`）与连接资源；保持 gRPC 路径不受影响
- [ ] T039 [US4] 验证 Push 真后端路径：`PushChunk` 的 `SubmitWrite` 与同连接 READY 在 fake 后端与（设备时）真实后端通过；durable ACK 仍来自 `ChunkStore::WriteChunk()`

**Checkpoint**: 业务/回调分离完成；真实 Pull/Push 在设备环境可执行，无设备时明确标注待验证

---

## Phase 7: User Story 5 — 重传与去重（Priority P5）

**Goal**: 三层恢复职责清晰；精确 WR 账本（`bad_wr` 只补后缀、credit 不泄漏）；epoch + 完整键 + 完成键环过滤重复/迟到；逻辑终态与物理退休分离；MR 三类引用归零才回收

**Independent Test**: fake 后端故障注入矩阵（`contracts/retry-and-dedup.md` §9）全部确定性通过：`bad_wr=2→4`、`bad_wr=0`、`bad_wr` 未知节点、重复帧、迟到响应、迟到 done、旧 epoch 事件、MR 引用未归零

### Tests for User Story 5

- [ ] T044 [P] [US5] `tests/rdma_pipeline_transport_test.cpp`：5 个 SEND WR 注入 `bad_wr` 下标 2 再注入下标 4 → 每 WR 仅接受一次、提交起点 0/2/4、credit 无泄漏；`bad_wr=0` 从头重试且不扣 credit；`bad_wr` 不在链表 → drain 不重试
- [ ] T045 [P] [US5] `tests/rdma_pipeline_transport_test.cpp`：READ 批量部分提交只补后缀、前缀 CQE 不丢、READ 未完成不交付业务；`ENOMEM`/`EAGAIN` 保留批次等 credit；其它 post 错误与连接级 WC 触发 drain
- [ ] T046 [P] [US5] `tests/rdma_pipeline_transport_test.cpp`：重复首帧/重复小包/重放帧不二次 `Service::CallMethod`、计数与长度不重复累加、返回缓存或明确过期/未知；迟到响应被忽略且 `done` 不多次；旧 epoch CQE/FINISH 不匹配即忽略
- [ ] T047 [P] [US5] `tests/rdma_pipeline_transport_test.cpp`：超时后迟到业务 done 不发送第二份响应且对象在引用归零后释放；MR 在 `local_wr_refs`/`remote_lease_refs`/`worker_refs` 未全零前不回收/不复用；控制/响应保留额度在数据流量下不被饿死

### Implementation for User Story 5

- [ ] T048 [US5] `modules/rdma/rdma_pipeline.cpp`：引入 `TxBatch` 账本（`next_unposted`/`accepted`/`completed`/`retired`/`category`），WR 构造一次且不移动；`submit_suffix` 只重建待提交后缀链接；按实际接受数扣减 `sq_available`/`read_outstanding`
- [ ] T049 [US5] `modules/rdma/rdma_pipeline.cpp`：实现错误分类矩阵（预分配失败/`too_large`/`ENOMEM`/`EAGAIN`/其它 post 错误/`bad_wr` 异常/连接级 WC/应用错误/超时），对接 `pending_wr_q` 与连接 drain；连续 post 失败达阈值（默认 8）进入 drain
- [ ] T050 [US5] `modules/rdma/rdma_pipeline.cpp`：连接建立分配/递增 epoch；新增 `completed_keys` 有界环（默认 4096，去重写入、FIFO 覆盖、只删被覆盖槽位）；`inflight_rpc`/`inflight_wr` 匹配使用完整 `(epoch, request_id)`；旧 epoch 事件忽略且计入诊断
- [ ] T051 [US5] `modules/rdma/rdma_pipeline.cpp`：服务端重复请求处理先查重后改状态（`inflight_rpc` 进行中 / `completed_keys` 缓存结果或过期未知）；客户端迟到响应吸收；未知事件只计诊断不拆连接
- [ ] T052 [US5] `modules/rdma/rdma_pipeline.cpp`：`result_emitted`/`replied` 终态仲裁（超时/关闭/正常完成/迟到 done 竞争只一次）；物理退休条件独立判断；`DRAINING → RETIRED`
- [ ] T053 [US5] `modules/rdma/rdma_pipeline.cpp`：`MrLease` 三类引用（`local_wr_refs`/`remote_lease_refs`/`worker_refs`）与释放判定；`QUARANTINED` 不复用；READ 就绪仅以 READ WR 成功 CQE 计数为准（禁用固定 tag 判定）
- [ ] T054 [US5] `modules/rdma/rdma_pipeline.cpp`：控制/响应类别保留最小 SQ/RQ 额度与优先级；`replenish_recv_buffers` 优先保证控制帧；CQ 深度检查覆盖在途 WR 上界；重试/超时在 owner 阶段处理（无后台线程、不 sleep）
- [ ] T055 [US5] `modules/rdma/rdma_pipeline.cpp`：诊断计数（accepted/retired WR、credit、重复/未知/迟到事件、post 失败重试次数）与明确错误文本；不引入指标框架

**Checkpoint**: SC-007 故障注入矩阵全部通过（fake 后端），011 既有契约测试不受影响

---

## Phase 8: Polish & 交叉检查

- [ ] T056 更新 `modules/rdma/module-notes.md` 与 `quickstart.md`：真实实现状态、默认参数、锁表与流水线拓扑、重传/去重/租约规则、`CQUPT_RDMA=ON/OFF` 证据
- [ ] T057 回填 `specs/011-rdma-fast-path/tasks.md` 的 T005 状态（指向 015 实现与验证证据）
- [ ] T058 `CQUPT_RDMA=OFF` 全量回归：`env -u HTTP_PROXY ... CTEST_PARALLEL_LEVEL=1 ctest --test-dir $BUILD_DIR --output-on-failure -j 1 > tmp/test-logs/rdma-pipeline-full-ctest.log 2>&1`；新增流水线测试 PASS
- [ ] T059 硬件验证记录：设备或 `rdma_rxe` 可用时跑 10 个硬件门控用例 + Pull/Push 端到端；无设备时在任务与文档中如实标注"待环境验证"

---

## Dependencies

```text
Phase 1 (setup) -> Phase 2 (interfaces) -> Phase 3 (US1 real backend) -> Phase 4 (US2 pipeline) -> Phase 5 (US3 state/flow/timeout) -> Phase 6 (US4 business/callback + real pull/push) -> Phase 7 (US5 retry/dedup/leases) -> Phase 8 polish
```

- US1（真实后端）不依赖队列实现，可先用最小 owner 循环；US2 之后替换为完整主循环。
- US2 的 fake 后端测试不依赖真实设备，可在 US1 之前/并行编写。
- US4 的真实 Pull/Push 依赖 US1–US3 完成；硬件证据单独记录。
- US5 的 fake 故障注入在 US2/US3 的账本/credit 接口上落地；部分用例（`bad_wr` 续投）应先于 Stage 3 收尾验证。

## Scope Control

排除：跨连接共享 CQ runtime、多网络 owner、全局 request manager、通用 task scheduler、优先级调度、独立 timeout wheel 线程、自动重连框架、operation registry、WR-id bit packing、通用 async runtime、`WRITE_WITH_IMM` 业务语义、SRQ、选择性 signaling、读路径 RDMA、benchmark/stress 门禁、metrics 平台、修改 `rdma.proto` 帧格式、修改 ChunkStore 持久化语义、持久化 operation key/幂等结果表、响应结果持久缓存、断点续传 chunk bitmap、固定 quarantine 时间窗作为安全保证。

## 与其他文件的对应

| 任务 | 011 对应 | 说明 |
|---|---|---|
| T011–T017 | 011 T005 | 真实 `librdmacm`/`libibverbs` 连接、CQ 线程与 SEND/RECV 生命周期；本 feature 在此基础上加流水线 |
| T018–T030 | 011 T005 的流水线化 | 011 未要求的队列/流控/状态机/超时由本 feature 授权新增 |
| T031–T039 | 011 T010/T013 的真实接线 | 补齐 `StorageRdmaReadBackend` 与 app 装配，不改 durable 语义 |
| T044–T055 | —（新增可靠性约束） | 参考 `fastblock_rdma_retry_reliability.md`：精确 WR 账本、epoch/去重、终态仲裁、MR 三类引用 |
