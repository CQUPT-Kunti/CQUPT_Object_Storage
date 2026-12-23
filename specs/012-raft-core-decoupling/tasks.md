---

description: "Raft Core 解耦与通用化重构的依赖有序实施任务"
---

# Tasks: Raft 核心业务解耦与通用化重构

**Input**: `specs/012-raft-core-decoupling/spec.md`、`specs/012-raft-core-decoupling/plan.md`、`specs/012-raft-core-decoupling/checklists/architecture-engineering.md`

**Prerequisites**: `spec.md`、`plan.md` 已确认。当前没有 `contracts/`、`data-model.md` 或 `research.md`。

**Scope**: 直接将 `raft_core` 收敛为唯一纯共识库，迁移仓库内旧 C++ 业务调用方并删除 `RaftNode` 中的 Metadata 业务入口。保留现有 RPC、日志编码、WAL、硬状态、快照格式和业务行为。

**Tests**: 本 Feature 明确要求回归基线、独立测试状态机、提交与应用边界、快照恢复和整体回归，因此包含测试任务。测试任务只验证当前 Feature，不实现 DataStateMachine、Multi-Raft 或其他后续 Feature。

## Phase 1: 现有代码依赖分析与回归测试基线

**Purpose**: 在修改代码前记录现状、依赖边和受保护行为，保证每个后续阶段都能回退到可比较的基线。

- [ ] T001 盘点 `modules/raft/node/raft_node.h`、`modules/raft/node/raft_node.cpp`、`modules/raft/service/metadata_service_impl.*`、`modules/raft/service/raft_service_impl.*`、`modules/raft/state_machine/*`、`modules/raft/storage/*`、`modules/raft/replication/*`、`apps/metadata_node_app.cpp`、`apps/main.cpp` 和直接相关测试的符号调用关系，记录到 `specs/012-raft-core-decoupling/baseline.md`。依赖：无。完成：列出每条 Raft Core→Metadata 直接或间接依赖及替代归属。需求：NFR-001、NFR-005、B01–B07。验证：CodeGraph 查询结果与源码定位逐项对应。
- [ ] T002 [P] 在 `specs/012-raft-core-decoupling/baseline.md` 记录当前 CMake target、协议生成边、源文件归属、测试 target 和传递链接关系，覆盖 `CMakeLists.txt`、`tests/CMakeLists.txt`、`proto/raft.proto` 和 `proto/metadata.proto`。依赖：T001。完成：形成可对照的构建依赖清单。需求：NFR-001、SC-01。验证：清单能指出 `raft_core` 当前混入的 Metadata、Store、View 源和协议。
- [ ] T003 [P] 执行 `tests/test_raft_election.cpp`、`tests/test_raft_log_replication.cpp`、`tests/test_raft_commit_apply.cpp`、`tests/metadata_state_machine_test.cpp`、`tests/metadata_concurrency_stress_test.cpp`、`tests/metadata_failover_test.cpp`、`tests/persistence_test.cpp`、`tests/test_raft_snapshot_restart.cpp` 和 `tests/test_raft_snapshot_catchup.cpp` 的现有回归，并将摘要和日志路径记录到 `specs/012-raft-core-decoupling/baseline.md`。依赖：T001。完成：记录通过项、已有失败、测试命令、配置、耗时和未验证平台。需求：NFR-004、NFR-005、SC-02、SC-04、SC-06。验证：不删除测试、不跳过失败测试，日志只保留摘要和最后 50 行。
- [ ] T004 [P] 固化仅日志、可信快照加日志尾部、落后副本和未完成成员变更的输入样本及预期结果到 `specs/012-raft-core-decoupling/baseline.md`，样本目录使用仓库外临时目录。依赖：T003。完成：每个样本可由基线程序恢复并继续写入，未提交尾部不产生业务效果。需求：FR-010、FR-011、SC-05、SC-06。验证：记录样本校验值和恢复边界，不修改正式数据目录。

**Checkpoint**: 基线可复核，后续实现可以独立比较行为和依赖变化。

## Phase 2: 基础接口、日志类型与构建边

**Purpose**: 建立所有用户故事依赖的中性类型、状态机注入契约和纯 `raft_core` 构建边，保持每个小步可编译。

- [ ] T005 [P] 将 `LogRecord` 从 `modules/raft/node/raft_node.h` 迁移到 `modules/raft/common/log_record.h`，调整 `modules/raft/storage/raft_storage.h`、`modules/raft/storage/raft_storage.cpp`、`modules/raft/node/raft_node.h` 和相关源的 include，不改变字段或序列化格式。依赖：T001、T002。完成：存储头不再依赖 `RaftNode`，日志字段与 WAL 格式保持不变。需求：FR-011、NFR-001、NFR-004。验证：仅构建 `raft_core`、存储测试和现有日志恢复测试。
- [ ] T006 [P] 在 `modules/raft/state_machine/state_machine_interface.h` 增加有真实消费者的最小 `StateHooks`/快照边界契约设计说明，保持现有 `Apply`、`SaveSnapshot`、`LoadSnapshot` 签名和旧实现可用，不增加无实现的纯虚函数。依赖：T001、T004。完成：接口文档明确所有权、失败语义、线程约束和旧状态机兼容范围。需求：FR-010、FR-012、NFR-002。验证：MetadataStateMachine、StrongConsistencyMetadataStateMachine 和测试状态机的接口编译检查。
- [ ] T007 修改 `CMakeLists.txt`，为 `raft_proto` 建立只生成 `raft.proto` 的独立规则，移除 `raft_core` 对 `metadata_proto`、`storage_node_proto` 及混合业务源的直接依赖，保留现有生成目录、工具链和平台链接行为。依赖：T002、T005。完成：纯 Core target 的源和传递链接清单可独立审阅。需求：FR-001、NFR-001、NFR-004。验证：配置并构建 `raft_core`，检查生成命令和链接行没有 Metadata、Store、View 依赖。
- [ ] T008 修改 `tests/CMakeLists.txt`，增加只链接 `raft_core` 和 `GTest::gtest_main` 的 `test_raft_core_standalone` target 骨架及 `PRE_TEST` 发现配置。依赖：T007。完成：测试 target 不链接 `metadata_runtime`、业务协议或旧聚合目标。需求：FR-001、SC-01、NFR-001。验证：只构建该 target，确认没有未解析业务符号。

**Checkpoint**: `raft_core` 的中性日志类型、状态机契约和最小构建边已经固定，用户故事可以开始并行推进。

## Phase 3: User Story 1 - 业务接入方复用同一个共识内核（Priority: P1）

**Goal**: 通过显式注入状态机和通用载荷提案，让非 Metadata 状态机无需修改 Raft Core 即可完成提案、复制、提交和 Apply。

**Independent Test**: 三节点注入记录型测试状态机，提交三条不同普通载荷，比较各副本收到的内容、索引、任期和顺序，并确认没有 Metadata 服务或业务类型判断。

### Tests for User Story 1

- [ ] T009 [P] [US1] 在 `tests/test_raft_core_standalone.cpp` 定义仅记录内容、索引、任期和应用次数的测试状态机，覆盖空状态机拒绝、合法普通载荷、空载荷、超限载荷和内部保留值。依赖：T008。完成：测试只依赖 `IStateMachine` 和 `raft_core`，不包含 Metadata 类型。需求：FR-001、FR-002、FR-005、SC-01。验证：先运行并记录预期失败断言，不修改生产 Core 以迎合测试。
- [ ] T010 [P] [US1] 在 `tests/test_raft_core_standalone.cpp` 增加三节点提案、复制、提交、Apply 和副本追平场景，记录内部控制条目与普通业务条目的区分。依赖：T009。完成：测试明确比较三条普通载荷的内容、顺序、索引和任期。需求：FR-001、FR-002、FR-004、SC-01。验证：使用可控屏障和有界等待，不使用固定睡眠推断成功。

### Implementation for User Story 1

- [ ] T011 [US1] 在 `modules/raft/node/raft_node.h`、`modules/raft/node/raft_node.cpp` 和新 `modules/raft/node/raft_proposal.cpp` 增加显式状态机所有权注入和通用 `Propose(std::string)`/异步完成入口，移除对 Metadata 编码的准入依赖。依赖：T005、T006、T009。完成：非空状态机由节点接管，普通载荷可进入唯一追加路径。需求：FR-001、FR-002、NFR-001。验证：T009 的合法普通载荷可被接受，缺少状态机明确拒绝。
- [ ] T012 [US1] 将 `modules/raft/node/raft_node.cpp` 中普通提案和 Metadata 专用提案共享的追加、复制、提交、应用流程提取到 `modules/raft/node/raft_proposal.cpp`，保持当前任期提交规则和持久化顺序。依赖：T011。完成：共识提交判断只有一份，业务命令内容由 Core 透明传递。需求：FR-003、FR-004、FR-011、NFR-002。验证：选举、日志复制、提交应用和少数派测试均保持基线结果。
- [ ] T013 [US1] 在 `modules/raft/node/raft_proposal.cpp` 实现按 `(term,index)` 关联本地提案完成对象，并让心跳、批量 Apply、Follower 提交和启动重放归属到各自条目结果。依赖：T012。完成：批次结果不能替代单条结果，索引复用不能完成旧请求。需求：FR-003、FR-004、FR-012、SC-04。验证：覆盖 A 成功、B 应用失败、C 未执行和心跳先 Apply 场景。
- [ ] T014 [US1] 在 `modules/raft/node/raft_node.cpp`/`raft_proposal.cpp` 分离 NoOp、成员命令、快照边界标记和普通载荷的处理，保留当前成员提升、Learner 和应用位置语义。依赖：T012。完成：内部条目不进入测试状态机的普通业务记录。需求：FR-005、FR-011、SC-05。验证：成员和 NoOp 回归中业务 Apply 计数不增加。
- [ ] T015 [US1] 完成 `tests/test_raft_core_standalone.cpp` 的三节点独立验收，并在 `tests/CMakeLists.txt` 固化测试发现和标签。依赖：T010、T011、T012、T013、T014。完成：独立测试可单独构建和运行，三条普通命令在所有副本按相同顺序应用。需求：SC-01、NFR-001、NFR-005。验证：只链接 `raft_core` 的 target 运行用例数大于零并通过。

**Checkpoint**: US1 可以独立证明纯共识库的通用性，不需要 Metadata 业务分支。

## Phase 4: User Story 2 - 现有用户继续使用 Metadata（Priority: P1）

**Goal**: 将 Metadata 编码、校验、请求去重、查询和结果解释迁移到业务适配层，保留原 RPC 和业务语义。

**Independent Test**: 原 Metadata RPC 对同一批 Bucket、Object、Manifest、分页、冲突、超时和换主请求产生与基线相同的业务结果，并且旧 C++ `RaftNode` 业务入口不再被调用。

### Tests for User Story 2

- [ ] T016 [P] [US2] 更新 `tests/metadata_state_machine_test.cpp`、`tests/metadata_raft_test_utils.h` 和 `tests/support/raft_snapshot_restart_test_utils.h` 的装配测试，使测试从 `MetadataNode` 或显式业务装配取得状态机视图，不再要求 `RaftNode` Metadata getter。依赖：T011、T015。完成：保留测试名、断言意图和初始 V2 index/term 断言。需求：FR-007、FR-008、SC-02。验证：Metadata 状态机和默认装配测试在迁移阶段保持可编译。
- [ ] T017 [P] [US2] 增补或调整 `tests/metadata_concurrency_stress_test.cpp`、`tests/metadata_failover_test.cpp` 的用例说明和断言，覆盖同 request_id 同指纹合并、同编号异内容冲突、超时重试、换主重试和有界过载。依赖：T016。完成：每个场景都区分业务请求跟踪与 Raft 提案跟踪。需求：FR-006、FR-009、SC-03。验证：先固定基线期望，再接入迁移后的适配器。

### Implementation for User Story 2

- [ ] T018 [US2] 新增 `modules/raft/metadata_app/metadata_proposal_adapter.h` 和 `modules/raft/metadata_app/metadata_proposal_adapter.cpp`，迁移 MetadataCommand 解析、校验、版本规则、指纹、在途合并、结果缓存和超时等待。依赖：T013、T016、T017。完成：适配器不直接修改日志、不决定多数派，只调用通用 Propose。需求：FR-006、FR-009、NFR-002、NFR-003。验证：并发、冲突、超时和过载测试使用同一适配器入口。
- [ ] T019 [US2] 调整 `modules/raft/common/command.*`、`modules/raft/common/metadata_command.*` 和 `modules/raft/metadata/*` 的编译归属与调用点，保留 `META|长度|载荷`、旧裸命令解析和历史分隔符语义。依赖：T018。完成：业务编码只发生一次，Core 不包含 MetadataCommand 解析器。需求：FR-002、FR-006、NFR-004。验证：`tests/test_command.cpp`、历史重放和 Metadata 状态机测试保持基线结果。
- [ ] T020 [US2] 修改 `modules/raft/service/metadata_service_impl.h` 和 `modules/raft/service/metadata_service_impl.cpp`，让 Metadata RPC 显式依赖 `MetadataProposalAdapter` 和同一只读 `MetadataStateMachine` 视图，保留原状态码、Leader 提示、查询、分页和入群调用。依赖：T018、T019。完成：服务不再通过 `RaftNode` 具体 getter 获取业务状态，不直接写业务表。需求：FR-007、FR-008、FR-009。验证：Metadata RPC 业务回归与无新增查询日志断言。
- [ ] T021 [US2] 新增 `modules/raft/metadata_app/metadata_node.h` 和 `modules/raft/metadata_app/metadata_node.cpp`，集中创建 V2 状态机、RaftNode、MetadataProposalAdapter 和 MetadataServiceImpl，并保存只读视图的有效生命周期。依赖：T018、T020。完成：默认 Metadata 选择和业务服务注册只存在于业务装配层。需求：FR-008、FR-012、NFR-002。验证：装配失败、启动失败和停止顺序都有明确错误结果。
- [ ] T022 [US2] 将 `modules/raft/service/metadata_service_impl.*`、`modules/raft/metadata_app/*` 和 `tests/*metadata*` 中的业务错误映射与请求结果对齐原状态码，禁止 Core 解析业务错误文本。依赖：T020、T021。完成：业务响应仍能区分非 Leader、非法命令、冲突、超时、过载、复制失败、提交失败和 Apply 失败。需求：FR-009、NFR-005、SC-02、SC-03。验证：对照基线逐项记录 RPC 状态和业务状态。

**Checkpoint**: US2 的 Metadata 业务行为保持不变，业务提案和查询不再依赖 `RaftNode` 的具体 Metadata API。

## Phase 5: User Story 2 - 分离 Metadata RPC 与 Raft RPC 注册

**Goal**: 由应用组装层注册业务服务，`RaftNode` 只注册和提供 Raft 共识服务。

**Independent Test**: 纯 Core 实例只开放 Raft RPC，Metadata 应用在同一原地址注册 Metadata RPC，两个服务的生命周期和停止顺序可分别追踪。

- [ ] T023 [US2] 修改 `modules/raft/node/raft_node.h`、`modules/raft/node/raft_node.cpp` 和 `modules/raft/service/raft_service_impl.*`，让 `RaftNode::Start` 只注册 `RaftServiceImpl`，增加一次性业务服务注册回调而不保存 `ServerBuilder` 或业务服务成员。依赖：T021。完成：Core 启动不创建、不查找、不注册 MetadataService。需求：FR-001、FR-008、FR-012。验证：纯 Core 启动没有 Metadata 服务，Raft RPC 正常响应。
- [ ] T024 [P] [US2] 在 `modules/raft/metadata_app/metadata_node.cpp` 实现同一 gRPC Server 上的 MetadataService 注册、恢复完成后开放服务和逆序停止，禁止第二监听端口。依赖：T023。完成：服务注册、状态机和节点由同一装配对象管理。需求：FR-008、FR-012、SC-07。验证：启动失败和重复 Stop 不产生重复回调或悬空引用。
- [ ] T025 [US2] 调整 `CMakeLists.txt`、`apps/metadata_node_app.cpp`、`apps/main.cpp` 和相关 app target，使 Metadata 应用显式链接 `metadata_runtime`、`raft_core`、业务协议和必要 View/配置目标，纯 Core 不链接业务目标。依赖：T021、T023。完成：旧 `raft_add_optional_app_target` 的隐式核心聚合依赖被移除。需求：FR-008、NFR-001、NFR-004。验证：逐个检查应用链接行并构建 Metadata app、demo 和独立 Core target。

**Checkpoint**: RPC 注册边界清晰，纯共识实例和 Metadata 应用可以分别启动和停止。

## Phase 6: User Story 4 - 分离通用快照协调与业务快照内容

**Goal**: 保留现有快照文件和恢复顺序，由状态机核对业务快照内容，Core 只协调边界、发布、加载和裁剪。

**Independent Test**: 启动恢复和在线安装分别处理有效快照、索引错配、任期错配和损坏候选，错误候选不得推进恢复位置或裁剪日志。

### Tests for User Story 4

- [ ] T026 [P] [US4] 扩展 `tests/metadata_state_machine_snapshot_test.cpp`、`tests/test_raft_snapshot_restart.cpp` 和 `tests/test_raft_snapshot_catchup.cpp` 的设计断言，区分状态机快照内容核对与 Core 快照协调结果。依赖：T006、T022。完成：覆盖启动、在线安装、日志尾部重放、索引错配、任期错配和损坏候选。需求：FR-010、FR-011、SC-06。验证：测试先能在基线样本上表达四类边界，未把未验证 MDS1 能力写成已支持。

### Implementation for User Story 4

- [ ] T027 [US4] 在 `modules/raft/state_machine/state_machine_interface.h`、`modules/raft/state_machine/metadata_state_machine.h` 和 `modules/raft/state_machine/metadata_state_machine.cpp` 实现无副作用快照边界检查和 V2 NoOp 进度处理，保留 MDS1/MDS2 文件格式。依赖：T006、T026。完成：业务状态机能报告候选实际 index/term 或明确失败，不修改在线状态。需求：FR-005、FR-010、NFR-004。验证：状态机快照测试与旧格式恢复测试保持通过。
- [ ] T028 [US4] 将 `modules/raft/node/raft_node.cpp` 中安装、启动恢复和快照生成逻辑拆到 `modules/raft/node/raft_snapshot.cpp`，通过注入的快照检查契约替换 Metadata `dynamic_cast`，保持现有 `IRaftStorage` 和 `ISnapshotStorage` 顺序。依赖：T027。完成：Core 不判断 Metadata 具体类型，候选未经核对不得发布、加载或裁剪。需求：FR-010、NFR-001、SC-06。验证：快照恢复、追赶和安装失败测试记录实际边界和错误。
- [ ] T029 [US4] 在 `modules/raft/node/raft_node.h`、`modules/raft/node/raft_node.cpp` 和 `modules/raft/service/metadata_service_impl.cpp` 增加安装状态代次和不可读状态的生命周期设计，避免安装中查询读取未确认视图。依赖：T023、T028。完成：安装成功、安装失败和停止时查询均有明确状态，不向外宣称未恢复成功。需求：FR-010、FR-012、SC-06、SC-07。验证：在线安装与查询并发场景不产生错误业务视图。
- [ ] T030 [US4] 扩展 `tests/test_raft_snapshot_restart.cpp`、`tests/test_raft_snapshot_catchup.cpp`、`tests/metadata_state_machine_snapshot_test.cpp` 和 `tests/persistence_test.cpp` 的回归入口，验证旧数据无迁移恢复、落后副本追平和恢复后继续写入。依赖：T028、T029。完成：P0 样本恢复结果与基线一致，错误候选不改变 committed/apply 边界。需求：FR-010、FR-011、SC-06。验证：低并发执行相关 CTest，失败只保留摘要和完整日志路径。

**Checkpoint**: 快照协调与业务快照内容分离，恢复边界和持久化保证没有退化。

## Phase 7: User Story 2 - 迁移现有 Metadata 业务调用

**Goal**: 迁移应用、测试和辅助代码到 `MetadataNode` 与 `MetadataProposalAdapter`，保持 RPC 地址、配置、业务行为和测试断言。

- [ ] T031 [US2] 迁移 `apps/metadata_node_app.cpp` 和 `apps/main.cpp` 的默认 `RaftNode` 构造、`ProposeMetadata` 和 Metadata getter 调用到 `MetadataNode`、业务适配器和显式只读视图。依赖：T021、T025、T030。完成：应用不再依赖节点内 Metadata 服务或具体状态机访问器。需求：FR-008、NFR-004、SC-02。验证：两个应用 target 可编译，原命令行、地址和停止顺序保持。
- [ ] T032 [P] [US2] 迁移 `tests/metadata_raft_test_utils.h`、`tests/support/raft_snapshot_restart_test_utils.h`、Metadata failover/concurrency/query/snapshot 测试中的旧构造和 getter 调用。依赖：T021、T025、T030。完成：仓库内测试不再调用旧 C++ 业务入口，测试名、断言、故障注入和数据路径保持。需求：FR-008、SC-02、SC-03、SC-06。验证：CodeGraph callers 和源码搜索均无旧入口调用。
- [ ] T033 [US2] 对比迁移前后 `tests/metadata_state_machine_test.cpp`、`tests/metadata_state_machine_query_test.cpp`、`tests/metadata_failover_test.cpp` 和 `tests/metadata_concurrency_stress_test.cpp` 的业务场景覆盖清单。依赖：T031、T032。完成：Bucket、Object、Manifest、分页、冲突、重试、过载和换主均有对应测试。需求：FR-006、FR-007、FR-009、SC-02、SC-03。验证：测试数量和测试名没有减少，差异有记录。

**Checkpoint**: 现有 Metadata 业务调用方完成迁移，协议和业务行为回归范围完整。

## Phase 8: 清理具体类型依赖及冗余代码

**Goal**: 在所有调用方迁移并通过中间回归后，删除节点内业务类型、业务缓存、专用提案路径和混合构建源。

- [ ] T034 [US1] 删除 `modules/raft/node/raft_node.h` 和 `modules/raft/node/raft_node.cpp` 中的 `MetadataCommand`、`MetadataServiceImpl`、`MetadataStateMachine`、`StrongConsistencyMetadataStateMachine` 前置声明、具体 getter、默认 Metadata 构造、`ProposeMetadata`、业务缓存和节点内业务服务成员。依赖：T031、T032、T033。完成：Core 公开头和实现不再出现 Metadata 业务类型或 `dynamic_cast`。需求：FR-001、FR-006、FR-008、NFR-001。验证：CodeGraph impact、源码搜索和 `raft_core` 编译均无残余引用。
- [ ] T035 [US1] 删除 `modules/raft/node/raft_node.cpp` 中被统一提案路径替代的重复 Metadata 执行 helper，并将提案、快照、成员逻辑稳定拆分到 `raft_proposal.cpp`、`raft_snapshot.cpp`、`raft_membership.cpp`。依赖：T012、T028、T034。完成：每个生产源只保留一个职责边界，未删除仍被调用的 helper。需求：NFR-002、SC-08。验证：调用图、链接符号和提交/应用回归无重复路径。
- [ ] T036 [P] [US1] 按 `modules/raft/metadata/AGENTS.md`、`modules/raft/service/AGENTS.md` 和 `modules/raft/node/AGENTS.md` 的实际新边界更新模块规则说明，记录旧 `ProposeMetadata` 约束已迁移到业务适配器。依赖：T034。完成：规则文件与已确认 Feature 范围一致，不扩大为其他 Feature 的规范变更。需求：FR-008、NFR-002。验证：逐条检查规则不再要求 Core 拥有 Metadata 入口，仍保留协议、持久化和测试保护。
- [ ] T037 [US1] 清理 `CMakeLists.txt`、`tests/CMakeLists.txt` 和相关 target 中的混合源、隐式业务链接、`metadata_proto` 私有边及已无消费方的兼容 wiring。依赖：T025、T034、T035。完成：每个生产源只归一个目标，`raft_core` 可从干净目录单独构建。需求：NFR-001、NFR-002、SC-01、SC-08。验证：检查 Ninja commands/deps、静态库符号和所有最终消费方链接行。
- [ ] T038 [US1] 使用 CodeGraph impact、源码搜索和构建清单确认旧 C++ 入口、节点业务成员、具体类型判断和重复 helper 的仓库内引用均为零，并将删除证据记录到 `specs/012-raft-core-decoupling/baseline.md`。依赖：T034、T035、T037。完成：只有明确列出的历史状态机、解码器和测试保留项仍存在。需求：FR-008、SC-02、NFR-005。验证：零引用结果和保留项清单可由评审复核。

**Checkpoint**: 旧 C++ 业务入口已删除，`raft_core` 只保留共识职责，所有删除都有引用和回归证据。

## Phase 9: 通用状态机验证与整体回归测试

**Goal**: 证明通用性、兼容性、一致性、持久化和生命周期要求全部具备独立证据。

- [ ] T039 [P] [US1] 在 `tests/test_raft_core_standalone.cpp` 完成无 Metadata 服务、三条透明普通载荷、三节点复制、提交、Apply、状态机记录和无效状态机拒绝的最终独立验收。依赖：T015、T038。完成：无需修改 Core 业务分支即可通过。需求：FR-001、FR-002、FR-004、SC-01。验证：只链接 `raft_core` 的独立 target 从干净目录构建并运行。
- [ ] T040 [P] [US3] 扩展 `tests/test_raft_commit_apply.cpp` 和 `tests/test_raft_core_standalone.cpp` 覆盖失去多数派、提交未应用、Apply 失败、A/B/C 条目结果隔离、超时、过载和停止。依赖：T013、T038。完成：没有提前成功、结果串用、越过失败位置或重复答复。需求：FR-003、FR-004、FR-009、FR-012、SC-04、SC-07。验证：使用屏障和明确超时，记录各提案终态。
- [ ] T041 [P] [US4] 执行 `tests/persistence_test.cpp`、`tests/test_raft_snapshot_restart.cpp`、`tests/test_raft_snapshot_catchup.cpp`、`tests/metadata_state_machine_snapshot_test.cpp` 和恢复压力场景，覆盖旧数据、快照尾部、快照错配和落后副本。依赖：T030、T038。完成：现有数据无需迁移可恢复，错误边界不推进位置或裁剪日志。需求：FR-010、FR-011、SC-06。验证：失败只报告测试名、关键断言、分类、最后 50 行和完整日志路径。
- [ ] T042 [P] [US4] 执行 `tests/test_raft_election.cpp`、`tests/test_raft_log_replication.cpp`、`tests/test_raft_split_brain.cpp`、`tests/test_raft_replicator_behavior.cpp` 和 `tests/metadata_failover_test.cpp` 的成员相关场景，覆盖选举、任期、冲突回退、Learner、未完成提升和内部条目。依赖：T014、T038。完成：多数派、成员和内部控制语义与基线一致，内部操作不产生业务写入。需求：FR-005、FR-011、SC-05。验证：低并发运行全部相关 CTest，不删除或跳过失败测试。
- [ ] T043 [US2] 执行 `tests/metadata_state_machine_test.cpp`、`tests/metadata_state_machine_query_test.cpp`、`tests/metadata_concurrency_stress_test.cpp`、`tests/metadata_failover_test.cpp` 和 `tests/metadata_snapshot_test.cpp` 的 Metadata 生命周期、查询、并发、failover 和错误映射回归，比较迁移前后的业务字段、状态码、Leader 提示、分页、对象可见性和日志数量。依赖：T033、T038。完成：现有 RPC 客户端无需变更协议，业务行为差异为零。需求：FR-006、FR-007、FR-008、FR-009、SC-02、SC-03。验证：生成对比摘要并保留完整日志路径。
- [ ] T044 [US1] 生成纯 Core 的源清单、头依赖、协议生成命令、链接行和独立运行证据到 `specs/012-raft-core-decoupling/validation-matrix.md`。依赖：T039、T037。完成：证据证明 Core 对 Metadata、Store、View 和业务协议的必需依赖为零。需求：NFR-001、NFR-005、SC-01、SC-08。验证：清单包含实际命令、配置、结果和未验证平台。
- [ ] T045 [US3] 在 `specs/012-raft-core-decoupling/validation-matrix.md` 记录 Commit/Apply、状态机结果、生命周期、锁范围、资源上限和停机回调的逐项证据。依赖：T040、T043。完成：每项 FR/NFR/SC 都能追溯到测试、日志或源码评审结果，未完成项单列。需求：FR-003、FR-004、FR-009、FR-012、NFR-003、NFR-005、SC-04、SC-07、SC-08。验证：与 `architecture-engineering.md` 逐项对照。
- [ ] T046 [US4] 在 `specs/012-raft-core-decoupling/validation-matrix.md` 记录恢复、快照、持久化、成员管理和跨平台验证边界，明确 Linux 已验证项与 Windows/macOS 未验证项。依赖：T041、T042。完成：没有以 Linux 结果替代未验证平台，也没有把设计方案写成运行结果。需求：FR-010、FR-011、NFR-004、NFR-005、SC-05、SC-06。验证：审阅所有日志路径和未验证项。

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1** 无前置依赖，必须先完成依赖清点和回归基线。
- **Phase 2** 依赖 Phase 1，阻塞所有用户故事。
- **Phase 3 / US1** 依赖 Phase 2，先建立纯 Core 和独立测试状态机。
- **Phase 4 / US2** 依赖 T013、T015，业务适配器必须复用通用提案路径。
- **Phase 5 / US2** 依赖 T021，服务注册必须在业务装配层完成。
- **Phase 6 / US4** 依赖 T006、T022，快照边界不能在状态机契约未明确前拆分。
- **Phase 7 / US2** 依赖 Phase 4–6 的接口稳定和回归证据。
- **Phase 8** 依赖所有仓库内调用方迁移完成，禁止提前删除旧入口。
- **Phase 9** 依赖 Phase 8，负责最终独立性、兼容性和整体回归证据。

### User Story Dependencies

- **US1** 依赖 Phase 2，可先独立完成并作为 MVP。
- **US2** 依赖 US1 的通用提案入口，但业务适配、RPC 注册和调用迁移可以在接口稳定后并行。
- **US3** 依赖 US1 的逐提案结果关联，可与 US2 的业务适配测试并行。
- **US4** 依赖状态机快照契约和 US1 的有序 Apply，可与 US2 的 RPC 迁移并行。
- Phase 8 清理和 Phase 9 整体回归必须等待 US1–US4 相关实现和迁移完成。

### Parallel Execution Examples

**Phase 1**

```text
T002 构建依赖清单
T003 回归测试基线
```

**Phase 2**

```text
T005 抽离 LogRecord
T006 固化状态机与快照契约
```

**US1**

```text
T009 记录型状态机与边界测试
T010 三节点透明复制测试
```

**US2 / US4**

```text
T017 Metadata 并发与 failover 场景
T026 快照边界场景
T032 Metadata 测试辅助迁移
```

**Phase 9**

```text
T039 独立 Core 验收
T040 Commit/Apply 与停止
T041 快照恢复
T042 选举、复制与成员
T043 Metadata 业务回归
```

并行任务必须使用不同文件或互不重叠的代码区域。任何涉及 `raft_node.h`、CMake target 归属或同一测试辅助的任务，按依赖顺序串行执行。

## Implementation Strategy

### MVP First

1. 完成 Phase 1 的基线记录。
2. 完成 Phase 2 的中性日志、状态机契约和独立构建边。
3. 完成 Phase 3 的 US1。
4. 只运行 `test_raft_core_standalone` 和相关 Raft 回归，确认纯 Core 可以独立提案、复制、提交和 Apply。
5. 通过后再开始 Metadata 迁移、快照拆分和旧入口删除。

### Incremental Delivery

1. Phase 1–2 结束后保持原应用可构建。
2. US1 完成后保持独立 Core 可构建和可验证。
3. US2 完成后保持 Metadata RPC 和业务回归可构建。
4. US4 完成后保持旧数据恢复、快照追赶和成员管理回归可构建。
5. Phase 8 只在调用方全部迁移后清理旧入口。
6. Phase 9 形成最终验证矩阵，不把未运行的测试或未验证平台记为通过。

### Prohibited Scope

- 不实现 Multi-Raft、Data Raft、DataStateMachine、PG、Monitor、RDMA、客户端重构、流水线读写、动态扩容、数据迁移或新的 WAL/快照格式。
- 不修改现有协议语义、业务规则、命令编码、持久化格式、失败测试或测试断言来降低迁移难度。
- 不创建兼容聚合库、委托壳或没有真实使用者的空接口。

---

## Phase 10: 阶段 0 — 现有 Raft 基线与现状冻结（扩展范围）

**Purpose**: 在开始 10 阶段重构前冻结现状，作为后续“不退化”对照。

- [ ] T047 记录当前 Raft 能力清单、可复跑测试、已知缺陷与 Metadata 耦合点到 `specs/012-raft-core-decoupling/baseline.md`（10 阶段版）。依赖：无。完成：四类清单齐全。需求：NFR-001、NFR-005、SC-08、SC-16。验证：清单与源码定位逐项对应。
- [ ] T048 记录旧路径行为快照（仅日志、快照加尾部、落后副本、未完成成员变更），样本放仓库外临时目录。依赖：T047。完成：每个样本可由基线程序恢复并继续写入。需求：FR-010、FR-011、SC-06、SC-13、SC-14。
- [ ] T049 执行现有回归并记录摘要与日志路径（不删除、不跳过失败）。依赖：T047。完成：通过项、已有失败、命令、配置、耗时、未验证平台齐全。需求：NFR-004、NFR-005、SC-16。

**Checkpoint**: 阶段 0 基线可复核。

## Phase 11: 阶段 1 — Raft Core 纯共识化

**Purpose**: 移除 Core 对 Metadata 的直接依赖，改用通用二进制接口。

- [ ] T050 移除 `core/raft_node.h`/`raft_node.cpp` 中 Metadata 前置声明、`ProposeMetadata`、具体 getter、`MetadataServiceImpl` 注册、`dynamic_cast<MetadataStateMachine>`；改为 `IStateMachine` + 通用 payload + 快照接口。依赖：T047。完成：Core 源码无 Metadata 业务符号。需求：FR-001、FR-002、FR-014、SC-01、SC-09。
- [ ] T051 将业务编解码、校验、幂等、结果解释、Metadata 服务注册迁至 `modules/raft/metadata_app/`。依赖：T050。完成：Core 不持有业务去重表、不注册业务 RPC。需求：FR-012、FR-014。
- [ ] T052 跑纯 Core 独立测试 `test_raft_core_standalone`（仅链接 `raft_core`）。依赖：T050、T051。完成：三条非 Metadata 载荷在所有副本按相同顺序应用；缺状态机拒绝写入。需求：SC-01、SC-09。

**Checkpoint**: Core 纯共识化完成，原 Metadata 路径经适配可用。

## Phase 12: 阶段 2 — 二进制日志协议与统一大小限制

- [ ] T053 `LogEntry` 改为二进制 payload（0 字节 / 非法 UTF-8 / 任意二进制），加 `encoding_version`；`EntryType` 显式区分。依赖：T050。完成：边界矩阵 0B / 非法 UTF-8 / 4MiB / 4MiB+1 / 10MiB 按预期。需求：FR-005、SC-09。
- [ ] T054 单条日志上限与 AppendEntries 批量预算作为两个独立限制；gRPC / RDMA / 配置 / Core 准入单一来源；不同 Group 可配不同阈值。依赖：T053。完成：无多处硬编码。需求：FR-005、NFR-004。

**Checkpoint**: 二进制日志与限制统一完成。

## Phase 13: 阶段 3 — WAL 与 HardState 完整持久化重构

- [ ] T055 实现 `IRaftStorage` 语义：`Append / SyncThrough / SaveHardState / ReadRange / TruncateSuffix / CompactPrefix`；按字节分段、`Index → (段, 偏移)`、单帧校验、原子 HardState；删除全量日志重写。依赖：T053。完成：重启恢复不丢已提交条目；torn write 可识别截断。需求：FR-006、SC-10。
- [ ] T056 安全门禁：未满足快照安全条件时拒绝 `CompactPrefix` / 删除 WAL。依赖：T055。完成：拒绝路径有明确错误。需求：FR-006、SC-10、SC-13。

**Checkpoint**: WAL + HardState 持久化重构完成。

## Phase 14: 阶段 4 — 复制并发、Commit 与 Apply

- [ ] T057 每 Follower 独立复制状态机、并行复制、每 Peer 有界在途窗口。依赖：T053。完成：慢 Follower 不阻塞其他 Follower。需求：FR-007、SC-11。
- [ ] T058 旧 Term / 乱序 / 重复响应防护：`nextIndex/matchIndex` 不回退、不跨缺口推进；当前任期提交规则；同组严格按 Index 有序 Apply；心跳选举独立调度。依赖：T057。完成：注入乱序/旧 Term 下 commit 与 apply 正确。需求：FR-007、FR-008、SC-11。

**Checkpoint**: 复制并发与提交/应用边界完成。

## Phase 15: 阶段 5 — Multi-Raft GroupManager 与 Group 隔离

- [ ] T059 新增 `modules/raft/group/`：`GroupId`、`RaftGroupManager`、按 Group 状态与存储命名空间；未知 GroupId 明确拒绝。依赖：T050。完成：`GroupId{type,id}` 路由；未知拒绝。需求：FR-003、FR-009、SC-12。
- [ ] T060 隔离验证：A 组故障注入下 B 组不受影响；同一 OSD 跨组不同角色。依赖：T059。完成：隔离测试覆盖状态/日志/快照/成员。需求：FR-003、SC-12。

**Checkpoint**: Multi-Raft 隔离完成。

## Phase 16: 阶段 6 — Snapshot、恢复与日志压缩

- [ ] T061 快照走通用接口；重启恢复从快照覆盖点之后的 WAL 衔接 Apply；不得用历史 LastApplied 冒充已恢复内存；未满足安全条件拒绝压缩。依赖：T055、T059。完成：Snapshot 1000 → WAL 1001/1002/1003 衔接。需求：FR-010、SC-13。

**Checkpoint**: 快照恢复衔接完成。

## Phase 17: 阶段 7 — Raft Membership 动态成员管理

- [ ] T062 `AddNode / RemoveNode`、落后节点追赶、快照传输、成员配置持久化；Joint Consensus 或等价安全协议；属于 Raft Core。依赖：T061。完成：变更期间不丢已提交数据；新节点追赶到一致。需求：FR-011、SC-14。

**Checkpoint**: 动态成员管理完成。

## Phase 18: 阶段 8 — Meta / Data 通用装配与接口验证

- [ ] T063 `MockMetadataStateMachine` 与 `MockDataStateMachine` 共用同一 Core 并隔离运行；不接真实 Metadata DB / ChunkStore。依赖：T059、T061。完成：同一 Core 多 Group 隔离运行；新增业务不改 Core。需求：FR-016、SC-15。

**Checkpoint**: Meta/Data 通用装配验证完成。

## Phase 19: 阶段 9 — 全量验收、性能测试与旧路径清理

- [ ] T064 全量回归（含阶段 0 基线）、性能基准、恢复测试、故障注入、隔离测试；清理或标记旧路径（旧 MetadataServiceImpl 注册、旧 ProposeMetadata、全量日志重写）。依赖：T063。完成：全量测试通过；无残留死代码或绕过新 Core 的路径。需求：FR-015、SC-16。

**Checkpoint**: 10 阶段验收完成。

## 扩展阶段依赖顺序

- Phase 10 → 11 → 12 → 13 → 14 → 15 → 16 → 17 → 18 → 19 严格顺序；每阶段完成后保留其验收证据。
- Phase 11（去业务化）是后续所有阶段的前置；Phase 12（二进制日志）是 Phase 13/14 的前置；Phase 13 是 Phase 16 的前置；Phase 15 是 Phase 16–18 的前置。
