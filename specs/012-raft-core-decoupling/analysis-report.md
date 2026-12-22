# Feature 012 分析报告

审查范围包括项目总体设计 V1.1、constitution、根目录及相关模块 `AGENTS.md`、`spec.md`、`plan.md`、`tasks.md`、当前源码和 CMake。Feature 当前没有 `contracts/`、`data-model.md` 或 `research.md`。本次只分析需求与设计，没有修改业务代码。

## 当前耦合基线

| 位置 | 当前问题 |
|---|---|
| `modules/raft/node/raft_node.h:21,34-37,224-229` | Core 包含 `command.h`，声明 Metadata 类型，并公开 `ProposeMetadata` 和 Metadata 状态机 getter |
| `modules/raft/node/raft_node.cpp:175-199` | 快照边界通过 `dynamic_cast<MetadataStateMachine*>` 判断 |
| `modules/raft/node/raft_node.cpp:427,432` | 默认构造函数直接创建 `MetadataStateMachine` |
| `modules/raft/node/raft_node.cpp:704-713` | `InitServer` 直接创建并注册 `MetadataServiceImpl` |
| `modules/raft/node/raft_node.cpp:2928-3308` | Core 解析、校验、指纹、去重、等待和缓存 Metadata 提案 |
| `modules/raft/service/metadata_service_impl.cpp:1212,1230,1621` | Metadata RPC 直接调用 `ProposeMetadata` 和具体状态机 getter |
| `CMakeLists.txt:382-454` | `raft_core` 聚合 Store、MetadataService、MetadataStateMachine，并链接 `metadata_proto`、`storage_node_proto` |
| `modules/raft/storage/AGENTS.md` | 仍声明存储依赖节点头中的 `LogRecord` |

当前 Core 仍依赖并识别 Metadata 类型。计划覆盖了主要耦合点，但接口与持久化契约尚未闭合。

## CRITICAL

### C1 持久化契约缺失

**位置**：constitution II、III、IV；`plan.md:362-396`；`tasks.md:T006、T026-T030、T041、T046`

计划描述了快照预检查、发布和恢复顺序，但没有形成独立 durability contract。文件与目录同步、Windows `FlushFileBuffers`、macOS 等平台保证、发布失败语义、no-op success 禁止点，以及快照发布与日志裁剪之间的崩溃窗口都未明确。`T027`、`T028` 已安排实现快照逻辑，却没有把契约定义作为前置任务。

**影响**：快照安装、启动恢复和日志裁剪可能产生平台差异或错误成功，影响一致性与持久化保证。

**建议**：实施前增加 durability contract，明确各平台同步语义、失败返回、崩溃窗口，并作为 `T027/T028` 的前置任务。

### C2 缺少同配置性能对比验收

**位置**：constitution VIII §146-147、Planning And Quality Gates §204-207；`spec.md:238`；`plan.md:425-429,517`；`tasks.md:T045`

`SC-08` 要求记录线程数、复制次数、锁等待和资源上限，但任务没有明确要求在相同输入和配置下比较重构前后的实测结果。提案、复制和 Apply 延迟、payload 复制次数、线程数、锁等待、快照预检查读取成本及在途峰值，都没有明确的基线与对比任务。

**影响**：无法证明解耦没有增加复制、线程或锁竞争，未满足宪章的性能验收门槛。

**建议**：新增性能基线与最终对比任务，固定节点配置、载荷、并发度和数据目录，记录基线和重构后的数据。

## HIGH

### H1 核心公开接口没有正式 contracts

**位置**：`tasks.md:10`；`plan.md:200-226`；Feature 目录缺少 `contracts/`

示意接口没有正式定义 `Propose`/`ProposeAsync` 的所有权、callback 线程与重入约束、空 callback、拒绝时完成语义、`Stop` 竞态、结果终态映射、`StateHooks` 缺省行为、状态机视图绑定，以及旧提案接口的删除迁移规则。

**影响**：实现者可能采用不同 API 语义，错误传播与生命周期难以验收。

**建议**：新增 proposal、state machine snapshot、metadata adapter、lifecycle and registration 等接口契约。

### H2 `SnapshotResult` 无法返回实际快照边界

**位置**：`modules/raft/state_machine/state_machine_interface.h:25-34`；`plan.md:366-378`；`tasks.md:T006、T027`

当前 `SnapshotResult` 只有状态和消息。计划要求快照检查返回候选文件实际 index、term，却没有定义 `SnapshotBoundary` 或等价返回类型。

**影响**：无法可靠实现候选实际边界与声明边界的比对，错误快照可能被接受或触发错误裁剪。

**建议**：定义独立 `SnapshotCheckResult` 或扩展结果类型，并明确实际 index/term、MDS1 行为、错误分类和检查是否有状态副作用。

### H3 `Start(register_services)` 仍让 Core 参与业务服务注册

**位置**：`plan.md:204-224`；`tasks.md:T023-T024`

计划声称服务注册迁至应用组装层，但 `RaftNode::Start` 仍接收并执行 `grpc::ServerBuilder` callback。Core 依然控制 Builder 的构建时机。

**影响**：应用层没有完全拥有 ServerBuilder 生命周期，形成接口层面的间接耦合。

**建议**：让应用层创建和拥有 Builder，Core 只注册 Raft 服务，MetadataNode 在同一 Builder 注册 Metadata 服务。若保留 callback，须在 contracts 中明确 Core 不保存 Builder、不创建或拥有业务服务。

### H4 T008 与 T009 顺序无法形成可构建 target

**位置**：`tasks.md:T008-T009`；`tests/CMakeLists.txt:110-137`

T008 要求增加测试 target，T009 才创建 `tests/test_raft_core_standalone.cpp`。现有测试辅助函数会在源文件不存在时跳过 target。

**影响**：Phase 2 不能按“每个小步可编译”完成，T009 的 target 前置条件缺失。

**建议**：提前建立最小可编译测试源和 target，再逐步增加记录型状态机及三节点测试。

### H5 T016 的装配依赖没有确定

**位置**：`tasks.md:T016-T021`

T016 要求测试通过 `MetadataNode` 或显式业务装配取得视图，但 `MetadataNode` 到 T021 才创建。T016 没说明过渡期采用哪个装配。

**影响**：测试可能继续依赖旧 getter，或创建与生产装配不同的影子状态机。

**建议**：在 T016 前定义并建立实际装配接口，或先完成最小 `MetadataNode` 和适配器再迁移测试。

### H6 CMake 拆分任务过度汇总

**位置**：`plan.md:173-196`；`tasks.md:T025、T037`；`CMakeLists.txt:382-454`

计划涉及 `metadata_runtime`、`cluster_config`、`view_runtime`、`store_runtime`、`store_transfer`，以及多个应用和测试 target。任务没有逐项覆盖 target 创建、依赖调整、消费方链接审计和生产源唯一归属。

**影响**：容易残留静态库传递业务依赖、测试聚合依赖或 target 循环。

**建议**：按 target 拆任务，列明源文件、直接依赖、构建和链接证据。Store/View 拆分应先确认确属本 Feature 的必要范围。

### H7 模块规则和任务顺序冲突

**位置**：`modules/raft/service/AGENTS.md`、`modules/raft/storage/AGENTS.md`、`modules/raft/node/AGENTS.md`；`tasks.md:T018-T020、T036`

Service 规则要求写入调用 `RaftNode::ProposeMetadata`，Storage 规则仍声明依赖节点头中的 `LogRecord`。任务把规则修订放在 T036，晚于相关代码改造。

**影响**：实施任务与模块规则同时生效时互相矛盾。

**建议**：在相关实现任务之前同步规则，更新 Service 提案入口、Storage 的类型依赖、Node 的文件清单，并为新增 `metadata_app` 明确模块规则。

### H8 旧 C++ API 删除及结果迁移语义不完整

**位置**：`modules/raft/node/raft_node.h:224-229`；`plan.md:204-217,441-447`；`tasks.md:T011、T018、T031、T034`

没有完全说明 `Propose(const Command&)`、`Command::Serialize()`、`ProposeMetadata` 的处置方式、适配器结果映射，以及 Metadata RPC 如何取得业务 Apply 结果。

**影响**：可能留下旧入口或重复业务逻辑，或无法维持原 RPC 响应语义。

**建议**：通过 contracts 给出旧接口到新接口的映射表，并逐项列出仓库内调用方和测试辅助的迁移路径。

## MEDIUM

### M1 最小接口集没有冻结

计划同时提出 `StateHooks`、`ProposeAsync`、`MetadataProposalAdapter`、`MetadataNode`、三个拆分源文件、多个 runtime target 和安装代次字段，其中部分尚未证明必须公开。

**建议**：明确公共接口、Core 内部 helper、业务装配接口和不允许提前公开的扩展点。

### M2 生命周期与并发契约仍是说明性内容

**位置**：`plan.md:398-429`；`tasks.md:T040、T045`

callback 执行线程、重入、Stop 与 callback 顺序、拒绝时是否同步回调、`StateHooks` 可否访问状态机，以及安装失败时查询视图的规则，没有正式接口合同。

**建议**：加入明确的生命周期契约和可执行竞态测试。

### M3 新模块缺少管理边界

计划新增 `modules/raft/metadata_app/`，但现有模块索引和 `AGENTS.md` 没有该目录。

**影响**：业务装配的依赖方向、头文件规则和节点访问边界不清晰。

**建议**：实施前定义模块职责和允许依赖。

### M4 任务路径使用过宽 glob

**位置**：`tasks.md:T019、T022`

任务使用 `command.*`、`metadata_app/*`、`tests/*metadata*` 等范围，无法准确审阅具体修改文件。

**建议**：列出实际源文件和测试文件，特别是 CMake、Service、状态机和辅助代码。

### M5 快照预检查的额外成本没有单独验收

**位置**：`plan.md:373-378,388-390`；`tasks.md:T027-T030`

计划允许快照候选被重新读取，但没有独立记录读取次数与耗时。

**建议**：纳入 C2 的同配置性能对比。

## LOW

### L1 阶段名称重复

Phase 4、5、7 均标记为 `User Story 2`。建议用明确的阶段目标名称区分业务迁移、RPC 注册和调用方迁移。

### L2 测试 suite 与 target 命名不统一

计划混用 `RaftCoreStandaloneTest`、`test_raft_core_standalone` 和 `^RaftCoreStandaloneTest\.`。建议明确 GoogleTest suite 名和 CMake target 名，确保 CTest 过滤有效。

## 需求覆盖摘要

所有显式 FR、NFR、SC 均至少关联一个任务，按任务编号引用统计为 100%。这不代表技术方案和验收语义已经闭合。

| 需求 | 任务 |
|---|---|
| FR-001 | T007-T011、T015、T023、T034、T039 |
| FR-002 | T009-T011、T019、T039 |
| FR-003 | T012、T013、T040、T045 |
| FR-004 | T010、T012、T013、T039、T040、T045 |
| FR-005 | T009、T014、T027、T042 |
| FR-006 | T017-T019、T033、T034、T043 |
| FR-007 | T016、T020、T033、T043 |
| FR-008 | T016、T020-T025、T031-T032、T034、T036、T038、T043 |
| FR-009 | T017-T018、T020、T022、T033、T040、T043、T045 |
| FR-010 | T004、T006、T026-T030、T041、T046 |
| FR-011 | T004-T005、T012、T014、T026、T030、T041-T042、T046 |
| FR-012 | T006、T013、T021、T023-T024、T029、T040、T045 |
| NFR-001 | T001-T002、T005、T007-T008、T011、T015、T025、T028、T034、T037、T044 |
| NFR-002 | T006、T012、T018、T021、T035-T037 |
| NFR-003 | T018、T045 |
| NFR-004 | T003、T005、T007、T019、T025、T027、T031、T046 |
| NFR-005 | T001、T003、T015、T022、T038、T044-T046 |
| SC-01 | T002、T008-T010、T015、T037、T039、T044 |
| SC-02 | T003、T016、T022、T031-T033、T038、T043 |
| SC-03 | T017、T022、T032-T033、T043 |
| SC-04 | T003、T013、T040、T045 |
| SC-05 | T004、T014、T042、T046 |
| SC-06 | T003-T004、T026、T028-T030、T032、T041、T046 |
| SC-07 | T024、T029、T040、T045 |
| SC-08 | T035、T037、T044-T045 |

没有发现完全未关联需求的任务。主要缺口是任务语义、顺序和验收证据不足。

## 统计与结论

- 显式需求：25 项
- 任务：46 项
- 需求引用覆盖率：100%
- CRITICAL：2 项
- HIGH：8 项
- MEDIUM：5 项
- LOW：2 项
- 当前 Core 仍存在 Metadata 类型识别：是
- 通用状态机独立验证：已规划，T009、T010、T039
- 当前 Feature 实现验证：尚未执行

**实施条件结论：当前不具备直接实施条件。** 应先补齐 durability contract 和性能对比验收，再完善接口与快照边界契约、任务顺序、CMake 拆分粒度和模块规则同步。通用性测试已规划，但需要独立构建和运行结果证明解耦完成。
