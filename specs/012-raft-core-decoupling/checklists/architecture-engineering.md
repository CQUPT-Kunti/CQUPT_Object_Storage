# 架构与工程质量检查清单：Raft Core 解耦重构

**Purpose**: 评估 Raft Core 解耦重构的需求规格和技术方案是否完整、清晰、一致、可追溯、可独立验收。此清单检查文档质量，不把尚未实现的代码或测试结果视为完成。

**Created**: 2026-12-22

**Feature**: [Raft Core Decoupling 需求规格](../spec.md) · [技术实施方案](../plan.md)

**Audience**: 架构评审、实现前设计评审和 PR 评审

**Depth**: Standard，覆盖架构边界、工程质量、兼容性和验收可执行性

**Note**: 此清单由 `/speckit-checklist` 生成，用于检查需求和设计文档质量。

## 需求完整性

- [ ] CHK001 - 是否明确规定 Raft Core 的完整职责边界，并覆盖选举、任期、日志追加、复制、提交、应用、持久化、快照协调和成员管理？ [Completeness, Spec §FR-001、§FR-003、§FR-010、§FR-011]
- [ ] CHK002 - 是否明确列出 Core 不得承担的 Metadata、Bucket、Object、Manifest、Chunk、业务查询和业务去重职责？ [Completeness, Spec §FR-006、§NFR-001]
- [ ] CHK003 - 是否同时描述 Metadata 业务服务、业务适配器、状态机、Raft Core、共识 RPC 和存储的输入、输出及依赖方向？ [Completeness, Spec §模块职责边界, Plan §3.1]
- [ ] CHK004 - 是否明确规定旧 C++ 业务入口的迁移范围、删除条件和仓库内零残余引用要求？ [Completeness, Spec §FR-008、§SC-01、§SC-02, Plan §8]
- [ ] CHK005 - 是否明确保留 RPC 协议、客户端行为、业务语义、日志编码、WAL、硬状态和快照格式，同时允许仓库内 C++ 调用方迁移？ [Completeness, Spec §NFR-004、§假设与依赖, Plan §8]
- [ ] CHK006 - 是否逐项覆盖总体设计中禁止实现的 Multi-Raft、Data Raft、PG、Monitor、新 WAL、4 MiB 数据日志、RDMA、客户端重构、流水线读写、动态扩容和数据迁移？ [Completeness, Spec §明确禁止事项与范围外需求]

## 架构边界与依赖隔离

- [ ] CHK007 - 是否对“Raft Core 独立于 Metadata”给出可判定标准，包括公开头文件、实现路径、CMake 源文件和传递链接均不依赖 Metadata？ [Clarity, Spec §NFR-001, Plan §4.2、§11.2]
- [ ] CHK008 - 是否明确禁止 Core 通过 `dynamic_cast`、具体前置声明、业务类型字段或业务命令解析器识别 Metadata？ [Completeness, Spec §B02、§B05、§NFR-001, Plan §2.2、§6.1]
- [ ] CHK009 - 是否明确区分共识 RPC 与 Metadata 业务 RPC 的注册者、消息范围、依赖方向和生命周期？ [Clarity, Spec §FR-008、§模块职责边界, Plan §3.1、§7.1]
- [ ] CHK010 - 是否说明 `raft_core`、`metadata_runtime`、协议生成目标、应用目标和测试目标之间的唯一链接方向，并排除旧聚合目标、别名和兼容转接库？ [Clarity, Plan §4.2、§8]
- [ ] CHK011 - 是否规定 `LogRecord`、日志存储、状态机和业务存储的边界，且没有让存储层反向依赖 `RaftNode` 或解释业务内容？ [Consistency, Spec §模块职责边界、§B07, Plan §2.2、§4.1]
- [ ] CHK012 - 是否给出反向依赖、隐藏业务依赖和生成文件依赖的发现范围，包含头文件、源码、CMake、测试辅助、条件编译和传递链接？ [Coverage, Plan §9 删除核对、§11.2]

## 通用提案与透明复制

- [ ] CHK013 - 是否明确普通业务载荷对 Core 透明，Core 只执行通用准入、日志、复制、提交和有序分发，不解析 Metadata 字段？ [Clarity, Spec §FR-002、§FR-003, Plan §5.1]
- [ ] CHK014 - 是否定义业务命令编码、业务校验、请求指纹、请求去重、结果解释与通用提案跟踪的责任边界？ [Completeness, Spec §FR-006、§关键实体, Plan §5.3]
- [ ] CHK015 - 是否明确合法载荷、空载荷、超限载荷、内部保留值、历史日志载荷和控制命令的判定规则，且不把新的准入规则错误应用到历史数据？ [Clarity, Spec §FR-002、§FR-005, Plan §5.1]
- [ ] CHK016 - 是否明确一个简单记录型状态机接入时所需的最小输入、输出、启动条件和禁止的 Metadata 依赖？ [Completeness, Spec §FR-001、§SC-01, Plan §11.1 SC-01]
- [ ] CHK017 - 是否明确普通提案、心跳触发应用、Follower 收到提交位置、启动重放和快照恢复共用同一有序分发语义？ [Consistency, Spec §FR-003、§FR-004, Plan §5.2]
- [ ] CHK018 - 是否规定每条本地提案必须按原始任期和日志索引关联独立完成结果，避免批次结果、心跳结果或索引重用覆盖原提案？ [Clarity, Spec §FR-003、§FR-004、§FR-012, Plan §5.3]

## Commit、Apply 与状态机结果

- [ ] CHK019 - 是否分别定义日志追加成功、复制成功、提交成功、状态机 Apply 成功、`LastApplied` 持久化成功和最终提案成功？ [Completeness, Spec §US3、§FR-003、§FR-004, Plan §5.2、§5.4]
- [ ] CHK020 - 是否明确禁止在未提交、未应用、应用结果未持久化或必要持久化失败时返回提案成功？ [Clarity, Spec §FR-004、§FR-009、§FR-011, Plan §5.3]
- [ ] CHK021 - 是否定义状态机应用失败后的停止位置、后续条目的处理、等待者结果和恢复后的继续条件？ [Coverage, Spec §SC-04、§FR-004, Plan §5.3、§11.1 SC-04]
- [ ] CHK022 - 是否规定业务状态机只通过 `IStateMachine` 接收已提交的内容、索引和任期，不得直接修改 Raft 内部状态？ [Completeness, Spec §FR-004、§模块职责边界, Plan §5.1、§6.1]
- [ ] CHK023 - 是否说明 `IStateMachine` 现有 Apply、SaveSnapshot、LoadSnapshot 契约哪些保持不变，哪些新增控制钩子具有真实使用者和明确失败语义？ [Clarity, Spec §FR-010、§NFR-002, Plan §6.1]
- [ ] CHK024 - 是否定义状态机结果到 `ProposeStatus`、Metadata 业务状态和 RPC 响应的映射层次，并避免 Core 解释业务错误文本？ [Consistency, Spec §FR-009、§模块职责边界, Plan §5.4、§6]

## 线程安全、生命周期与资源边界

- [ ] CHK025 - 是否明确节点、状态机、存储、复制器、共识服务、业务服务、适配器、服务器和快照任务的所有权、借用关系和释放顺序？ [Completeness, Spec §FR-012, Plan §7.1]
- [ ] CHK026 - 是否明确 `mu_`、`apply_mu_`、`snapshot_mu_`、复制器锁和业务请求表锁的保护对象、允许操作、锁顺序及禁止的锁内等待？ [Clarity, Spec §NFR-003、§FR-012, Plan §7.2]
- [ ] CHK027 - 是否规定同步提案、异步提案、RPC 截止、后台复制、停止、回调通知和线程池关闭之间的关系，并说明超时不会撤销已受理工作？ [Completeness, Spec §FR-009、§FR-012, Plan §5.3、§7.1]
- [ ] CHK028 - 是否量化在途提案、结果缓存、线程、Peer 窗口和载荷复制的资源上限，且说明上限来源和释放时机？ [Measurability, Spec §NFR-003, Plan §5.3、§7.2]
- [ ] CHK029 - 是否定义停止期间的新请求、已接纳请求、快照任务、定时器、RPC 回调和等待者各自的终态，避免重复答复和悬空引用？ [Coverage, Spec §SC-07、§FR-012, Plan §7.1、§11.1 SC-07]

## 一致性、持久化与恢复保护

- [ ] CHK030 - 是否明确保留 `LastApplied ≤ CommitIndex ≤ LastLogIndex`、当前任期提交、多数派成员范围、Learner 追赶和成员提升语义？ [Completeness, Spec §FR-005、§FR-011, Plan §5.2、§11.1 SC-05]
- [ ] CHK031 - 是否说明提交索引和应用索引的持久化失败如何传递为失败结果，且禁止通过内存位置比较伪造成功或安全裁剪？ [Clarity, Spec §FR-009、§FR-010、§SC-04, Plan §5.3]
- [ ] CHK032 - 是否分别描述启动恢复、本地生成快照、在线安装快照的顺序、边界核对、失败处理和服务开放时机？ [Completeness, Spec §FR-010、§SC-06, Plan §6.2]
- [ ] CHK033 - 是否明确业务快照内容由状态机核对，Core 只协调候选、预期边界、发布、加载和裁剪，且没有具体 Metadata 类型判断？ [Clarity, Spec §FR-010、§NFR-001, Plan §6.1、§6.2]
- [ ] CHK034 - 是否规定旧日志、旧快照、MDS1/MDS2、损坏候选、索引错配和任期错配的兼容范围，避免将未验证格式写成已支持？ [Coverage, Spec §SC-06、§假设与依赖, Plan §6.2]

## 复杂度、重复实现与禁止事项

- [ ] CHK035 - 是否指出两条现有提案路径的重复共识判断，并明确目标方案只保留一条追加、提交、应用和完成判定路径？ [Completeness, Spec §B03、§NFR-002, Plan §5.2、§12]
- [ ] CHK036 - 是否为每个新增接口或文件说明真实使用者、必要性、输入输出和删除条件，避免为未来 Multi-Raft、Data Raft 或大载荷建立空框架？ [Clarity, Spec §NFR-002、§明确禁止事项与范围外需求, Plan §4.1、§9]
- [ ] CHK037 - 是否明确“业务装配迁移”不等于简单移动文件，并说明依赖方向、生命周期、提案责任和查询责任发生了什么变化？ [Measurability, Spec §FR-008、§NFR-002, Plan §3.2、§12]
- [ ] CHK038 - 是否列出不允许修改的协议语义、WAL 格式、快照格式、业务命令格式、测试数量和失败测试，并定义冲突时的处理方式？ [Consistency, Spec §明确禁止事项与范围外需求、§NFR-004, Plan §8、§10]

## 验收可独立执行性

- [ ] CHK039 - 是否为每项核心架构判断提供独立验收条件，而不是只要求“通过全量测试”或“行为正常”？ [Measurability, Spec §SC-01–§SC-08, Plan §11.1]
- [ ] CHK040 - 是否明确独立测试状态机的可观察输出，包括收到的内容、索引、任期、顺序和应用次数，并排除 Metadata 业务判断？ [Clarity, Spec §FR-001、§SC-01, Plan §11.1 SC-01]
- [ ] CHK041 - 是否分别覆盖多数派可用、失去多数派、已提交未应用、Apply 失败、换主、日志冲突、快照错配和停机等场景？ [Coverage, Spec §SC-03–§SC-07]
- [ ] CHK042 - 是否定义“无 Metadata 依赖”的验收证据，包含纯 Core 目标的源清单、头依赖、生成文件、链接行和独立运行结果？ [Measurability, Spec §SC-01、§NFR-001, Plan §4.2、§11.2]
- [ ] CHK043 - 是否定义旧 C++ 入口删除的可判定证据，包括构造、`ProposeMetadata`、Metadata getter、节点内业务服务成员和仓库内调用引用均为零？ [Completeness, Spec §FR-008、§SC-02, Plan §8、§9、§10]
- [ ] CHK044 - 是否区分“需求已定义”“设计已提出”“代码已实现”“测试已运行”和“平台尚未验证”，避免验收矩阵产生虚假完成结论？ [Clarity, Spec §成功标准、§NFR-005, Plan §11]

## Notes

- 检查项只评估需求和技术设计文字的质量，不代表实现已经完成。
- 每项应在评审时补充结论、文档定位或缺口说明。
- 用户明确要求的架构独立性、透明复制、状态机通用性、依赖方向、职责边界、Commit/Apply、生命周期、一致性保护、禁止事项、验收条件和测试状态机均已纳入。
