<!--
Sync Impact Report
Version change: 1.0.0 → 1.1.0 (MINOR)
Modified principles: I–V 保留原文和标题。通过 VI–IX 扩展其在对象存储中的适用范围。
Added sections:
- VI. 共用 Raft Core 与组间隔离
- VII. 一致性写入与分阶段确认
- VIII. 模块职责与资源所有权
- IX. 当前 Feature 授权与增量交付
Expanded sections: Engineering Boundaries、Planning And Quality Gates、Governance
Removed sections: 无
Templates requiring updates:
- ✅ .specify/templates/constitution-template.md 已核对，通用标题层级和版本字段适用。
- ⚠ .specify/templates/spec-template.md 已列非目标，待补授权项和受管数据的成功条件。
- ⚠ .specify/templates/plan-template.md 待补对象存储模块、组隔离、依赖和资源检查。
- ⚠ .specify/templates/tasks-template.md 待统一“测试可选”与高风险回归必做的表述，
  补充分阶段验收、证据收集和范围核对。
- .specify/templates/commands/*.md 不存在，无命令模板可同步。
Follow-up: 本次只修订宪章。以下为冲突与修订建议，均未修改对应文件。
- 旧宪章 Engineering Boundaries 已有 Feature 例外。根 AGENTS.md 的全局硬规则
  对业务、协议、持久化格式、公共 API 和命名一律禁止修改。建议按原则 IX 限定为
  禁止未经当前 Feature 明确授权的变更。保留测试、持久化和禁止顺手改行为的硬约束。
- 根 AGENTS.md 的 KV 定位和 CMake 路径限制未覆盖对象存储及新依赖。
  建议更新模块索引，仅允许已授权的必要构建变更，默认保留已有 target。
- modules/raft/{common,service,state_machine,storage}/AGENTS.md 的命令、RPC 与格式限制
  建议同步原则 IX，保留兼容、迁移、恢复和回归要求。
- modules/store/{node,transfer,upload}/AGENTS.md 对正文入日志的禁令需区分 Meta 和 Data。
  建议维持客户端与适配层禁止直写日志，仅允许 Data Raft 持久化受管块。
- modules/rdma/AGENTS.md 的本地 durable ACK 仅证明本地落盘。建议补上受管块的
  共识提交及本地 Apply 条件，并对齐变更授权限制。
Deferred placeholders: 无
-->

# CQUPT_Raft Constitution

本次固定集群重构以《CQUPT Object Storage 固定集群优化与接口设计》为总纲。
原则 I–V 保留既有基线、持久化、恢复与一致性、跨平台和可观测性要求。
原则 VI–IX 将这些要求落实到对象存储。目标架构不代表当前实现进度，也不授予实施权限。

## Core Principles

### I. Preserve The Verified Core
CQUPT_Raft is an existing C++ Raft project with verified election, replication,
snapshot, catch-up, and restart-recovery paths. All future planning MUST start
from an explicit capability baseline and MUST treat already implemented,
stable, and test-backed behavior as protected scope. Work MUST industrialize
gaps, risks, and weak guarantees instead of replanning or rewriting proven
paths. Big-bang rewrites, architecture resets, and speculative redesigns are
prohibited unless the feature explicitly justifies them and preserves existing
behavior with regression evidence.

Rationale: the project has moved beyond a greenfield demo; momentum now comes
from controlled strengthening, not restarts.

### II. Durability Contract Before Convenience
Any work touching `modules/raft/storage`, snapshot publish, restart recovery,
or related file I/O MUST define its durability contract before implementation.
Required durability operations MUST not silently degrade across platforms.
When Linux, Windows, and macOS cannot provide equivalent guarantees, the code
MUST either provide an explicit fallback contract or return a clear error. No
change may alter persisted formats, checksums, publish ordering semantics, or
recovery order unless the feature explicitly scopes migration, compatibility,
and regression coverage.

Rationale: log persistence, snapshot publish, and crash consistency are core
product properties, not optional implementation details.

### III. Recovery And Consistency First
Any change touching `node`, `replication`, `storage`, `state_machine`, `proto`,
or recovery orchestration MUST preserve leader election safety, term and vote
recovery, log matching, majority commit, commit/apply ordering, snapshot
install semantics, follower catch-up, and restart recovery. Such work MUST add
or update targeted tests for the normal path and the relevant failure,
recovery, or restart path. Linux-specific crash or failure-injection tests are
allowed, but they MUST be clearly isolated and MUST not be the only evidence
for cross-platform correctness.

Rationale: consistency bugs usually surface at boundaries between steady-state
replication and recovery behavior.

### IV. Cross-Platform By Default, Linux By Primary Validation
Linux is the primary development and validation environment, but repository
design MUST remain cross-platform. New code MUST prefer `std::filesystem`,
portable path handling, and generator-agnostic CMake. Linux-specific scripts,
signals, process control, `fsync`, and failure-injection mechanisms MUST be
isolated, labeled, and paired with either platform-neutral validation,
Windows/macOS adaptation tasks, or explicit deferred follow-up. Hard-coded
Linux-only paths, directory semantics, or shell assumptions in shared code are
prohibited.

Rationale: the product target is a cross-platform consistency layer, even when
full crash semantics are first validated on Linux.

### V. Observability And Minimal Surface Change
Industrialization work MUST improve diagnosability and control blast radius.
Changes MUST prefer local `.cpp` helpers, narrow abstractions, and
module-boundary-preserving refactors over public API changes, renames, or broad
reorganization. New tests, scripts, validation tools, small supporting modules,
and observability improvements are encouraged when they reduce operational
risk. Structured errors, recovery diagnostics, metrics, and reproducible test
artifacts are mandatory for new high-risk work.

Rationale: maintainability comes from better evidence and narrower changes, not
from cosmetic churn.

### VI. 共用 Raft Core 与组间隔离

- Meta Raft 和 Data Raft 必须共用一套 Raft Core、复制算法和日志存储实现。
  Core 管理选举、日志匹配、提交和有序 Apply，通过接口使用日志存储与状态机。
  业务服务在应用层组装。Core 不得依赖具体业务状态机、解释对象语义或操作业务表。
- 日志存储负责 WAL、硬状态及持久化确认。状态机解释本组已提交的命令，
  业务存储负责本地读写。业务模块只能通过提案、查询等公开接口与共识层交互，
  禁止直接修改任期、投票、日志、复制进度、提交位置或应用位置。
- 每组必须独立维护成员、任期、投票、日志、快照边界、各 Peer 进度及状态机上下文。
  RPC 和异步结果必须能关联到正确的组与请求。未知组必须明确拒绝，禁止回落到默认组。
  同组按序应用，始终满足 `LastApplied ≤ CommitIndex ≤ LastLogIndex`。
  共享执行器、连接或存储设备不得造成跨组推进。

### VII. 一致性写入与分阶段确认

- Meta 的业务日志仅记录元数据操作。对象正文禁止进入 Meta 日志或快照。业务表与查询索引
  只能由 MetadataStateMachine 根据已提交命令更新。恢复时从实际加载的快照边界衔接重放，
  无快照时必须从完整的已提交日志重建，禁止仅凭已保存的应用位置推定内存状态已恢复。
- 对 Data Raft 管理的块，所有写入必须经过对应组的一致性协议。仅允许
  DataStateMachine 按提交顺序调用 ChunkStore 应用业务写入。客户端、gRPC、RDMA、
  旧接口及维护任务均不得旁路修改受管数据。重放和快照安装必须遵守对应组的恢复契约。
- Follower 只有在对应 WAL 持久化后才可确认复制，获知提交位置后才能 Apply。
  Leader 必须在本地日志持久化后才能计入自身副本。只有按 Raft 规则取得多数派提交、
  Leader 本地 Apply 完成且 ChunkStore 确认持久化后，才能向客户端确认 Chunk 成功。
  传输完成、队列接收、单副本落盘均不足以证明该结果。gRPC 与 RDMA 遵循同一契约。
- 创建占位后对象处于 `PENDING`。客户端必须收齐所有预期块的成功确认再提交清单。
  Meta 必须核对占位身份、版本和清单完整性。只有 `CommitObject` 已提交并应用，
  对象进入 `COMMITTED` 后，普通 Head、List 和下载才可见。禁止将成员表当作落盘证明。

### VIII. 模块职责与资源所有权

- 每个模块必须遵循单一职责、高内聚、低耦合，明确输入、输出、可修改的状态和依赖方向。
  所有关键接口必须有中文职责说明，写明成功条件、失败语义及适用的所有权和并发约束。
  说明放在接口声明或可直接定位的模块文档中。
- 优先复用已验证实现。禁止巨型类混合独立职责、跨层循环依赖和重复实现。
  引入抽象、继承或设计模式必须说明当前需要隔离的依赖或具体变化点。
  禁止为后续 Feature 预建空框架、空服务或无调用需求的后台任务。
- 异步请求、缓冲区、文件、连接和线程必须明确所有者、移交方式、最终释放时点及
  取消和关闭路径。最后一个使用者释放前禁止复用缓冲区。并发任务和在途字节必须有界，
  额度耗尽时必须施加背压。禁止按块创建线程池或在锁内执行无关的耗时操作。
- 设计评审必须说明关键路径的复制次数、线程与锁的使用依据，消除不必要的复制、
  线程创建和锁竞争。禁止以降低一致性、校验或持久化保证换取性能。

### IX. 当前 Feature 授权与增量交付

- 仅实现用户明确授权给当前 Feature 的能力。规格必须列明目标、允许的变化、
  受影响模块、非目标及验收条件。计划和任务必须可追溯到这些要求，禁止自行扩大范围、
  提前实现后续 Feature 或借修复编译问题改变业务行为。
- 默认禁止修改业务逻辑、接口及公共 API 行为、协议语义、持久化格式、类名、
  函数名和命名空间。只有当前 Feature 明确授权的具体变更才可例外。
  实施前必须说明必要性、影响范围、兼容与迁移策略及回归验证方式。
  无迁移需求时说明依据。未授权部分保持原有行为。
- 必须增量重构，每个阶段独立可验收。除明确授权的替换或退役外，保留上一阶段已验证的
  可运行路径。旧路径必须与新受管数据隔离。发现必须越界的依赖时，
  先列出冲突及最小变更方案，在获得明确授权并更新范围前不得实施越界部分。
- 禁止删除测试、跳过失败测试、削弱断言或掩盖失败。禁止以空实现、硬编码结果、
  伪造成功或未执行的验证完成任务。未实现能力必须明确报告不可用。

## Engineering Boundaries

- **固定集群**采用一个 Meta Group、多个 Data Group，每个 PG 对应一个
  Data Group。固定 PG 数和副本成员，各组独立选举 Leader。Client 按稳定规则计算 PGID，
  从 Monitor 获取地址与 Leader 提示，正常无重试时每块仅向 Leader 发送一份。
  Store 必须校验组身份与领导权。注册、心跳和换届不得改变成员或布局。
  在线扩容、迁移、自动再均衡和 Meta 多分片不属于本轮范围。
- **新布局中的每个非空 Chunk** 对应一条可重放的二进制 Data 日志，
  有效负载上限为 4 MiB，空对象无数据日志。不得只记录临时内存地址。
  WAL 必须增量追加并按字节分段，硬状态独立更新，禁止为普通追加或任期变化重写历史段。
  没有完整可恢复的 Data 检查点及安装协议前，禁止自动回收 Data WAL 前缀。
- **Meta** 使用内存有序索引和一致快照，保留去重、删除和重放语义。
  旧清单按原副本列表和偏移读取，新清单显式区分布局与 PGID，必须能表达 PG 0。
  逻辑清单兼容不等同于磁盘格式兼容。格式变化仍须满足原则 II 和 IX。
- **C++ 实现**优先修改 `.cpp`。头文件仅放接口、类型、常量、必要注释及轻量 inline。
  复杂业务逻辑、共识状态转换、I/O、RPC 处理、持久化发布与恢复流程和平台调用
  必须放在 `.cpp`。修改头文件必须说明原因和影响范围。新增模块必须对应实际职责，
  如持久化、平台适配、诊断或验证，禁止借拆分重写无关模块。
- **高风险变更**包括对 `proto/`、Raft 节点、复制、存储、状态机、服务、受管数据写入、
  并发资源、快照、追赶、重启或崩溃恢复及相关测试的修改。必须最小化变更文件，
  记录受影响的不变量，并核对契约使用方。必要持久化操作严禁以空操作返回成功。
  平台差异必须按原则 II 明示，较弱保证不得冒充满足必要持久化条件。

## Planning And Quality Gates

1. **规格与计划**必须区分已验证且受保护、已实现但验证不足、已实现但存在风险、
   尚缺失的能力。除明确授权的可靠性、可维护性、可观测性或跨平台加固外，
   禁止重复安排已验证能力的实现。示例拓扑、类名和并发窗口不自动成为需求。
2. **设计评审**必须核对模块输入输出、写入权限、依赖方向、资源上限和失败处理。
   涉及持久化、恢复、快照、复制或跨平台行为时，计划必须列出受影响模块及不变量、
   崩溃或重启窗口、Linux 验证范围、Windows/macOS 的适配或显式降级契约，
   以及具体 CTest 入口和适用的平台脚本。未经验证的平台必须单列。
3. **任务与回归**必须覆盖直接受影响的行为。高风险修改必须新增或更新正常路径
   及相关失败、恢复或重启测试，并安排必要的诊断、日志与产物采集。
   本轮优先验收固定集群正常读写，不要求为无关路径新建完整故障注入平台。
   模板中的可选测试标记不得免除高风险回归。
4. **阶段验收**必须事先给出输入、可观察顺序、预期结果和验证方法，完成时记录
   实际结果与证据。固定集群功能按适用范围关联总纲第 12 节用例或边界检查。
   涉及多组时验证同索引隔离与未知组拒绝，涉及写入时分别验证传输、WAL 持久化、
   提交、Apply、Chunk 成功及对象发布。未经验证的项目不得标记通过。
5. **性能验收**必须在相同输入和配置下比较。按涉及的路径分别计量源文件读取、
   Client 发送、Store 间复制、WAL 与 ChunkStore 写入及在途资源峰值。
   单遍上传、按偏移并行下载及真实 RDMA 传输必须有相应实测证据。
   禁止以库可用、模拟响应或理论算例代替实测，也不得在诊断中记录对象正文。

## Governance

- 本宪章优先于 Spec Kit 的默认假设。总纲规定目标架构，当前 Feature 的明确授权
  决定可实施范围。宪章、总纲和自动生成的任务均不得用于绕过仍有效的根目录或模块
  `AGENTS.md`。如有冲突，必须列明条款、影响和建议修订，冲突解决前保留原保护。
- 每份规格、实施计划、任务清单和高风险评审都必须检查宪章合规性，注明适用原则、
  授权依据、风险与验收证据或验证计划。研究前和设计完成后复核，交付前核对实际差异。
- 修订必须显式提出变更理由、受影响原则和兼容性，更新版本、修订日期及同步影响报告，
  核对并同步依赖模板和运行指引。授权范围不包含关联文件时，必须逐项登记待同步内容，
  待获授权后处理，禁止把建议写成已经生效的规则。
- 采用语义化版本。删除或不兼容地重定义治理原则升 MAJOR，新增原则或实质扩展约束
  升 MINOR，仅澄清措辞且不改变原意升 PATCH。保留首次批准日期。

**Version**: 1.1.0 | **Ratified**: 2026-05-11 | **Last Amended**: 2026-12-22
