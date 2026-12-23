# Raft 核心业务解耦与通用化重构技术方案

**Feature 012 · Raft Core Decoupling**　｜　分支 `012-raft-core-decoupling`　｜　2026-12-22（2026-12-23 按 10 阶段总纲扩写）　｜　技术评审稿

依据 [已确认的规格](spec.md)、[项目宪章 v1.1.0](../../.specify/memory/constitution.md) 和总体设计 V1.1 第 4.1 / 5 / 7 / 11 / 12 节。
源码定位基于 `28c8115` 及当前工作区。以下是拟实施的设计，未构建、运行测试或改变业务代码。

> **范围说明（2026-12-23）**　本文第 1–12 节为 2026-12-22 的单组解耦技术方案（作为基准设计保留）。
> 用户提供的 **10 阶段总纲** 已将范围扩展为 Multi-Raft 纯共识内核，新增内容见文末
> **§13–§18**；两者冲突时以 §13–§18 为准（原“不做 Multi-Raft / 新 WAL / 4 MiB 数据日志”
> 的限制已解除）。第 1–12 节中的接口、职责、兼容与验收约束仍继续适用。

## 1. 设计结论与范围

**已确认的构建边界**　直接把现有 `raft_core` 收敛为唯一的单组共识库，不保留原聚合目标，
不另建平行共识库。应用和测试显式链接所需业务目标。新业务通过通用提案和注入的状态机接入，
共用同一套选举、复制、提交、应用和恢复逻辑。

**建议的源码边界**　保留 `RaftNode` 作为纯共识节点。把业务装配、具体访问器和业务提案迁出，
仓库内依赖旧业务入口的程序和测试改用显式业务装配，旧 C++ 业务入口在迁移完成后删除。
线上 Metadata RPC、客户端行为和已有磁盘数据仍须兼容。源码迁移授权已确认，详见第 8 节。

技术栈沿用 C++20、gRPC、Protobuf、CMake、GoogleTest 和 CTest。每个实例仍管理一个组。
不改变线上协议、日志命令编码、硬状态、分段日志、快照文件和配置默认值，不引入第三方运行库。
不做 Multi-Raft、Data Raft、PG、Monitor、新 WAL、4 MiB 数据日志、新 MetaEngine、RDMA、
客户端或流水线改造、动态扩容、迁移及新的复杂故障恢复。

**首要验收**　在全新构建目录中，独立消费方仅链接共识库和测试运行库，选出 Leader，
提交三条非 Metadata 命令并比对所有副本。另用原入口运行 Metadata、持久化和恢复回归。
缺少任一组证据都不能认定解耦完成。

## 2. 现有架构与依赖清点

### 2.1 当前架构

箭头表示调用或持有关系。节点同时承担业务装配、共识决策和业务请求管理。

```mermaid
flowchart LR
  App["metadata_node_app / raft_demo"] -->|默认构造| N["RaftNode"]
  N <-->|服务注册与业务回调| M["MetadataServiceImpl"]
  N <-->|共识 RPC| R["RaftServiceImpl"]
  N -->|校验与判重| C["MetadataCommand / Command"]
  N -->|构造与快照核对| V["MetadataStateMachine"]
  N -->|旧类型访问器| L["StrongConsistencyMetadataStateMachine"]
  N -->|有序应用| I["IStateMachine"]
  V -.实现.-> I
  L -.实现.-> I
  N --> P["Replicator"]
  N --> S["IRaftStorage / ISnapshotStorage"]
```

### 2.2 直接与间接依赖

| 路径与依据 | 当前承担的职责或隐含依赖 | 处理方式 |
| --- | --- | --- |
| [RaftNode 声明](../../modules/raft/node/raft_node.h#L19)、[公开 API](../../modules/raft/node/raft_node.h#L203)、[私有状态](../../modules/raft/node/raft_node.h#L478) | 包含业务 Command，前置声明两代状态机和 MetadataServiceImpl，公开业务提案和具体 getter，持有服务、等待者和缓存 | 业务入口迁至 Metadata 层，节点公开头不含这些业务类型、字段或前置声明。 |
| [构造](../../modules/raft/node/raft_node.cpp#L426)、[启动及退出](../../modules/raft/node/raft_node.cpp#L554)、[InitServer](../../modules/raft/node/raft_node.cpp#L704) | 默认实例化 V2，注入其他状态机仍注册 Metadata RPC。构造时已经恢复及重放 | 把业务选择和服务注册交给同一个应用装配函数。通用实例必须显式注入，恢复早于开放服务。 |
| [V2 getter](../../modules/raft/node/raft_node.cpp#L1359)、[旧 getter](../../modules/raft/node/raft_node.cpp#L3301) | 可变和只读访问器通过具体类型转换从同一状态机取业务视图 | 业务和测试从装配处取得实际实例的只读视图，不经节点反查。 |
| [Command](../../modules/raft/common/command.h#L11)、[编码](../../modules/raft/common/command.cpp#L27)、[节点校验](../../modules/raft/node/raft_node.cpp#L3311) | 仅有 Metadata 业务类型。普通 Propose 也必须先经过业务编码，校验和追加分别序列化 | 业务侧保留原格式并只生成一次最终载荷，Core 在最终长度上做准入。 |
| [MetadataCommand](../../modules/raft/common/metadata_command.h#L12)、[请求解析](../../modules/raft/node/raft_node.cpp#L2928)、[完成缓存](../../modules/raft/node/raft_node.cpp#L3254) | 命令间接引入业务记录、查询和状态。节点持有 request_id、指纹、在途合并、后台执行、等待与缓存 | 移入 MetadataProposalAdapter。持久化请求记录仍在状态机。 |
| [普通提案](../../modules/raft/node/raft_node.cpp#L2798)、[专用执行](../../modules/raft/node/raft_node.cpp#L3079) | 重复追加、复制、推进、Apply 和结果映射。心跳也可先驱动 Apply，批次返回值不能代表任意一条命令 | 合并共识执行，给每条本地提案单独关联结果。由各自的调用层保留不同的等待与去重语义。 |
| [MetadataServiceImpl 状态映射](../../modules/raft/service/metadata_service_impl.cpp#L92)、[创建](../../modules/raft/service/metadata_service_impl.cpp#L1305)、[读取](../../modules/raft/service/metadata_service_impl.cpp#L1594)、[入群](../../modules/raft/service/metadata_service_impl.cpp#L1762) | 业务 RPC 回调依赖节点的具体 getter、提案、角色、成员摘要，部分状态码取决于消息前缀 | 保持原错误映射和版本分配。查询借用同一 V2 视图。成员操作仅调用原有准入与提升能力。 |
| [IStateMachine](../../modules/raft/state_machine/state_machine_interface.h#L36)、[MetadataStateMachine](../../modules/raft/state_machine/metadata_state_machine.cpp#L1107) | Apply 带索引和任期，保存和加载只收路径。V2 识别内部 NoOp，解码旧裸命令和封装命令，维护对象、清单、去重及应用位置 | 保留契约和业务实现。区分控制条目与业务载荷，补足快照边界核验，见第 6 节。 |
| [StrongConsistencyMetadataStateMachine](../../modules/raft/state_machine/metadata_state_machine.cpp#L2115)、[旧快照读取](../../modules/raft/state_machine/metadata_state_machine.cpp#L2388) | 与 V2 共用文件但记录类型和重放表不同。MDS1 头不含 V2 的应用索引和任期 | 保留显式旧注入与旧测试，旧视图由业务装配提供，不改默认实现，不推断 MDS1 具备双字段校验。 |
| [恢复辅助函数](../../modules/raft/node/raft_node.cpp#L169)、[安装](../../modules/raft/node/raft_node.cpp#L2536)、[启动](../../modules/raft/node/raft_node.cpp#L3722) | 对 V2 做 dynamic_cast 并核验位置，其他类型使用期望位置 | 用装配提供的通用边界检查替代具体类型分支，错误不得推进或裁剪。 |
| [RaftServiceImpl](../../modules/raft/service/raft_service_impl.cpp#L9)、[Replicator](../../modules/raft/replication/replicator.cpp#L228) | 共识 RPC 只处理 Raft 消息，复制器只处理日志和进度，二者借用较重的节点类型并依赖 friend | 保留 RPC、日志匹配、回退及在途策略，继续借用 RaftNode，清除其头文件对业务的依赖。 |
| [IRaftStorage](../../modules/raft/storage/raft_storage.h#L11)、[实现依赖](../../modules/raft/storage/raft_storage.cpp#L30)、[ISnapshotStorage](../../modules/raft/storage/snapshot_storage.h#L43) | 前者为 LogRecord 完整定义包含节点头。后者只管理目录、发布、校验和保留，不解释业务内容 | LogRecord 独立成中性类型。保留 Load/Save 及快照目录接口，文件存储不依赖具体业务。 |
| [metadata_node_app](../../apps/metadata_node_app.cpp#L1564)、[main](../../apps/main.cpp#L306)、[旧测试辅助](../../tests/metadata_raft_test_utils.h#L54) | 应用和测试依赖默认构造、默认服务、具体访问器和原有 RPC 地址 | 迁移应用和测试装配，保留测试断言意图和原 RPC 地址，禁止建立影子状态机。 |
| [生成命令](../../CMakeLists.txt#L126)、[聚合目标](../../CMakeLists.txt#L382)、[测试辅助](../../tests/CMakeLists.txt#L110) | 两批 protoc 命令同时生成多种协议，聚合库还装入 Store、View 等，常用测试函数默认链接 raft_core | 拆开 Raft 协议生成边，单独声明独立测试。拆出业务源，按最终消费方声明依赖。 |

以上覆盖规格涉及的生产依赖和主要调用边界。测试辅助中的同名自由函数不能当作旧类的真实调用证据。
源码分析无法证明仓库外无人使用公开符号，删除规则见第 9 节。

## 3. 目标架构与职责

### 3.1 目标运行关系

```mermaid
flowchart TB
  App["metadata_node_app / raft_demo"] -->|显式组装| A["MetadataNode"]
  A -->|注册业务服务| M["MetadataServiceImpl"]
  A -->|保留只读引用| V["MetadataStateMachine"]
  M -->|写请求| D["MetadataProposalAdapter"]
  M -->|查询| V
  A -->|注入状态机| N
  D -->|已编码载荷| N
  M -->|角色与成员摘要| N
  subgraph Core["raft_core"]
    N["RaftNode"] --> P["Replicator"]
    R["RaftServiceImpl"] --> N
    N --> S["日志与快照存储"]
    N -->|按序分发| I["IStateMachine"]
  end
  V -.实现.-> I
  T["独立测试状态机"] -.另一次单组运行.-> I
```

每个节点只装配一个共识实例和一个真实状态机。虚线代表可替换实现。应用的角色管理、
心跳上报和配置解析保持原样。测试状态机只记录输入及位置，不进入产品。

| 模块 | 输入 → 输出 | 职责边界 |
| --- | --- | --- |
| MetadataNode（业务装配） | 配置 → 运行中的节点与服务 | 创建 V2、保存只读借用、组装适配器和 RPC，协调启停。不镜像共识状态，不复制节点 API。 |
| MetadataServiceImpl | RPC → 既有业务状态码和记录 | 请求预检、版本确定、Leader 提示、查询、响应映射及原有入群调用。不得写业务表。 |
| MetadataProposalAdapter | MetadataCommand → 等待结果 | 校验、编码、指纹、在途合并、有限结果缓存与超时。无多数派判断。 |
| RaftNode | 配置、状态机、通用载荷、对端消息 → 进度与提案结果 | 保留选举、任期、投票、日志追加、复制、提交、应用、内部成员控制、持久化和快照协调。 |
| RaftServiceImpl / Replicator | 共识消息 ↔ 进度与冲突提示 | 仅转发共识 RPC 与计时，复制器保留现有按 Peer 的窗口、匹配、回退与快照切换。 |
| IRaftStorage / ISnapshotStorage | 状态、文件、边界 ↔ 持久化结果 | 沿用现有校验与发布。通用存储不解码业务内容。 |
| IStateMachine 及两代 Metadata 实现 | 已提交操作和快照 ↔ 业务结果、视图、快照内容 | 各自保留业务索引、持久化请求记录、重放和查询。V2 是应用默认选择，V1 单独保留。 |

### 3.2 依赖关系对比

| 边界 | 重构前 | 目标 |
| --- | --- | --- |
| 装配 | 节点构造 V2 并注册 Metadata | 外层选择业务，Core 只注册自身共识服务 |
| 写入 | 两套入口独立组织共识步骤 | 业务编码与准入 → 唯一通用执行路径 |
| 查询 | 服务 → 节点 → 具体类型转换 | 服务读取节点状态快照，直接查询同一 V2 只读视图 |
| 存储 | 通过节点头取得 LogRecord | 引用中性记录定义，依赖方向不回到节点 |
| 快照 | Core 识别 V2 | Core 提供预期边界，业务核对内容并返回结果 |
| 链接 | 单一混合库和共用生成步骤 | 业务库单向链接纯 `raft_core`，独立消费者可不生成业务协议 |

## 4. 目录、头文件与 CMake

### 4.1 从现有目录增量拆分

仅列受影响的生产代码。业务装配独立放在 `metadata_app/`，避免让纯模型目录依赖节点或让 RPC 层拥有业务状态。保留 `raftdemo` 命名空间、`modules/` 包含根及共识入口文件名。

```text
现有 modules/raft/                     目标 modules/raft/
  node/raft_node.{h,cpp}                 node/raft_node.{h,cpp}          节点、选举、RPC
                                          node/raft_proposal.cpp          提案、提交与应用
                                          node/raft_snapshot.cpp          快照协调与恢复
                                          node/raft_membership.cpp        成员控制
  common/config.h, propose.h             common/config.h, propose.h      保留
                                          common/log_record.h             中性日志记录
  common/command.*, metadata_*           common/command.*, metadata_*    仅业务目标编译
  metadata/metadata_*.h                  metadata/metadata_*.h           保留业务模型
                                          metadata_app/metadata_proposal_adapter.{h,cpp}
  service/*                              service/*                       解除业务反查
                                          metadata_app/metadata_node.{h,cpp}   应用装配
  state_machine/*                        state_machine/*                 原接口与两代实现
  replication/, storage/, runtime/       replication/, storage/, runtime/
```

- `raft_node.h` 只保留配置、通用结果、日志、运行时、通用存储和状态机契约及 Raft 自有协议。
  去掉 `command.h`、Metadata 前置声明、具体访问器、等待表及业务服务成员。
  `raft_service_impl.h`、`replicator.h` 继续前置声明 `RaftNode`，限于现有两个共识协作者的
  friend 关系，不为业务服务新增 friend。
- `common/log_record.h` 收纳 `LogRecord` 原字段，节点和日志存储共同包含。
  `raft_storage.cpp` 不再包含节点头。`snapshot_storage.h` 保持纯文件与目录契约。
- `metadata_service_impl.h` 前置声明节点、业务适配器和 V2 视图，具体定义由实现文件包含。
  MetadataCommand 及旧 Command 留原路径，只有业务目标消费。核心公开头、实现及传递依赖
  均不能出现这些业务类型。新关键接口须有中文职责、所有权、时限与失败说明。

### 4.2 正式目标与生成边

```mermaid
flowchart LR
  T["独立共识测试"] --> C["raft_core"]
  T --> G["GTest::gtest_main"]
  A["metadata_node_app"] --> M["metadata_runtime"]
  Demo["raft_demo"] --> M
  M --> C
  M --> MP["metadata_proto"]
  C --> R["raft_proto"]
  R --> Gen["仅 raft.proto 生成"]
  C --> TH["Threads"]
  A --> V["View / 集群配置"]
  St["storage_node_app"] --> S["Store"]
  St --> V
  Cl["storage_client"] --> Tr["传输编排"]
  Tr --> MP
  Tr --> S
  Tr --> V
```

1. **协议生成**。从原两批 `add_custom_command` 的输入、输出与 `DEPENDS` 同时移除
   `raft.proto` 和四个 Raft 生成文件。给 `raft_proto` 独立的 C++、gRPC 生成规则，
   仅依赖本协议和相应工具。复用 job pool、交叉编译工具、生成目录及 Windows 链接规则。
   剩余业务批次保留原依赖，同一输出仅一个生成者。禁止共识协议 import 业务协议。
2. **唯一共识目标**。`raft_core` 编译节点及拆分单元、RaftServiceImpl、Replicator、
   两个存储实现、定时器和线程池。`PUBLIC` 公开 `modules/` 与 `raft_proto`，
   `PRIVATE` 链接 `Threads::Threads`。`raft_proto` 传递原 Protobuf 和 gRPC 运行库。
   `PRIVATE metadata_proto` 也必须去掉，静态库私有边仍可能传播到最终链接。
3. **按真实消费拆出业务**。建议 `metadata_runtime` 编译两代状态机、命令编解码、
   提案适配、MetadataServiceImpl 与装配。它单向依赖 `raft_core` 和 `metadata_proto`。
   公开头使用的契约为 PUBLIC，其余为 PRIVATE。`raft_metadata_client` 仍仅链接其业务协议。
4. **移出其余混合源**。建议按现有源清单分为 `cluster_config`（配置与身份）、`view_runtime`
   （注册、服务、客户端及 view_proto）、`store_runtime`（原 Store 非 transfer 源及 storage_node_proto）
   和 `store_transfer`（三个 transfer 源，依赖 Store、View 和 metadata_proto）。
   只调整构建归属，按实际引用显式补足配置、Threads 和协议边。若独立消费者需要中性定时器或
   线程池，按实证抽出共享运行时；不得通过业务目标反向给核心补符号。无消费方不新建目标。
5. **最终用户**。去掉 `raft_add_optional_app_target` 对核心的无条件链接。
   `metadata_node_app` 链接 metadata_runtime、配置和 View，`raft_demo` 链接 metadata_runtime；
   view_node_app、storage_node_app、storage_client、storage_bench 各自显式链接所需组件。保留原可选 RDMA 装配及未提交变更，禁止捎带改功能。
   `tests/CMakeLists.txt` 中按实际调用给两个测试辅助函数及直接声明的目标传入依赖，
   不能把旧聚合关系移到测试辅助函数。每个源只归一个生产目标。
6. **独立验证**。单列 `test_raft_core_standalone`，只链接 `raft_core` 与 `GTest::gtest_main`，
   沿用 `PRE_TEST`。新目录先单独构建核心，再构建该测试，最后构建全项目。分别核查生成命令、
   编译依赖、传递链接和运行结果，避免缓存、未抽取静态对象或已有生成头掩盖残留依赖。

## 5. 通用提案与有序应用

### 5.1 建议接口

下列为设计签名，省略命名空间和原有重载。仅示意调用契约，未新增生产代码。

```cpp
// 通用节点。接管一个非空状态机，先恢复，再开放服务。
RaftNode(NodeConfig, snapshotConfig, std::unique_ptr<IStateMachine>, StateHooks = {});
void Start();
void Start(const std::function<void(grpc::ServerBuilder&)>& register_services);

// 两种等待方式共享一条执行路径。完成回调只收一次终态。
ProposeResult Propose(std::string payload);
void ProposeAsync(std::string payload, std::function<void(ProposeResult)> complete);

// 业务层。服务借用同一份已应用视图。
ProposeResult MetadataProposalAdapter::ProposeMetadata(const MetadataCommand&);
MetadataServiceImpl(RaftNode&, MetadataProposalAdapter&, const MetadataStateMachine&);
```

| 接口与使用者 | 必要性及契约 |
| --- | --- |
| 构造注入与 `StateHooks` | 复用原有注入构造和 `IStateMachine`。仅补充原接口无法表达的控制进度通知及快照内容核对，见第 6 节。空指针在启动工作线程、加载数据和服务注册前拒绝。 |
| `Start(register_services)` | 共用原地址和一个 gRPC Server。Core 注册 RaftServiceImpl，构建前同步调用一次外层注册动作，不持有 Builder 引用。无参启动只注册共识服务。 |
| `Propose(payload)` | 独立消费者与同步路径使用。不要求 Metadata 字段。沿用原有提案截止时间与错误结果，业务侧决定如何编码。 |
| `ProposeAsync(payload, complete)` | Metadata 的等待有时限，调用超时后工作仍可能完成。复用节点工作池，接纳后完成一次，拒绝也必须明确完成。无需暴露线程池、Future 框架或另外一套提交算法。 |
| `MetadataProposalAdapter` | 承担已有请求级的校验、合并、等待、结果缓存，提供服务和原业务测试的共同业务入口。它不能直接追加日志。 |
| `GetStatusSnapshot`、`GetCommittedMembershipQuorumSummary`、`IsRunning` 等 | 复用节点只读能力，安装代次扩展见第 7 节。只有原有成员 RPC 继续调用 AddLearner、批量提升等受控入口。 |

**载荷边界**　保留 `LogEntry.command` 和 `LogRecord.command` 及现有大小限制。
普通业务载荷须符合现有 Protobuf string 传输约束。禁止空串、超限值、内部 NoOp 精确值、
成员提升保留前缀和已保留的边界表示进入公开业务提案。
具体保留值包括 `__raft_internal_noop__`、前缀 `__raft_internal_atomic_batch_promote_v1__`
及整体值 `bootstrap`、`snapshot`。按 [ProposalLimits](../../modules/raft/common/config.h#L17)
对最终载荷计字节，默认上限为 1 MiB。历史日志按原有位置和编码识别，
不把任意正文子串认成控制命令，不把新的准入限制回套到旧数据。验证时使用带分隔符的普通文本。
本次不承诺任意二进制字节、4 MiB 数据或新的字段编号。

**序列化边界**　业务服务先构造已确定版本和时间的 MetadataCommand，业务适配完成校验、
计算指纹及一次最终封装，保留原 `META|长度|载荷` 和旧裸命令读取能力。原 `Command` 可继续
作为业务编解码工具。Core 的重放、复制、校验和提交均不调用其解析器，不根据业务前缀分支。

### 5.2 Propose 到 Apply 完整时序

```mermaid
sequenceDiagram
    participant U as 调用方
    participant B as 业务服务与适配
    participant L as Leader
    participant W as 本地存储
    participant F as Follower
    participant S as 本地状态机
    U->>B: 写请求
    B->>B: 校验、定版、判重
    alt 冲突、过载或已完成重试
        B-->>U: 原有错误或可重用结果
    else 首次请求
        B->>L: ProposeAsync 传入最终载荷
        L->>L: 校验角色与载荷
        alt 未通过准入
            L-->>B: 明确拒绝，未分配索引
            B-->>U: 映射状态和可用的 Leader 提示
        else 允许追加
            L->>W: 保存本地条目与现有硬状态
            W-->>L: 持久化结果
            alt 本地追加失败
                L->>L: 恢复本地进度
                L-->>B: 追加失败
            else 本地追加成功
                L->>L: 登记提案等待者
                loop 所需投票副本
                    L->>F: AppendEntries 与已知提交位置
                    F->>F: 匹配并持久化
                    F-->>L: 持久化确认或拒绝及冲突提示
                    L->>L: 核验并更新进度
                end
                alt 丧失领导权、超时或不足多数派
                    L-->>B: 明确失败或结果未定
                else 满足当前任期提交规则
                    L->>W: 推进并保存 CommitIndex
                    W-->>L: 返回持久化结果
                    alt 必要持久化失败
                        L-->>B: 禁止返回成功
                    else 允许有序应用
                        loop 从 LastApplied 加一到 CommitIndex
                            L->>S: Apply 业务内容、索引与任期
                            S-->>L: 本条应用结果
                            alt 应用失败
                                L->>L: 停止本轮分发
                            else 应用成功
                                L->>W: 保存 LastApplied
                                W-->>L: 确认或报错
                                L->>L: 保存成功才完成
                            end
                        end
                        L-->>B: 完成对应提案，不复用批次结果
                        L->>F: 后续追加或心跳传播提交位置
                        F->>F: 按提交顺序应用
                    end
                end
            end
            B-->>U: 仅对尚未答复的调用映射终态
        end
    end
```

独立调用方从 Leader 的公开提案入口进入。同步调用、心跳、Follower 收到提交位置、
启动重放都复用同一个有序分发器。图中循环展示正常业务条目；内部条目走第 6 节的控制分支。
单节点满足自身多数派后可直接推进。Follower 回包证明日志匹配与持久化，不能推断全部副本已应用。
不要求等待所有 Follower 完成，不调整现有 Peer 并发策略。

提交候选取已生效投票成员的匹配进度，包含 Leader 自己，不含 Learner。对有效投票数 N，
至少需要 ⌊N/2⌋ + 1 票，且仅通过当前任期条目直接推进，旧任期前缀随之提交。
Follower 只按 Leader 已知提交边界和本地已匹配范围推进，不能因收到新条目直接 Apply。

### 5.3 两类跟踪与完成规则

| 维度 | Metadata 业务请求 | Raft 本地提案 |
| --- | --- | --- |
| 身份 | request_id 与原有命令指纹 | 本节点本次运行的原始任期、日志索引和独立完成对象 |
| 生命周期 | 同请求可跨多次 RPC 等待。一个调用超时不取消已受理工作 | 从追加关联到完成、被覆盖、失去资格、内部截止或停机。无常驻业务历史 |
| 状态持有者 | 适配器有界在途表与完成缓存，状态机持久化请求事实 | 节点仅持有有限的本地等待者，恢复和远端条目没有本地等待者也照常执行 |
| 责任 | 判重、冲突、过载、重试、业务响应 | 领导权、持久化、提交、逐条应用及错误关联 |

1. 沿用[现有常量](../../modules/raft/node/raft_node.cpp#L44)的业务侧上限，在途 4、完成缓存 64。
   仅缓存[原有三类终态](../../modules/raft/node/raft_node.cpp#L3277) `kOk`、`kApplyFailed`、`kInvalidCommand`，保持原淘汰顺序。
   已有相同请求先合并，再检查新工作额度。相同编号不同指纹明确冲突。未取得领导权不得用缓存绕过重定向。
2. 业务层按单次 `rpc_deadline` 等待共享工作。到期仅给该调用返回 Timeout，不删除仍执行的记录。
   后台复制沿用[原有时限计算](../../modules/raft/node/raft_node.cpp#L3372)，默认路径为 `ScaleDeadline(rpc_deadline, 20)`。晚到结果只能更新对应工作，不能再写过期的 RPC 响应。
   新任期不复用无效的在途成功，跨任期依靠已复制的业务请求记录防止重复效果。
3. 共识层先占用有界准入额度，工作线程内再核对角色和原任期。追加与登记等待者在同一个
   节点锁区间完成，避免心跳先行应用。对目标 `(term,index)` 再核验日志身份，
   禁止以重用索引或新任期同位置的结果完成旧请求。未分配时索引为 0。
4. [Replicator 返回](../../modules/raft/replication/replicator.cpp#L297)及[心跳](../../modules/raft/node/raft_node.cpp#L1695)
   都可能先推进。每次 Apply 的结果都要在释放应用串行权前归到该条等待者；锁外唤醒。
   即使提案线程稍后看到 `nothing to apply`，也只能读取已登记的真实结果。
   A 成功、B 失败、C 尚未执行时，A 保留成功，B 返回自身失败，C 不得越过 B 或冒用其错误消息。
5. 等待者只允许一次终态转换。更高任期、截断、安装快照或停止时，已知的完成结果不被覆盖；
   无法证明已应用的等待者按既有失败或超时返回。结束路径释放额度和引用。取消等待不得撤销已提交日志。
6. [当前提交推进](../../modules/raft/node/raft_node.cpp#L3519)在保存失败时只记日志，
   [应用推进](../../modules/raft/node/raft_node.cpp#L3611)也可能在内存位置前移后保存失败。
   设计要求把必要持久化失败传播到关联提案，不能靠位置比较补报成功。已提交或已执行的效果
   不得随意回滚或再次调用 Apply。保留诊断并阻止不可信位置触发成功和前缀回收；
   若基线证明需要改变既有故障恢复策略，单列评审，不在拆分中增加自动恢复协议。

### 5.4 查询及错误映射

- Head、List 复用 [现有准入顺序](../../modules/raft/service/metadata_service_impl.cpp#L661)，
  核对截止、运行状态及 Leader 角色，随后通过同一 V2 的只读方法取已应用视图。
  返回原有过滤、分页、未找到和重定向结果，不生成查询日志，不引入 ReadIndex 或租约。
  角色快照与查询之间可能换主，保持现有 Leader 本地读承诺。
- 业务预检保留现有版本分配、请求上下文及冲突顺序，不顺便修订 Manifest 或版本业务规则。
  [状态映射](../../modules/raft/service/metadata_service_impl.cpp#L92)仍在业务层处理重放、
  冲突、非法请求、超时和过载等消息前缀。Core 传递状态机原结果，不解析业务错误字符串。
  对比 RPC 状态、业务状态、request_id、Leader 提示和索引，不能只核对传输成功。

共识层沿用 [ProposeStatus](../../modules/raft/common/propose.h#L8)。未运行返回 `kNodeStopping`，
角色不符返回 `kNotLeader`，非法载荷返回 `kInvalidCommand`，额度耗尽返回 `kOverloaded`。
截止、复制、提交和应用失败分别对应 `kTimeout`、`kReplicationFailed`、`kCommitFailed`、
`kApplyFailed`。持久化失败沿用所在阶段的错误并附诊断，不缓存未确认的成功。
只有条目确实提交、对应 Apply 成功且必要保存完成才可返回 `kOk`。
保留节点提案成功、失败计数与业务 RPC 延迟统计的原有口径，外层合并或拒绝不得导致同一条日志重复计数。

## 6. 内部控制、快照和恢复

### 6.1 最小状态机扩展

保留 `IStateMachine::Apply(index,term,data)`、`SaveSnapshot(path)` 和 `LoadSnapshot(path)`。
现有加载结果只有状态与消息，无法取得内容中的索引和任期。建议构造时携带两个有真实消费者的
可选操作，组成简单值类型 `StateHooks`，不引入新的状态机继承层次或全局注册表。

| 操作 | 输入与行为 | 缺省限制 |
| --- | --- | --- |
| `on_noop(index, term)` | 内核识别原 NoOp。V2 绑定原有仅更新应用位置的逻辑，返回 ApplyResult。记录型状态机不收到业务写入。 | 无业务位置要求的实现仅推进 Raft 位置。内部成员提升继续调用原控制解析与原子应用，不让业务解释投票集。 |
| `check_snapshot(path, expected_index, expected_term)` | V2 复用其快照解析与一致性校验，读取候选文件的真实边界，与预期比较并返回 SnapshotResult。不修改在线状态。 | V2 装配必填。无检查能力的通用实例须显式关闭快照或在相关操作明确失败。旧 MDS1 仅按原有格式约束验证，不伪造内容边界。 |

V2 的位置更新可复用已有 NoOp 分支并提取同一业务 helper，旧的直接 Apply 测试保持原语义。
不为每条普通应用再增加通知。快照核对可将 V2 已有解析、校验及提交到内存三步分开，
复用同一解析器，不维护另一套磁盘解码。优先消除类型依赖，若预检引入重复读取则记录
快照路径成本，禁止为优化省略实际核验。业务检查由外层绑定，Core 无 dynamic_cast 或 V1/V2 分支。

### 6.2 三条路径的顺序

| 路径 | 必须保留的顺序 | 拒绝条件 |
| --- | --- | --- |
| 本地生成 | 在 apply_mu_ 下采集同一时点的索引、任期和业务视图 → 生成临时文件 → 核对内容 → 现有存储发布 → 再核对可裁剪性 → 保存压缩状态 → 按规则清理 | 边界不一致、发布或必要保存失败须记录失败，不能据此继续回收。 |
| 启动恢复 | 校验节点身份 → 加载硬状态与日志 → 按现有可信目录顺序核对候选 → 加载有效快照 → 恢复边界 → 只重放已提交尾部 → 开放服务 | 损坏和错位候选按原规则跳过或失败。无快照时须有可重放的完整已提交前缀；不得把保存的 LastApplied 直接当作已恢复内存。 |
| 在线安装 | 检查任期及新旧程度 → 临时文件内容预检 → 复用原 SaveSnapshotFile → 在应用串行区复核任期、边界与候选 → 加载 → 复核后按原规则处理后缀并保存进度 → 回复 | 旧任期、错位文件、加载或持久化失败不能报成功。不得越过新的本地应用位置或用错误快照污染查询视图。 |

当前[安装](../../modules/raft/node/raft_node.cpp#L2518)先发布、再加载、最后做类型核对。
建议在原发布顺序前补无副作用的候选核对，并确保加载的正是被核对的不可变文件。
V2 在临时容器中完成解析，沿用成功后才替换状态的方式。安装与本地保存不得并发覆盖同一路径。
若安装跨越任期或位置变化，候选在最终确认前不能向查询开放；无法证明内存与日志一致时拒绝继续服务，
沿用已有失败处理，禁止假报成功。

**重复请求与成员提升**　[重复请求](../../tests/metadata_state_machine_test.cpp#L755)仍保留原业务应用位置，
成员提升也不必产生业务记录。若快照视图实际位置落后本次选定的 Raft 位置，就放弃该候选并
保留日志，等后续可验证边界再保存。不得篡改业务请求记录、补造索引或修改 MDS1/MDS2 格式。

## 7. 所有权、锁与执行边界

### 7.1 构造、运行与释放

1. `MetadataNode` 是业务应用的资源所有者。构造 V2，保留稳定地址的只读借用，将唯一所有权和绑定到该实例的操作一起交给 `RaftNode`。节点由 `shared_ptr` 持有，延续定时器和异步工作使用 `weak_from_this` 的方式。构造期不得依靠尚未建立的共享引用启动回调。
2. 节点拥有状态机、存储、复制器、共识服务和服务器。恢复完成后，装配方构造适配器和业务服务，再调用注册函数。服务仅借用节点、适配器和同一只读视图。注册函数不能保存 Builder，也不能启动第二个监听端口。启动失败按已完成步骤逆序释放。
3. 业务 RPC 线程只等待自己的截止时间。适配器共享完成对象，异步任务只持有必要的载荷和工作状态，不捕获 RPC 栈、响应指针或悬空的服务引用。任务拿不到节点时也要完成失败。同步入口在调用线程复用执行函数，禁止工作线程排队后等待同池任务。
4. `Stop` 在管理线程关闭业务与通用准入、停止调度，通知未决等待者并发起服务器关闭。已受理的任务最终完成或明确失败，等待处理中的 RPC、定时器、快照与工作池退出。最后释放服务器和服务、适配器、节点及其状态机。不得在自身工作线程 join，不得在持有节点锁时等待排空。重复停止不得重复答复。
5. [ThreadPool::Submit](../../modules/raft/runtime/thread_pool.cpp#L27) 停机后会直接返回。建议仅增补返回接纳结果的 `TrySubmit`，在队列锁内判断并入队，原 `Submit` 继续委托。被拒绝的提案立即归还额度并完成停止错误。入队前已占用额度，不能把无界排队隐藏在在途表之外。

### 7.2 锁与同步约定

| 保护对象 | 允许的操作 | 必须在锁外进行的操作 |
| --- | --- | --- |
| `mu_` | 角色、任期、日志与成员、进度、提案登记和终态竞争。保留原有锁内必要持久化顺序 | 网络等待、业务 Apply、业务回调、等待通知、线程 join。不要顺带将 PersistStateLocked 改成异步写。 |
| `apply_mu_` | 串行应用、快照一致视图及安装切换。先取应用锁，再短取 `mu_` 选条目和确认进度 | 持 `mu_` 反向等待应用锁、外部完成回调。跨锁释放后使用稳定的条目副本或受保护的不可变所有权。 |
| `snapshot_mu_` | 仅协调任务标志、停止和唤醒 | 进入应用区前释放，文件读写不占用该调度锁。 |
| Replicator 的锁 | 保护单 Peer 进度，保留原有取节点锁方向 | 节点锁内不反向进入复制器，不在节点锁内等待 Peer RPC。 |
| 业务请求表、等待对象与 V2 内部锁 | 表锁仅查找、登记、移除与淘汰。条件变量按谓词等待。业务视图由 V2 自己同步 | 不带表锁调用节点、做网络 I/O 或等待结果。V2 不回调 Raft。 |

安装期间要隔离尚未确认的视图。在调用 `OnInstallSnapshot` 的通用安装路径设置受节点锁保护的安装状态和代次，
建议在 `NodeStatusSnapshot` 中增加 `installing_snapshot` 和 `snapshot_generation` 两个只读字段，
开始切换时标记并递增代次。服务在读取前后均须确认没有安装任务正在切换视图、代次一致且服务可用，
否则丢弃结果并按已有不可用语义返回。
代次复核复用 `GetStatusSnapshot`，避免把业务锁传给 Core。
普通写入和快照生成不引入全局读写锁。安装失败且内存已变更时保持不可读并停止受理，不能解除标记继续服务。

**资源预算**　沿用现有线程池数量、Peer 窗口、RPC 时限和快照工作线程。业务在途、缓存分别以 4、64 为上限。
通用异步准入在本阶段也限定为最多 4 项，作为独立资源预算，普通同步调用不占用异步队列。
同步等待记录随调用释放，实施前用 P0 并发基线确定同步准入上限，禁止直接套用业务限额导致原调用被拒。
同一载荷在业务编码后移动给节点，保留日志与异步网络所需的稳定数据。记录编码次数、
高水位、超时后剩余工作、锁等待和停止后的引用数，不为提案创建线程。

## 8. 兼容性与授权边界

| 层次 | 目标行为 | 受影响者与验收 |
| --- | --- | --- |
| CMake，已确认 | `raft_core` 直接成为纯共识库。无旧聚合目标、别名、转接库或平行共识实现 | 旧应用和测试必须显式补业务链接，外部消费者也需要调整链接项。不能把目标同名视为原传递依赖仍可用。 |
| C++，已确认 | 迁移全部仓库内业务调用方并删除节点业务入口，仅保留显式注入与共识 API | 源码和 ABI 有变化，需要重新编译。仓库内零残余旧入口引用，仓库外调用方按新业务装配和通用提案 API 迁移。 |
| 对外服务 | 原 Metadata 和 Raft 服务名、地址、消息、错误语义、默认业务选择不变 | 应用默认仍是 V2，原客户端不改。纯共识实例只提供 Raft RPC。 |
| 历史数据 | 无协议字段调整、无 WAL/硬状态/快照格式变化、无需转换数据 | 复用旧文件加载，校验已提交前缀、快照与尾部、历史去重及后续新写。保留跨平台必要落盘语义。 |
| 业务行为 | 保留原始请求、版本、清单、分页、错误和重试契约 | 对比同一输入的 RPC 和业务状态。禁止为简化内核改动服务语义。 |

| 原调用 | 推荐迁移 |
| --- | --- |
| `RaftNode(config)`、`RaftNode(config, snapshot_config)` | 业务应用使用 `MetadataNode` 组装默认 V2，通用应用显式传入状态机。 |
| `Propose(const Command&)` | 业务侧验证并按原编码产生载荷，再调同步通用提案。不同步引入原入口没有的请求缓存。 |
| `ProposeMetadata(const std::string&)` | RPC 和测试调用方迁移到业务适配器。适配器继续使用原解析器处理合法与非法输入，禁止绕开指纹、合并与错误映射。迁移完成后删除该节点成员。 |
| `GetMetadataStateMachineV2()`、`GetMetadataStateMachine()` 及 const 重载 | 调用方使用装配时保留的只读视图。旧 V1 测试显式选用 V1。不得给业务暴露直写方法。 |
| `MetadataServiceImpl` 的节点单参数依赖 | 显式传入节点、业务适配器和只读 V2 视图，注册点迁至应用。 |

**已确认的规则冲突处理**　[根规则](../../AGENTS.md#L68)保护协议、持久化格式和公共行为，
本次授权仅覆盖仓库内 C++ 业务调用入口的迁移和删除。
[服务规则](../../modules/raft/service/AGENTS.md#L19)中的 `RaftNode::ProposeMetadata` 约束随服务改为调用
`MetadataProposalAdapter`，并在实施时同步修订模块规则说明。默认 V2 由业务装配保留，
旧构造、`ProposeMetadata`、Metadata getter 和节点内 Metadata 服务成员全部删除。
不增加委托壳、兼容聚合目标或第二套共识实现。协议、数据、共识、测试和外部 RPC 保护继续有效。

## 9. 源文件修改清单

以下为实施阶段清单。路径以 `modules/raft/` 为基准，应用、测试和构建文件从仓库根起算。
新文件名为建议名。所有头文件仅声明接口、类型、必要注释与轻量操作，复杂逻辑进入对应实现文件。

| 文件 | 动作与原因 | 影响与删除条件 |
| --- | --- | --- |
| `node/raft_node.h`、`node/raft_node.cpp` | 保留节点状态、投票、调度、RPC 编排与启停。注入状态机、通用注册动作与提案执行。替换默认 V2 构造、具体 getter、业务缓存、业务服务成员 | 影响应用、服务、测试、复制及存储。第 8 节确认后，全部调用改造且回归通过才删除旧声明与定义。 |
| 新 `node/raft_proposal.cpp` | 承载唯一追加、复制驱动、提交及有序应用函数，集中管理本地完成对象 | 提取已有成员函数，私有 helper 留实现文件。原两条执行路径的重复片段须在所有调用切换后删除。 |
| 新 `node/raft_snapshot.cpp`、`node/raft_membership.cpp` | 原样提取快照协调、恢复、成员控制及其局部解析，改用通用快照核对 | 保持原成员集合、锁约定和控制编码。只有原位置无调用时移除重复 helper。 |
| 新 `common/log_record.h`、`storage/raft_storage.{h,cpp}` | 集中原日志类型。只在需要完整类型处包含，消除节点头的反向依赖 | 字段顺序、类型和序列化不变。`IRaftStorage` 本身不改。 |
| `common/propose.h`、`common/config.h`、`state_machine/state_machine_interface.h` | 保留状态、结果和配置类型及三个原虚方法。按需更新通用注释。小型 `StateHooks` 值类型放在接口旁 | 不引入 Metadata 类型。检查所有实现是否仍可编译，不新增纯虚函数。 |
| `common/command.{h,cpp}`、`common/metadata_command.{h,cpp}`、`metadata/*.h` | 保留旧格式、记录和校验，仅更改编译归属及调用点 | 仍被历史数据与测试使用，禁止按“核心无引用”删除。 |
| 新 `metadata_app/metadata_proposal_adapter.{h,cpp}` | 接管业务准入、指纹和等待表，返回原结果及诊断。头文件供业务服务和测试使用 | 不依赖私有节点状态，替换专用共识执行函数。 |
| 新 `metadata_app/metadata_node.{h,cpp}` | 统一业务依赖构造、视图绑定、注册和停止 | 供两个应用与真实集成测试复用，避免多套默认配置。 |
| `service/metadata_service_impl.{h,cpp}` | 修改构造依赖。通过适配器写和只读视图查，保留处理函数与 protobuf 映射 | 服务头只前置声明必要类型，消费方显式传参。 |
| `state_machine/metadata_state_machine.{h,cpp}` | 提取 V2 NoOp 进度处理及无副作用快照校验，保留原 Apply 和文件编解码 | 只向业务装配开放所需绑定。保留 StrongConsistencyMetadataStateMachine 和 MDS1。 |
| `runtime/thread_pool.{h,cpp}` | 为现有队列增加可观测的拒绝结果 | 现有调用继续用 Submit。停机与投递竞争要独立验证。 |
| `service/raft_service_impl.*`、`replication/replicator.*`、`storage/snapshot_storage.*`、`proto/*.proto` | 复核编译边和错误传播，默认保留实现与协议 | 只在拆头导致必须补 include 或提交失败必须传播时动相应 C++ 文件。禁止协议和格式改动。 |
| `apps/main.cpp`、`apps/metadata_node_app.cpp` | 统一改用业务装配并保留配置、命令行、集群上报和停止顺序 | 其他程序只调整构建依赖，无业务改造。 |
| 根 `CMakeLists.txt`、`tests/CMakeLists.txt` | 按第 4 节拆生成、源和链接边，单列纯共识用例 | 原聚合源收集及隐式链接在消费方全部显式声明后移除。保留已有开关、测试标签和可选应用。 |
| `tests/metadata_raft_test_utils.h`、`tests/support/raft_snapshot_restart_test_utils.h`、`tests/metadata_state_machine_test.cpp` 及其直接使用者 | 在授权范围内迁移构造、提案与视图获取，保留场景、测试名、断言及故障注入 | [默认装配测试](../../tests/metadata_state_machine_test.cpp#L45)仍要证明实际使用非空 V2、非 V1，初始 index 和 term 都为 0，并验证一次真实写入可见。 |
| 新 `tests/test_raft_core_standalone.cpp` 和既有提交、快照、并发测试 | 独立状态机仅记录实际交付的条目。补提案归属、错误传播、停机和恢复边界测试 | 不引用 Metadata 测试辅助，不以硬编码状态或无操作成功代替真实写入。 |

**删除核对**　先用 CodeGraph 查询调用与影响，区分 [测试辅助函数](../../tests/support/raft_snapshot_restart_test_utils.h#L241)
与类成员。再检查构造重载、函数地址、模板、宏、条件编译、测试辅助和链接脚本中的文字引用。
确认替代路径、授权、仓库内零残余调用、全目标链接与行为证据后，才能移除旧业务入口、
专用共识执行函数、具体类型转换或重复 helper。不能删旧状态机、历史解码器、失败测试或未验证的平台分支。

## 10. 分阶段迁移与回退

各阶段以同一工作区基线比较。每一步保持可构建，避免引入临时聚合库。下表的动作均在实施获授权后执行。

| 阶段 | 改动顺序 | 独立退出条件 |
| --- | --- | --- |
| P0 记录基线 | 确认第 8 节源码契约。记录版本、工作区差异、配置、协议、目标和测试清单。由旧程序生成仅日志与快照加尾部两组隔离样本，保存业务预期及重试结果 | 原应用与受影响测试有可复核结果，两个样本均能由原程序读取并继续写入。已有失败逐项列出。 |
| P1 梳理依赖 | 独立生成 Raft 协议，提取 LogRecord，先在原目标内拆分已有共识实现文件 | 原应用、状态机、选举、复制和存储测试保持基线。生成输出无重复生产者，存储头不再回引节点。 |
| P2 合并提案 | 新增通用入口、队列接纳及逐条完成逻辑，原业务入口暂时共用该路径。保留单一提交判断 | 通过 SC-04、SC-05 与停机拒绝用例。两种业务入口不会各自复制同一命令。 |
| P3 迁移业务与快照 | 建立业务装配与适配器，接入原 V2、明确旧实现、校验快照边界。切换两个应用、服务和相关测试 | SC-02、SC-03、SC-06、SC-07 通过。确认查询读取同一实例、安装错误不污染视图。 |
| P4 收敛共识库 | 在同一个可构建变更中迁移并清零旧 C++ 业务入口引用，删除默认 Metadata 构造、`ProposeMetadata`、具体 getter 和节点内 Metadata 服务成员，拆分业务目标并显式链接所有使用者 | 干净目录单建 `raft_core` 与独立测试，SC-01 通过，核心及消费方均无业务生成、编译或链接依赖。全目标仍能构建。 |
| P5 完成回归 | 全量复查调用、锁、资源、历史文件、异常路径、测试数量及平台覆盖，清理已满足条件的冗余实现 | SC-01 至 SC-08 逐项有证据，未验证项与失败单列，不能用独立测试替代原测试。 |

任一阶段失败先保留样本和诊断，按阶段撤回本次变更，使用独立副本重现。
P4 的目标及调用方要成组回退。禁止覆盖用户已有改动、删除失败测试或在原始样本上反复试写。
回退代码不代表可以回退已提交的业务事实。

## 11. 测试与验收

### 11.1 证据矩阵

预期取自 [SC-01 至 SC-08](spec.md#L229)。表中新增测试和目标均为实施计划，当前没有运行结果。

| 编号 | 测试入口与输入 | 通过标准 |
| --- | --- | --- |
| SC-01 | 新 `RaftCoreStandaloneTest` 在三节点注入记录型状态机。先测空指针、保留值、超限，再提交三条不同合法文本，含分隔符。以独立进程或通用方法探测业务 RPC | 无效输入不追加。纯实例无 Metadata 服务。各副本只收到三条业务记录，内容、顺序、索引、任期逐项一致，控制日志不计入。核心业务依赖为 0。 |
| SC-02 | 原 Metadata 状态机、服务与集成用例，运行默认应用。覆盖桶、对象创建与提交、中止、删除、清单、墓碑、Head、前缀分页、重定向 | 同输入对比业务字段、状态与错误。未提交对象不可见。只读操作新增业务条目为 0。保留 V1 独立测试。 |
| SC-03 | `test_metadata_concurrency_stress`、`test_metadata_failover`。同编号同指纹并发、异指纹、满额新请求、调用方超时重连、换主及缓存淘汰 | 原 Leader 在途同请求只追加一次，冲突不新增效果，超时不二次应答，跨任期无重复发布。记录 4 项在途与 64 项缓存的上界。 |
| SC-04 | `test_raft_commit_apply` 和独立测试。隔离多数派、阻塞 Apply、让心跳先应用、同批 A 成功 B 失败 C 未执行、换届复用索引。注入追加与进度保存失败 | 无未提交应用或提前成功。A、B 结果独立，C 不越过失败点。同索引旧等待者不能被新任期命中。必要保存失败不得返回成功或触发不安全裁剪。 |
| SC-05 | `test_raft_election`、`test_raft_split_brain`、`test_raft_log_replication`、`test_raft_replicator_behavior` 及现有成员测试。换主、冲突回退、Learner 追赶、提升未完成 | 多数派只看有效投票成员，旧任期被拒，未提交变更不影响 quorum。NoOp、边界标记和成员命令产生业务写入 0 次。 |
| SC-06 | `persistence_test`、`test_metadata_snapshot`、`test_raft_snapshot_restart`、`test_raft_snapshot_catchup` 与恢复压力场景。读取 P0 样本并继续写入。分别改变候选内容的 index 或 term，保留外层校验有效 | 启动、在线安装各拒绝两种错误边界，四种错配均不能成功。损坏候选按原规则处理。重放不超出提交位置，追平后视图及去重事实相同。 |
| SC-07 | 空闲、排队、写入、快照和安装中分别停机。用同步屏障制造投递与关闭竞争、回调晚到、重复 Stop | 每次调用最多一次终态，所有被接纳工作有收尾。退出后等待者、悬空访问、未回收额度均为 0。 |
| SC-08 | 对比基线与最终的生成命令、构建依赖、测试清单、头文件、工作线程数、载荷复制、等待时长与锁范围，执行全量 CTest | 所有受影响断言保留，唯一共识判断与交付路径可追溯。无未说明的资源增长，未验证平台单列。 |

每次状态变化检查 `LastApplied ≤ CommitIndex ≤ LastLogIndex`。并发断言使用可控屏障和有界等待，
不用固定睡眠推断成功。快照错配样本须先证明能通过文件校验，否则只能说明文件损坏检测生效。

### 11.2 实施阶段的验证命令

采用独立目录和低并发。先单建、再检查依赖、最后全量构建，防止其他目标预生成业务头。
以下是未来命令，须在项目根目录执行。独立构建的目录与全量测试共用，原有构建目录不清理。

```bash
set -eu
check_dir="$(mktemp -d)"
cmake --preset debug-ninja-low-parallel -B "$check_dir" -DBUILD_TESTING=ON
cmake --build "$check_dir" --target raft_core --parallel 2
cmake --build "$check_dir" --target test_raft_core_standalone --parallel 2
ninja -C "$check_dir" -t commands test_raft_core_standalone > "$check_dir/standalone.commands"
ninja -C "$check_dir" -t deps > "$check_dir/standalone.deps"
cmake --build "$check_dir" --parallel 2
ctest --test-dir "$check_dir" -N > "$check_dir/test-inventory.txt"
ctest --test-dir "$check_dir" -j 1 --no-tests=error -R '^RaftCoreStandaloneTest\.' \
  --output-on-failure > "$check_dir/standalone.log" 2>&1
ctest --test-dir "$check_dir" -j 1 --no-tests=error \
  --output-on-failure > "$check_dir/all.log" 2>&1
```

- 在全量构建前保留独立目标的编译与链接命令、头依赖和生成文件清单。逐项检查项目内的源和协议输入，
  排除 Metadata、Store、View、Cluster 业务实现及其生成文件。检查消费方链接行和核心对象未解析业务符号。
  不能仅以静态库打包成功为证。全量构建后才用 CTest，避免 PRE_TEST 尝试发现尚未构建的其他测试。
- 若需在全量构建前验证独立运行，直接运行新测试二进制并核对实际用例数大于 0。
  原有测试脚本仍沿用原 preset 和 `CTEST_PARALLEL_LEVEL=1 ./test.sh --group all`，先核对脚本使用的目录确实对应本次版本。
- 按阶段记录版本、平台、配置、输入、预期、实际、耗时、日志路径和未验证项。
  失败保留日志及关键断言，不删除、不跳过。全量测试与基线按测试名比对，防止可选源缺失导致静默少跑。

## 12. 技术决策与宪章核对

| 决策 | 选择原因与代价 |
| --- | --- |
| 直接收敛 `raft_core` | 唯一生产共识库可单独链接，残余业务依赖能在干净构建时暴露。原先依赖聚合链接的每个消费者都要声明真实依赖。 |
| 复用 IStateMachine，显式注入 | 既有业务、旧状态机和测试实现继续使用同一契约。附加操作只补控制位置及快照边界，避免把所有业务都绑到 V2 的数据布局。 |
| 同步和异步复用执行函数 | 保留调用超时与后台完成的区别。增加有界的本地等待记录，换取心跳、批次和换主并发下的准确结果。 |
| 请求合并和提案完成分层 | request_id 代表业务重试，任期与索引代表某次日志尝试。生命周期不同，混用会把旧任期结果误交给新调用。 |
| 同一服务器由装配方注册业务 | 地址、客户端和服务发现不变，业务生命周期明确。停止时需等待两类服务排空。 |
| 快照由业务核对内容 | 通用目录元数据无法证明状态机真实位置。允许候选预检成本，拒绝伪造边界和错误裁剪。 |
| 保留单组和当前字符串协议 | 后续业务只接入真实状态机、适配与装配。多组路由、大载荷、二进制日志和存储演进留待单独授权。 |

宪章 I–V 由同配置基线、历史样本、持久化失败和兼容回归验证。VI–VII 由独立构建、唯一提案执行与
已提交应用验证。VIII–IX 由资源与锁审查、按文件授权和分阶段验收验证。
构建选择和旧 C++ 业务入口删除均已确认。技术设计只放宽仓库内业务调用方的源码迁移范围，未放宽协议、持久化、测试和外部 RPC 保护。

---

## 13. Multi-Raft 纯共识内核设计（10 阶段扩展，2026-12-23）

> 本节至 §18 是对 2026-12-22 单组解耦方案的**扩展**，新增 Multi-Raft、二进制日志、增量 WAL、
> 复制并发、Membership 与 Meta/Data 通用装配。第 1–12 节的接口、职责、兼容与验收约束继续适用；
> 与第 1–12 节冲突处（原禁止 Multi-Raft / 新 WAL / 4 MiB 数据日志）以本节为准。

### 13.1 目标拓扑与依赖方向

```mermaid
flowchart TB
  OSD["OSD 进程"] --> GM["RaftGroupManager"]
  GM --> G1["RaftGroup META/0 (Leader)"]
  GM --> G2["RaftGroup DATA/1 (Follower)"]
  GM --> G3["RaftGroup DATA/2"]
  G1 --> C["Raft Core (同一套逻辑)"]
  G2 --> C
  G3 --> C
  C --> SM1["Meta StateMachine"]
  C --> SM2["Data StateMachine"]
  C --> ST["WAL / HardState / Snapshot 存储"]
  C --> NET["共享：gRPC Server / 线程池 / BufferPool / 定时器"]
```

- **一套 Core**：`RaftNode` 保持为共识核心；`RaftGroupManager` 持有 `GroupId → RaftGroup/Context` 映射，
  为每个 Group 实例化独立的 `RaftNode` 逻辑状态（Term/Vote/Leader/Log/Commit/LastApplied/Next/Match/WAL/HardState/Snapshot/Apply Queue/Membership）。
- **进程级共享**：gRPC Server（按 GroupId 路由）、网络连接、线程池、BufferPool、定时器、资源管理共享；
  **共识状态不共享**。
- **路由**：`GroupId{type, id}`，如 `META/0`、`DATA/N`；未知 GroupId 明确拒绝，不回落默认组。

### 13.2 关键类型（design-level）

| 类型 | 关键字段 / 方法（语义） | 说明 |
| --- | --- | --- |
| `GroupId` | `uint32_t type; uint64_t id;` | META / DATA 等类型 + 实例编号；映射/比较/哈希。 |
| `LogEntry` | `index / term / EntryType / encoding_version / std::vector<uint8_t> payload` | 二进制 payload；0 字节可用；`EntryType` 区分业务/NoOp/成员/快照边界。 |
| `HardState` | `current_term / voted_for / commit_index` | 独立原子保存（写临时文件 + fsync + rename）。 |
| `IStateMachine` | `Apply(index, term, span<const uint8_t>)`、`SaveSnapshot(ISnapshotWriter&)`、`LoadSnapshot(ISnapshotReader&)`、`LastAppliedIndex()` | 纯执行机器；业务状态只在这里。 |
| `IRaftStorage` | `Append(entries)`、`SyncThrough(index)`、`SaveHardState(state)`、`ReadRange(first, byte_budget)`、`TruncateSuffix(first_invalid)`、`CompactPrefix(safe_index)` | 新 WAL 语义（取代全量日志重写）；见 §15。 |
| `RaftGroupManager` | `GetOrCreate(group_id)`、`Route(group_id)`、`Start/Stop` | 多 Group 生命周期与路由；未知 GroupId 拒绝。 |
| `ISnapshotStorage` | 目录/发布/校验/保留 | 保留现状，支持按 Group 隔离目录。 |

### 13.3 五段成功边界落点

| 段 | 归属 | 落点 |
| --- | --- | --- |
| 网络发送 | Transport | RPC 发出，不代表成功。 |
| 日志持久化 | `IRaftStorage.Append/SyncThrough` | 持久化确认后才可复制/提交。 |
| Raft Commit | Core | 多数派 + 当前任期规则，推进 `commitIndex`。 |
| StateMachine Apply | Core 调度 + `IStateMachine` 执行 | 同组严格按 Index 有序、无空洞。 |
| 业务持久化完成 | 业务状态机/应用层 | 业务确认由状态机结果决定；Core 不冒充。 |

### 13.4 与现有代码与目录的映射（修改清单）

| 类别 | 路径 | 处理 |
| --- | --- | --- |
| 拆分后的 Core 目录 | `modules/raft/core/`、`election/`、`replication/`、`log/`、`proposal/`、`apply/`、`snapshot/`、`transport/`、`state_machine/`、`storage/` | 继续收敛为纯共识；新增 `group/`（GroupManager）与二进制日志/增量 WAL 相关实现。 |
| 去业务化 | `core/raft_node.h`、`core/raft_node.cpp`、`proposal/raft_proposal.cpp`、`snapshot/raft_snapshot.cpp`、`transport/raft_transport.cpp` | 移除 Metadata 前置声明/访问器、`ProposeMetadata`、`MetadataServiceImpl` 注册、`dynamic_cast<MetadataStateMachine>`；改为 `IStateMachine` + 通用 payload + 快照接口。 |
| 应用装配 | `modules/raft/metadata_app/` | 选择 Meta 状态机、注册 Metadata RPC、编解码/幂等/校验/结果解释。 |
| 存储 | `modules/raft/storage/` | 新增按字节分段 WAL + 索引映射 + 原子 HardState；`IRaftStorage` 语义扩展。 |
| 日志类型 | `modules/raft/common/` | `LogEntry` 二进制 payload 与 `encoding_version`；单条上限 / 批量预算配置单一来源。 |
| 组管理 | `modules/raft/group/`（新增） | `RaftGroupManager`、`GroupId` 路由、按组资源命名空间。 |
| 构建 | `CMakeLists.txt`、`tests/CMakeLists.txt` | `raft_core` 纯共识；`metadata_runtime` 单向链接；新增 `test_raft_core_standalone`、多组隔离测试 target。 |
| 测试 | `tests/test_raft_core_standalone.cpp`、`tests/test_raft_multi_group.cpp`、`tests/test_raft_wal.cpp`、`tests/test_raft_replication_concurrency.cpp`、`tests/test_raft_snapshot_recovery.cpp`、`tests/test_raft_membership.cpp`、`tests/test_raft_mock_meta_data.cpp` | 按 10 阶段验收增量补充。 |

**最小化变更约束**：优先改 `.cpp`；仅在接口/类型/契约变化时改 `.h` 并说明影响范围；
不修改业务逻辑、协议语义、公共 API 行为、类名/函数名/命名空间；不删除测试、不跳过失败测试。

---

## 14. 二进制日志协议与统一大小限制（阶段 2）

### 14.1 `LogEntry` 二进制化

- `payload` 改为 `std::vector<uint8_t>`；新增 `encoding_version`（记录协议/编码版本）。
- 支持 0 字节、非法 UTF-8、任意二进制；禁止任何“文本 / UTF-8 假设”的校验路径。
- `EntryType` 显式区分：业务条目、NoOp、成员变更、快照边界标记；内部条目不得进入业务 Apply 计数。

### 14.2 两层独立限制与单一来源

| 限制 | 语义 | 默认值（基准） | 备注 |
| --- | --- | --- | --- |
| 单条日志上限 | 单个 `LogEntry` payload 的硬上限 | 4 MiB | 超过即拒绝提案，返回明确错误。 |
| AppendEntries 批量预算 | 一次复制请求可携带的日志总字节预算 | 单独配置，不复用单条上限 | 控制在途消息大小与内存。 |

- 所有大小限制（gRPC max message、RDMA buffer、配置、Core 准入）必须引用**同一来源**（同一个 config/常量），
  禁止多处硬编码。
- 不同 Group 可配置不同阈值；阈值随 Group 配置持久化/校验。

### 14.3 边界用例矩阵（验收）

| 输入 | 期望 |
| --- | --- |
| 0 字节 payload | 接受并正确复制/应用。 |
| 非法 UTF-8 字节序列 | 接受并原样复制/应用，不做解码。 |
| 恰好 4 MiB | 接受。 |
| 4 MiB + 1 | 按单条上限拒绝（明确错误，不截断）。 |
| 10 MiB | 按超限拒绝（明确错误）。 |

---

## 15. WAL 与 HardState 持久化重构（阶段 3）

### 15.1 存储接口语义

| 方法 | 语义 |
| --- | --- |
| `Append(entries)` | 追加日志帧到当前段；不自动改写全量日志。 |
| `SyncThrough(index)` | 持久化确认到指定 index（fsync 语义）。 |
| `SaveHardState(state)` | 原子保存 `current_term / voted_for / commit_index`。 |
| `ReadRange(first, byte_budget)` | 按 index 起、受字节预算约束读取条目。 |
| `TruncateSuffix(first_invalid)` | 截断 `>= first_invalid` 的尾部（冲突回退）。 |
| `CompactPrefix(safe_index)` | 仅在满足快照安全条件时压缩前缀。 |

### 15.2 物理布局与索引映射

- WAL 按**字节分段**（segment rollover 由字节阈值触发）；段内单帧校验（长度 + CRC）。
- 维护 `Index → (segment_id, offset)` 映射；索引失效/损坏时降级为扫描恢复并明确日志。
- HardState 独立于日志**原子保存**；禁止“全量日志重写”。
- 部分写入（torn write）可识别并截断到最后一个完整帧。

### 15.3 安全约束

- 未满足快照安全条件（快照已持久化且覆盖到该 index）时，**不得** `CompactPrefix` 或删除 WAL。
- 失败分类：CRC 失败 / 索引失效 / 段缺失 / HardState 与日志不一致，均须明确报错，不得静默吞掉。

---

## 16. 复制并发、Commit 与 Apply（阶段 4）

- **并行复制**：每个 Follower 独立复制状态机；不同 Follower 之间并行，互不阻塞。
- **有界在途**：每 Peer 一个 `max_inflight_entries / max_inflight_bytes` 窗口；超出预算不发送新批。
- **乱序 / 旧 Term 防护**：`nextIndex / matchIndex` 只增不减（除非确定冲突回退）；旧 Term 或乱序响应不得跨缺口推进
  `commitIndex`；重复响应幂等。
- **提交规则**：仅当前任期条目可按 Raft 规则推进 `commitIndex`；旧任期条目只能间接提交。
- **有序 Apply**：同 Group 严格按 Index 递增、无空洞；内部条目（NoOp/成员/快照边界）与业务条目共享顺序，
  但内部条目不进入业务 Apply。
- **调度独立**：心跳与选举独立定时器，不被大日志复制阻塞。

---

## 17. Multi-Raft 与 Group 隔离（阶段 5）

### 17.1 Group 注册与路由

- `RaftGroupManager` 维护 `GroupId → GroupContext`；`GroupContext` 持有该 Group 专属的
  全部共识状态与存储命名空间（目录按 GroupId 隔离）。
- 路由层收到请求先解析 `GroupId`：命中则分派，未知则**明确拒绝**（`GroupNotFound`），不回落默认组。

### 17.2 隔离清单

| 维度 | 隔离方式 |
| --- | --- |
| Term / Vote / Leader | 每 Group 独立成员变量，无共享。 |
| 日志 / Commit / LastApplied / Next / Match | 每 Group 独立状态与数据结构。 |
| WAL / HardState / Snapshot | 每 Group 独立目录与文件。 |
| Apply Queue / Membership | 每 Group 独立队列与配置。 |
| 进程级资源 | 共享但不得承载共识状态；按 Group 打标签以便诊断。 |

### 17.3 隔离验收

- A 组故障注入（失联 / 延迟 / 拒绝）下，B 组 commit 与 apply 不受影响。
- 同一 OSD 在 A 组为 Leader、B 组为 Follower 时互不干扰。
- 未知 GroupId 请求全部被拒绝。

---

## 18. Snapshot、Membership 与 Meta/Data 装配（阶段 6–9）

### 18.1 Snapshot 恢复与日志压缩（阶段 6）

- 快照走通用 `ISnapshotWriter / ISnapshotReader`；快照元数据记录覆盖的 `index / term`。
- 重启恢复顺序：**先加载快照 → 再从快照覆盖点之后的 WAL 衔接 Apply**。
- 典型衔接：Snapshot 覆盖到 1000，重启后从 WAL 1001、1002、1003 起 Apply 到 1003，不跳号、不重放 1001 之前。
- 不得用历史 `LastApplied` 冒充已恢复内存状态；未满足安全条件时拒绝压缩 / 删除 WAL。

### 18.2 Membership（阶段 7）

- `AddNode / RemoveNode`、落后节点追赶、快照传输、成员配置持久化。
- 采用 Joint Consensus 或等价安全协议；成员变更属于 Raft Core，不交给 PG / OSD 业务层。
- 变更期间不丢已提交数据；只允许一个成员变更进行中（或按协议约束）；新节点可通过日志 / 快照追赶到一致状态。

### 18.3 Meta / Data 通用装配与 Mock 验证（阶段 8）

- Meta 与 Data 复用同一套 Raft Core；用 `MockMetadataStateMachine` 与 `MockDataStateMachine`
  证明多 Group 可扩展接入，且隔离运行。
- 验证 `IStateMachine` / `IRaftStorage` / 快照 / Application 装配接口可用；本次**不接**真实 Metadata DB / ChunkStore。
- 新增业务不得修改 Raft Core；Core 中不得出现业务分支。

### 18.4 全量验收、性能与旧路径清理（阶段 9）

- 全量回归（包括阶段 0 基线对照）、性能基准、恢复测试、故障注入、隔离测试。
- 清理或标记旧路径（旧 `MetadataServiceImpl` 注册、旧 `ProposeMetadata`、旧全量日志重写等）。
- 无残留死代码或绕过新 Core 的路径；全量测试通过。

---

## 19. 扩展阶段与任务映射

| 阶段 | 核心任务（对应 `tasks.md` 同名阶段） | 关键验收 |
| --- | --- | --- |
| 0 | 阶段 0 / T001–T003：基线、耦合点、测试基线 | SC-08、SC-16 |
| 1 | 阶段 1 / T004–T007：去业务化 + 通用接口 + 独立测试 | SC-01、SC-09 |
| 2 | 阶段 2 / T008–T009：二进制日志与大小限制 | SC-09 |
| 3 | 阶段 3 / T010–T011：WAL + HardState | SC-10 |
| 4 | 阶段 4 / T012–T013：复制并发 / Commit / Apply | SC-11 |
| 5 | 阶段 5 / T014–T015：GroupManager 与 Group 隔离 | SC-12 |
| 6 | 阶段 6 / T016–T017：Snapshot / 恢复 / 压缩 | SC-13 |
| 7 | 阶段 7 / T018–T019：Membership | SC-14 |
| 8 | 阶段 8 / T020–T021：Meta/Data Mock 装配 | SC-15 |
| 9 | 阶段 9 / T022–T024：全量验收、性能与清理 | SC-16 |

## 20. 宪章核对（扩展范围）

- 原则 VI（共用 Raft Core 与组间隔离）：§13、§17 的隔离清单与验收。
- 原则 VII（一致写入与分阶段确认）：§13.3 五段成功边界；Core 只到 Commit + 调度 Apply。
- 原则 VIII（模块职责与资源所有权）：进程级资源共享、按 Group 命名空间、资源上下界。
- 原则 IX（当前 Feature 授权）：本次 10 阶段范围已在 `spec.md` 明确授权并替换旧单组限制。
- 持久化与恢复（原则 II–IV）：§15、§18.1 的 WAL 语义、原子 HardState、快照衔接与拒绝条件。
