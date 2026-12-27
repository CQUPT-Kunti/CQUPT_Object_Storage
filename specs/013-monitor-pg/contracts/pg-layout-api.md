# Contract: 公共寻址与固定 PGMap（`modules/cluster/pg_layout.*`）

**Feature**: 013 ｜ **类型**: 新库 API ｜ **消费者**: `view_node_app` / `storage_node_app` / `PgGroupHost` / `PgRouteResolver` / 测试

## 1. 头文件与命名空间

- 文件：`modules/cluster/pg_layout.h` / `modules/cluster/pg_layout.cpp`
- 命名空间：`clusterdemo`
- 依赖：C++20 标准库、`cluster/cluster_config.h`、`store/common/store_types.h`（仅复用 `ValidateChunkId`/`ParseChunkId` 规则）；**不得** include 任何 `raft/*` 或 gRPC 头文件。

## 2. API

```cpp
namespace clusterdemo {

inline constexpr std::uint32_t kPgHashVersionV1 = 1U;

enum class PgLayoutStatus : std::uint8_t {
  kOk = 0,
  kInvalidChunkId = 1,
  kInvalidPgCount = 2,
  kInvalidConfig = 3,
};

// FNV-1a 64-bit，对 chunk_id 原始字节；不做 ChunkID 合法性判断。
std::uint64_t StableHash64V1(std::string_view chunk_id);

// 先校验 ChunkID 合法性（沿用 ValidateChunkId 规则）与 pg_count > 0。
PgLayoutStatus ComputePgId(std::string_view chunk_id,
                           std::uint32_t pg_count,
                           std::uint32_t *pg_id);

struct PgMemberConfig {
  std::string store_id;
  std::int32_t raft_id{0};
  std::string data_endpoint;
  std::string raft_address;
};

struct PgGroupConfig {
  std::uint32_t pg_id{0};
  std::vector<PgMemberConfig> members;
};

struct PgLayout {
  std::string cluster_id;
  std::uint64_t map_epoch{0};
  std::uint32_t pg_count{0};
  std::uint32_t hash_version{kPgHashVersionV1};
  std::vector<PgGroupConfig> groups; // size == pg_count
};

// 要求 config 已通过 PG 字段校验（pg_count>0、hash_version==1、
// storage 数 >= replica_count、raft_id 无重复、端口无冲突）。
PgLayoutStatus BuildFixedPgLayout(const ClusterConfig &config,
                                  PgLayout *layout,
                                  std::string *reason);

// 注意：PGID -> Raft GroupId 的映射不在 cluster 模块定义（避免 cluster 依赖 raft）；
// 唯一映射 helper 为 storedemo::PgGroupHost::GroupIdForPg(pgid)，
// 见 contracts/store-raft-host-api.md。
} // namespace clusterdemo
```

## 3. 语义规则

| 输入 | 结果 |
| --- | --- |
| 空 / 非法 `ChunkID` | `kInvalidChunkId`（`pg_id` 不改） |
| `pg_count == 0` | `kInvalidPgCount` |
| 合法输入 | `kOk`；`*pg_id = StableHash64V1(chunk_id) % pg_count` |
| 配置 PG 字段不合法 | `kInvalidConfig`，`reason` 说明字段 |
| 成功构建 | `groups.size() == pg_count`；每个 `groups[p].pg_id == p`；每组成员数 `== replica_count`、无重复 |

## 4. 固定测试向量（契约）

| ChunkID | FNV-1a 64 (dec) | %4 | %8 | %16 |
| --- | --- | --- | --- | --- |
| `objA~1~0` | 6772712052611240746 | 2 | 2 | 10 |
| `objA~1~1` | 6772713152122868957 | 1 | 5 | 13 |
| `objA~1~2` | 6772709853587984324 | 0 | 4 | 4 |
| `objB~2~0` | 6273073155100141998 | 2 | 6 | 14 |

## 5. `ClusterConfig` 扩展契约

新增结构（字段均可选，旧 JSON 合法）：

```cpp
struct PgRuntimeSection {
  std::optional<std::uint64_t> pg_count;            // default 1
  std::optional<std::uint32_t> hash_version;        // default 1，仅支持 1
  std::optional<std::uint64_t> map_epoch;           // default 1
  std::optional<std::uint16_t> data_raft_port_base; // 缺省由生成器确定
};
```

- `ClusterConfig::pg_runtime` 挂新字段；
- `ValidateClusterConfig` 增加 PG 校验：`pg_count > 0`、`hash_version == 1`、`storage_nodes.size() >= replica_count`、`raft_id`/`node_id` 无重复、成员字段完整、PG 端口与 view/metadata/storage 端口不冲突；
- `GenerateDeterministicClusterConfig` 按 research R2 规则生成 `PgRuntimeSection`（含稳定 `raft_id` 与 `raft_address`）；
- `SerializeClusterConfigToJson` 输出新字段；`LoadClusterConfigFromJsonFile` 缺省走默认；往返一致。

## 6. 验收断言

- 测试向量在 %4/%8/%16 下与上表一致，重复调用一致；
- 相同配置两次 `BuildFixedPgLayout` 逐字段相等，JSON 序列化/反序列化后仍相等；
- 非法 `ChunkID`、`pg_count=0`、storage 不足、重复 `raft_id`/`node_id`、端口冲突均被拒绝；
- `PgGroupId(pgid)` 对多个 pgid 产出互不相同且 `GroupDirectoryName` 合法的值。
