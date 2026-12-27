# Contract: Client 路由解析（`modules/view/pg_route_resolver.*`）

**Feature**: 013 ｜ **类型**: 新库 API ｜ **消费者**: `tests/test_monitor_pg.cpp`、未来 014 上传流程

## 1. 头文件与依赖

- 文件：`modules/view/pg_route_resolver.h` / `.cpp`（namespace `viewdemo`），加入 `storage_modules`；
- 依赖：`view/view_client.h`、`cluster/pg_layout.h`、`view.grpc.pb.h`；不修改上传/下载流程。

## 2. API

```cpp
namespace viewdemo {

enum class PgResolveStatus : std::uint8_t {
  kOk = 0,
  kNoLeader = 1,
  kNotFound = 2,
  kInvalidResponse = 3,
  kTransportError = 4,
};

struct PgRouteTarget {
  std::uint32_t pg_id{0};
  std::string store_id;
  std::int32_t raft_id{0};
  std::string data_endpoint;
  std::uint64_t term{0};        // 来自 Leader hint 的 observed_term
  std::uint64_t map_epoch{0};
  std::vector<PgMemberInfo> members;
};

struct PgRouteResolveResult {
  PgResolveStatus status{PgResolveStatus::kTransportError};
  PgRouteTarget target;
  std::string message;
  bool ok() const { return status == PgResolveStatus::kOk; }
};

PgRouteResolveResult ResolveRouteByChunkId(ViewNodeClient &client,
                                           const std::string &cluster_id,
                                           std::string_view chunk_id,
                                           const clusterdemo::PgLayoutMessage &layout);

PgRouteResolveResult ResolveRouteByPgId(ViewNodeClient &client,
                                        const std::string &cluster_id,
                                        std::uint32_t pg_id);
}
```

> 注：`PgLayoutMessage` 在客户端库中为视图类型；实现可在 `ViewNodeClient::GetLayout` 的结果上构造，字段与 proto 一致。

## 3. 解析流程与状态映射

`ResolveRouteByChunkId`：

1. 校验 `layout` 的 `hash_version == 1` 且 `pg_count > 0`，否则 `kInvalidResponse`；
2. 调用 `ComputePgId(chunk_id, layout.pg_count, &pg_id)`；非法 `ChunkID` → `kInvalidResponse`；
3. 调用 `GetPGRoute(pg_id)` 并按 `ResolveRouteByPgId` 的规则映射。

`ResolveRouteByPgId` / 路由映射：

| 上游情况 | status |
| --- | --- |
| gRPC 传输失败 / 超时 | `kTransportError` |
| 响应 `NOT_FOUND` | `kNotFound` |
| 响应其他非 OK 错误码 | 依据错误码：`INVALID_ARGUMENT` → `kInvalidResponse`，其他非 OK → `kTransportError`，`UNSUPPORTED` → `kInvalidResponse` |
| `OK` 但 `members` 为空 | `kInvalidResponse` |
| `OK`、`has_leader_hint == false` | `kNoLeader` |
| `OK`、有 hint 但 hint 的 `(store_id, raft_id)` 不在成员表 | `kInvalidResponse` |
| `OK`、hint 有效且在成员表 | `kOk`：目标取 hint 对应成员的 `store_id/raft_id/data_endpoint`，`term = observed_term`，`map_epoch` 来自响应 |

## 4. 禁止项（契约级）

1. **禁止** 在无 hint 时把 `members[0]` 当 Leader 或返回 `kOk`；
2. **禁止** 按成员列表顺序猜测 Leader；
3. **禁止** 修改上传/下载流程或引入缓存作为正确性依赖；
4. **禁止** 在 `kOk` 时返回不在成员表中的目标。

## 5. 验收断言

- 真实 `ChunkID` 在客户端与 Store 侧 `ComputePgId` 结果一致；
- 已选举 PG：`kOk` 且 `data_endpoint`/`term` 指向当前 Leader；
- 无上报或仅非 Leader 上报：`kNoLeader`；
- 未知 PG：`kNotFound`；
- Monitor 停服：`kTransportError`；
- 人工构造非法响应（空成员 / hint 不在成员）：`kInvalidResponse`。
