# Contract: Monitor PG gRPC 接口（`proto/view.proto`）

**Feature**: 013 ｜ **类型**: 既有 proto 追加（只增不改）｜ **消费者**: `ViewNodeServiceImpl` / `ViewNodeClient` / `PgRouteResolver` / `storage_node_app`

## 1. 兼容性约束

- 包名保持 `view`，服务名保持 `ViewNodeService`，响应摘要保持 `ViewNodeResponseSummary`；
- **既有 7 个 RPC 与全部既有消息字段不得修改或删除**；
- 仅追加以下 3 个 RPC 与配套消息。

## 2. 追加的 proto 定义

```protobuf
service ViewNodeService {
  // ...既有 7 个 RPC 不变...
  rpc GetLayout(GetLayoutRequest) returns (GetLayoutResponse);
  rpc GetPGRoute(GetPGRouteRequest) returns (GetPGRouteResponse);
  rpc ReportGroupStatus(ReportGroupStatusRequest) returns (ReportGroupStatusResponse);
}

message PgMemberInfo {
  string store_id = 1;
  int32 raft_id = 2;
  string data_endpoint = 3;
  string raft_address = 4;
}

message PgLayoutMessage {
  string cluster_id = 1;
  uint32 pg_count = 2;
  uint32 hash_version = 3;
  uint64 map_epoch = 4;
}

message PgLeaderHintMessage {
  string store_id = 1;
  int32 raft_id = 2;
  uint64 observed_term = 3;
  uint64 observed_at_unix_ms = 4;
}

message GetLayoutRequest {
  string request_id = 1;
  string cluster_id = 2;
}

message GetLayoutResponse {
  ViewNodeResponseSummary summary = 1;
  PgLayoutMessage layout = 2;
}

message GetPGRouteRequest {
  string request_id = 1;
  string cluster_id = 2;
  uint32 pg_id = 3;
}

message GetPGRouteResponse {
  ViewNodeResponseSummary summary = 1;
  uint32 pg_id = 2;
  uint64 map_epoch = 3;
  repeated PgMemberInfo members = 4;
  PgLeaderHintMessage leader_hint = 5;
  bool has_leader_hint = 6;
}

enum PgGroupRole {
  PG_GROUP_ROLE_UNSPECIFIED = 0;
  PG_GROUP_ROLE_FOLLOWER = 1;
  PG_GROUP_ROLE_CANDIDATE = 2;
  PG_GROUP_ROLE_LEADER = 3;
  PG_GROUP_ROLE_LEARNER = 4;
}

message ReportGroupStatusRequest {
  string request_id = 1;
  string cluster_id = 2;
  string store_id = 3;
  int32 raft_id = 4;
  string incarnation_id = 5;
  uint64 sequence = 6;
  uint32 pg_id = 7;
  PgGroupRole role = 8;
  uint64 term = 9;
  string leader_store_id = 10;
  int32 leader_raft_id = 11;
  uint64 observed_at_unix_ms = 12;
}

message ReportGroupStatusResponse {
  ViewNodeResponseSummary summary = 1;
  bool accepted = 2;
  bool stale_ignored = 3;
}
```

## 3. 状态码与语义

| 场景 | `summary.code` | 响应字段 |
| --- | --- | --- |
| 成功 | `OK` | 正常填充 |
| `cluster_id` 不匹配 | `INVALID_ARGUMENT` | — |
| 未知或越界 `pg_id` | `NOT_FOUND` | — |
| 上报来自非成员 / `raft_id` 不匹配 / 缺字段 | `INVALID_ARGUMENT` | `accepted=false` |
| 同 incarnation 低 term 或旧 sequence | `STALE_IGNORED` | `accepted=false`、`stale_ignored=true` |
| 旧 incarnation 迟到上报 | `STALE_IGNORED` | `accepted=false`、`stale_ignored=true` |
| 服务未注入 `PgDirectory` | `UNSUPPORTED` | — |
| 无 Leader 报告 | `OK` | `has_leader_hint=false` |
| 传输层失败 | gRPC 非 OK | 由客户端映射 `transport_error` |

## 4. 行为不变量

1. `GetLayout` 只依赖配置，不依赖任何 Store 在线状态；`Layout()` 值始终来自固定 `PgLayout`。
2. `GetPGRoute` 未知/越界 `pg_id` 明确 `NOT_FOUND`；无 Leader 时 `has_leader_hint=false`，不得把成员首项填成 hint。
3. `ReportGroupStatus` 不修改 `PgLayout / map_epoch / 成员表`；只更新观测表。
4. Leader hint 取最高 term 的 `LEADER` 观测；同 term 取 `store_id` 字典序最小者（确定性）。
5. 既有接口（如 `GetClusterView`）在未注入 `PgDirectory` 时仍正常工作。

## 5. 契约测试映射

- `tests/test_monitor_pg.cpp`：
  - `GetLayout` / `GetPGRoute` / `ReportGroupStatus` 正向与错误码；
  - `has_leader_hint` 在有/无 LEADER 观测下的表现；
  - stale / 非成员 / 未知 PG / UNSUPPORTED；
  - 旧 `GetClusterView` 回归。
