# Quickstart: Monitor 与 PG 寻址（013）

**Feature**: `specs/013-monitor-pg` ｜ **Date**: 2026-12-27

本文件给出实现与验证的最小操作路径（统一 4 核约束）。

## 1. 构建约束（必须遵守）

- 只使用 4 个 CPU 核：`taskset -c 0-3`
- 并行度 4：`--parallel 4`
- `/tmp` 空间很小，设置 `TMPDIR` 到构建目录：

```bash
cd /home/yangjilei/Code/C++/CQUPT_Raft
mkdir -p build/tmp
TMPDIR=/home/yangjilei/Code/C++/CQUPT_Raft/build/tmp \
  taskset -c 0-3 cmake --build build \
  --target test_pg_layout test_monitor_pg view_node_app storage_node_app \
  --parallel 4
```

> 若需要重新 configure（依赖缓存/网络不可用时）：
>
> ```bash
> cd /home/yangjilei/Code/C++/CQUPT_Raft
> TMPDIR=$PWD/build/tmp taskset -c 0-3 cmake -S . -B build \
>   -DBUILD_TESTING=ON \
>   -DCMAKE_TOOLCHAIN_FILE=/home/yangjilei/vcpkg/scripts/buildsystems/vcpkg.cmake \
>   -DVCPKG_TARGET_TRIPLET=x64-linux \
>   -DVCPKG_MANIFEST_MODE=OFF \
>   -DVCPKG_INSTALLED_DIR=/home/yangjilei/vcpkg/installed \
>   -DFETCHCONTENT_SOURCE_DIR_GOOGLETEST=/home/yangjilei/Code/C++/ceph/src/googletest
> ```

## 2. 新增测试

### 2.1 寻址与布局（US1）

```bash
taskset -c 0-3 ./build/tests/test_pg_layout --gtest_color=no
```

覆盖：哈希向量（`%4/%8/%16`）、非法 `ChunkID`/`pg_count`、确定性 PGMap、旧 JSON 默认、非法配置拒绝、`PgGroupId` 与目录名一致性。

### 2.2 Monitor + Store 组 + Resolver（US2–US4）

```bash
taskset -c 0-3 timeout 180 ./build/tests/test_monitor_pg --gtest_color=no
```

覆盖：
1. `PgDirectory` 单元规则（无 Leader / 旧 term / 旧 sequence / 旧 incarnation / 非成员 / 同 term 多 Leader / `map_epoch` 不变）；
2. 环回 gRPC：`GetLayout / GetPGRoute / ReportGroupStatus`；未注入 `PgDirectory` 返回 `UNSUPPORTED`；旧 `GetClusterView` 仍可用；
3. 3 个真实 `PgGroupHost` + 1 个 Monitor 集成：选出 Leader → 上报 → 路由指向 Leader；停 Leader 换主后仅 term/hint 变；旧 term 上报 stale（A14/B02）；额外注册 Store 不改布局（B03）；单 PG 注入非法端口失败而其他 PG 正常；
4. `PgRouteResolver`：`kOk / kNoLeader / kNotFound / kInvalidResponse / kTransportError`；真实 ChunkID 与 Store 侧 PGID 一致；
5. 边界守护：`grep -RInE "PgLayout|PgDirectory|PgGroupHost|pg_count" modules/raft --include=*.cpp --include=*.h` 结果为空；`raft_core` 链接目标无新增业务 proto。

## 3. 012 回归基线（不退化）

```bash
for t in test_raft_wal_hardstate test_raft_replication_concurrency \
         test_raft_multi_group test_raft_snapshot_stage6 \
         test_raft_membership_stage7 test_raft_mock_meta_data \
         test_metadata_client_scenario; do
  echo "===== $t ====="
  taskset -c 0-3 timeout 300 ./build/tests/$t --gtest_color=no | \
    grep -E '^\[==========\]|^\[  PASSED  \]|^\[  FAILED  \]'
done
```

期望：10 + 7 + 6 + 6 + 6 + 4 + 23 = 62 项全部通过。

## 4. 应用启动（冒烟）

配置来自仓库根 `config.json`（含 view/metadata/storage 节点定义）。实现完成后：

```bash
# 终端 1：Monitor（ViewNode）
taskset -c 0-3 ./build/view_node_app --config config.json --node-id <view-node-id>

# 终端 2..4：各 Store（按配置里的 storage node id）
taskset -c 0-3 ./build/storage_node_app --config config.json --node-id <storage-node-id>
```

冒烟检查点：
- `view_node_app` 启动日志无错误；对外可响应既有 RPC 与 3 个新 RPC；
- `storage_node_app` 启动时为本 Store 所属 PG 建组；日志中能看到 `DATA/<pgid>` 组启动与角色上报；
- 不要求本阶段跑通真实对象上传（属于 014）。

> 具体命令行参数以当前 `apps/view_node_app.cpp` / `apps/storage_node_app.cpp` 的既有参数解析为准；若参数不同，按现有 usage 调整。

## 5. 交付与证据

- 每次阶段完成后更新 `specs/013-monitor-pg/baseline.md`（现有契约、不变语义、构建/测试命令与结果）。
- 全部通过后在 `baseline.md` 追加验收段：命令、耗时、通过数、已知限制、014 交接清单。
- 临时测试输出目录（如 `metadata_node_app_scenario_outputs/`）运行后清理。
