# Quickstart: Data Raft 写入链路、PG Manifest 与 Client 单发（014）

**Feature**: `specs/014-data-raft` ｜ **Date**: 2026-12-29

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
  --target test_data_raft storage_node_app storage_client \
  --parallel 4
```

> 若需要重新 configure（protobuf `optional` 字段新增后需重新生成 proto）：

```bash
cd /home/yangjilei/Code/C++/CQUPT_Raft
TMPDIR=$PWD/build/tmp taskset -c 0-3 cmake -S . -B build \
  -DBUILD_TESTING=ON \
  -DCMAKE_TOOLCHAIN_FILE=/home/yangjilei/vcpkg/scripts/buildsystems/vcpkg.cmake \
  -DVCPKG_TARGET_TRIPLET=x64-linux \
  -DVCPKG_MANIFEST_MODE=OFF \
  -DVCPKG_INSTALLED_DIR=/home/yangjilei/vcpkg/installed \
  -DFETCHCONTENT_SOURCE_DIR_GOOGLETEST=/home/yangjilei/Code/C++/ceph/src/googletest
```

## 2. 新增测试

### 2.1 Data Raft 写入闭环 / Client 单发 / Manifest / 快照（US1–US4）

```bash
taskset -c 0-3 timeout 300 ./build/tests/test_data_raft --gtest_color=no
```

覆盖（按阶段逐步扩展）：
1. **US1**：`DataCommand` 编解码（合法/满块/截断/坏 magic/未知版本/尾随字节/identity 不一致/超限）；`DataStateMachine` Apply 成功/失败不推进/幂等/CONFLICT/`OnInternalEntryApplied`；`PGDS1` 快照往返与拒绝对照；`PgGroupHost` 3 节点真实组 + `StorageNodeService`/`StorageNodeClient` 环回：Leader 写成功且三副本 `ChunkStore` 落盘、Follower 返回 NOT_LEADER 且不写盘、非成员/错 PG/坏摘要拒绝、重复写幂等、双 PG 同索引隔离。
2. **US2**：3 Store + Monitor + Metadata 环回：10 MiB（4/4/2 MiB）上传，`write_chunk_attempts` 等于块数且每块只写 Leader；乱序确认按 `ChunkIndex` 提交一次；无 Leader/换主重试复用 `request_id` 成功、不扇出且不取 `members[0]`；0/1 字节、4 MiB−1、4 MiB、4 MiB+1 内容逐字节一致；Commit 前 Head/List 不可见，Commit 后可见；Commit 失败不可见。
3. **US3**：Manifest v2 / legacy proto、命令文本、Meta 快照 v4/v3 往返；PG 0 与 PG>0；校验矩阵（缺块/重复/重叠/非连续/错版本/非法 PG 字段/legacy 空副本）拒绝；legacy 对象下载不退化；v2 对象按 `pg_id` 路由 Leader 读取、Leader 未应用返回可重试失败；坏块/坏摘要不发布。
4. **US4**：Data 快照保存/重启恢复/WAL 后缀续放；ChunkStore 缺块/摘要不符时 Save/Load 失败且 WAL 前缀未压缩；`PGPH1`/不完整检查点拒绝；边界守护（纯 Core 无业务符号、`raft_core` 链接目标不变）；全量回归记录。

### 2.2 013 / 012 回归基线（不退化）

```bash
taskset -c 0-3 ./build/tests/test_pg_layout --gtest_color=no
taskset -c 0-3 timeout 180 ./build/tests/test_monitor_pg --gtest_color=no

for t in test_raft_wal_hardstate test_raft_replication_concurrency \
         test_raft_multi_group test_raft_snapshot_stage6 \
         test_raft_membership_stage7 test_raft_mock_meta_data \
         test_metadata_client_scenario; do
  echo "===== $t ====="
  taskset -c 0-3 timeout 300 ./build/tests/$t --gtest_color=no | \
    grep -E '^\[==========\]|^\[  PASSED  \]|^\[  FAILED  \]'
done
```

期望：`test_pg_layout` 8 + `test_monitor_pg` 22 + 012 的 62 项全部通过（`test_raft_membership_stage7` 存在已知偶发，重跑确认）。

## 3. 应用启动（冒烟）

配置来自仓库根 `config.json`（含 view/metadata/storage 节点定义与 PG 运行时字段）。实现完成后：

```bash
# 终端 1：Monitor（ViewNode）
taskset -c 0-3 ./build/view_node_app --config config.json --node-id <view-node-id>

# 终端 2：Metadata
taskset -c 0-3 ./build/metadata_node_app --config config.json --node-id <metadata-node-id>

# 终端 3..5：各 Store（按配置里的 storage node id）
taskset -c 0-3 ./build/storage_node_app --config config.json --node-id <storage-node-id>

# 终端 6：Client 上传/下载
taskset -c 0-3 ./build/storage_client upload --config config.json --bucket demo --key obj --file <path>
taskset -c 0-3 ./build/storage_client download --config config.json --bucket demo --key obj --output <path>
```

冒烟检查点：

- `storage_node_app` 启动日志包含 `DATA/<pgid>` 组创建与角色上报，无 `DataStateMachine`/组启动诊断错误；
- 上传日志显示 `upload OK`、`chunk_count` 正确、诊断 `write_chunk_attempts == chunk_count`（无重试时）、`commit_attempts == 1`；
- 下载日志显示 `download OK` 且 `checksum_verified` 成功；上传后提交前 `HeadObject` 不可见。

> 具体命令行参数以当前 `apps/*.cpp` 的既有参数解析为准；若参数不同，按现有 usage 调整。

## 4. 交付与证据

- 阶段完成后更新 `specs/014-data-raft/baseline.md`（基线、契约冻结、构建/测试命令与结果）。
- 全部通过后在 `baseline.md` 追加验收段：命令、耗时、通过数、已知限制、015/011 交接清单。
- 临时测试输出目录运行后清理（`build/tmp/cqupt_*` 等）。
