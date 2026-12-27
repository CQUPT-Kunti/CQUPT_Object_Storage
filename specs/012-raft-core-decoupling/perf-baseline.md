# Feature 012 阶段 9 性能基线（T023）

> 生成日期：2026-12-27
> 基准程序：`tests/bench_raft_stage9.cpp`（目标 `bench_raft_stage9`，仅链接 `raft_core`）
> 原始输出：`build/bench_raft_stage9.log`

## 1. 环境与口径

- 平台：Linux 6.17.0-22-generic x86_64
- CPU：Intel(R) Core(TM) i5-10500 CPU @ 3.10GHz（共 12 核，本次任务限定 `taskset -c 0-3`）
- 编译器：g++ 13.3.0
- 构建类型：`Debug`（`-g`，无 `-O` 优化；数值用于同环境可比基线，不代表 Release/生产容量）
- 数据目录：`/tmp`（位于 ext4 根分区，测试时磁盘使用率 95%；单次 fsync 观测约 8.3ms）
- 运行命令：
  ```bash
  taskset -c 0-3 timeout 180 ./build/tests/bench_raft_stage9 2>&1 | tee build/bench_raft_stage9.log
  ```

## 2. 结果

### 2.1 3 节点集群提议吞吐与延迟

- 3 节点全为 voter，日志快照关闭，顺序提交 200 条 256B 业务载荷（另有 10 条预热）。

| 指标 | 数值 |
| --- | --- |
| 吞吐 | 20.02 ops/s |
| 平均延迟 | 49.96 ms |
| P50 | 48.43 ms |
| P95 | 64.61 ms |
| P99 | 75.70 ms |

### 2.2 WAL 追加 + 同步吞吐

- `FileRaftStorage::Append` + `SyncThrough` 逐条提交 1000 条 1KiB 日志（单节点本地存储）。

| 指标 | 数值 |
| --- | --- |
| 吞吐 | 120.28 entries/s（0.117 MiB/s） |
| 平均每条 | 8.31 ms |

### 2.3 重启恢复耗时

- 单节点写入 300 条业务日志（日志总范围 1..301，含 Leader NoOp），停止后用同配置重启，先加载 HardState + WAL 再经 Apply 重放。

| 指标 | 数值 |
| --- | --- |
| 恢复加载耗时（构造 `RaftNode`） | 2.39 ms |
| 从构造到重新成为 Leader | 43.57 ms |
| 恢复后 Apply 业务条数 | 300（applied index = 301） |

## 3. 结论与说明

- 全量阶段 3–8 测试与业务场景回归通过（见 `baseline.md` 阶段 9 验收记录）。
- 当前数值是 Debug 构建 + 高占用 ext4 fsync 环境下的首版可对比基线；后续若开启优化构建或更换存储介质，可用同一 `bench_raft_stage9` 命令复测对比。
- 规格（`spec.md`）未定义硬性吞吐/延迟阈值（明确不新增性能指标体系），本报告作为 SC-16 的可对比性能基线证据。
