# Quickstart: Stage-by-Stage RDMA Validation

This guide is for implementation and review. Complete one stage before starting the next. Commands assume the repository root; the `debug-ninja-low-parallel` preset outputs to `/media/yangjilei/Elements/yjl/CQUPT_Raft` on this machine:

```bash
BUILD_DIR=/media/yangjilei/Elements/yjl/CQUPT_Raft
```

工程约定：4 核构建/运行使用 `TMPDIR=$BUILD_DIR/tmp taskset -c 0-3`；涉及 gRPC 的测试运行前移除代理变量（`env -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy`）。

Current progress (2027-01-01): Stage 0、Stage 2、Stage 3、Stage 4、Stage 5 与 Final 文档/回归已完成；Stage 1 的 T005（`modules/rdma/rdma_transport_linux.cpp` 真实 `librdmacm`/`libibverbs` 连接与 CQ 线程）仍待实现，因此真实 RDMA 硬件路径与 `CQUPT_RDMA=ON` 运行时 smoke 尚未验证（当前默认 `CQUPT_RDMA=OFF`，`storage_client` 在 `store.rdma_preferred=true` 时以 `not_started` 显式回退 gRPC）。构建/配置见 `modules/rdma/module-notes.md`。

## Stage 0 — Build Boundary

Configure with RDMA disabled (default):

```bash
cmake --preset debug-ninja-low-parallel -DCQUPT_RDMA=OFF
TMPDIR=$BUILD_DIR/tmp taskset -c 0-3 cmake --build --preset debug-ninja-low-parallel --parallel 4 \
  --target rdma_core rdma_transport_contract_test
```

Then configure with RDMA enabled:

```bash
cmake --preset debug-ninja-low-parallel -DCQUPT_RDMA=ON
TMPDIR=$BUILD_DIR/tmp taskset -c 0-3 cmake --build --preset debug-ninja-low-parallel --parallel 4 \
  --target rdma_core rdma_transport_contract_test
```

Expected: `OFF` uses the explicit unavailable backend and does not require RDMA libraries. `ON` builds the Linux backend and links `ibverbs` and `rdmacm` directly; when either library is missing, configure, compile, or link fails directly, with no extra detection or fallback.

## Stage 1 — Minimal Async RpcChannel

Build and run the focused contract test:

```bash
TMPDIR=$BUILD_DIR/tmp taskset -c 0-3 cmake --build --preset debug-ninja-low-parallel --parallel 4 \
  --target rdma_transport_contract_test
ctest --test-dir "$BUILD_DIR" -R '^rdma_transport_contract$' --output-on-failure
```

Evidence required: unavailable error, `librdmacm` client/server lifecycle, exactly one RC QP, `CallMethod()` returning before response completion, atomic request ids, pending-map correlation, per-connection CQ thread, SEND/RECV `WrContext`, asynchronous server closure, response parsing, callback-once behavior, fixed RECV re-posting, and deterministic cleanup.

## Stage 2 — Pull

Run the same focused target after adding Pull cases:

```bash
TMPDIR=$BUILD_DIR/tmp taskset -c 0-3 cmake --build --preset debug-ninja-low-parallel --parallel 4 \
  --target rdma_transport_contract_test
ctest --test-dir "$BUILD_DIR" -R '^rdma_transport_contract$' --output-on-failure
```

Evidence required: large bytes move through asynchronous RDMA READ rather than Protobuf; client and server temporary `RdmaMemoryRegion` objects are registered on demand and callback-released after their final use; bad checksum is rejected; success follows the durable store boundary; no generic MemoryPool exists.

## Stage 3 — Push V1

```bash
ctest --test-dir "$BUILD_DIR" -R '^rdma_transport_contract$' --output-on-failure
```

Evidence required: one isolated SlotPool per Client connection, no per-chunk ownership RPC, `FREE → WRITING → READY → FLUSHING → FREE`, business-thread return after WRITE posting, WRITE-completion callback posting same-RC-QP READY, stale generation rejection, durable ACK, and safe reuse.

## Stage 4 — Preferred RDMA and Fallback

```bash
ctest --test-dir "$BUILD_DIR" -R '^rdma_transport_contract$' --output-on-failure
env -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy \
  "$BUILD_DIR/tests/test_data_raft" --gtest_color=no
```

Evidence required: gRPC fallback occurs only for `not_started` and `rejected_before_transfer`; uncertain, definitive-failure, and durable-success states never fall back.

## Stage 5 — RemoteSlotMap

```bash
ctest --test-dir "$BUILD_DIR" -R '^rdma_transport_contract$' --output-on-failure
env -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy \
  "$BUILD_DIR/tests/test_data_raft" --gtest_color=no
```

Evidence required: the map contains only the current Client’s assigned pool, reuses local slots within one generation, and invalidates on restart, reconnect, connection/pool-generation change, rkey/slot-generation change, and explicit invalidation.

## Build and Configuration Notes

- CMake switch: `-DCQUPT_RDMA=OFF` (default) uses the explicit unavailable backend and needs no RDMA libraries; `-DCQUPT_RDMA=ON` builds the Linux backend and links `rdma_proto` / `rdma_core` directly against `ibverbs` and `rdmacm` (missing libraries fail configure/compile/link, never silently degrade).
- Targets: `rdma_proto`, `rdma_core`, `rdma_transport_contract_test`; `storage_node_app` and `storage_client` link `rdma_core`; Raft core has no RDMA dependency.
- Client config keys (`store` section of `storage_client` config): `rdma_preferred` (bool, default `false`) and `rdma_port_offset` (uint16, `0..65535`, out-of-range rejected). Before T005, preferred mode uses an empty preferred transport and explicitly reports `not_started`, falling back to gRPC.
- Endpoint rule (temporary MVP): RDMA endpoint = existing gRPC data endpoint host + configured port offset (`host:port`, IPv4, bracketed IPv6 supported; invalid endpoint or port overflow skips RDMA and falls back to gRPC). View/Metadata/Raft contracts are unchanged; no dynamic discovery.
- Completion boundary: CQ completion and READY/COMMIT are transport-level only; durable success requires `ChunkStore::WriteChunk()` success plus durable ACK, and `CommitObject` remains the visibility boundary. Fallback to gRPC is allowed only for `not_started` and `rejected_before_transfer`.
- Lifetime rules: `CallMethod()` returns immediately; one CQ thread per connection matches `request_id` and invokes `done` exactly once; caller keeps controller/response/done alive until completion; SEND buffers live until SEND completion; `RdmaMemoryRegion` is allocated/registered on demand and released after final use; fixed per-connection RECV buffers and Push SlotPool MRs are the two protocol-required exceptions.

## Optional Hardware Smoke Test

After T005 lands, run a single-node write on supported RDMA hardware with `CQUPT_RDMA=ON`. Confirm that `CallMethod()` returns before the response, the ordinary CQ thread drives callbacks, chunk bytes use asynchronous Pull/Push, temporary regions are released after completion, and the client records success only after the durable ACK. This is smoke evidence, not a replacement for the deterministic contract tests. Currently T005 (`modules/rdma/rdma_transport_linux.cpp`) is still a placeholder, so this smoke test and hardware RDMA evidence are pending.

## Final Regression

Save logs locally and keep parallelism low（直接对当前构建目录 `$BUILD_DIR` 执行 ctest）：

```bash
mkdir -p tmp/test-logs
env -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy \
  CTEST_PARALLEL_LEVEL=1 ctest --test-dir "$BUILD_DIR" --output-on-failure -j 1 \
  >tmp/test-logs/rdma-full-ctest.log 2>&1
```

Do not advance a stage by skipping a failed test. Benchmarks, stress tests, and a multi-node performance gate are outside this feature.
