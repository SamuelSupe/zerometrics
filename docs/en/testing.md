# ZeroMetrics 0.8.2 Build and Verification

Run all builds, binaries, tests, and drills inside local OrbStack Linux. Keep `ZMBASE` and `CARGO_TARGET_DIR` on Linux-local storage so heavy build artifacts are not written back across the host mount, and use consistent paths for building and verification.

```bash
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$ZMBASE/target}"
export PATH="$ZMBASE/bin:$CARGO_TARGET_DIR/release:$PATH"
make cluster-setup
make verify-05
```

Prerequisites include Rust, Go, GNU C, Make, `curl`, Python 3.11+, OpenSSL, `flock`, `protoc`, GNU binutils, plus Linux cross-compilers and target execution support as needed. `scripts/tools.py` stages pinned versions of Zerolang, Prometheus, OpenTelemetry Collector, SDKs, and test corpora. Set `CARGO_NET_OFFLINE=true` once dependencies are cached. `verify-05` does not run throughput stress benchmarks or head-to-head performance comparisons. On any failure, preserve logs and re-run the specific target below.

## Verification Targets

| Command | Coverage |
| --- | --- |
| `make lint` | Formatting (`cargo fmt`), warning-gated Clippy (`bench,fault-injection,profile-kernels`), `gofmt`, and `bench/` `go vet` |
| `make unit` | Full workspace Rust unit tests (`a1990e7`: **557 default / 555 `--no-default-features`** lib tests incl. `zm-core` 73×2 0-ULP kernel parity & `dense_welford_finite_matches_scalar_bit_for_bit`, `zm-agent` 93 SIMD parser & pass-through parity tests, `Blocks` singleflight stress, `eval_fused_morsel_topk`, `decode_pool_threads`, native kernels + Rust fallbacks, storage recovery, codecs, tenancy, `zm-promql` evaluator, HTTP v1 API) plus Go and Python utilities |
| `make zeroagent` | Builds release `zeroagent` and validates `packaging/systemd/zeroagent.yaml` via `--check-config` |
| `make test-zeroagent` | Runs `cargo test --locked -p zm-agent --lib` (93 tests: Zerolang SIMD parsers, 6 SDs & zero-`STALE_NAN` hot reload, Pull/Push protocols, `FlatBatch`, RW v1/v2 pass-through parity & micro-batch coalescing, 15 Relabel actions, 32-shard stream aggr + SplitMix64 reservoir RNG, dedup, 100-tenant bounded RSS, 1→4 shared fanout, `ZMSPOOL1`, and RW v2+Zstd downgrade) |
| `make leaves` | **73** Zerolang kernels each for ARM64 and x86_64 (**146** total)—verified, linted, and packed. **12×2 = 24** standalone guard-page C harnesses (`leaves.c`, `runs.c`, `replicas.c`, `leaves_v6.c`, `leaves_v7_promql.c`, `leaves_v7_codec.c`, `leaves_v7_index.c`, plus the 5 v0.8.2 suites: `leaves_v8_miniblock.c`, `leaves_v8_agent.c`, `leaves_v8_scaled_dod.c`, `leaves_v8_promql_dense.c`, `leaves_v8_hist_combine.c`) check dual-arch ABI with guard pages, unaligned inputs, edge values, and scalar/0-ULP oracles |
| `make linked` | Parses the release ELF read-only executable section, byte-verifies all **73/73** validated kernels, and writes `$ZMBASE/reports/linked.json` |
| `make api faults` | Standalone Prometheus, SDK, OTLP Collector, column compression, batch evaluation, crash recovery, short writes, and fault injection |
| `make compat` | Standalone Prometheus 3.17.0 2,977-case official differential corpus (`compare.py`), 660 upstream compliance tests with 0 skipped (`compliance.sh`), and 681 live differential checks (`differential.py`, covering upstream parser corpora, deep-nesting DoS protection, core evaluation, and Start Timestamps) |
| `make cluster-check` | Independent bootstrap, protocol, signed voting & recovery, all 4 write modes, isolation & multi-generation catch-up, dynamic handoff, live scaling under traffic, checkpoints, repair, backup, and tiering |
| `make cluster-compat` | Three independent worker processes sweeping the Prometheus 3.17.0 corpus, followed by upstream compliance via native pushdown, raw scan, and Rust fallback paths |
| `make cluster-compat-async` | Repeats full differential and all three compliance paths under grouped log, indexed log, and async ingest gateways, reading back samples once 3 applies complete |
| `make cluster-compat-handoff` | Runs `all` mode with one of four placed storage nodes offline throughout, exercising live handoff writes across the full differential corpus and all three compliance paths |
| `make tenancy-check` | Multi-tenancy, mTLS, auth epochs, static quota shares, cold-read metering, slow queries & cancellation, HA scrape dedup, and Remote Read |
| `make object-check tenant-faults` | OpenDAL FS backend, cold queries, local eviction, object corruption & repair, backup, purge, and interrupted restores |
| `make minio-check` | Local ephemeral MinIO instance verifying S3-compatible paths, range reads, copy, cache, version GC, and restore; pauses MinIO to verify download coalescing, cancellation, and tenant freeze. Requires Docker inside OrbStack Linux (default image `bitnamilegacy/minio:2025.7.23`) |
| `make migration-check upgrade-check` | Windowed sample export/import, v6 native backup re-placement, and rolling upgrades/rollback between compatible `>= v0.7.0` builds |

`make verify` runs core gates and standalone checks; `make verify-05` runs all 18 gates sequentially. Tests allocate temporary directories, loopback ports, and ephemeral Docker containers. The `cluster-test` profile enables fault injection and kernel counters for testing only; always rebuild with `make build` and re-verify ELF bindings for release artifacts.

Verify equivalence of the pure-Rust fallback path without Zerolang leaf kernels (`--no-default-features`) separately:

```bash
cargo clippy --workspace --locked --all-targets --no-default-features --features bench,fault-injection -- -D warnings
cargo test --workspace --locked --lib --no-default-features --features bench
cargo build --locked --bins --no-default-features
```

## v0.8.2 Zerolang SIMD Expansion (73×2 Leaves) & Release Gates

In addition to the core verification targets above, v0.8.2 (`a1990e7`) enforces dual-arch 73×2 leaf verification, permanent golden upgrade compatibility, singleflight stress, multi-seed 0-ULP property/fuzz, Operator, and Helm release gates (see [AGENTS.md](../../AGENTS.md)):

| v0.8.2 Release Gate (`a1990e7`) | Coverage | OrbStack Linux Result |
| --- | --- | --- |
| **`tests/leaves.sh` (`make leaves`)** | **73×2 = 146** verified/linted/packed leaves + **12×2 = 24** guard-page C suites (incl. 5 new `leaves_v8_{miniblock,agent,scaled_dod,promql_dense,hist_combine}.c` suites) | **146/146 leaves + 24/24 C suites PASS** |
| **Lint & `x86_64` Cross-Check** | `cargo fmt --all -- --check`, `cargo clippy --locked --workspace --all-targets -- -D warnings`, `cargo check --locked --workspace --target x86_64-unknown-linux-gnu` | **ALL PASS (0 warnings, all 73 x86_64 leaves linked)** |
| **Default & No-Kernel Lib Tests** | `cargo test --locked --workspace --lib --features bench` & `--no-default-features --workspace --lib` | **557/557 default & 555/555 no-default-features PASS** |
| **Golden Upgrade & Multi-Seed 0-ULP Property** | `upgrade_compat` (`MINI→MIN2`) + `ZM_PROP_SEED=1..2` (`zm-core prop`) + `ZM_PROP_CASES=2000` dual-arch 0-ULP | **`upgrade_compat` 2/2 PASS · 30/30 + 2,000-case 0-ULP PASS** |

```bash
# 0. Verify all 73x2 = 146 dual-arch Zerolang leaves + 12x2 = 24 guard-page C suites
bash tests/leaves.sh
cargo check --locked --workspace --target x86_64-unknown-linux-gnu

# 1. Permanent >= v0.7.0 on-disk golden binary upgrade test (MINI -> MIN2 dual-read, compaction upgrade, restart parity)
cargo test --locked -p zm-storage --lib upgrade_compat

# 2. Blocks singleflight cross-wave AB-BA & Rayon multi-wave stress (327 pages x 10 cold rounds, io_uring & posix)
ZM_IO_ENGINE=uring cargo test --locked -p zm-storage --lib blocks_singleflight_rayon_multiwave_stress
ZM_IO_ENGINE=posix cargo test --locked -p zm-storage --lib blocks_singleflight_rayon_multiwave_stress

# 3. Adaptive Wave-1 fused topk tight-memory & multi-core decode_pool scaling tests (050e27c)
cargo test --locked -p zm-promql --lib eval_fused_morsel_topk
cargo test --locked -p zm-storage --lib decode_pool_threads

# 4. Deterministic multi-seed 0-ULP property & untrusted-input fuzz stress (incl. ZM_PROP_CASES=2000)
for seed in 1 2; do
  ZM_PROP_SEED="$seed" cargo test --locked -p zm-core --lib prop
done
ZM_PROP_SEED=1 ZM_PROP_CASES=2000 cargo test --locked -p zm-core --lib prop

# 5. Standalone ZeroAgent 0.8.2 build & regression suite (Zerolang SIMD parsers, RW pass-through parity, SplitMix64 RNG, 20k zero-STALE_NAN reload)
make zeroagent
make test-zeroagent

# 6. Pure-Go Kubernetes Operator lint, race detector (36 tests / 86 cases), and binary build
(cd deploy/operator && test -z "$(gofmt -l .)" && go vet ./... && go test -count=1 -v -race ./... && go build ./cmd/zm-operator)

# 7. Helm v3 Charts lint & template checks (ZeroMetrics + ZeroAgent)
helm lint deploy/helm/zerometrics
helm lint deploy/helm/zeroagent
helm template zeroagent deploy/helm/zeroagent > /dev/null
```

## Three Availability Regressions

```bash
make tenant-bin
testbin="$CARGO_TARGET_DIR/cluster-test/zerometrics"
py="$ZMBASE/py/bin/python"
"$py" tests/cluster/publication.py --binary "$testbin"
"$py" tests/cluster/availability.py --binary "$testbin"
"$py" tests/cluster/handoff.py --binary "$testbin"
"$py" tests/cluster/defaults.py --binary "$testbin"
"$py" tests/cluster/placement.py --binary "$testbin"
for mode in all quorum fast async; do
    "$py" tests/cluster/generations.py --mode "$mode" --binary "$testbin"
    "$py" tests/cluster/availability.py --only online --mode "$mode" --binary "$testbin"
done
```

1. **Offline Member Isolation**: Verifies refusal to sign without majority, halt when live members reject, publisher crash and recovery, post-vote disconnection, and rejection of reads/writes/scalar queries on stale configs. Resumes incomplete receipts while storage majority is still restarting (confirming signing files stay intact), pauses all surviving volumes past 4 seconds before reopen (confirming only truly offline nodes get isolated), verifies expired frames cannot revive readiness after pause, and validates business traffic after catch-up with completed receipts (expired intermediate receipts advance management state only and cannot serve traffic until reaching the active generation with fresh witnesses).
2. **Online Scaling**: Pauses or hard-kills management processes at sensitive boundaries—dual rings accepted on storage, old readers holding views, query gateways switched while ingest still dual-writes—while issuing live traffic against the same ports and PIDs and verifying counters and pinned query results at every step. Insufficient historical coverage must hold the cluster in dual-write; default 16,384-slot runs also verify empty-slot proofs.
3. **Dynamic Handoff**: Pauses before the fourth storage node's synchronous commit to assert the write stays unacknowledged, then tests divergent failure views across two gateways, full cluster restarts, Delta series, native histograms, and metric metadata. Exercises dual primary failures, failure-domain constraints, single-candidate voting, grace-timer reset on fresh post-backfill writes, and non-blocking duplicate metadata.

## PromQL Correctness

```bash
make compat
make cluster-compat
make cluster-compat-async
make cluster-compat-handoff
```

`$ZMBASE/reports/cluster`, `cluster-async`, and `cluster-handoff` store results for sync quorum, async, and single-node-outage W3 runs respectively. Each sweeps the Prometheus 3.17.0 corpus plus additional functions, windows, and feature cases—requiring exactly `2,559` matching results and `418` matching expected errors (investigate any other bucket). Every compliance run first checks actual scraped inputs before requiring `660` queries with `0` skipped. `make compat` also executes `tests/compat/differential.py` against a live Prometheus 3.17.0 server for `681` live checks (upstream parser corpus, deep-nesting stack-overflow guards, exact float string formatting, native histograms, and `--enable-feature=st-storage` + `X-Prometheus-Use-Start-Timestamps: true` Start Timestamps), requiring `0` failures. A zero process exit code alone does not prove full corpus coverage.

At the end of `verify-05`, `tests/compat/inputs.go` compares corpus exports across standalone and all three cluster modes—normalizing only series ordering and symbol-table indices while verifying exact per-series write order, IEEE-754 float bits, and native histogram payloads.

On any divergence, preserve `worker-*.log`, `results-*.jsonl`, `diff.jsonl`, and `compliance-*.log`. Inspect timestamps, values, labels, and input completeness first before isolating the execution path. For async runs, check background applied/failed counts and 3-copy flush progress; for handoff runs, inspect `handoffs` and compliance handoff commit counts.

## Targeted Checks

```bash
ZM_GROUPED_LOG=1 ZM_INDEXED_LOG=1 "$py" tests/cluster/checkpoint.py --binary "$testbin"
"$py" tests/cluster/ledger.py --binary "$testbin"
"$py" tests/cluster/read_quorum.py --binary "$testbin"
"$py" tests/cluster/rollup_repair.py --binary "$testbin"
"$py" tests/cluster/disaster.py --binary "$testbin"
"$py" tests/governance.py --binary "$testbin"
"$py" tests/raw_archive.py --binary "$testbin" --minio
```

`tests/cluster/tiers.py` confirms all physical replicas publish test inputs before late corrections and verifies rollups and write rejections after raw retention expires.

`tests/cluster/rollup_repair.py` kills one storage node before the second expiration commit, observes raw sample counts `0`, `0`, `2` across the three replicas, compares Delta and native histograms before and after repair, and restores a pre-repair backup onto a fresh cluster before appending further writes. `tests/restore_recovery.py` pauses checkpointing on one storage node to verify that the new tenant refuses traffic even when the other two have loaded data, then validates WAL suffix recovery.

`tests/cluster/windows.py` compares Prometheus, distributed pushdown, disabled pushdown, and Rust fallback outputs. Every write mode requires all `2,977` records (`2,559` matching results + `418` matching errors), validating timestamps, float bits, histograms, and error categories—transient storage errors must never count as matches. Upstream compliance skips unsupported queries by default, so every path must finish one data load and all `660` queries with zero skips.

## Packaging and Cross-Compilation

```bash
make package
bash tests/package.sh "out/zerometrics-0.8.2-linux-$(uname -m).tar.gz"
make cross-package TARGET=x86_64-unknown-linux-gnu
python3 tests/linked.py "$CARGO_TARGET_DIR/x86_64-unknown-linux-gnu/release/zerometrics" > "$ZMBASE/reports/linked-x86_64.json"
bash tests/package.sh out/zerometrics-0.8.2-linux-x86_64.tar.gz
```

Cross-builds require the target Rust stdlib, GNU C cross-toolchain, and libc. Running x86_64 binaries inside ARM64 OrbStack relies on emulation and the target dynamic loader—validating behavior and ABI, not native x86_64 performance. Package checks validate both binaries, dependency declarations, role configs, and bootstrap scripts. Release archives contain release builds only. Run the `--smoke` walkthrough from [README.md](../../README.md) to verify unpackaged startup and restart.

Inside ARM64 OrbStack, you can also run both architectures inside the same mixed cluster: rotating stops across three storage nodes with duplicate retries while two query gateways verify plain samples, `increase()`, Delta, native histograms, and metadata. After repair and checkpointing, all processes are killed and each role reopens its volume using the opposite architecture's binary, re-checking queries, repair manifests, and zero outbound storage RPCs.

`mixed_membership.py` kills one storage node in the same mixed-architecture cluster under continuous two-tenant traffic while scaling placed storage nodes `4 -> 5 -> 4` and changing range counts, checking isolation receipts, stale-config readiness rejection, generation-by-generation catch-up, repair, and post-swap queries. A separate volume set with the OpenDAL filesystem backend verifies cold-data handoff promotion and cross-arch readback.

```bash
for indexed in 0 1; do
  for test in mixed_release mixed_membership; do
    ZM_INDEXED_LOG="$indexed" ZM_GROUPED_LOG="$indexed" \
      "$ZMBASE/py/bin/python" "tests/cluster/$test.py" \
      --arm "$CARGO_TARGET_DIR/release/zerometrics" \
      --x86 "$CARGO_TARGET_DIR/x86_64-unknown-linux-gnu/release/zerometrics"
  done
done
```

## Preserving and Auditing Evidence

Record build version, binary digests, target architecture, native vs. emulated execution, configuration, passing/failing suites, and post-fix re-verification results. Scrub test tokens and private keys before archiving raw reports. For the historical v0.7 61×2 kernel performance-gating evaluation and 3-way end-to-end benchmarks, see the [Zerolang Optimization & Benchmark Report (PDF)](../zerolang-optimization-report-en.pdf); for the v0.8.2 73×2 SIMD expansion, full-stack benchmarks, and complete verification ledger, see the [ZeroMetrics + ZeroAgent 0.8.2 Comparison & Verification Summary](vs-victoriametrics.md).
