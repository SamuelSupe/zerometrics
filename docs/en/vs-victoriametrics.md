# ZeroMetrics 0.7.0 Architecture Evolution, Engineering Verification & VictoriaMetrics Benchmark Summary

This document summarizes the architectural evolution and engineering hardening of **ZeroMetrics 0.7.0** (`main` @ `c5ef068`) relative to 0.6.0, along with bare-metal `ninedb-bench` measurements against **VictoriaMetrics v1.159.0** and **Prometheus 3.17.0**.

- **Full 9-Page Vector Chart PDF Report**: [ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0 Bare-Metal Benchmark Report (PDF)](../zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)
- **Zerolang Native Kernel Report**: [Zerolang SIMD Kernel Optimization & Performance Report (PDF)](../zerolang-optimization-report-en.pdf)

## 1. Bare-Metal `ninedb-bench` Results (ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0)

Benchmarks ran back-to-back using unmodified `ninedb-bench` on OrbStack Linux (`ubuntu`, `7.2.12-orbstack` aarch64, 17 vCPU / 31.36 GiB RAM, native Linux filesystem), performing a full process restart and real `sync && echo 3 > /proc/sys/vm/drop_caches` before every cold-query category.

| Metric | `medium` (78.6k series / 58.8M pts / 68q) | `highcard-500k` (541k series / 57.4M pts / 92q) | `highcard-1.14m` (1.14M series / 42.9M pts / 92q) |
| --- | --- | --- | --- |
| **Ingest Throughput (M/s)** | **11.72** vs 6.00 (**1.95×**) | **9.43** vs 4.16 (**2.27×**) | **7.46** vs 4.05 (**1.84×**) |
| **Flush + Compact (s)** | **1.52** vs 1.55 | 1.77 vs **1.70** | **1.80** vs 2.42 |
| **On-Disk Footprint (MiB · B/sample)** | 107.8 (1.921) vs **96.8 (1.725)** | **115.3 (2.106)** vs 203.7 (3.720, **-43.4%**) | **159.7 (3.901)** vs 268.4 (6.556, **-40.5%**) |
| **Cold Restart WaitReady P50 (ms)** | **103.3** vs 104.6 | **102.8** vs 103.3 | 133.2 vs **103.8** |
| **Cold Total (ms)** | **335.4** vs 847.4 (**2.53×**) | **389.3** vs 3,183.3 (**8.18×**) | **508.9** vs 6,617.7 (**13.00×**) |
| **NoCache-Warm Total (ms)** | **56.1** vs 487.9 (**8.70×**) | **149.7** vs 1,981.7 (**13.24×**) | **289.5** vs 4,898.9 (**16.92×**) |
| **Cached-Warm Total (ms)** | **23.8** vs 198.9 (**8.35×**) | **43.0** vs 851.5 (**19.81×**) | **66.6** vs 3,571.6 (**53.60×**) |
| **Cold Disk Reads / `syscr`** | **305.8 MiB / 54** vs 309.5 MiB / 2,232 | **253.0 MiB / 134** vs 429.5 MiB / 3,340 | **224.3 MiB / 131** vs 474.3 MiB / 3,007 |
| **Peak RSS (Ingest / Cold / NoCache-Warm)** | 911 / 357 / 718 vs **818 / 161 / 261 MiB** | **1,160** / 722 / 990 vs 1,352 / **466 / 783 MiB** | **1,366 / 791 / 1,146** vs 1,847 / 1,039 / 1,484 MiB |
| **Per-Query Win/Loss (Cold ±5%)** | **64W / 3L / 1T** | **90W / 1L / 1T** | **91W / 1L / 0T** |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68 (VM 19 substantive deviations) | **88/92 exact · 92/92 semantic** vs 53/92 (VM 35 deviations) | Prometheus not run |
| **`io_uring` Cold-Query Telemetry** | `enabled=1`, 1,477/392 (**3.77×**), `fallbacks=0` | `enabled=1`, 1,283/360 (**3.56×**), `fallbacks=0` | `enabled=1`, 1,075/410 (**2.62×**), `fallbacks=0` |

### Objective Boundaries (Where VictoriaMetrics Leads)

- **Medium-cardinality footprint and low/medium-scale query RSS**: VM achieves a smaller static disk footprint on `medium` (`1.725` vs `1.921 B/sample`), lower peak RSS across all three states on `medium`, and lower query peak RSS on `highcard-500k` (at `highcard-1.14m` million-series scale, ZeroMetrics uses less peak RSS across all three states).
- **Isolated operational metrics and individual queries**: VM is slightly faster on `highcard-500k` Flush+Compact (`1.70s` vs `1.77s`) and `highcard-1.14m` cold-restart WaitReady P50 (`103.8 ms` vs `133.2 ms`), and wins 5 Cold, 12 NoCache-Warm (11 of which are sub-0.1 ms ultra-short queries, plus `1.14m` `Q64` at `0.70` vs `1.49 ms`), and 10 Cached-Warm queries out of 252 total.

## 2. `v0.6.0 → v0.7.0` Architectural Evolution

| Scale | Metric | ZeroMetrics 0.6.0 | ZeroMetrics 0.7.0 | Improvement |
| --- | --- | ---: | ---: | ---: |
| `medium` | Cold / NoCache-Warm (ms) | 1,069.9 / 588.9 | **335.4 / 56.1** | **3.19× / 10.50×** |
| | On-Disk Footprint (B/sample) | 6.04 | **1.92** | **-68.2%** |
| `highcard-500k` | Cold / NoCache-Warm (ms) | 3,553.6 / 2,862.5 | **389.3 / 149.7** | **9.13× / 19.12×** |
| | On-Disk Footprint (B/sample) / Cold RSS | 8.60 / 2,220.7 MiB | **2.11 / 722.3 MiB** | **-75.5% / -67.5%** |
| `highcard-1.14m` | Cold / NoCache-Warm (ms) | 7,144.7 / 6,653.3 | **508.9 / 289.5** | **14.04× / 22.98×** |
| | Ingest Throughput (M/s) | 6.26 | **7.46** | **+19.2%** |
| | On-Disk (B/sample) / Cold RSS / Cold-Start P50 | 10.59 / 3,507.7 MiB / 466.0 ms | **3.90 / 790.6 MiB / 133.2 ms** | **-63.2% / -77.5% / 3.50×** |

### Core Subsystem Upgrades

1. **P0 · Unified SoA Vectorized Query Engine**: Completed `SeriesBatch` dynamic scalars (`ScalarSource::Steps`), `timestamp()` sibling nodes, native histograms, and chunked concurrent subqueries; completely retired the legacy scalar fallback path and fixed quadratic `smoothed` scanning and Morsel budget bypasses.
2. **P1 · Persistent Inverted & Trigram Index (`ZMPS0003`)**: Persisted Roaring postings, 16-shard `MmapTrigram`, and `CatalogSnapshot` directly to disk to eliminate full postings rebuilds on cold restarts; added incremental delta overlays on post-restart writes to remove first-write lock spikes at high cardinality; routed `Suffix` and substring regexes uniformly through Trigram + SIMD pre-filtering.
3. **P2 · Compact Columnar Segment Format (`ZMSEG007`)**: Added 0-ULP exact `SCALED_DOD` / `PACKED` / `AFFINE` / `XOR` MiniBlock encodings, tiered parallel Zstd compression (`--segment-compression auto`), and `OnceLock<DecodedCol>` on-demand per-column page cache decoding, keeping steady-state segment file count at 11.
4. **Native Linux `io_uring` Async I/O**: Pure-`libc` implementation (zero external dependencies) powering double-buffered wave read pipelines for cold segments, `IOSQE_IO_LINK` ordered WAL write chains, and `fadvise` prefetching—cutting cold-query `syscr` syscalls by **95.6%–97.6%**, with runtime `auto|uring|posix` selection and full `/metrics` telemetry.

## 3. Engineering Hardening & Full Verification

ZeroMetrics 0.7.0 achieved systematic codebase simplification and formal invariant hardening without adding a single external Rust dependency (`Cargo.toml` and `Cargo.lock` remained locked with zero additions):

- **Substantial Production Code Reduction**: Repository-wide Rust production LOC shrank from `93,174` to `65,010` (**-30.2%**, deleting 48 redundant/legacy files—including `zm-promql` **-47.6%**, `zm-core` **-40.4%**, and `zm-http` **-35.1%**), `unsafe` blocks dropped by **-27.5%** (`149 → 108`), with zero `#[rustfmt::skip]` annotations.
- **74 Critical/High Bugs Fixed & 34 Core Invariants Closed**: Covered `io_uring` error-path DMA UAFs, RE2 regex normalization mismatches, `ZMPS0003` checksum hardening, `WalMode::Async` `defs_durable` barriers, OTLP nested `any()` exponential DoS, PromQL `B1–B17` semantic/budget/overflow flaws, mid-stream segmented WAL corruption isolation, and GDPR shared-segment physical erasure checks.
- **Deterministic Property Testing & 100% Mutation Kill Rate**: Built a zero-dependency deterministic property-test and counterexample-shrinking framework (`ZM_PROP_SEED` / `ZM_PROP_CASES`), expanding Rust tests to **335** (`+84` added, 0 deleted), with **100% kill rate** across all 74 regression-mutation checks.
- **Full Regression Suite Passing** (OrbStack Linux `c5ef068`):
  - `make lint` + `--no-default-features` dual check + `x86_64-unknown-linux-gnu` cross-compilation: **PASS**
  - `make leaves` & `make linked` (61/61 dual-arch Zerolang leaf kernels): **PASS**
  - `make unit` (Rust 331 + Go + Python 27) + `ZM_PROP_SEED=1..3 ZM_PROP_CASES=256` + `zm-core --doc`: **PASS**
  - `make faults`: `tests/crash.py` on both `ZM_IO_ENGINE=uring` (13/13) and `ZM_IO_ENGINE=posix` (13/13): **PASS**
  - `make compat`: `compare.py` **2,977/2,977**, `compliance.sh` **660/660 (0 skipped)**, `differential.py` **681/681 (0 failures)**: **PASS**
  - `make cluster-compat` / `migration-check` / `upgrade-check` / `tenancy-check` (7/7) / `object-check` (8/8) / `tenant-faults` (5/5) / `cluster-check` (21/21 including `windows.py` 571/571): **ALL PASS**
