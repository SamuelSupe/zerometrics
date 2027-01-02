# ZeroMetrics Engineering Mandates (`AGENTS.md`)

This document codifies permanent engineering invariants that every contributor and automated agent **MUST** obey across all future releases of ZeroMetrics.

---

## 1. Storage Upgrade Compatibility Mandate (Effective v0.7.0+ Onward)

**Every future release of ZeroMetrics MUST preserve seamless on-disk read compatibility for all persisted storage artifacts written by prior released versions (`>= v0.7.0`).**

### Scope of Covered On-Disk Artifacts

- **Immutable segments (`ZMSEG007`+)** — including both legacy v0.7.0 `MINI` (`0x4D49_4E49`) and `MIN2` (`0x4D49_4E32`) miniblock page layouts, `Standard` column pages, clustered & unclustered segment indexes, and LZ4/Zstd compressed pages.
- **Inverted postings & trigram snapshots (`ZMPS0003`+)** — `postings.idx` lazy-mmap snapshots and persisted trigram indexes.
- **Write-ahead logs & journals** — `wal-*.log`, `series.log`, and replicated cluster WAL/control logs.
- **Checkpoints & manifests** — `MANIFEST` (format v3+), `latest-*.idx` (`ZMLAST03`+), rollup tier segments (`tier-*.zms`), expiration anchors (`prefix-*.zms`, `retained-*.zms`), exemplar snapshots (`exemplars.bin`, `ZMEX0001`+), and cluster volumes/snapshots.

### Rules for Introducing Any New On-Disk Format

Writing a new on-disk format or page layout is permitted **ONLY** when **ALL THREE** conditions hold simultaneously:

1. **Dual-Read Compatibility**: The reader seamlessly decodes both legacy (`>= v0.7.0`) and new formats with **bit-exact IEEE-754 parity** (`0 ULP`, preserving `-0.0`, Prometheus `StaleNaN`, NaN payloads, and exact timestamps). Never reject a valid prior `>= v0.7.0` magic number or format version.
2. **Transparent Background Compaction Upgrade**: Background L0->L1 / leveled compaction transparently re-encodes legacy segments into the newer format without downtime, manual export/import, or operator intervention.
3. **Mandatory Automated Golden Binary Upgrade Test**: Every on-disk format change **MUST** add or extend an automated golden binary upgrade test in `crates/zm-storage/src/storage/tests/upgrade_compat.rs` that:
   - Constructs or loads authentic prior-version binary fixtures on disk (verifying raw magic headers before opening),
   - Opens a live `Database` under both `VerifySegments::Full` and `FooterAndIndex`,
   - Verifies exact query, metadata, and float-span parity,
   - Appends new samples (exercising the new write format) and runs background compaction until legacy segments are upgraded on disk, and
   - Reopens the database and proves **0 data loss** and 100% bit-exact parity across both upgraded historical data and newly ingested data.

---

## 2. Build, Test, and Runtime Environment (OrbStack Linux Mandatory)

- **All compilation, testing, linting, formatting checks, benchmarks, fuzzing, and demos MUST run inside OrbStack Linux (`orb -m ubuntu`)** — never run `cargo`, `rustc`, `clippy`, `rustfmt`, or native toolchains directly on a macOS host.
- Use `--locked` for reproducible builds and keep `CARGO_TARGET_DIR` and `TMPDIR` on the Linux-local filesystem (never across slow or hanging VirtioFS mounts).
- Always run before finalizing any change:
  - `cargo fmt --all -- --check`
  - `cargo clippy --locked --workspace --all-targets -- -D warnings`
  - Relevant unit, property, and golden upgrade tests (`cargo test --locked ...`).

---

## 3. Zero Query or Benchmark Specialization

- **Never** hardcode metric names, label names, PromQL query shapes, benchmark query strings, or dataset-specific shortcuts anywhere in `zm-core`, `zm-storage`, `zm-promql`, `zm-cluster`, or `zm-http`.
- Every optimization (codec, page cache, miniblock byte budget, compaction policy, catalog index, or batch evaluator) must be strictly general-purpose, bounded in memory/CPU, and preserve exact Prometheus semantics across arbitrary workloads.

---

## 4. Architecture, Safety, Error Handling, and Testing Invariants

- **Strictly Acyclic 6-Crate Workspace**: `crates/zm-core` and `crates/zm-promql` MUST remain pure leaf crates with zero internal workspace dependencies; `zm-storage` depends only on `zm-core`; `zm-cluster` depends on `zm-core`, `zm-promql`, `zm-storage`; `zm-http` wires the layers above.
- **No Panics on Untrusted Input**: All network payloads (Remote Write v1/v2, OTLP, PromQL, HTTP/gRPC) and all on-disk files (segments, WAL, dictionary, postings, manifests, `exemplars.bin`) must validate lengths, bounds, UTF-8, and CRC/checksums with explicit `Result` errors — never `.unwrap()` / `.expect()` on untrusted input.
- **Atomic Durable Persistence**: All authoritative files and snapshots (`MANIFEST`, segments, `latest-*.idx`, `postings.idx`, `exemplars.bin`) must be written atomically (`write temp -> fsync -> rename -> dir fsync`). Corrupt auxiliary caches (`postings.idx`, `exemplars.bin`) must degrade safely with a warning rather than blocking database startup.
- **Bit-Exact Numeric Parity & Property Testing**: Preserve IEEE-754 bit patterns across WAL, head, standard columns, miniblocks, compaction, and PromQL evaluation. Pair non-trivial codecs, index structures, and state machines with property-based tests (`crates/zm-core/src/prop.rs`) and end-to-end restart/recovery tests.
- **Multi-Tenant & Cardinality Isolation**: Runaway metrics or high-cardinality label bursts must never starve or reject healthy metrics in the same batch or existing registered series; enforce limits cleanly per series with structured rejection counters and live hot-reloadable runtime controls.
