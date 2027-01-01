# Data Path and Implementation Boundaries

## Strictly Acyclic Workspace and Process Responsibilities

ZeroMetrics 0.6.0 is organized as a strictly acyclic 6-crate Cargo workspace that compiles both into the unified `zerometrics` binary and into dedicated role binaries (`zm-storage`, `zm-insert`, `zm-select`, `zm-ops`):

| Crate / Module | Dependency Boundary | Scope & Responsibilities |
| --- | --- | --- |
| `crates/zm-promql` | Pure leaf crate (no internal deps) | Pure-Rust Prometheus 3.17.0-compatible PromQL parser/evaluator, native histograms, and Remote Read codec (zero Go / zero CGO) |
| `crates/zm-core` | Pure leaf crate (no internal deps) | Canonical label model, inverted dictionary, Delta state machine, SHA-256/bincode codecs, and 61×2 Zerolang native leaf kernels (122 dual-arch statically verified leaf functions) |
| `crates/zm-storage` | Depends only on `zm-core` | Sparse two-level paged `Head` (`LINK_PAGE = 4096`), standalone tiered directory (`TENANTS` + `AUDIT.log` + sharded `LEDGER.log`/`LEDGER.snap`), WAL, immutable segments, downsampling, OpenDAL cold tier, tenant isolation, and ingest protocol decoders |
| `crates/zm-cluster` | Depends on `zm-core`, `zm-promql`, `zm-storage` | Signed configuration, v6 control/data split segmented WAL, multi-core `ShardGroup` parallel pipeline, CAS Blob Pool + `ZMSN06CS` lightweight manifests, lazy slot workdirs, safe-watermark cluster `RangeCache`, and 4+ node partial aggregation pushdown |
| `crates/zm-http` | Depends on the four crates above | Unified HTTP/gRPC query & metadata layer, concurrent mTLS ingress, OTLP Collector receiver, and standalone/cluster role wiring |
| Root crate `zerometrics` | Facade + binary entrypoints | Unified entrypoint `zerometrics` and dedicated binaries `zm-storage`, `zm-insert`, `zm-select`, `zm-ops` |

PromQL syntax parsing, static type checking, evaluation, native histogram arithmetic, Start Timestamps, Prometheus 3.x `U__` UTF-8 label decoding, `/api/v1/format_query`, `/api/v1/parse_query`, and Remote Read encoding run completely in-process inside pure-Rust `crates/zm-promql`. Both the Go toolchain and CGO static libraries have been removed from all production binaries (0 Go runtime symbols), achieving 100% compatibility with default Prometheus 3.17.0 PromQL (2,977 official differential corpus tests + 660 upstream compliance tests with 0 skipped + 681 live differential checks with 0 failures). A standalone Prometheus binary is used only for test oracles or as an external ingest client.

## Tenant and Version Boundaries

Every user-facing endpoint in 0.6.0 validates caller identity, single tenant ID, required scopes, and current `auth_epoch` up front. Standalone splits its directory into low-frequency metadata (`directory/TENANTS`), append-only audit history (`directory/AUDIT.log`), and per-tenant shard-locked quota ledgers (`directory/LEDGER.snap` + `directory/LEDGER.log`), storing each tenant's data under `shards/0000/tenants/<id>`. Clusters shard by routing version (`ROUTING_VERSION = 5`), tenant ID, and canonical routing labels. Within each physical slot, every tenant occupies an isolated partition, and WAL operations and snapshots carry explicit tenant scope. Read/write tickets bind gateway, purpose, request, tenant epoch, dictionary, policy, and deadline. Gateways authorize locally from signed configuration and reject business traffic whenever fresh storage majority witnesses are absent. Ingest gateways never reuse query tickets.

Raw segments and materialized rollups may stay local or upload via OpenDAL. Object manifests record source digests, policy versions, and binding versions, referencing exactly one active generation per window. Cluster replicas upload independently and publish references atomically via their local WAL with isolated prefixes and manifests. Queries pin manifests, prefer valid local windows, and locate remote column blocks via label postings. Range coalescing merges only adjacent needed blocks; each block independently verifies checksums and dictionaries before entering the exact same column decoding, window statistics, and cross-shard merge path as local data. See [Multi-Tenancy and Tiered Storage](tenancy.md) for fault handling and administration.

The ZMO3 encoder writes columns sequentially within each block with a fixed-length column count prefix and releases the dictionary read lock before compression. Queries reuse decompression buffers per block and borrow label and value byte slices directly, while export and restore materialize independent column buffers. Both paths validate block digests, uncompressed lengths, series IDs, and label encoding. Cache hits still count against local decode budgets and cross-node memory quotas when configured; physical downloads are metered by actual byte range.

## Write Path and Versioning

1. Client requests decode into batches of canonical labels and raw samples. Canonical label sets repeat little-endian name/value lengths and raw bytes. Hashing filters candidates, while full byte equality defines series identity. Short postings lists keep a single item or small array; longer lists switch to Roaring Bitmaps.
2. Request threads resolve known series IDs optimistically. On sequential ID hits, they compare directly against the next dictionary key—optimized for steady scrape ordering. On ARM64 and x86_64, equal-length keys between 64 and 4,096 bytes use Zerolang's `keydiff`. Reordered, missing, or new series fall back to hash-table lookup. The writer thread rechecks misses in commit order and enforces duplicate and time-window checks within each batch. Dictionary IDs are immutable, and every batch receives independent status feedback.
3. Appending batches to memory chains uses sparse two-level pagination in `Head::links` (`LINK_PAGE = 4096`, allocating pages on demand while keeping contiguous `&mut [u32]` slices inside each page for the `head_run` Zerolang kernel), with new records pointing strictly to older records. Read snapshots capture visible series count, head high-water mark, frozen head, immutable segments, and rollup versions; older snapshots ignore records above their watermark while commits are in flight. Standard float entries take 20 bytes; nanosecond details and native histograms spill to side storage.
4. Dictionary definitions persist durably before any sample WAL record may reference their ID. On restart, complete recovered definitions sync first so new WAL appends never reference page-cache-only IDs. WAL commits use vectored I/O to write frame headers and payloads in one call, resuming from short writes. Sync mode publishes query visibility after `fsync`; async mode publishes right after append. Crashes may leave committed batches unacknowledged to clients, which deduplicate cleanly on retry. Dictionaries may retain definitions with no currently queryable samples.
5. Queries pin one snapshot before entering concurrency queues, so every selector in an expression shares the same read boundary. Raw queries read only raw points; rollup queries verify source watermarks and recompute on demand when needed.

## Storage Format and Reclamation

The table below describes files inside each standalone tenant directory. On cluster volumes, the recoverable prefix is determined jointly by published checkpoints and durably flushed local WAL records; in async mode, gateway-acknowledged samples may not yet lie inside that prefix. See [Cluster Durability and Visibility](cluster-design.md#durability-and-visibility).

| File | Contents |
| --- | --- |
| `LOCK` | Exclusive directory lock |
| `series.log` | Authoritative series definitions and metric metadata; validated on startup to rebuild IDs, hash index, and label bytes |
| `postings.idx` | Rebuildable inverted index snapshot containing format version, covered series count, ordered key-prefix checksum, and file checksum |
| `wal-*.log` | WAL segments; every frame carries format magic, length, sequence number, and header/payload checksums |
| `latest-*.idx` | Checkpointed latest timestamps, sub-millisecond timing details, and type flags |
| `part-*.zms`, `retained-*.zms` | Immutable pages indexed by series ID and timestamp, separating in-order and out-of-order writes |
| `prefix-*.zms` | Counter, histogram predecessor, and Delta accumulation anchors at expiration boundaries |
| `tier-*.zms` | Materialized rollup window results |
| `MANIFEST` | Format version, checksum, covered WAL watermark, series count, retention bounds, live segments, and rollup versions |

A single WAL frame can mix three record types. Individual float points occupy 20 bytes; late points, native histograms, and nanosecond-tagged records use the per-point format with optional detail trailers. Two or more ordinary float samples sharing the same millisecond timestamp with strictly consecutive ascending series IDs share a single 20-byte header containing a reserved tag, starting ID, count, and millisecond timestamp (with the low 30 bits of the tag exceeding any valid ID):

| Consecutive Run Tag | Payload |
| --- | --- |
| `0x3fffffff` | Raw 8-byte IEEE-754 bit patterns per point |
| `0x7fffffff` | 1-byte window descriptor, 8-byte first value, and contiguous changed bytes from XORing remaining points with the first value. Upper 4 bits encode byte offset from LSB; lower 4 bits encode width (`0/0` when all values match) |

Writers buffer up to 4,096 values per run, choosing the compressed layout for runs of at least 16 points whose XOR window fits in at most 6 bytes. Bitwise encoding preserves `-0.0`, staleness markers, and NaN payloads. Replay validates the frame first, then ID bounds, window descriptor, run length, and remaining bytes, restoring points only from complete runs. Durability and visibility operate at full-frame granularity.

When a request has already resolved dictionary IDs and contains no Summary groups, the writer can process consecutive same-millisecond IDs as a run. Every request enforces the backfill cutoff, and the run verifies IDs, timestamps, labels, and detail lengths in bulk. Each ID's latest timestamp must be strictly less than the incoming timestamp with no nanosecond remainder or special flags; duplicates, late arrivals, exact-nanosecond points, or Delta state fall back to sequential per-sample handling.

Standalone writes also compute XOR variation masks relative to the base value to select WAL encoding. Clusters apply commands after local WAL commit using `replica_gather` to collect values and validate latest timestamps simultaneously without repeating WAL variation computation. Both paths share `head_run` to append 20-byte records within a page, link prior heads, and update per-series latest state. Memory layouts are enforced by compile-time assertions, while on-disk latest-timestamp entries remain 12 bytes each.

Checkpointing freezes the active head and rotates the WAL. Background workers emit segments and latest-timestamp indexes, publish `MANIFEST` via `fsync`, atomic rename, and directory `fsync`, and reclaim covered WAL files. Pages hold up to 512 series; long columns may span pages sharing the same ID at boundaries, handled transparently by range scans, predecessor lookups, compaction, and expiration.

Background workers attempt to persist `postings.idx` on the first non-empty checkpoint, and again whenever newly added label sets reach one-eighth of the prior snapshot size and at least 1,024 new series. Snapshots cap at 128 MiB and 1,000,000 distinct label name-value pairs while keeping the full dictionary intact. On restart, a snapshot is reused only if its prefix matches the dictionary, rebuilding only newer entries from `series.log`; missing, truncated, corrupted, or mismatched snapshots fall back to full rebuild without relaxing dictionary, WAL, or segment checksum checks.

Timestamps use fixed-step or variable-delta encoding. Float values are encoded from raw IEEE-754 bits, preferring constant, affine, or fixed-width XOR windows and falling back to neighbor XOR. Pages compress with LZ4 and carry CRCs. Startup validates file sizes, indexes, and compressed pages, and reads re-verify target pages. Routine compaction merges six inputs matching level and out-of-order flag. Open snapshots retain file descriptors, and old rollup files reclaim only after the last referencing snapshot drops.

## Float Query Path

Every PromQL request is parsed, argument-checked, and type-checked by pure-Rust `zm-promql`. `extract_batch_plan` matches a single explicitly named raw metric, one fixed-window range function, and an optional single aggregation layer, as well as direct aggregations over instant selectors. Matchers preserve Prometheus regex and missing-label semantics. Broad selectors intersect and subtract on inverted bitmaps before enumerating snapshot-visible IDs, while small results and tight series caps retain lazy iteration.

Supported range functions: `rate`, `increase`, `delta`, `resets`, `changes`, `count_over_time`, `present_over_time`, `last_over_time`, `max_over_time`, `min_over_time`, `sum_over_time`, and `avg_over_time`. Supported aggregations: `sum`, `avg`, `min`, `max`, `count`, and `group` with `by` or `without`.

1. During checkpointing and compaction, irregular interval outliers are split from regular-step runs of at least 256 points using the existing multi-page column format, maintaining full backward read compatibility. Sparse or high-jitter runs retain explicit timestamps.
2. Reading immutable pages prunes page indexes by ID and time first. First load verifies CRC, decompresses, and inspects float bit patterns. Regular columns store only start and step timestamps; fixed-width XOR columns with at least 128 points stay compressed in cache as base + delta bytes. Count and presence read only interval lengths; selectors and reset-free non-negative counters index endpoints directly; other operators reuse contiguous per-request scratch buffers. Cache keys combine process-unique segment ID and page offset across 64 independent FIFO queues, decoding outside queue locks. Pages larger than 16 MiB bypass cache into regular selection. Every query still merges active/frozen head data, backfill points, and older visible segments up to its snapshot watermark.
3. Half-open `(start, end]` window indices are reused across the evaluation time grid. Counter resets participate in extrapolation and zero-clamping in original chronological order. Extrema reuse overlaps via monotonic queues, splitting newly entering samples at subsequent window left edges. Columns consisting solely of integers whose worst-case subset absolute sum stays within `2^53` update sliding sums in O(1) by subtracting leaving values and adding entering values; general float sums retain exact input order and Neumaier compensation.
4. Query budgets meter raw samples and labels identically regardless of page-cache hits. The batch path commits usage and read bounds only on full success. Mixed histograms, start timestamps, Delta series, staleness markers, non-finite values, potential annotations, or sample/memory boundary conditions fall back to the general evaluator. Requests with explicit stats/limits, `@`/offset modifiers, subqueries, binary operators, or derived metrics go straight to the general path without mutating the parsed AST.

## Historical Range Query Cache

HTTP queries acquire a concurrency permit before checking for a cached response matching the current snapshot. Hits share read-only response bytes directly with the HTTP layer; lock contention, misses, sliding splices, and full evaluations execute on worker threads under identical eligibility, version, and timeout rules.

Historical range caching applies only when no tiering rules are configured and raw data never expires. Instant queries, stats requests, errors, selectorless expressions, expressions longer than 4,096 bytes, and oversized responses bypass caching. Cache keys encode raw expression, time range, step, lookback delta, limits, and query options. Each HTTP server stores at most 512 entries within a combined key+response budget of one-eighth of `query_memory_mib` (capped at 16 MiB total, 256 KiB per entry), evicting oldest entries in FIFO order. Cache starts empty on restart.

Every commit publishes both a safe-time watermark and a cache generation token. Within a generation, the watermark advances monotonically to the batch's earliest write timestamp minus 5 seconds (leaving margin for concurrent write skew). Only results whose selectors' actual maximum read timestamp is strictly below the watermark are cached—including underlying bounds of negative offsets, `@` modifiers, subqueries, and `smoothed`. Any write earlier than the watermark, or any dictionary/metadata mutation, bumps the generation token in the same commit so late-finishing older queries only insert into the prior generation and older snapshots never read newer entries.

When dashboards shift forward at the same step with identical span length and at least 50% overlap, cached historical steps are spliced with newly evaluated trailing steps (preserving full lookback windows and cross-boundary reset detection). Eligibility—verified by `can_slide` in `crates/zm-promql`—requires a single explicitly named metric, one fixed-window pure-float range function, and at most one grouping aggregation, excluding time modifiers, subqueries, resolution changes, result limits, and stats flags.

Before splicing, result labels, point counts, and time grids are verified entry by entry; sparse outputs, histograms, warnings, info annotations, or group changes trigger full evaluation. Selection memory, series count, and sample budgets are checked conservatively against the sum of old and new upper bounds (double-counting the overlap) and fall back to full evaluation whenever compliance cannot be proven. Spliced responses preserve exact JSON timestamps and float formatting from the reference engine. `range_cache_hits_total` counts full hits; `range_cache_shift_hits_total` counts overlapping splices separately.

## Late Data and Historical Windows

Delta records preserve nanosecond start and end timestamps. Queries sort visible intervals chronologically and re-accumulate from expiration-boundary prefixes. Any gap starts a fresh baseline; backfilling a missing interval updates all subsequent points. Out-of-window timestamps, conflicting values in the same millisecond, and partial overlaps produce explicit errors, including overlaps against expired cumulative prefixes.

Rollup tiers read directly from raw data to avoid irreversible errors from dropped labels or shifted boundaries in lower tiers. Background workers can coalesce scans across adjacent windows. While holding the manifest lock, checkpoints record the earliest affected timestamp and invalidate potentially stale rollup suffixes; concurrent builders re-verify that watermark before publishing and commit only still-valid prefixes. Unsealed visible samples cause queries to bypass overlapping materialized rollups. Raw expiration runs on the same background worker, preserving predecessors needed for cumulative and reset calculations; errors retain source data and record the last failure.

When metric metadata arrives late, eligible rollup statistics for historical windows may change. Before publishing the new type, ZeroMetrics durably withdraws affected tier windows whose complete raw source still exists (explicitly configured `kind` rules take precedence). Partially or fully expired ranges cannot be recomputed and retain their materialized stats; already-running queries continue reading their pinned snapshot.

## PromQL Boundaries

Inverted postings reference the append-only dictionary per tenant and shard. Each label value stores the first series ID plus byte offset and length within its canonical key; equality lookups verify key bytes without allocating a separate label copy or vector for singleton values. A list is allocated on the second hit and promoted to a Roaring Bitmap past 128 series. `postings.idx` persists actual label strings and complete ID lists; startup checks the first series's label bytes to rebind into the dictionary and falls back to full rebuild on mismatch.

Queries use baseline defaults: 5-minute lookback delta, 60-second default subquery step, 2-minute engine timeout ceiling, and 50,000,000 sample ceiling. PromQL, series, and label endpoints share the exact same matcher engine. Low-cardinality labels evaluate matchers per distinct value and union matching postings; intersections start from the shortest positive list; empty-matching matchers compile to exclusion sets so series lacking the label stay included. When scanning all distinct label values is too expensive, candidate series labels are inspected directly with caching.

Reads prune by time range. General PromQL evaluation and downsampling share decoding logic: pure-float series decode directly into 16-byte `(timestamp, raw_bits)` pairs, promoting structures only when native histograms, start timestamps, or Delta metadata are present. Delta queries additionally read only pre-range intervals and persisted anchors, generating both predecessor and in-range samples in one pass.

The pure-Rust evaluator borrows query buffers directly until evaluation finishes with zero FFI copies or bridge overhead. Timeouts and client cancellations set a shared cancellation flag checked by both the engine context and storage selectors. Concurrency limits, output point caps, selection byte budgets, and total process memory are distinct constraints—reserve headroom for head memory, compaction, decompression, and OS page cache.

## How Zerolang Is Used

Each `.hex` file contains hand-authored machine code. At build time, `zero verify-leaf` statically verifies memory bounds and instruction subsets, `zero lint` checks style/safety rules, and `zero pack` copies the raw bytes into an executable read-only linker section. The running process never generates code at runtime and never loads untrusted code. Writing kernels and multi-pointer or bounded-length kernels declare explicit JSON contracts.

| Kernel | Data Path | Preserved Semantics |
| --- | --- | --- |
| `ascii` | ARM64, x86_64 high-bit check on canonical Remote Write v1 labels | Falls back to full UTF-8 validation when any high bit is set; never skips empty-name validation |
| `keydiff` | ARM64, x86_64 full-key comparison for ingest and cold reads | Verifies both length and every byte so hash collisions never merge distinct series |
| `intersect` | ARM64, x86_64 sorted postings intersection | Intersects unsigned IDs in chunks for 16–128 candidates, leaving uncovered suffixes on the longer list while preserving snapshot bounds, exclusions, and limits; larger sets use Roaring |
| `inversions` | ARM64, x86_64 sort-order check after merging float series | Signed timestamps allowing ties; cross-chunk boundaries and tails checked separately |
| `value_inversions` | ARM64, x86_64 counter downsampling | Uses direct endpoint difference only when baseline and all values are non-negative, finite, monotonic, and share exponents; summation preserves original order |
| `bucket_check` | ARM64, x86_64 histogram reset detection | Compares verified non-empty bucket indices and counts; layout changes merge by index distinguishing new vs. disappeared buckets |
| `pack`, `unpack` | ARM64, x86_64 fixed-width XOR window codec | Encodes at `>= 16` deltas (3B) or `>= 2,048` (4B); decodes at `>= 256` (1B/2B) or `>= 96` (3B/4B). Lossless raw bit patterns; Rust handles short edges |
| `unpack_values` | ARM64, x86_64 value decoding for regular float columns | Uses byte shuffles + XOR on 3-byte windows of `>= 48` deltas; Rust handles other widths without materializing redundant timestamps |
| `float_flags` | ARM64, x86_64 float classification and monotonicity check | Scans 8-word chunks from 16 points for special exponents and inversions; Rust rechecks flagged chunks, boundaries, and tails before skipping reset scans |
| `pack_wide` | ARM64, x86_64 5- and 6-byte WAL XOR windows | Extracts two deltas in parallel from 32 deltas; publishes only written bytes while Rust encodes odd tails |
| `affine` | Pre-encoding affine check for timestamps and value bits | Modulo `2^64` arithmetic; Rust separately verifies time order, extra payloads, and staleness flags |
| `expand` | Regular column expansion | Preserves every timestamp and raw value bit; Rust reserves capacity and advances visible length only after writes finish |
| `first_stale` | Locating Prometheus `StaleNaN` | Distinguishes `StaleNaN` from ordinary NaNs |
| `variation` | Selecting constant vs. XOR byte width | Folds inter-block first-value deltas during merges |
| `maximum`, `minimum` | ARM64, x86_64 float extrema in range windows | Block extrema over finite numbers; inputs containing `-0.0` or subnormals compare in input order preserving tie order |
| `query_gather` | ARM64, x86_64 query column preparation | Checks strict monotonicity and constant step on signed timestamps while preserving raw bits and irregular timelines |
| `integer_check` | ARM64, x86_64 whole-column exact integer check | Validates integrality per value and bounds magnitude by column length; trimmed queries enforce the same bound |
| `sum_exact` | ARM64, x86_64 exact sliding-window sums | Runs 8-wide only on columns passing integrality and magnitude bounds; Rust handles tails |
| `wal_gather` | ARM64, x86_64 pre-resolved consecutive ID runs | Single-pass validation of IDs, millisecond times, and detail lengths while gathering values and WAL variation bits; Rust determines exact valid prefixes on failure |
| `indexed_expand` | ARM64, x86_64 decoding committed consecutive indexed WAL runs | Verifies full payload and dictionary bounds first; restores raw bits, consecutive IDs, and timestamps with scalar tail handling |
| `replica_gather` | ARM64, x86_64 cluster replica apply | Single-pass validation of consecutive IDs, times, details, and latest write states; rescans failing chunks to locate valid prefixes |
| `fresh` | ARM64, x86_64 latest timestamp freshness check | Signed timestamps preserving duplicate, out-of-order, sub-millisecond, and type-change checks |
| `head_run` | ARM64, x86_64 appending head entries, links, and latest state | Page-bounded while preserving prior links and snapshot watermarks |
| `column_gather` | ARM64, x86_64 checkpointing and compaction | Simultaneously validates time grids, gathers raw bits, and computes variation masks; Rust checks endpoints in `i128` and splits gaps per standard rules |
| `packed_flags` | ARM64, x86_64 regular XOR columns | Detects inversions, special exponents, and exact-integer range during decode, carrying previous elements across chunks and escalating special values |
| `packed_reduce` | ARM64, x86_64 direct large-window reductions | Computes extrema and exact integer sums directly on compressed columns trimmed to window bounds; short inputs decode by width |
| `packed_bins` | ARM64, x86_64 segmented aggregation for aligned windows | Computes per-bin extrema or exact integer sums directly from compressed columns once uniform complete bins are proven; gaps, partial windows, and non-integer sums use standard paths |
| `events` | ARM64, x86_64 float counter resets and change points | Compares adjacent floats for equality or drops, emitting events in chronological order with unchanged reset compensation |
| `accumulate` | ARM64, x86_64 grouped `sum` and `avg` | Updates two time steps per group with Neumaier compensation and original series order; expands per-step counts when points are missing |
| `route`, `rendezvous` | ARM64, x86_64 ingest slot hashing and weighted placement | Batched XXH3-64 hashing and cross-arch deterministic integer Q32 scoring; Rust applies weights, failure-domain rules, and host deduplication |
| `rw_samples`, `rw_v2_samples` | ARM64, x86_64 Remote Write v1/v2 8-sample fast path | Checks fixed protobuf tags and 6-byte timestamps (plus 6-byte Start Timestamps in v2); discards staged outputs and falls back to generic decoder on any mismatch |
| `zip_times`, `vote` | ARM64, x86_64 multi-replica timestamp merge and bitwise majority voting | Deduplicates and votes on raw bit patterns, preserving `-0.0`, NaN payloads, and `StaleNaN`; time or encoding conflicts fall back to general merge |
| `intervals`, `interval_coverage` | ARM64, x86_64 Delta interval filtering and replica coverage verification | Validates non-overlapping ascending nanosecond intervals, builds selection masks, and batch-checks read coverage thresholds |
| `timestamp_dedup`, `replica_compare` | ARM64, x86_64 sample dedup boundaries and replica parity checks | Marks adjacent timestamp changes and compares raw bit parity across two replicas; full details and histogram semantics remain verified in Rust |
| `histogram_merge`, `block_diff`, `archive_filter` | ARM64, x86_64 histogram deltas, repair block diffing, and cold index pruning | Overflow-checked signed bucket delta sums, 16-byte aligned repair block diffing, and fast postings pruning skipping irrelevant cold index blocks |
| `kahan_sum`, `linear_regression` | ARM64, x86_64 0-ULP PromQL compensated sums and linear regression | 4-way lockstep `Point24` Neumaier summation and `predict_linear`/`deriv` accumulators, falling back to scalar on non-finite values |
| `hist_decreased`, `hist_scale` | ARM64, x86_64 native histogram reset checks and 8-way bucket scaling | Detects aligned bucket decreases and fused scale + zero-bucket tracking (skipping `compact()` when zero buckets are unchanged) |
| `bucket_deltas` | ARM64, x86_64 OTLP dense histogram bucket deltas | Converts unsigned counts to signed adjacent deltas, rejecting any overflow past `i64::MAX` |
| `xor_delta_decode`, `ts_delta_encode` | ARM64, x86_64 irregular column codecs | Neighbor variable-XOR value decoding and LEB128 timestamp delta encoding; Rust handles tails and short columns |
| `ts_delta_decode`, `sample_ts_delta` | ARM64, x86_64 irregular timestamp prefix-sum decode and zero-copy encode | `ts_delta_decode` decodes LEB128 deltas and verifies monotonicity; `sample_ts_delta` strides 32-byte `SampleRef` directly to avoid heap copies |
| `welford_var4` | ARM64, x86_64 0-ULP 4-way lockstep Welford+Kahan variance | Bit-exact Prometheus 3.17.0 4-way variance accumulation for `stdvar_over_time` and `stddev_over_time` |
| `point24_extrema`, `point24_clamp`, `point24_div_scalar` | ARM64, x86_64 zero-copy `Point24` range operators | 24-byte strided single-pass extrema + special-value detection, branchless IEEE-754 clamping (`clamp`/`clamp_min`/`clamp_max`), and dual-pipeline scalar division (`x/k` and `k/x`) |
| `postings_union`, `postings_diff` | ARM64, x86_64 SIMD sorted postings union and difference | 4×4 SIMD bitonic merges and block-skip filtering accelerating multi-value `=~` regex unions and `!=`/`!~` exclusions |
| `ascii_scan`, `json_safe` | ARM64, x86_64 long-buffer ASCII early exit and JSON escape fast path | `ascii_scan` handles inputs `>= 193` bytes (complementing `ascii`); `json_safe` detects escape-free JSON strings from 16 bytes upward |

Default Linux ARM64 and x86_64 builds each ship **61** statically verified kernels (122 leaf functions total; 12.68 KiB total machine code on ARM64, 14.98 KiB on x86_64). On x86_64, `indexed_expand`, `pack`, `pack_wide`, `unpack`, `unpack_values`, `packed_flags`, `packed_reduce`, and `packed_bins` check for SSSE3 at runtime and fall back to Rust if absent, while the remaining 53 kernels require only baseline x86_64/SSE2. Both compile-time `--no-default-features` and runtime `--no-zerolang` disable all kernels and run equivalent pure-Rust code.

Every input/output slice is capped at 4,096 bytes. Affine checks overlap two records across chunks. Short or out-of-band inputs take Rust paths. Grouped compensated accumulation engages strided execution at 64+ steps. Segmented aggregation requires at least 8 steps, 8–256 newly added samples per step, and a window width that is an exact integer multiple of the step count. Kernel outputs are cross-checked by 7×2 standalone guard-page C test harnesses and Rust behavioral suites. Static verification proves execution safety, while semantic correctness is ensured through independent test vectors, error paths, and end-to-end differential tests. See [Kernel ABI & Fallback Boundaries](../../kernels/intent.md) and the [Zerolang Optimization & Benchmark Report (PDF)](../zerolang-optimization-report-en.pdf) for the full 21-candidate performance-gating matrix and 3-way end-to-end benchmarks.
