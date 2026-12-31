# first_stale

Input is a read-only array of little-endian IEEE-754 binary64 values, with a
byte length from 0 through 4096. Return the byte offset of the first word equal
to Prometheus StaleNaN (0x7ff0000000000002), or the byte length rounded down to
eight bytes when absent. Ignore an incomplete last word. No reads beyond the
input. No stores or calls. The Linux C ABI is (const u8 *, usize) -> usize.

| Input in hex | Byte offset |
| --- | ---: |
| empty | 0 |
| 020000000000f07f | 0 |
| 000000000000f87f020000000000f07f | 8 |
| 000000000000f87f0000000000000000 | 16 |

# variation

The leaf takes the same read-only slice and byte count. For each bit, return
one if the slice contains both zero and one in that position. Empty and
constant columns return zero. The compressor uses the result to select constant,
fixed-width and variable XOR encodings. Across chunks, also OR the differences
between the chunk bases and the series base.

| Input as little-endian u64 words | Result |
| --- | --- |
| empty | 0 |
| 17, 17 | 0 |
| 1, 2, 4 | 7 |
| 65535, 65534, 65532 | 3 |

# keydiff (AArch64 and x86_64)

Read two equal-length, possibly overlapping byte slices, 64 through 4096
bytes. Return zero exactly when all bytes match. Compare the last 64 bytes
and every complete 64-byte block starting before that tail. AArch64 also
handles the first block outside the loop. This covers the middle byte of a
129-byte key and never reads beyond either slice. Rust checks lengths first
and uses ordinary slice equality outside this range. A candidate ID or a
matching fingerprint alone never establishes series identity.

# ascii (AArch64 and x86_64)

For an unaligned, read-only byte string of length 64 through 192, the
returned byte has bit 7 set exactly when any input has bit 7 set. The
other bits are unspecified. Fold the first and last 64 bytes and, starting
at length 128, the middle 64 bytes. Any high bit triggers full validation
of the UTF-8 labels and lengths. No unchecked string conversions are used.
On x86_64 the unaligned SSE2 loads are combined by OR and PMOVMSKB.

# inversions (AArch64 and x86_64)

Each 16-byte pair contains a signed little-endian timestamp and eight bytes
of value bits. Inspect only whole groups of four pairs. Return zero if their
timestamps are nondecreasing, and all bits set otherwise. Equal timestamps
are allowed. The Rust caller checks between 4096-byte chunks and handles
the final one to three pairs. No stores or calls. Thus (-2, -2, 0, 1) returns
zero, while (1, 2, 3, -1) returns all bits set.

# affine

The read-only input consists of 32-byte SampleRef records. Inspect only the
timestamp and the value bits, at offsets 0 and 8. Compute consecutive
differences in both lanes modulo 2^64. Return the bitwise OR of their XORs
against the initial differences. Fewer than three whole records return zero.
Ignore incomplete records and never dereference the remaining two words.
Rust overlaps two records between successive calls, so a slope change on a
chunk boundary cannot be lost. The codec separately validates ascending
timestamps, side records and stale markers. A block such as (1,10), (3,13),
(5,16) returns zero. Replacing the last value with 17 returns 7.

# expand

The C ABI is (void *buf, usize byte_length) -> void. Each complete 16-byte
record holds an unsigned timestamp word and a raw value word. Below 32 bytes,
leave the entire buffer untouched. Otherwise read only the first and second
pairs, used as the initial pair and the two increments. Write each complete
pair at index i as initial + i times increment, modulo 2^64 in each lane.
Leave any partial tail untouched. For example (8,10), (2,3), (0,0) becomes
(8,10), (10,13), (12,16). There is no floating-point arithmetic.

The JSON contracts bound writes to the caller's 0–4096 byte region. Rust
reserves the destination and sets its visible length only after a call. Each
subsequent chunk gets a new initial pair computed from the original slope.

# value_inversions (AArch64 and x86_64)

Read the second word of each 16-byte pair as an unsigned 64-bit integer.
For an input of 0 to 4096 bytes, process only complete 64-byte groups.
Return nonzero if any adjacent values decrease, including across a group
boundary. Equal values are allowed. Do not write or read past the input.
In particular, [0, 0, 2^63, 2^64-1] is sorted and [0, 2^63, 1, 2] is not.
The caller handles short tails and chunk boundaries. The rollup reducer
separately checks the sign, exponent and predecessor before using the
bit order to compute an exact counter increase.

# minimum and maximum (AArch64 and x86_64)

Read up to 4096 bytes of finite binary64 values. Reduce full groups of
eight values and return the winning value's raw bits in x0 or rax. Ignore a
trailing partial group. Below 64 bytes return zero. No writes or calls.
For [-5, -3, -6, -4, -10, -9, -8, -7, 20], the results are -10 and -3.
The caller handles tails, signed zeros and special values separately.
On x86_64 the SSE2 reduction has four independent scalar accumulators.
These and the sum leaf use the standard read-only buffer ABI.

# sum_exact (AArch64 and x86_64)

The same read-only span and return ABI apply. Sum only complete groups of
eight binary64 integers. For [1, 2, 3, 4, -5, -6, -7, -8, 20] return the
bits of -16. The caller proves the sum of the absolute values is at most
2^53, so all partial sums are exact in every lane. Other data keeps the
upstream ordered, compensated summation.

# bucket_check (AArch64 and x86_64)

Compare two read-only arrays of 16-byte records. Both use the same byte
length, from 0 through 4096. A record consists of a 64-bit index followed
by a 64-bit unsigned count pattern. Return one if any index changed or
any count fell. Otherwise return zero. Process only complete groups of
four records. Rust checks tails and joins different sparse layouts by
index. This order is used for IEEE-754 counts only after validating the
counts and removing all zeros. For example, (5, 12) to (5, 13) passes,
while (5, 12) to (6, 13) or (5, 11) requires the general path.

# pack (AArch64 and x86_64)

The ABI is (destination, byte budget, source, output stride, parameters).
For B in 0..1024, source holds 2B bytes, destination has B+16 writable bytes.
The 32-byte parameter block contains a 16-byte gather mask followed by the
64-bit value base repeated twice. For each complete 16-byte budget unit,
read four words, XOR the base and gather the indicated bytes into a 16-byte
store. The mask uses 0..31 for data and 0xff for zero padding. Advance by 4, 8, 12
or 16 bytes for widths 1 to 4. The final store may modify uncommitted
scratch bytes after the logical result. The Rust wrapper never includes
those bytes in the block. Return the number of source words consumed.
The destination and both inputs must be disjoint. The source values
256, 257, 258, 259 at width one and base 256 produce 00 01 02 03.

On x86_64, split the two-register table into two PSHUFB masks before the
loop. Subtracting 16 from each byte enables only indices 16..31 for the
second half. Set the corresponding mask bytes in the first half to 0xff.
Indices 0..15 select only the first half. Padding stays masked in both.
OR the two results. All four XOR codecs share the SSSE3 runtime check
with indexed_expand. The Rust codecs cover the same formats without SSSE3.

# pack_wide (AArch64 and x86_64)

For five- and six-byte XOR windows, gather two values per 16-byte table.
Read B bytes from an unaligned input in whole 16-byte pairs, 0 ≤ B ≤ 1024.
XOR each 64-bit word with the base in the last half of the 32-byte
parameters, then select bytes with the first half. Indices 0..15 select
bytes and 0xff produces zero. The output is disjoint from both inputs and has B+16 bytes.
The stride is twice the window width, 10 or 12 bytes. Overlapping stores
leave trailing zero padding. Publish only the stride per completed pair.
Return twice the number of pairs processed. A partial final pair is ignored.

# unpack (AArch64 and x86_64)

The input is a regular column of one to four little-endian XOR bytes per
value. The ABI is (destination, byte budget, source, input stride, parameters).
For budget B between 0 and 1024, the destination can hold 4B bytes. The
source is read-only and spans B+16 bytes. The stride is four times the word
width. The destination must be disjoint from both read-only inputs.

The parameter block has 80 bytes. The first 32 bytes are a permutation
mapping four changes into their eight-byte words. Indices 0..15 select
bytes and 0xff inserts zero. The next 48 bytes are three pairs of little-endian words
containing the first two timestamps, the doubled time step twice, and the
base value twice. Produce four pairs per full 16-byte budget unit. Each
pair holds timestamp and original value bits. Advance the source by one
stride per group and the output by 64 bytes. Return output byte count.
Uncovered tail bytes are untouched. Rust decodes the remaining source,
including the final short slice, with the same integer operations.

For a base of 256, offset 0, width 1, and source starting with 0, 1, 2, 3,
the first four value words are 256, 257, 258 and 259. Offsetting the window
by one byte yields 256, 0, 768 and 512.

# unpack_values (AArch64 and x86_64)

Use the same XOR byte windows and input bounds as unpack. Omit the
timestamps. The 48-byte parameter block contains the two permutation
vectors followed by the repeated base. For every full 16-byte budget
unit, write four 64-bit words to a disjoint output region of 2B bytes.
Return 32 times floor(B/16). The wrapper handles the final input slice.
With a base of 256, offset 0, width 3 and the four little-endian changes
0, 1, 2, 3, the output words are 256, 257, 258, 259.

# float_flags (AArch64 and x86_64)

Scan whole 64-byte groups in a read-only byte slice of up to 4096 bytes.
Return bit 0 for an exponent of zero or 2047 and bit 1 for a decrease in
unsigned 64-bit word order. Doubling a word modulo 2^64 discards the sign.
AArch64 subtracts 2^53 and tests for a result above 0xffbfffffffffffff.
x86_64 adds 2^53 instead and tests whether the upper ten bits are zero.
The wrap maps exponent 2047 to 0 and exponent 0 to 1. Each leaf compares
the original words in unsigned order. The host checks individual words
in flagged groups for NaNs, infinities, negative zero and subnormals.
It checks order across calls, scans leftover words and tests the final
sign before accepting monotone counter values. In an increasing positive
sequence of eight normal samples, replacing the last word with +0 sets
both flags. An unchanged sequence returns zero.

# fresh (AArch64 and x86_64)

The writer first validates the request cutoff and resolves complete label keys.
`fresh(last, bytes, ts)` checks groups of four 16-byte latest entries, up to
4096 bytes. The time argument contains the same signed millisecond value twice.
Any previous timestamp greater than or equal to it, nonzero nanosecond fraction
or flag returns 1. Only zero permits a bulk commit. A failure takes the original
pointwise duplicate, overlap and temporality checks.

# head_run (AArch64 and x86_64)

`head_run(dst, link_bytes, links, values, args, latest)` visits four consecutive
series per 16 bytes of links, at most 816 link bytes. The arguments contain
a 16-byte Last (signed timestamp and zero metadata), four one-based absolute
row positions and four increments of 4. Each packed 20-byte row holds the
time, raw bits and previous link. Copy Last to each corresponding latest
entry and advance each link to its new row. All three writable regions are
disjoint from each other and both inputs. Rust submits only fully validated
groups within one page, fills the tail and publishes the new high-water mark.

# replica_gather (AArch64 and x86_64)

`replica_gather(dst, bytes, input, params, latest)` processes four rows per
32 bytes of destination, at most 800 bytes. Each 40-byte Input must have the
expected consecutive resolved ID, the specified timestamp and zero key and
detail lengths. Each corresponding 16-byte Last must have a strictly earlier
signed timestamp and no metadata. The six parameter words are the first ID,
timestamp, 1, 0, timestamp and timestamp. Copy raw value bits into scratch
even on a mismatch. Return 1 for any mismatch and 0 otherwise. The caller
rechecks a failed chunk to find the actual plain prefix before deciding
whether pointwise duplicate or backfill handling is needed. There is no
standalone WAL mask to compute on the replicated path.

# indexed_expand (AArch64 and x86_64)

`indexed_expand(dst, bytes, src, stride, params)` expands two values per
16-byte budget unit and returns the number of budget bytes completed. For
a budget B up to 800 bytes, the writable region spans 5B and the readable
input spans B+16. A 16-byte permutation table selects two XOR differences,
which are combined with two copies of the base. The other six parameter
words are the first ID and timestamp, the next ID and timestamp, 2 and 0.
Write two fully initialized 40-byte Input records, including zero hashes,
key lengths, detail offsets and detail lengths. Advance the source by twice
the encoded width. Full-width literals use an identity permutation and a
zero base. Rust checks the frame and dictionary range, handles the initial
literal, constant windows and short tails, and publishes only complete rows.
AArch64 TBL and x86_64 PSHUFB both emit zero for the mask byte 0xff.
The x86_64 dispatcher checks SSSE3 before using PSHUFB. Other x86_64
leaves in this path require only the baseline instruction set.

# query_gather and integer_check (AArch64 and x86_64)

`query_gather(dst, bytes, pairs, params)` reads four time and raw value
pairs per 32 output bytes, up to 2048 output bytes. The parameter vector
duplicates the preceding timestamp and then the expected stride. Copy
every raw value and set bit 0 on a stride mismatch, bit 1 on any duplicate
or decrease in signed time. The first pair of each chunk includes the
boundary comparison. Rust checks total signed span, keeps explicit times
for irregular grids, and requests the upstream iterator on invalid order.

`integer_check(values, bytes, limit)` examines complete 64-byte groups of
binary64 values in a read-only slice of up to 4096 bytes. Only finite,
normal values and positive zero reach this shortcut. The two limit words
are the bits of floor(2^53 / full_column_length) shifted left once. Reject
a word when its doubled bits exceed the unsigned limit or the value is
not integral. AArch64 checks a signed integer round trip. On x86_64, let E
be the biased exponent. For 1023 <= E < 1075, the bottom 1075 - E bits
must be zero. After doubling the word, shifting left by E - 1012 exposes
exactly those bits. Below 1023 only the positive zero word passes. Return
1 on rejection. Rust applies the same bound to all chunks and the tail.
A rejection keeps the original summation order even if a particular query
selects only an integer subset.

# wal_gather and column_gather (AArch64 and x86_64)

Both use a disjoint output, output byte budget, source and 64-byte state.
Each 32-byte budget unit writes four u64 values. A zero return means that
all checked fields matched. The last two state words contain the lane-wise
OR of differences against the duplicated base in the preceding two words.

* WAL input rows are 40 bytes, at most 100 per call. The first state pair
  holds the expected resolved ID and time. The next pair is (1, 0). Both
  the key length and the detail length must be zero. The scalar retry starts
  at the first failed group of rows. No unverified prefix is published.
* Column input rows are 32 bytes, at most 128 per call. Only the first two
  words are read. The state supplies two expected times and twice the step
  in each lane. Rust checks exact endpoints with wider arithmetic and validates
  any tail before consuming the mask. Irregular data uses the general encoder.

# packed_flags and packed_reduce (AArch64 and x86_64)

Both take a byte slice of size B+16, budget B up to 4080, mutable state and
a stride of four times the XOR width. For each full 16-byte budget unit,
TBL on AArch64 or PSHUFB on x86_64 decodes four deltas using two permutation
vectors and the repeated base in the first 48 bytes of state. The wrapper
bounds the lookahead against the real source, clips the logical sample count
and handles the base and tail.

* The 128-byte classifier state also holds the previous pair, a doubled
  magnitude limit and three pairs of flags. Detect exceptional exponents,
  unsigned inversions and values that exceed the limit or fail an integer
  round trip. Carry previous words between calls. Recheck exceptional inputs
  in the ordinary float classifier. Require a clear final sign for monotonicity.
  On x86_64, adding 2^53 to the doubled bit pattern modulo 2^64 leaves
  the upper ten bits clear exactly for exponent zero or 2047. Unsigned
  comparisons for `a < b` take the top bit of `b` if the top bits differ,
  or the top bit of `a - b` otherwise.
* The 96-byte reduction state holds two independent lanes each for minimum,
  maximum and sum. Consume only extrema with unambiguous zero ordering and
  only sums certified exact for every subset by the whole-column bound.

# packed_bins (AArch64 and x86_64)

Partition a clipped XOR stream into complete equal-sized bins. Each SIMD
iteration loads 16 readable bytes, consumes four deltas or the last partial
group of a bin, and updates two lanes of min, max and sum. The argument
block supplies permutation indices, base words and neutral extrema. Tail
permutations replicate a real value for extrema or supply +0 for a sum.
Only the requested statistic is valid, under the same guards as packed_reduce.

The caller proves that the grid consists of whole bins, the byte budget
is at most 4080, the source has 16 extra readable bytes and at most 42
bins are requested. One bin occupies 48 bytes of the 2112-byte scratch
region. The caller checks the returned byte count before accessing results.
The base and any final bins too close to the column end are handled separately.

The first five arguments are the source, compressed byte budget, output,
argument block and number of four-sample groups per bin (rounded up).
AArch64 passes the full and final byte strides separately. SysV x86_64
packs both into the sixth register argument as `full | (last << 8)`.
Each stride fits one byte and is at most 16. All three packed leaves
require SSSE3 on x86_64 and share the byte-shuffle dispatch guard.

# events and accumulate (AArch64 and x86_64)

`events(words, bytes, masks, changes)` reads one extra word across adjacent
groups. For every 64 bytes, it writes eight mask bytes in time order, each
0xff on a decrease, or on equality in changes mode. Rust inverts the latter
and enumerates the left indices in order. Maximum input is 2048+8 bytes and
output is a 256-byte buffer. Both signs of zero compare equal. SSE2 uses
ordered scalar comparisons and packs eight masks into one unaligned store.

`accumulate(slots, bytes, values)` processes one pair of evaluation times
per 16 input bytes, at most 2048. Slots hold a sum and correction per time.
For each lane, compute t = a+b. If abs(a) >= abs(b), add (a-t)+b to the
correction, else add (b-t)+a. Store t and the new correction. The caller
initializes each slot with its first contribution and supplies subsequent
series in order. Each x86_64 iteration updates two independent slots with
separate SSE2 adds and subtracts. Sparse groups retain per-time counts and
scalar updates.

Both targets use zerolang hex as the source. The build verifies, lints
and packs each leaf, then links the bytes into read-only executable text.
Verification covers the execution bounds. Independent C and Rust differential
tests check the intended results, including incomplete and unaligned inputs.

# route (AArch64 and x86_64)

The insert gateway batches 1 to 32 rows of canonical routing bytes. The ABI is
`(u64 lanes[32], usize last_offset, const u8 keys[4096], const u64 mix[19])`.
The offset names the last 128-byte row to visit (0 through 3968, inclusive).
A lane initially holds a length between 17 and 128. The two ends of each
key are placed against the corresponding ends of the row, including overlap
in the original input. Intermediate bytes cannot affect the result.

Use the seed-zero XXH3-64 medium-input algorithm. Each 16-byte stripe is
combined with the default mixing words, with the two halves of the 128-bit
product folded together. Accumulate and avalanche in wrapping u64 arithmetic.
Replace each processed length with the hash AND the slot mask. An out-of-range
length is left untouched. The Rust adapter supplies the first 16 default
XXH3 words, the initial and final multipliers and the mask. The tests compare
the **entire** result against xxhash-rust before checking smaller masks.

Only the destination of a key is projected for Summary colocation. Storage
confirms the placement independently and uses the complete original labels
as the series identity. Large keys, long same-key runs and individual
records can go through the scalar implementation.

# rw_samples (AArch64 and x86_64)

The input is 144 bytes, a sequence of eight Remote Write v1 sample fields.
Require an outer tag 0x12, size 16, fixed64 tag 0x09, eight value bytes,
timestamp tag 0x10 and a canonical six-byte timestamp varint. The ABI also
takes 320 writable bytes for eight 40-byte Input records and a 16-byte Key.
Success (0) initializes every output, with raw value bits, timestamp and
zero detail length. If any check fails (1), the adapter discards the whole
tentative output and parses again from the first byte. Zero-omitted fields,
different order, negative timestamps and unknown fields use the general
decoder. The model module checks every ABI offset at compile time.

# zip_times and vote (AArch64 and x86_64)

Each input column consists of strictly increasing signed millisecond times
and opaque u64 bit patterns. The length argument is bytes in 0..4096.
The complete-pair prefix is processed, with at most one 16-byte output per
iteration. Inputs and output are disjoint. Zero means success.

`zip_times(a, bytes, b, dst)` consumes the smaller timestamp or, when both
timestamp and bits are equal, both records. A conflicting equal timestamp
returns 1. The caller recovers each input cursor from the final output time.
`vote(a, bytes, b, c, dst)` requires aligned times and a bitwise majority.
A different timestamp or three different encodings return 1. Partial
output is never published. Retain all original votes for general merging.
Floating point comparisons would conflate signed zero or lose NaN identity.

# intervals (AArch64 and x86_64)

`intervals(rows, bytes, state)` visits up to 64 pairs of unsigned nanosecond
start and end times in ascending end order. The byte length is in 0..1024.
The caller resolves duplicates first. The first word of the 16-byte state is
the previous accepted end. A start equal to this end is allowed. On return,
the first word carries the last accepted end and the second is a fresh
selection mask with the earliest event in bit 0. The adapter keeps the
original samples and retains selected entries after all blocks succeed.
Endpoints outside the unsigned range use the wider Rust path.

# intersect (AArch64 and x86_64)

Take two strictly increasing arrays of little-endian unsigned 32-bit IDs
and a separate output span. All three span lengths equal the second
argument in bytes, from zero through 512. Ignore incomplete words, advance
the smaller ID and emit an equal ID once, advancing both streams. Return the
number of output words and leave the unused suffix untouched. At most 256
iterations exhaust one input. Rust applies the common prefix length to each
pair of slices, then resumes past the smaller last ID on both sides. This
keeps candidates on the longer side for the next call.

# rendezvous (AArch64 and x86_64)

The routing score is deterministic across CPU families. Each of up to 64
16-byte lanes contains a normalized unsigned mantissa with bit 63 set and
the Q32 exponent supplied by Rust. For `x = max(hash, 1)` and `z = clz(x)`
these are `x << z` and `(z + 1) << 32`. The leaf extracts 32 fractional
bits by repeated full-width squaring and normalization. It stores the
exponent minus the fraction in the first word. Rust applies the weight,
breaks ties by hash and node identity, and enforces placement constraints.
Zero hashes share the smallest positive input's cost.

# timestamp_dedup and replica_compare (AArch64 and x86_64)

The Rust ABI asserts a 32-byte Point with timestamp at offset zero and
value bits at offset eight. Neither leaf interprets the other 16 bytes.
`timestamp_dedup` handles up to 64 points. Its separate writable pair
holds the preceding timestamp and an output mask. Bit i marks a change
from the preceding timestamp, including the previous chunk's last point.
The first word receives the last timestamp. Rust chooses between competing
sample encodings within a run.

`replica_compare` takes two equally sized read-only slices, at most 128
points per call, and returns one only when every timestamp and raw value
word matches. A positive result still requires Rust to compare the full
sample detail, including the native histogram representation. This keeps
signed zero, NaN payloads and staleness observable.

# interval_coverage and block_diff (AArch64 and x86_64)

`interval_coverage` reads up to 512 unsigned 64-bit counts and a disjoint
threshold word. It returns one if every count reaches the threshold.
Rust establishes the eligible set of distinct nodes before counting.
`block_diff` compares two equal, possibly unaligned spans in complete
16-byte lanes up to 4096 bytes. A nonzero result indicates a difference.
Rust compares any tail and verifies the complete staged object's digest
before repair publication.

# histogram_merge and archive_filter (AArch64 and x86_64)

`histogram_merge` adds up to 512 signed 64-bit histogram deltas in place
from a disjoint array. The first overflowing lane is left unchanged and
the leaf returns zero. Earlier writes may already have completed. The
caller discards the partial result on failure. Rust handles span layout,
schema, zero thresholds and sample semantics.

`archive_filter` tests whether two equal-length ascending u32 postings
slices intersect, up to 128 IDs each. It compares IDs as unsigned and
advances one cursor per unsuccessful comparison, at most 256 iterations.
The Rust driver advances only through the smaller last ID before comparing
the next pair of spans. A negative answer can skip an unrelated index
block.

`tests/replicas.c` places the maximum spans directly against a guard page.
The Rust differential tests in `src/kernel` also exercise cross-chunk
boundaries, tails and the portable implementations.
