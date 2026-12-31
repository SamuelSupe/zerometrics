#!/usr/bin/env python3
"""Exhaustive differential test suite comparing ZeroMetrics vs live Prometheus 3.17.0.

Covers:
1. All upstream Prometheus parser test expressions (`parse_test.go`, `unquoted_utf8_test.go`)
   plus parser edge cases and deeply nested stack-overflow DoS probes.
2. Strict PromQL evaluation parity across matchers (RE2), math/rounding/clamping/calendar,
   label functions, absent, aggregators, binary matching, subqueries, anchored/smoothed gaps,
   disjoint series range merging, native histograms, and exact JSON float formatting.
3. Live Start-Timestamp (`--enable-feature=st-storage` + `X-Prometheus-Use-Start-Timestamps: true`)
   parity for single-sample rate/increase, OTel unknown ST, delta counters, ST overlap warnings,
   irate/resets ST, and anchored/smoothed ST.
"""
import argparse
import contextlib
import json
import math
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import tenancy
from e2e import field, http, loopback_addrs, process, sample, snappy_literal, varint, wait_ready

BASE = 1_704_067_200_000  # 2024-01-01T00:00:00Z
T0 = BASE
NOW = BASE + 600_000      # +10m


def zig(n: int) -> int:
    return (n << 1) ^ (n >> 63) if n < 0 else (n << 1)


def encode_exp_hist(ts_ms: int, count: float, sum_v: float, schema: int,
                    zero_threshold: float, zero_count: float,
                    pos_spans=(), pos_deltas=(),
                    neg_spans=(), neg_deltas=(),
                    reset_hint: int = 0, st_ms: int = 0) -> bytes:
    """Encode a Prometheus RW2 native exponential FloatHistogram protobuf."""
    h = b""
    h += b"\x11" + struct.pack("<d", float(count))       # field 2: count_float (fixed64)
    h += b"\x19" + struct.pack("<d", float(sum_v))       # field 3: sum (double)
    h += b"\x20" + varint(zig(schema))                   # field 4: schema (sint32)
    h += b"\x29" + struct.pack("<d", float(zero_threshold))  # field 5: zero_threshold (double)
    h += b"\x39" + struct.pack("<d", float(zero_count))  # field 7: zero_count_float (double)
    for offset, length in neg_spans:
        h += field(8, b"\x08" + varint(zig(offset)) + b"\x10" + varint(length))
    if neg_deltas:
        h += field(10, b"".join(struct.pack("<d", float(v)) for v in neg_deltas))
    for offset, length in pos_spans:
        h += field(11, b"\x08" + varint(zig(offset)) + b"\x10" + varint(length))
    if pos_deltas:
        h += field(13, b"".join(struct.pack("<d", float(v)) for v in pos_deltas))
    if reset_hint:
        h += b"\x70" + varint(reset_hint)                # field 14: reset_hint
    h += b"\x78" + varint(ts_ms)                         # field 15: timestamp
    if st_ms:
        h += b"\x88\x01" + varint(st_ms)                 # field 17: start_timestamp
    return h


def encode_rw2(series_list) -> tuple[bytes, int]:
    """Encode [(labels_dict, samples_list, histograms_list), ...] into snappy RW2 payload."""
    symbols = [""]
    sym_idx = {"": 0}

    def intern(s: str) -> bytes:
        idx = sym_idx.get(s)
        if idx is None:
            idx = len(symbols)
            sym_idx[s] = idx
            symbols.append(s)
        return varint(idx)

    records = []
    count = 0
    for labels, floats, hists in series_list:
        refs = b"".join(intern(k) + intern(v) for k, v in sorted(labels.items()))
        row = field(1, refs)
        for item in floats:
            if len(item) == 2:
                ts_ms, val = item
                st_ms = 0
            else:
                ts_ms, val, st_ms = item
            s_bytes = sample(ts_ms, val)
            if st_ms:
                s_bytes += b"\x18" + varint(st_ms)
            row += field(2, s_bytes)
            count += 1
        for h_bytes in hists:
            row += field(3, h_bytes)
            count += 1
        records.append(field(5, row))
    payload = b"".join(field(4, s) for s in symbols) + b"".join(records)
    return snappy_literal(payload), count


def write_rw2(url: str, payload: bytes, expected_count: int):
    status, headers, body = http(
        url + "/api/v1/write",
        payload,
        {
            "X-Prometheus-Remote-Write-Version": "2.0.0",
            "Content-Encoding": "snappy",
            "Content-Type": "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        },
    )
    written = sum(
        int(headers.get("X-Prometheus-Remote-Write-" + k + "-Written", 0))
        for k in ("Samples", "Histograms")
    )
    if status // 100 != 2 or written != expected_count:
        raise RuntimeError(
            f"RW2 write to {url} failed: status={status} written={written}/{expected_count} body={body[:300]!r}"
        )


def normalize(doc, ordered: bool):
    data = doc.get("data") or {}
    for key in ("infos", "warnings"):
        if key in doc:
            doc[key].sort()
    if data.get("resultType") in ("matrix", "vector") and not ordered and data.get("result") is not None:
        data["result"].sort(key=lambda r: sorted(r["metric"].items()))
    return doc


def equal_strict(a, b, strict_float: bool = True) -> bool:
    if a == b:
        return True
    if type(a) is not type(b):
        return False
    if isinstance(a, list):
        return len(a) == len(b) and all(equal_strict(x, y, strict_float) for x, y in zip(a, b))
    if isinstance(a, dict):
        if a.keys() != b.keys() or a.get("metric") != b.get("metric"):
            return False
        return all(equal_strict(v, b[k], strict_float) for k, v in a.items())
    if isinstance(a, str) and not strict_float:
        try:
            x, y = float(a), float(b)
            return math.isclose(x, y, rel_tol=1e-12, abs_tol=1e-15) and (
                x != 0 or math.copysign(1, x) == math.copysign(1, y)
            )
        except ValueError:
            pass
    return False


def query_http(url: str, expr: str, ranged: bool = False, start: int = NOW, end: int = NOW,
               step: int = 60_000, params=None, headers=None, ordered: bool = False,
               post: bool = True):
    args = {"query": expr}
    if ranged:
        path = "query_range"
        args.update(start=start / 1000, end=end / 1000, step=step / 1000)
    else:
        path = "query"
        args.update(time=start / 1000)
    if params:
        args.update(params)
    hdrs = dict(headers or {})
    encoded = urlencode(args)
    if post:
        hdrs["Content-Type"] = "application/x-www-form-urlencoded"
        status, _, body = http(url + "/api/v1/" + path, encoded.encode(), hdrs)
    else:
        status, _, body = http(url + "/api/v1/" + path + "?" + encoded, headers=hdrs)
    return status, normalize(json.loads(body), ordered)


def extract_upstream_parser_exprs(prom_src: Path, work_dir: Path) -> list[str]:
    """Extract test expressions from upstream Prometheus parse_test.go + unquoted_utf8_test.go via go/parser."""
    extractor = work_dir / "extract_exprs.go"
    extractor.write_text(
        r"""package main

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strconv"
)

func main() {
	seen := map[string]bool{}
	var out []string
	add := func(s string) {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	fset := token.NewFileSet()
	for _, path := range os.Args[1:] {
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			fmt.Fprintf(os.Stderr, "parse %s: %v\n", path, err)
			os.Exit(1)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			cl, ok := n.(*ast.CompositeLit)
			if !ok {
				return true
			}
			for _, elt := range cl.Elts {
				inner, ok := elt.(*ast.CompositeLit)
				if !ok || len(inner.Elts) == 0 {
					continue
				}
				var lit *ast.BasicLit
				switch e0 := inner.Elts[0].(type) {
				case *ast.BasicLit:
					if e0.Kind == token.STRING {
						lit = e0
					}
				case *ast.KeyValueExpr:
					if id, ok := e0.Key.(*ast.Ident); ok && (id.Name == "input" || id.Name == "expr") {
						if b, ok := e0.Value.(*ast.BasicLit); ok && b.Kind == token.STRING {
							lit = b
						}
					}
				}
				if lit != nil {
					if s, err := strconv.Unquote(lit.Value); err == nil {
						add(s)
					}
				}
			}
			return true
		})
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(out); err != nil {
		os.Exit(1)
	}
}
"""
    )
    bin_path = work_dir / "extract_exprs"
    subprocess.check_call(["go", "build", "-o", str(bin_path), str(extractor)])
    parse_test = prom_src / "promql/parser/parse_test.go"
    utf8_test = prom_src / "promql/parser/unquoted_utf8_test.go"
    out = subprocess.check_output(
        [str(bin_path), str(parse_test), str(utf8_test)],
        text=True,
    )
    return json.loads(out)


def build_core_fixture():
    """Build rich RW2 fixture covering all edge cases."""
    series = []
    # Basic metric with normal + special float values
    series.append((
        {"__name__": "m", "a": "1", "g": "x"},
        [(T0 + 60_000 * i, float(i + 1)) for i in range(11)],
        [],
    ))
    series.append((
        {"__name__": "m", "a": "2", "g": "x"},
        [(T0 + 60_000 * i, float((i + 1) * 2)) for i in range(11)],
        [],
    ))
    # Special float series: -0.0, +0.0, NaN, +Inf, -Inf, extreme exponents, identical 0.1
    for lbl, val in [
        ("neg_zero", -0.0),
        ("pos_zero", 0.0),
        ("nan", float("nan")),
        ("pinf", float("inf")),
        ("ninf", float("-inf")),
        ("e20", 1e20),
        ("e21", 1e21),
        ("em6", 1e-6),
        ("em7", 1e-7),
        ("big1", 1e308),
        ("big2", 1e308),
        ("p1a", 0.1),
        ("p1b", 0.1),
    ]:
        series.append((
            {"__name__": "edge_v", "k": lbl},
            [(T0 + 60_000 * i, val) for i in range(11)],
            [],
        ))
    # Overflowing avg_over_time series: [1e308, 1e308, +Inf]
    series.append((
        {"__name__": "ovf_avg", "k": "a"},
        [(NOW - 120_000, 1e308), (NOW - 60_000, 1e308), (NOW, float("inf"))],
        [],
    ))
    # Constant +Inf and -Inf series for deriv / predict_linear
    series.append((
        {"__name__": "const_inf", "sign": "pos"},
        [(NOW - 120_000, float("inf")), (NOW - 60_000, float("inf")), (NOW, float("inf"))],
        [],
    ))
    series.append((
        {"__name__": "const_inf", "sign": "neg"},
        [(NOW - 120_000, float("-inf")), (NOW - 60_000, float("-inf")), (NOW, float("-inf"))],
        [],
    ))
    # RE2 matcher corpus (digits, Arabic digits, unicode letters, spaces, punctuation)
    for lbl, val in [
        ("ascii_digits", "123"),
        ("arabic_digits", "\u0661\u0662\u0663"),
        ("ascii_word", "abc_9"),
        ("unicode_word", "αβγ"),
        ("nbsp", "\u00a0"),
        ("dash", "a-b"),
        ("tilde", "a~b"),
        ("octal_null", "A"),
        ("empty_ok", ""),
    ]:
        labels = {"__name__": "re_m", "k": lbl}
        if val:
            labels["v"] = val
        series.append((labels, [(NOW, 1.0)], []))

    # Disjoint-in-time series with identical non-name labels (for range mergeSeriesWithSameLabelset)
    series.append((
        {"__name__": "disj_a", "job": "j"},
        [(T0 + 60_000 * i, float(i * 10)) for i in range(4)],
        [],
    ))
    series.append((
        {"__name__": "disj_b", "job": "j"},
        [(T0 + 60_000 * i, float(i * 10)) for i in range(7, 11)],
        [],
    ))

    # Overlapping-in-time series with identical non-name labels (for pointwise range duplicate-labelset 422)
    series.append((
        {"__name__": "dup_a", "job": "dup"},
        [(NOW - 120_000, 1.0), (NOW - 60_000, 2.0), (NOW, 3.0)],
        [],
    ))
    series.append((
        {"__name__": "dup_b", "job": "dup"},
        [(NOW - 120_000, 4.0), (NOW - 60_000, 5.0), (NOW, 6.0)],
        [],
    ))

    # Gapped series for anchored/smoothed lookback boundary tests (gap > 5m lookback)
    series.append((
        {"__name__": "gap_total", "job": "g"},
        [(T0, 10.0), (T0 + 480_000, 100.0), (T0 + 540_000, 120.0), (T0 + 600_000, 150.0)],
        [],
    ))

    # Vector matching collision where comparison filter is false (group_left)
    series.append(({"__name__": "vm_l", "g": "1", "a": "x", "b": "1"}, [(NOW, 1.0)], []))
    series.append(({"__name__": "vm_l", "g": "1", "a": "y", "b": "1"}, [(NOW, 2.0)], []))
    series.append(({"__name__": "vm_r", "g": "1", "a": "z"}, [(NOW, 100.0)], []))

    # Smoothed timestamp test series
    series.append((
        {"__name__": "ts_m", "i": "1"},
        [(NOW - 70_000, 10.0), (NOW - 10_000, 20.0), (NOW + 50_000, 30.0)],
        [],
    ))

    # Subquery misaligned offset with small lookback
    series.append((
        {"__name__": "subq_m", "i": "1"},
        [(T0 + 30_000 * i, float(i + 1)) for i in range(21)],
        [],
    ))

    # Native histograms: counter + gauge + identical-bucket different-hint + threshold-split reset
    h_counter_1 = encode_exp_hist(
        NOW - 60_000, 10.0, 20.0, 0, 0.001, 2.0,
        pos_spans=[(0, 2)], pos_deltas=[3.0, 5.0], reset_hint=2,
    )
    h_counter_2 = encode_exp_hist(
        NOW, 15.0, 35.0, 0, 0.001, 2.0,
        pos_spans=[(0, 2)], pos_deltas=[5.0, 8.0], reset_hint=2,
    )
    series.append(({"__name__": "nh_cnt", "i": "1"}, [], [h_counter_1, h_counter_2]))

    h_gauge_1 = encode_exp_hist(
        NOW - 60_000, 10.0, 20.0, 0, 0.001, 2.0,
        pos_spans=[(0, 2)], pos_deltas=[3.0, 5.0], reset_hint=3,
    )
    h_gauge_2 = encode_exp_hist(
        NOW, 15.0, 35.0, 0, 0.001, 2.0,
        pos_spans=[(0, 2)], pos_deltas=[5.0, 8.0], reset_hint=3,
    )
    series.append(({"__name__": "nh_gauge", "i": "1"}, [], [h_gauge_1, h_gauge_2]))

    # Threshold-splitting reset detection: prev has bucket in (0.5, 1.0] (idx 0, schema 0) with count 5,
    # curr has larger zero_threshold=0.75 splitting bucket (0.5, 1.0] -> zeroCountForLargerThreshold fails -> reset!
    h_split_1 = encode_exp_hist(
        NOW - 60_000, 6.0, 5.0, 0, 0.25, 1.0,
        pos_spans=[(0, 1)], pos_deltas=[5.0], reset_hint=0,
    )
    h_split_2 = encode_exp_hist(
        NOW, 10.0, 8.0, 0, 0.75, 4.0,
        pos_spans=[(0, 1)], pos_deltas=[6.0], reset_hint=0,
    )
    series.append(({"__name__": "nh_split", "i": "1"}, [], [h_split_1, h_split_2]))

    # Duplicate-named series for count_values without (v)
    series.append(({"__name__": "cv_m", "v": "old1", "k": "a"}, [(NOW, 1.0)], []))
    series.append(({"__name__": "cv_m", "v": "old2", "k": "b"}, [(NOW, 1.0)], []))

    return encode_rw2(series)


def build_st_fixture():
    """Build RW2 fixture specifically exercising Prometheus 3.17.0 Start Timestamps (ST)."""
    series = []
    # 1. Single sample with ST inside window (range_start=NOW-120s, sample at NOW-30s, ST=NOW-90s)
    series.append((
        {"__name__": "st_single_total", "k": "a"},
        [(NOW - 30_000, 30.0, NOW - 90_000)],
        [],
    ))
    # 2. Single native histogram sample with ST inside window
    series.append((
        {"__name__": "st_hist_single_total", "k": "a"},
        [],
        [encode_exp_hist(
            NOW - 30_000, 6.0, 12.0, 0, 0.001, 1.0,
            pos_spans=[(0, 1)], pos_deltas=[5.0], reset_hint=0, st_ms=NOW - 90_000,
        )],
    ))
    # 3. OTel unknown ST (ST == T): must NOT trigger counter reset even when ST changes!
    series.append((
        {"__name__": "st_unknown_total", "k": "a"},
        [
            (NOW - 120_000, 10.0, NOW - 120_000),
            (NOW - 60_000, 20.0, NOW - 60_000),
            (NOW, 35.0, NOW),
        ],
        [],
    ))
    # 4. Delta counter (curr_st == prev_t with known prev_st < prev_t): MUST trigger reset on every step!
    series.append((
        {"__name__": "st_delta_total", "k": "a"},
        [
            (NOW - 120_000, 10.0, NOW - 180_000),
            (NOW - 60_000, 15.0, NOW - 120_000),
            (NOW, 20.0, NOW - 60_000),
        ],
        [],
    ))
    # 5. Cumulative transitioning from unknown ST (prev_st == prev_t) to curr_st == prev_t: NOT a reset!
    series.append((
        {"__name__": "st_cum_from_unk_total", "k": "a"},
        [
            (NOW - 120_000, 10.0, NOW - 120_000),
            (NOW - 60_000, 20.0, NOW - 120_000),
            (NOW, 30.0, NOW - 120_000),
        ],
        [],
    ))
    # 6. Start time overlap (curr_st != 0 && curr_st < prev_t && curr_st != prev_st) -> warning!
    series.append((
        {"__name__": "st_overlap_total", "k": "a"},
        [
            (NOW - 120_000, 10.0, NOW - 180_000),
            (NOW - 60_000, 25.0, NOW - 150_000),
            (NOW, 40.0, NOW - 150_000),
        ],
        [],
    ))
    # 7. irate with ST reset where value increases (10 -> 15, ST jumps to NOW-30s -> reset!)
    series.append((
        {"__name__": "st_irate_total", "k": "a"},
        [
            (NOW - 60_000, 10.0, NOW - 120_000),
            (NOW, 15.0, NOW - 30_000),
        ],
        [],
    ))
    # 8. irate on native histogram with ST reset where counts increase
    series.append((
        {"__name__": "st_hist_irate_total", "k": "a"},
        [],
        [
            encode_exp_hist(
                NOW - 60_000, 5.0, 10.0, 0, 0.001, 1.0,
                pos_spans=[(0, 1)], pos_deltas=[4.0], reset_hint=2, st_ms=NOW - 120_000,
            ),
            encode_exp_hist(
                NOW, 8.0, 16.0, 0, 0.001, 2.0,
                pos_spans=[(0, 1)], pos_deltas=[6.0], reset_hint=2, st_ms=NOW - 30_000,
            ),
        ],
    ))
    # 9. Anchored/smoothed counter with ST reset after range_start
    series.append((
        {"__name__": "st_ext_total", "k": "a"},
        [
            (NOW - 180_000, 100.0, NOW - 300_000),
            (NOW - 90_000, 20.0, NOW - 110_000),
            (NOW - 30_000, 50.0, NOW - 110_000),
            (NOW + 30_000, 80.0, NOW - 110_000),
        ],
        [],
    ))
    return encode_rw2(series)


def core_queries():
    """Return list of dicts: {expr, ranged, start, end, step, params, ordered, strict_float, label}."""
    q = []

    def add(expr, ranged=False, start=NOW, end=NOW, step=60_000, params=None,
            ordered=False, strict_float=True, label=None):
        q.append(dict(
            expr=expr, ranged=ranged, start=start, end=end, step=step,
            params=params or {}, ordered=ordered, strict_float=strict_float,
            label=label or expr,
        ))

    # --- Parser / Lexer edge cases ---
    for expr in [
        '{"m", "m"}',
        '{"m", __name__="edge_v"}',
        'm{__name__=~"m"}',
        'sum by (a:b) (m)',
        'sum by (without) (m)',
        'm + group_left(g) m',
        '1 + ignoring() 2',
        '1 + on() 2',
        '1 + ignoring() group_left 2',
        'm + on() 2',
        'm + ignoring() group_left 2',
        'abs(m,)',
        'm[1m:step()]',
        'm[2m:min_of(30s, 1m)]',
        'm[min_of(1m)]',
        'm[min_of(1m, 2m, 3m)]',
        'm[1m/0]',
        'm[1m%0]',
        'max_over_time(m[max_of(2m, step())])',
        'm[100000000000y]',
        'm[5m] offset 0 offset 1m',
        'm[5m:1m] offset 0 offset 1m',
        'm anchored[5m]',
        'm smoothed[5m]',
        'm @ (100+200)',
        'm @ range()',
        '1._5',
        '1e_5',
        '0x7fffffffffffffff',
        '0x8000000000000000',
        '0777',
        '0999',
        '1e500',
        'inf{a="1"}',
        'nan{a="1"}',
        'm{inf="1", nan="2"}',
        'm\u00a0+\u00a01',
        'label_replace(m, "\\ufffd", "x", "a", ".*")',
        'label_replace(m, "\\xff", "x", "a", ".*")',
        'label_replace(m, "\ufffd", "x", "a", ".*")',
    ]:
        add(expr)

    # --- RE2 Matcher parity ---
    for expr in [
        're_m{v=~"\\\\d+"}',
        're_m{v=~"\\\\D+"}',
        're_m{v=~"[\\\\D]+"}',
        're_m{v=~"\\\\w+"}',
        're_m{v=~"[\\\\W]+"}',
        're_m{v=~"\\\\s+"}',
        're_m{v=~"[\\\\S]+"}',
        're_m{v=~"[[:digit:]]+"}',
        're_m{v=~"[a--b]+"}',
        're_m{v=~"[a~~b]+"}',
        're_m{v=~"\\\\101"}',
        're_m{v=~"\\\\Qa-b\\\\E"}',
        're_m{v=~"[\\\\Qa-b\\\\E]+"}',
        're_m{v=~""}',
        're_m{v!~".+"}',
    ]:
        add(expr)

    # --- Math / Rounding / Clamping / Sgn / Float JSON formatting ---
    for expr in [
        'edge_v',
        'sgn(edge_v)',
        'round(vector(5), 0)',
        'round(vector(1.5))',
        'round(vector(-1.5))',
        'round(vector(+Inf), NaN)',
        'round(vector(+Inf), +Inf)',
        'round(edge_v, 0.5)',
        'clamp(edge_v, -0.0, 0.0)',
        'clamp_min(vector(-0.0), 0.0)',
        'clamp_max(vector(0.0), -0.0)',
        'clamp(vector(NaN), +Inf, +Inf)',
        'clamp(vector(5), NaN, 10)',
        'clamp(vector(5), +Inf, NaN)',
        'clamp(vector(5), 10, 1)',
    ]:
        add(expr)

    # --- Calendar functions (extreme & edge timestamps) ---
    for fn in ("year", "month", "day_of_month", "day_of_week", "day_of_year", "days_in_month", "hour", "minute"):
        for val in ("0", "-0.5", "-1", "1e15", "-1e15", "8272398047999", "NaN", "+Inf", "-Inf"):
            add(f"{fn}(vector({val}))")
        add(f"{fn}()")

    # --- Absent & label functions ---
    for expr in [
        'absent((missing{a="1"}))',
        'absent(missing{a!="1",a="2"})',
        'absent(missing{a="2",a!="1"})',
        'absent(missing{a="",a="1"})',
        'absent(missing{a="1",a=""})',
        'absent(missing{a="1",a="1"})',
        'absent_over_time((missing{a="1"}[5m]))',
        'label_replace(re_m, "out", "$1", "v", "(\\\\d+)")',
        'label_replace(re_m, "out", "$1", "v", "([\\\\D]+)")',
        'label_join(m, "dst", "-", "a", "")',
        'label_join(m, "dst", "-", "a", "\\xff")',
        'label_join(m, "dst", "-", "a", "\\ufffd")',
        'label_join(m, "", "-", "a")',
        'label_join(m, "\\xff", "-", "a")',
    ]:
        add(expr)

    # --- Aggregators (quantile, topk/bottomk overflow/underflow, count_values, avg overflow) ---
    for expr in [
        'quantile(0.3, edge_v{k=~"p1a|p1b"})',
        'quantile_over_time(0.3, edge_v{k="p1a"}[5m])',
        'topk(+Inf, m)',
        'topk(-Inf, m)',
        'topk(1e20, m)',
        'topk(-1e20, m)',
        'topk(NaN, m)',
        'topk(0, m)',
        'bottomk(+Inf, m)',
        'bottomk(-Inf, m)',
        'count_values("v", edge_v{k=~"neg_zero|pos_zero|e20|e21|em6|em7"})',
        'count_values without (v) ("v", cv_m)',
        'avg(edge_v{k=~"big1|big2|pinf"})',
        'avg_over_time(ovf_avg[5m])',
    ]:
        add(expr, ordered=expr.startswith(("topk", "bottomk")))
    # Same topk/bottomk overflow + avg overflow in range mode!
    for expr in [
        'topk(+Inf, m)',
        'topk(-Inf, m)',
        'topk(1e20, m)',
        'avg(edge_v{k=~"big1|big2|pinf"})',
    ]:
        add(expr, ranged=True, start=NOW - 120_000, end=NOW, step=60_000, ordered=expr.startswith("topk"))

    # --- Deriv / Predict linear on constant Inf + intercept_time parity ---
    for expr in [
        'deriv(const_inf[5m])',
        'predict_linear(const_inf[5m], 60)',
        'predict_linear(m[5m], 60)',
        'deriv(m[5m])',
    ]:
        add(expr)
        add(expr, ranged=True, start=NOW - 120_000, end=NOW, step=60_000)

    # --- Vector matching duplicate detection when comparison filter is false ---
    for expr in [
        'vm_l > on(g) group_left(a) vm_r',
        'vm_l < on(g) group_left(a) vm_r',
        'vm_r < on(g) group_right(a) vm_l',
        'vm_l > bool on(g) group_left(a) vm_r',
    ]:
        add(expr)

    # --- Disjoint-in-time range merge, pointwise duplicate-labelset 422, anchored/smoothed gaps, timestamp(smoothed), subquery offset ---
    add('rate({__name__=~"disj_a|disj_b"}[2m])', ranged=True, start=T0 + 60_000, end=NOW, step=60_000)
    add('-rate({__name__=~"disj_a|disj_b"}[2m])', ranged=True, start=T0 + 60_000, end=NOW, step=60_000)
    add('abs(last_over_time({__name__=~"dup_a|dup_b"}[1m]))', ranged=True, start=NOW - 120_000, end=NOW, step=60_000)
    add('round(first_over_time({__name__=~"dup_a|dup_b"}[1m]))', ranged=True, start=NOW - 120_000, end=NOW, step=60_000)
    add('rate(gap_total[1m] anchored)', ranged=True, start=T0 + 60_000, end=NOW, step=60_000)
    add('resets(gap_total[1m] anchored)', ranged=True, start=T0 + 60_000, end=NOW, step=60_000)
    add('changes(gap_total[1m] anchored)', ranged=True, start=T0 + 60_000, end=NOW, step=60_000)
    add('timestamp(ts_m smoothed)')
    add('timestamp((ts_m offset 1m smoothed))')
    add('timestamp(ts_m smoothed + 0)')
    add('timestamp(ts_m smoothed)', ranged=True, start=NOW - 60_000, end=NOW, step=30_000)
    add('max_over_time(subq_m[2m:1m] offset 30s)', params={"lookback_delta": "5s"})
    add('max_over_time(subq_m[2m:1m] offset 30s)', ranged=True, start=NOW - 120_000, end=NOW, step=60_000, params={"lookback_delta": "5s"})

    # --- Native histograms parity ---
    for expr in [
        'nh_cnt * -1',
        'rate((nh_cnt * -1)[2m:1m])',
        'nh_cnt - nh_cnt',
        'rate((nh_cnt - nh_cnt)[2m:1m])',
        'nh_cnt == bool ignoring(__name__) nh_gauge',
        'nh_cnt != bool ignoring(__name__) nh_gauge',
        'nh_cnt </ NaN',
        'nh_cnt >/ NaN',
        'rate(nh_split[2m])',
        'resets(nh_split[2m])',
        'rate(nh_gauge[2m:1m])',
        'delta(nh_gauge[2m:1m])',
        'nh_cnt[2m] anchored',
        'nh_cnt[2m] smoothed',
    ]:
        add(expr)

    # --- Prometheus MinTime / MaxTime HTTP boundary timestamp strings ---
    add('m', params={"time": "-292273086-05-16T16:47:06Z"}, label="query time=MinTime")
    add('m', params={"time": "292277025-08-18T07:12:54.999999999Z"}, label="query time=MaxTime")

    return q


def st_queries():
    """Queries run with `--enable-feature=st-storage` and `X-Prometheus-Use-Start-Timestamps: true`."""
    hdr = {"X-Prometheus-Use-Start-Timestamps": "true"}
    q = []

    def add(expr, ranged=False, start=NOW, end=NOW, step=60_000):
        q.append(dict(
            expr=expr, ranged=ranged, start=start, end=end, step=step,
            params={}, headers=hdr, ordered=False, strict_float=True, label=f"[ST] {expr}",
        ))

    for expr in [
        'rate(st_single_total[2m])',
        'increase(st_single_total[2m])',
        'rate(st_hist_single_total[2m])',
        'increase(st_hist_single_total[2m])',
        'rate(st_unknown_total[3m])',
        'resets(st_unknown_total[3m])',
        'rate(st_delta_total[3m])',
        'increase(st_delta_total[3m])',
        'resets(st_delta_total[3m])',
        'rate(st_cum_from_unk_total[3m])',
        'resets(st_cum_from_unk_total[3m])',
        'rate(st_overlap_total[3m])',
        'increase(st_overlap_total[3m])',
        'irate(st_irate_total[2m])',
        'irate(st_hist_irate_total[2m])',
        'rate(st_ext_total[2m] anchored)',
        'rate(st_ext_total[2m] smoothed)',
        'increase(st_ext_total[2m] anchored)',
        'increase(st_ext_total[2m] smoothed)',
        'st_ext_total[2m] anchored',
        'st_ext_total[2m] smoothed',
    ]:
        add(expr)
    # Also test range mode for ST overlap warnings & borrowed range path!
    for expr in [
        'rate(st_overlap_total[3m])',
        'rate(st_delta_total[3m])',
        'rate(st_unknown_total[3m])',
        'irate(st_irate_total[2m])',
        'resets(st_delta_total[3m])',
    ]:
        add(expr, ranged=True, start=NOW - 60_000, end=NOW, step=60_000)

    return q


def run_pair(args, prom_extra_flags, payload, expected_count, suite_fn):
    with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
        path = Path(tmp)
        (path / "prom.yaml").write_text(
            "global:\n  evaluation_interval: 1m\nstorage:\n  tsdb:\n    out_of_order_time_window: 100y\n"
        )
        ref, local, grpc = loopback_addrs(3, stack=stack)
        servers = [
            [
                args.prometheus,
                "--config.file=" + str(path / "prom.yaml"),
                "--web.listen-address=" + ref,
                "--web.enable-remote-write-receiver",
                "--storage.tsdb.path=" + str(path / "prom"),
                "--storage.tsdb.retention.time=100y",
                "--log.level=error",
                *prom_extra_flags,
            ],
            [
                args.binary,
                "--config",
                tenancy.local(
                    path,
                    tenants=[dict(id="101", name="compat", policy=dict(backfill_window="100y"))],
                ),
                "--http-addr",
                local,
                "--grpc-addr",
                grpc,
                "--data-dir",
                str(path / "zm"),
            ],
        ]
        urls = ["http://" + ref, "http://" + local]
        procs = [stack.enter_context(process(cmd, path / f"{i}.log")) for i, cmd in enumerate(servers)]
        for proc, url in zip(procs, urls):
            wait_ready(proc, url)
        if payload:
            for url in urls:
                write_rw2(url, payload, expected_count)
        return suite_fn(urls[0], urls[1], path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True)
    parser.add_argument("--prometheus", default="prometheus")
    parser.add_argument("--prom-src", type=Path, default=None)
    args = parser.parse_args()

    if "orbstack" not in os.uname().release.lower():
        sys.exit("run in OrbStack")
    if "version 3.17.0 " not in subprocess.check_output([args.prometheus, "--version"], text=True):
        sys.exit("Require Prometheus 3.17.0")
    os.environ.update(GOMAXPROCS="2", TOKIO_WORKER_THREADS="2")

    prom_src = args.prom_src
    if prom_src is None:
        zmbase = Path(os.environ.get("ZMBASE", Path.home() / ".cache/zerometrics-dev"))
        prom_src = zmbase / "sources/prometheus"

    failures = []
    totals = {"parser_upstream": 0, "dos_resilience": 0, "core_eval": 0, "start_timestamps": 0}

    # --- Pair 1: Core fixture + upstream parser test suite + stack-overflow DoS probes ---
    core_payload, core_count = build_core_fixture()

    def run_core(prom_url: str, zm_url: str, work_dir: Path):
        # 1a. Upstream parser expressions (accept/reject parity via POST)
        if prom_src.exists():
            exprs = extract_upstream_parser_exprs(prom_src, work_dir)
            for expr in exprs:
                totals["parser_upstream"] += 1
                ps, pb = query_http(prom_url, expr, start=NOW, post=True)
                zs, zb = query_http(zm_url, expr, start=NOW, post=True)
                p_ok = ps == 200
                z_ok = zs == 200
                if p_ok != z_ok:
                    failures.append(dict(
                        suite="parser_upstream", expr=expr,
                        prom=(ps, pb), zm=(zs, zb),
                    ))

        # 1b. Stack-overflow DoS resilience probes
        for name, expr in [
            ("deep_sub_2000", "(" + "-1" * 2000 + ")"),
            ("deep_paren_5000", "(" * 5000 + "1" + ")" * 5000),
            ("deep_unary_2000", "-" * 2000 + "1"),
            ("deep_pow_1000", "2^" * 1000 + "1"),
        ]:
            totals["dos_resilience"] += 1
            zs, zb = query_http(zm_url, expr, start=NOW, post=True)
            if zs not in (200, 400):
                failures.append(dict(suite="dos_resilience", expr=name, zm=(zs, zb)))
            rs, _, _ = http(zm_url + "/-/ready")
            if rs != 200:
                failures.append(dict(suite="dos_resilience", expr=f"{name}_ready", zm=(rs, {})))

        # 1c. Core differential queries (strict exact float string comparison!)
        for case in core_queries():
            totals["core_eval"] += 1
            ps, pb = query_http(
                prom_url, case["expr"], ranged=case["ranged"], start=case["start"],
                end=case["end"], step=case["step"], params=case["params"],
                ordered=case["ordered"], post=True,
            )
            zs, zb = query_http(
                zm_url, case["expr"], ranged=case["ranged"], start=case["start"],
                end=case["end"], step=case["step"], params=case["params"],
                ordered=case["ordered"], post=True,
            )
            if ps != zs:
                failures.append(dict(
                    suite="core_eval", expr=case["label"], ranged=case["ranged"],
                    prom=(ps, pb), zm=(zs, zb),
                ))
            elif ps == 200:
                if not equal_strict(pb, zb, strict_float=case["strict_float"]):
                    failures.append(dict(
                        suite="core_eval", expr=case["label"], ranged=case["ranged"],
                        prom=(ps, pb), zm=(zs, zb),
                    ))
            else:
                if pb.get("errorType") != zb.get("errorType"):
                    failures.append(dict(
                        suite="core_eval", expr=case["label"], ranged=case["ranged"],
                        prom=(ps, pb), zm=(zs, zb),
                    ))

    run_pair(args, [], core_payload, core_count, run_core)

    # --- Pair 2: Start Timestamps (`--enable-feature=st-storage`) ---
    st_payload, st_count = build_st_fixture()

    def run_st(prom_url: str, zm_url: str, _work_dir: Path):
        for case in st_queries():
            totals["start_timestamps"] += 1
            ps, pb = query_http(
                prom_url, case["expr"], ranged=case["ranged"], start=case["start"],
                end=case["end"], step=case["step"], params=case["params"],
                headers=case["headers"], ordered=case["ordered"], post=True,
            )
            zs, zb = query_http(
                zm_url, case["expr"], ranged=case["ranged"], start=case["start"],
                end=case["end"], step=case["step"], params=case["params"],
                headers=case["headers"], ordered=case["ordered"], post=True,
            )
            if ps != zs or (ps == 200 and not equal_strict(pb, zb, strict_float=True)):
                failures.append(dict(
                    suite="start_timestamps", expr=case["label"], ranged=case["ranged"],
                    prom=(ps, pb), zm=(zs, zb),
                ))

    run_pair(args, ["--enable-feature=st-storage"], st_payload, st_count, run_st)

    print("Differential totals:", totals, "failures:", len(failures))
    for f in failures[:30]:
        print("FAIL:", json.dumps(f, ensure_ascii=False)[:600])
    if failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
