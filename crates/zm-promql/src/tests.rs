//! Comprehensive unit test suite covering lexer, parser, AST round-trip formatting,
//! RE2 matchers, HTTP option parsing, histograms, aggregators, functions, evaluator,
//! start timestamps, DoS/overflow resilience, and remote read encoding.
use crate::{
    aggregators::calc_quantile,
    ast::{BinOp, Expr, UnaryOp},
    eval::evaluate_http,
    format::{format_expr, format_float_fixed_go, format_float_go},
    histogram::{BucketSpan, CounterResetHint, FloatHistogram},
    lexer::tokenize,
    matcher::{CompiledMatcher, CompiledSelector, MatchOp, Matcher},
    options::{
        EvalParams, parse_http_duration_ns, parse_http_time_ns, parse_prometheus_duration_ns,
    },
    parser::{parse_expr, parse_metric_selector},
    remote_read::{RemoteReadStatus, execute_remote_read},
    value::{FPoint, HPoint, Labels, Queryable, SelectedSeries},
};
use anyhow::Result;
use std::collections::BTreeMap;

struct MemDb {
    series: Vec<SelectedSeries>,
}

impl MemDb {
    fn new(series: Vec<SelectedSeries>) -> Self {
        Self { series }
    }
}

impl Queryable for MemDb {
    fn is_cancelled(&self) -> bool {
        false
    }

    fn select(&self, lo: i64, hi: i64, sel: &CompiledSelector) -> Result<Vec<SelectedSeries>> {
        let mut out = Vec::new();
        for s in &self.series {
            if !sel
                .matchers
                .iter()
                .enumerate()
                .all(|(i, m)| sel.matches(i, s.metric.get(&m.name)))
            {
                continue;
            }
            let floats: Vec<FPoint> = s
                .floats
                .iter()
                .copied()
                .filter(|p| p.ts >= lo && p.ts <= hi)
                .collect();
            let histograms: Vec<HPoint> = s
                .histograms
                .iter()
                .filter(|p| p.ts >= lo && p.ts <= hi)
                .cloned()
                .collect();
            if !floats.is_empty() || !histograms.is_empty() {
                out.push(SelectedSeries {
                    metric: s.metric.clone(),
                    floats,
                    histograms,
                });
            }
        }
        Ok(out)
    }
}

fn lbls(pairs: &[(&str, &str)]) -> Labels {
    Labels::from_pairs(
        pairs
            .iter()
            .map(|&(k, v)| (k.to_owned(), v.to_owned()))
            .collect(),
    )
}

fn fseries(pairs: &[(&str, &str)], pts: &[(i64, f64)]) -> SelectedSeries {
    SelectedSeries {
        metric: lbls(pairs),
        floats: pts
            .iter()
            .map(|&(ts, val)| FPoint { ts, val, st: 0 })
            .collect(),
        histograms: Vec::new(),
    }
}

fn fseries_st(pairs: &[(&str, &str)], pts: &[(i64, f64, i64)]) -> SelectedSeries {
    SelectedSeries {
        metric: lbls(pairs),
        floats: pts
            .iter()
            .map(|&(ts, val, st)| FPoint { ts, val, st })
            .collect(),
        histograms: Vec::new(),
    }
}

fn eval_instant(db: &MemDb, expr: &str, ts_ms: i64) -> (u16, String) {
    let params = EvalParams {
        start_ms: ts_ms,
        end_ms: ts_ms,
        step_ns: 0,
        lookback_ns: 0,
        timeout_ns: 60_000_000_000,
        limit: 0,
        use_start: -1,
    };
    let out = evaluate_http(db, expr, &params, "");
    (out.status, String::from_utf8(out.body).expect("UTF-8 JSON"))
}

fn eval_instant_st(db: &MemDb, expr: &str, ts_ms: i64) -> (u16, String) {
    let params = EvalParams {
        start_ms: ts_ms,
        end_ms: ts_ms,
        step_ns: 0,
        lookback_ns: 0,
        timeout_ns: 60_000_000_000,
        limit: 0,
        use_start: 1,
    };
    let out = evaluate_http(db, expr, &params, "");
    (out.status, String::from_utf8(out.body).expect("UTF-8 JSON"))
}

fn eval_range(db: &MemDb, expr: &str, start_ms: i64, end_ms: i64, step_ms: i64) -> (u16, String) {
    let params = EvalParams {
        start_ms,
        end_ms,
        step_ns: step_ms * 1_000_000,
        lookback_ns: 0,
        timeout_ns: 60_000_000_000,
        limit: 0,
        use_start: -1,
    };
    let out = evaluate_http(db, expr, &params, "");
    (out.status, String::from_utf8(out.body).expect("UTF-8 JSON"))
}

#[allow(clippy::too_many_arguments)]
fn make_exp_hist(
    count: f64,
    sum: f64,
    schema: i32,
    zero_threshold: f64,
    zero_count: f64,
    pos_spans: Vec<BucketSpan>,
    pos_buckets: Vec<f64>,
    hint: CounterResetHint,
) -> FloatHistogram {
    FloatHistogram {
        count,
        sum,
        schema,
        zero_threshold,
        zero_count,
        positive_spans: pos_spans,
        positive_buckets: pos_buckets,
        negative_spans: Vec::new(),
        negative_buckets: Vec::new(),
        custom_values: Vec::new(),
        counter_reset_hint: hint,
    }
}

#[test]
fn lexer_whitespace_utf8_and_number_edges() {
    assert!(tokenize("m\u{00a0}+\u{00a0}1").is_err());
    assert!(parse_expr(r#"请求总量{服务="示例"}"#).is_ok());
    assert!(parse_expr(r#"αβγ{λ="1"}"#).is_ok());
    assert!(parse_expr("metric_😀").is_err());
    assert!(parse_expr("a\u{0301}").is_err());
    assert!(parse_expr("metric_\u{0661}").is_err());
    assert!(parse_expr("a\u{200d}b").is_err());
    assert!(tokenize("\"\u{fffd}\"").is_err());
    assert!(tokenize("`\u{fffd}`").is_err());
    assert!(tokenize(r#""\ufffd""#).is_ok());
    assert!(tokenize("1._5").is_err());
    assert!(tokenize("1e_5").is_err());
    assert!(tokenize("0x7fffffffffffffff").is_ok());
    assert!(tokenize("0x8000000000000000").is_err());
    assert!(tokenize("0777").is_ok());
    assert!(tokenize("0999").is_ok());
    assert!(tokenize("1e500").is_err());
    assert!(parse_expr(r#"m{inf="1", nan="2"}"#).is_ok());
    assert!(parse_expr(r#"inf{a="1"}"#).is_err());
    assert!(parse_expr(r#"nan{a="1"}"#).is_err());
}

#[test]
fn parser_precedence_modifiers_and_error_parity() {
    let e = parse_expr("2^3^2").unwrap();
    match &e {
        Expr::Binary {
            op: BinOp::Pow,
            lhs,
            rhs,
            ..
        } => {
            assert!(matches!(lhs.as_ref(), Expr::NumberLiteral(v, _) if *v == 2.0));
            assert!(matches!(rhs.as_ref(), Expr::Binary { op: BinOp::Pow, .. }));
        }
        other => panic!("unexpected AST: {other:?}"),
    }
    let e = parse_expr("-2^2").unwrap();
    assert!(matches!(
        e,
        Expr::Unary {
            op: UnaryOp::Sub,
            ..
        }
    ));

    for valid in [
        r#"{"m", "m"}"#,
        r#"{"bar", __name__="baz"}"#,
        r#"sum by (a:b) (m)"#,
        r#"1 + ignoring() 2"#,
        r#"m[1m:step()]"#,
        r#"m[2m:min_of(30s, 1m)]"#,
        r#"max_over_time(m[max_of(2m, step())])"#,
        r#"m[5m] offset 0 offset 1m"#,
        r#"m[5m:1m] offset 0 offset 1m"#,
        r#"m anchored[5m]"#,
        r#"m smoothed[5m]"#,
        r#"sum_over_time(m[1001ms])"#,
        r#"sum_over_time(m[1003ms])"#,
        r#"sum_over_time(m[2002ms])"#,
    ] {
        assert!(parse_expr(valid).is_ok(), "expected valid: {valid}");
    }

    if let Expr::Call { ref args, .. } = parse_expr("sum_over_time(m[1001ms])").unwrap() {
        if let Expr::MatrixSelector(ms) = &args[0] {
            assert_eq!(ms.range_ms, 1001);
        } else {
            panic!("expected MatrixSelector");
        }
    }

    for invalid in [
        r#"foo{__name__=~"x"}"#,
        r#"sum by (without) (m)"#,
        r#"foo + group_left(baz) bar"#,
        r#"abs(m,)"#,
        r#"m[min_of(1m)]"#,
        r#"m[min_of(1m, 2m, 3m)]"#,
        r#"m[1m/0]"#,
        r#"m[1m%0]"#,
        r#"m[100000000000y]"#,
        r#"m @ (100+200)"#,
        r#"m @ range()"#,
        r#"m[5m] offset 1m offset 2m"#,
    ] {
        assert!(parse_expr(invalid).is_err(), "expected error: {invalid}");
    }

    let sel = parse_metric_selector(r#"http_requests_total{job="api", code=~"5.."}"#).unwrap();
    assert_eq!(sel.matchers.len(), 3);

    // Non-vector-vector binary expressions clear VectorMatching (matching parse.go:836).
    for (src, expected_fmt) in [
        ("1 + on() 2", "1 + 2"),
        ("1 + ignoring() group_left 2", "1 + 2"),
        ("a + on() 2", "a + 2"),
        ("a + ignoring() group_left 2", "a + 2"),
    ] {
        let ast = parse_expr(src).unwrap_or_else(|e| panic!("failed to parse {src}: {e}"));
        match &ast {
            Expr::Binary { matching, .. } => {
                assert!(
                    matching.is_none(),
                    "expected matching == None for {src}, got {matching:?}"
                );
            }
            other => panic!("expected Binary for {src}, got {other:?}"),
        }
        assert_eq!(format_expr(&ast), expected_fmt);
    }
    assert_eq!(format_expr(&parse_expr("m offset 0s").unwrap()), "m");
}

#[test]
fn parser_stack_overflow_dos_protection() {
    let deep_sub = format!("({})", "-1".repeat(2000));
    let deep_paren = format!("{}1{}", "(".repeat(5000), ")".repeat(5000));
    let deep_unary = format!("{}1", "-".repeat(2000));
    let deep_pow = format!("{}1", "2^".repeat(1000));
    let deep_dur = format!("m[{}1s]", "1s+".repeat(1000));
    for expr in [deep_sub, deep_paren, deep_unary, deep_pow, deep_dur] {
        assert!(
            parse_expr(&expr).is_err(),
            "deep expression must be rejected cleanly without stack overflow"
        );
    }
}

#[test]
fn format_expr_round_trip() {
    let cases = [
        r#"{__name__="", job="api"}"#,
        r#"a / ignoring() group_left b"#,
        r#"(-2) ^ 2"#,
        r#"(+Inf) ^ 2"#,
        r#"rate(http_requests_total{job="api"}[5m] offset 1m @ start())"#,
        r#"sum without (instance) (rate(m[5m:1m] offset -30s @ end()))"#,
        r#"max_over_time(m[max_of(5m, step())])"#,
        r#"rate(m[5m] anchored)"#,
        r#"rate(m[5m] smoothed)"#,
        r#"{"foo.bar", "a.b"="c"}"#,
    ];
    for src in cases {
        let ast1 = parse_expr(src).unwrap_or_else(|e| panic!("parse1 failed for {src}: {e}"));
        let printed = format_expr(&ast1);
        let ast2 = parse_expr(&printed)
            .unwrap_or_else(|e| panic!("re-parse failed for {src} -> {printed}: {e}"));
        assert_eq!(
            format_expr(&ast2),
            printed,
            "round-trip not idempotent for {src}"
        );
    }
}

// =========================================================================
// 2. RE2 Matcher Tests
// =========================================================================

#[test]
fn re2_matcher_ascii_classes_octal_posix_and_char_class_ops() {
    let mk = |pat: &str| {
        CompiledMatcher::new(Matcher {
            op: MatchOp::Regexp as u8,
            name: "v".into(),
            value: pat.into(),
        })
    };
    let d = mk(r"\d+").unwrap();
    assert!(d.matches("123"));
    assert!(!d.matches("\u{0661}\u{0662}"));
    let big_d = mk(r"[\D]+").unwrap();
    assert!(big_d.matches("\u{0661}\u{0662}"));
    assert!(!big_d.matches("123"));

    let w = mk(r"\w+").unwrap();
    assert!(w.matches("abc_9"));
    assert!(!w.matches("αβγ"));
    let big_w = mk(r"[\W]+").unwrap();
    assert!(big_w.matches("αβγ"));
    let big_s = mk(r"[\S]+").unwrap();
    assert!(big_s.matches("\u{00a0}"));

    let oct = mk(r"\101").unwrap();
    assert!(oct.matches("A"));
    assert!(!oct.matches("B"));

    let posix = mk(r"[[:digit:]]+").unwrap();
    assert!(posix.matches("42"));
    assert!(!posix.matches("ab"));

    let q_out = mk(r"\Qa-b\E").unwrap();
    assert!(q_out.matches("a-b"));
    assert!(!q_out.matches("a"));

    assert!(mk(r"[a--b]+").is_err());
    let dash_range = mk(r"[--a]+").unwrap();
    assert!(dash_range.matches("-"));
    assert!(dash_range.matches("A"));
    assert!(dash_range.matches("a"));
    let tilde = mk(r"[a~~b]+").unwrap();
    assert!(tilde.matches("a~b"));
    let amp = mk(r"[a&&b]+").unwrap();
    assert!(amp.matches("a&b"));
}

// =========================================================================
// 3. Options & Formatting Tests
// =========================================================================

#[test]
fn options_duration_timestamp_and_params_parsing() {
    assert_eq!(
        parse_prometheus_duration_ns("1h30m").unwrap(),
        5_400_000_000_000
    );
    assert_eq!(parse_prometheus_duration_ns("500ms").unwrap(), 500_000_000);
    assert_eq!(parse_prometheus_duration_ns("0").unwrap(), 0);
    assert!(parse_prometheus_duration_ns("30s1m").is_err());
    assert!(parse_prometheus_duration_ns("").is_err());

    assert_eq!(parse_http_duration_ns("1.25").unwrap(), 1_250_000_000);
    assert!(parse_http_duration_ns("1e100").is_err());
    assert!(parse_http_duration_ns("NaN").is_err());

    assert_eq!(
        parse_http_time_ns("2024-01-01T00:00:00Z").unwrap(),
        1_704_067_200_000_000_000
    );
    assert_eq!(
        parse_http_time_ns("1704067200.5").unwrap(),
        1_704_067_200_500_000_000
    );
    assert_eq!(
        parse_http_time_ns("-292273086-05-16T16:47:06Z").unwrap(),
        -9_223_309_901_257_974_000_000_000
    );
    assert_eq!(
        parse_http_time_ns("292277025-08-18T07:12:54.999999999Z").unwrap(),
        9_223_309_901_257_974_999_999_999
    );
    assert!(parse_http_time_ns("bad").is_err());

    // Instant query with Prometheus MinTime / MaxTime boundary RFC3339Nano strings
    for boundary in [
        "-292273086-05-16T16:47:06Z",
        "292277025-08-18T07:12:54.999999999Z",
    ] {
        let mut bm = BTreeMap::new();
        bm.insert("time", boundary);
        let parsed = EvalParams::parse_http(&bm, false, 0).unwrap();
        let db = MemDb::new(Vec::new());
        let out = evaluate_http(&db, "up", &parsed, "");
        assert_eq!(out.status, 200);
    }

    let mut map = BTreeMap::new();
    map.insert("start", "0");
    map.insert("end", "20000");
    map.insert("step", "1");
    assert!(EvalParams::parse_http(&map, true, 0).is_err());

    assert_eq!(format_float_fixed_go(-0.0), "-0");
    assert_eq!(format_float_fixed_go(1e21), "1000000000000000000000");
    assert_eq!(format_float_go(1e20), "100000000000000000000");
    assert_eq!(format_float_go(1e21), "1e+21");
    assert_eq!(format_float_go(1e-6), "0.000001");
    assert_eq!(format_float_go(1e-7), "1e-07");
}

// =========================================================================
// 4. Native Histogram & Quantile Tests
// =========================================================================

#[test]
fn histogram_mul_reset_trim_prom_eq_and_malformed_safety() {
    let mut h1 = make_exp_hist(
        10.0,
        20.0,
        0,
        0.001,
        2.0,
        vec![BucketSpan {
            offset: 0,
            length: 2,
        }],
        vec![3.0, 5.0],
        CounterResetHint::NotCounterReset,
    );
    let h2 = make_exp_hist(
        10.0,
        20.0,
        0,
        0.001,
        2.0,
        vec![BucketSpan {
            offset: 0,
            length: 2,
        }],
        vec![3.0, 5.0],
        CounterResetHint::GaugeType,
    );
    assert!(h1.prom_eq(&h2));

    let mut neg = h1.clone();
    neg.mul(-1.0);
    assert_eq!(neg.counter_reset_hint, CounterResetHint::GaugeType);

    let mut trimmed = h1.clone();
    trimmed.trim_buckets(f64::NAN, true);
    assert!(trimmed.count.is_nan());
    assert!(trimmed.sum.is_nan());
    assert!(trimmed.all_buckets().is_empty());

    let prev = make_exp_hist(
        6.0,
        5.0,
        0,
        0.25,
        1.0,
        vec![BucketSpan {
            offset: 0,
            length: 1,
        }],
        vec![5.0],
        CounterResetHint::Unknown,
    );
    let curr = make_exp_hist(
        10.0,
        8.0,
        0,
        0.75,
        4.0,
        vec![BucketSpan {
            offset: 0,
            length: 1,
        }],
        vec![6.0],
        CounterResetHint::Unknown,
    );
    assert!(curr.detect_reset(&prev));

    // Malformed / pathological spans (including i32::MIN underflow) and extreme schema must not panic.
    let mut bad = make_exp_hist(
        1.0,
        1.0,
        99,
        0.001,
        0.0,
        vec![BucketSpan {
            offset: i32::MAX,
            length: u32::MAX,
        }],
        vec![1.0],
        CounterResetHint::Unknown,
    );
    let _ = bad.all_buckets();
    bad.downscale(-10);

    let min_idx_hist = make_exp_hist(
        1.0,
        1.0,
        0,
        0.001,
        0.0,
        vec![BucketSpan {
            offset: i32::MIN,
            length: 1,
        }],
        vec![1.0],
        CounterResetHint::Unknown,
    );
    let wider = make_exp_hist(
        2.0,
        2.0,
        0,
        0.5,
        0.0,
        vec![BucketSpan {
            offset: 0,
            length: 1,
        }],
        vec![2.0],
        CounterResetHint::Unknown,
    );
    let _ = wider.detect_reset(&min_idx_hist);
    let _ = min_idx_hist.all_buckets();
    let _ = min_idx_hist.prometheus_string();
    let mut trim_min = min_idx_hist.clone();
    trim_min.trim_buckets(1.0, true);

    let mut vals = vec![0.1, 0.1];
    assert_eq!(calc_quantile(0.3, &mut vals), 0.1);

    h1.sub(&h2).unwrap();
    assert_eq!(h1.count, 0.0);
}

// =========================================================================
// 5. Evaluator, Functions, Aggregators & Start-Timestamp Parity Tests
// =========================================================================

#[test]
fn eval_math_calendar_absent_and_label_functions() {
    let ts = 1_704_067_200_000i64;
    let db = MemDb::new(vec![
        fseries(&[("__name__", "m"), ("a", "123")], &[(ts, 1.0)]),
        fseries(&[("__name__", "negz")], &[(ts, -0.0)]),
    ]);

    let (st, v) = eval_instant(&db, "sgn(negz)", ts);
    assert_eq!(st, 200);
    assert!(v.contains(r#"[1704067200,"-0"]"#), "{v}");

    let (st, v) = eval_instant(&db, "round(vector(5), 0)", ts);
    assert_eq!(st, 200);
    assert!(v.contains(r#"[1704067200,"NaN"]"#), "{v}");

    let (_, v) = eval_instant(&db, "clamp_min(vector(-0.0), 0.0)", ts);
    assert!(v.contains(r#"[1704067200,"0"]"#), "{v}");
    let (_, v) = eval_instant(&db, "clamp_max(vector(0.0), -0.0)", ts);
    assert!(v.contains(r#"[1704067200,"-0"]"#), "{v}");
    let (_, v) = eval_instant(&db, "clamp(vector(NaN), +Inf, +Inf)", ts);
    assert!(v.contains(r#"[1704067200,"+Inf"]"#), "{v}");

    let (_, v) = eval_instant(&db, "year(vector(1e15))", ts);
    assert!(v.contains(r#""31690708""#), "{v}");
    let (_, v) = eval_instant(&db, "year(vector(-1e15))", ts);
    assert!(v.contains(r#""-31686769""#), "{v}");
    let (_, v) = eval_instant(&db, "year(vector(8272398047999))", ts);
    assert!(v.contains(r#""264111""#), "{v}");
    let (_, v) = eval_instant(&db, "year(vector(NaN))", ts);
    assert!(v.contains(r#""1970""#), "{v}");
    let (_, v) = eval_instant(&db, "days_in_month(vector(8272398047999))", ts);
    assert!(v.contains(r#""30""#), "{v}");

    let (_, v) = eval_instant(&db, r#"absent((missing{a="1"}))"#, ts);
    assert!(v.contains(r#""metric":{"a":"1"}"#), "{v}");
    let (_, v) = eval_instant(&db, r#"absent(missing{a!="1", a="2"})"#, ts);
    assert!(v.contains(r#""metric":{}"#), "{v}");

    let (st, _) = eval_instant(&db, r#"label_replace(m, "\ufffd", "x", "a", "\\d+")"#, ts);
    assert_eq!(st, 200);
    let (st, _) = eval_instant(&db, r#"label_replace(m, "\xff", "x", "a", ".*")"#, ts);
    assert_eq!(st, 422);
    let (st, _) = eval_instant(&db, r#"label_join(m, "dst", "-", "a", "")"#, ts);
    assert_eq!(st, 422);
    let (st, _) = eval_instant(&db, r#"label_join(m, "dst", "-", "a", "\xff")"#, ts);
    assert_eq!(st, 422);
    let (st, _) = eval_instant(&db, r#"label_join(m, "dst", "-", "a", "\ufffd")"#, ts);
    assert_eq!(st, 200);
}

#[test]
fn eval_aggregators_binary_range_merge_hist_and_subquery_edges() {
    let base = 1_704_067_200_000i64;
    let now = base + 600_000;
    let nh_cnt_1 = make_exp_hist(
        10.0,
        20.0,
        0,
        0.001,
        2.0,
        vec![BucketSpan {
            offset: 0,
            length: 2,
        }],
        vec![3.0, 5.0],
        CounterResetHint::NotCounterReset,
    );
    let nh_cnt_2 = make_exp_hist(
        15.0,
        35.0,
        0,
        0.001,
        2.0,
        vec![BucketSpan {
            offset: 0,
            length: 2,
        }],
        vec![5.0, 8.0],
        CounterResetHint::NotCounterReset,
    );
    let nh_gauge = make_exp_hist(
        15.0,
        35.0,
        0,
        0.001,
        2.0,
        vec![BucketSpan {
            offset: 0,
            length: 2,
        }],
        vec![5.0, 8.0],
        CounterResetHint::GaugeType,
    );
    let db = MemDb::new(vec![
        fseries(&[("__name__", "m"), ("k", "a")], &[(now, 1e308)]),
        fseries(&[("__name__", "m"), ("k", "b")], &[(now, 1e308)]),
        fseries(&[("__name__", "m"), ("k", "c")], &[(now, f64::INFINITY)]),
        fseries(
            &[("__name__", "cv"), ("v", "old1"), ("k", "a")],
            &[(now, -0.0)],
        ),
        fseries(
            &[("__name__", "cv"), ("v", "old2"), ("k", "b")],
            &[(now, -0.0)],
        ),
        fseries(
            &[("__name__", "vm_l"), ("g", "1"), ("a", "x"), ("b", "1")],
            &[(now, 1.0)],
        ),
        fseries(
            &[("__name__", "vm_l"), ("g", "1"), ("a", "y"), ("b", "1")],
            &[(now, 2.0)],
        ),
        fseries(
            &[("__name__", "vm_r"), ("g", "1"), ("a", "z")],
            &[(now, 100.0)],
        ),
        fseries(
            &[("__name__", "disj_a"), ("job", "j")],
            &[(base, 0.0), (base + 60_000, 10.0), (base + 120_000, 20.0)],
        ),
        fseries(
            &[("__name__", "disj_b"), ("job", "j")],
            &[
                (base + 480_000, 0.0),
                (base + 540_000, 10.0),
                (base + 600_000, 20.0),
            ],
        ),
        fseries(
            &[("__name__", "dup_a"), ("job", "dup")],
            &[(now - 60_000, 1.0), (now, 2.0)],
        ),
        fseries(
            &[("__name__", "dup_b"), ("job", "dup")],
            &[(now - 60_000, 3.0), (now, 4.0)],
        ),
        fseries(
            &[("__name__", "cinf")],
            &[
                (now - 120_000, f64::INFINITY),
                (now - 60_000, f64::INFINITY),
                (now, f64::INFINITY),
            ],
        ),
        fseries(
            &[("__name__", "ts_m")],
            &[
                (now - 70_000, 10.0),
                (now - 10_000, 20.0),
                (now + 50_000, 30.0),
            ],
        ),
        fseries(
            &[("__name__", "gap_total")],
            &[
                (base, 10.0),
                (base + 480_000, 100.0),
                (base + 540_000, 120.0),
                (base + 600_000, 150.0),
            ],
        ),
        SelectedSeries {
            metric: lbls(&[("__name__", "nh_cnt"), ("i", "1")]),
            floats: Vec::new(),
            histograms: vec![
                HPoint {
                    ts: now - 60_000,
                    hist: nh_cnt_1,
                    st: 0,
                    reset_from_prior: false,
                },
                HPoint {
                    ts: now,
                    hist: nh_cnt_2,
                    st: 0,
                    reset_from_prior: false,
                },
            ],
        },
        SelectedSeries {
            metric: lbls(&[("__name__", "nh_gauge"), ("i", "1")]),
            floats: Vec::new(),
            histograms: vec![HPoint {
                ts: now,
                hist: nh_gauge,
                st: 0,
                reset_from_prior: false,
            }],
        },
    ]);

    let (_, v) = eval_instant(&db, "avg(m)", now);
    assert!(v.contains(r#""+Inf""#), "{v}");

    let (st, v) = eval_instant(&db, "topk(+Inf, m)", now);
    assert_eq!(st, 422);
    assert!(v.contains("overflows int64"), "{v}");
    let (st, v) = eval_instant(&db, "topk(-Inf, m)", now);
    assert_eq!(st, 200);
    assert!(v.contains(r#""result":[]"#), "{v}");

    let (st, v) = eval_instant(&db, r#"count_values("v", cv)"#, now);
    assert_eq!(st, 200);
    assert!(v.contains(r#""v":"-0""#), "{v}");
    let (st, v) = eval_instant(&db, r#"count_values without (v) ("v", cv)"#, now);
    assert_eq!(st, 200);
    assert!(!v.contains(r#""v":"#), "{v}");

    let (st, _) = eval_instant(&db, "vm_l > on(g) group_left(a) vm_r", now);
    assert_eq!(st, 422);

    let (st, v) = eval_range(
        &db,
        r#"rate({__name__=~"disj_a|disj_b"}[2m])"#,
        base + 60_000,
        now,
        60_000,
    );
    assert_eq!(st, 200);
    assert!(v.contains(r#""job":"j""#), "{v}");

    // Pointwise vector functions wrapping __name__-preserving range child must reject duplicate labelsets (422)
    let (st, v) = eval_range(
        &db,
        r#"abs(last_over_time({__name__=~"dup_a|dup_b"}[1m]))"#,
        now - 60_000,
        now,
        60_000,
    );
    assert_eq!(st, 422, "{v}");
    assert!(v.contains("same labelset"), "{v}");
    let (st, v) = eval_range(
        &db,
        r#"round(first_over_time({__name__=~"dup_a|dup_b"}[1m]))"#,
        now - 60_000,
        now,
        60_000,
    );
    assert_eq!(st, 422, "{v}");
    assert!(v.contains("same labelset"), "{v}");

    let (_, v) = eval_instant(&db, "deriv(cinf[5m])", now);
    assert!(v.contains(r#""NaN""#), "{v}");
    let (_, v) = eval_instant(&db, "predict_linear(cinf[5m], 60)", now);
    assert!(v.contains(r#""NaN""#), "{v}");

    let (_, v) = eval_instant(&db, "timestamp(ts_m smoothed)", now);
    let expected_ts = format!("\"{}\"", (now - 10_000) / 1000);
    assert!(v.contains(&expected_ts), "{v}");

    // Anchored gap > 5m lookback: sample at `base` is outside lookback from range_start (base+420s),
    // so only the sample at base+480s is visible -> rate is 0 (NOT 1.5 from stale anchor).
    let (st, v) = eval_range(
        &db,
        "rate(gap_total[1m] anchored)",
        base + 480_000,
        base + 480_000,
        60_000,
    );
    assert_eq!(st, 200);
    assert!(v.contains(r#"[1704067680,"0"]"#), "{v}");

    // Native histogram ops: prom_eq ignores hint, sub/neg-mul produce GaugeType warning in rate subquery,
    // direct anchored/smoothed matrix selector rejects histograms.
    let (st, v) = eval_instant(&db, "nh_cnt == bool ignoring(__name__) nh_gauge", now);
    assert_eq!(st, 200);
    assert!(v.contains(r#""1""#), "{v}");
    let (st, v) = eval_instant(&db, "rate((nh_cnt - nh_cnt)[2m:1m])", now);
    assert_eq!(st, 200);
    assert!(v.contains("not a counter") && v.contains("(1:1)"), "{v}");
    let (st, v) = eval_instant(&db, "nh_cnt[2m] anchored", now);
    assert_eq!(st, 422);
    assert!(
        v.contains("anchored modifier is not supported with histograms"),
        "{v}"
    );
}

#[test]
fn eval_start_timestamps_parity() {
    let now = 1_704_067_800_000i64;
    let db = MemDb::new(vec![
        fseries_st(
            &[("__name__", "single_total")],
            &[(now - 30_000, 30.0, now - 90_000)],
        ),
        fseries_st(
            &[("__name__", "unk_total")],
            &[
                (now - 120_000, 10.0, now - 120_000),
                (now - 60_000, 20.0, now - 60_000),
                (now, 35.0, now),
            ],
        ),
        fseries_st(
            &[("__name__", "delta_total")],
            &[
                (now - 120_000, 10.0, now - 180_000),
                (now - 60_000, 15.0, now - 120_000),
                (now, 20.0, now - 60_000),
            ],
        ),
        fseries_st(
            &[("__name__", "overlap_total")],
            &[
                (now - 120_000, 10.0, now - 180_000),
                (now - 60_000, 25.0, now - 150_000),
                (now, 40.0, now - 150_000),
            ],
        ),
        fseries_st(
            &[("__name__", "irate_total")],
            &[
                (now - 60_000, 10.0, now - 120_000),
                (now, 15.0, now - 30_000),
            ],
        ),
    ]);

    let (_, v) = eval_instant_st(&db, "increase(single_total[2m])", now);
    assert!(v.contains(r#""30""#), "{v}");

    let (_, v) = eval_instant_st(&db, "resets(unk_total[3m])", now);
    assert!(v.contains(r#""0""#), "{v}");

    let (_, v) = eval_instant_st(&db, "resets(delta_total[3m])", now);
    assert!(v.contains(r#""2""#), "{v}");

    let (_, v) = eval_instant_st(&db, "rate(overlap_total[3m])", now);
    assert!(v.contains("sample has start time that overlaps"), "{v}");

    let (_, v) = eval_instant_st(&db, "irate(irate_total[2m])", now);
    assert!(v.contains(r#""0.25""#), "{v}");
}

// =========================================================================
// 6. Remote Read Encoding & Boundary Safety Tests
// =========================================================================

#[test]
fn remote_read_samples_and_streamed_xor_chunks() {
    use prost::Message;

    #[derive(Clone, PartialEq, Message)]
    struct PbMatcher {
        #[prost(int32, tag = "1")]
        r#type: i32,
        #[prost(string, tag = "2")]
        name: String,
        #[prost(string, tag = "3")]
        value: String,
    }
    #[derive(Clone, PartialEq, Message)]
    struct PbQuery {
        #[prost(int64, tag = "1")]
        start_timestamp_ms: i64,
        #[prost(int64, tag = "2")]
        end_timestamp_ms: i64,
        #[prost(message, repeated, tag = "3")]
        matchers: Vec<PbMatcher>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct PbReq {
        #[prost(message, repeated, tag = "1")]
        queries: Vec<PbQuery>,
        #[prost(int32, repeated, tag = "2")]
        accepted_response_types: Vec<i32>,
    }

    let db = MemDb::new(vec![
        fseries(
            &[("__name__", "rr_metric"), ("job", "t")],
            &[(1000, 1.5), (2000, 2.5), (3000, 3.5)],
        ),
        // Extreme timestamps test wrapping_sub safety in Gorilla XOR chunk encoder
        fseries(
            &[("__name__", "rr_extreme"), ("job", "t")],
            &[(i64::MIN / 2, 1.0), (i64::MAX / 2, 2.0)],
        ),
        SelectedSeries {
            metric: lbls(&[("__name__", "rr_hist"), ("job", "t")]),
            floats: Vec::new(),
            histograms: vec![HPoint {
                ts: 2000,
                hist: make_exp_hist(
                    4.0,
                    8.0,
                    0,
                    0.001,
                    1.0,
                    vec![BucketSpan {
                        offset: 0,
                        length: 1,
                    }],
                    vec![3.0],
                    CounterResetHint::NotCounterReset,
                ),
                st: 0,
                reset_from_prior: false,
            }],
        },
    ]);

    for resp_type in [0i32, 1i32] {
        let req = PbReq {
            queries: vec![PbQuery {
                start_timestamp_ms: i64::MIN / 2,
                end_timestamp_ms: i64::MAX / 2,
                matchers: vec![PbMatcher {
                    r#type: 0,
                    name: "job".into(),
                    value: "t".into(),
                }],
            }],
            accepted_response_types: vec![resp_type],
        };
        let raw = req.encode_to_vec();
        let res = execute_remote_read(&db, &raw, u64::MAX, 10_000, 10_000, 1 << 20);
        match (resp_type, res) {
            (0, RemoteReadStatus::Samples(body)) => assert!(!body.is_empty()),
            (1, RemoteReadStatus::Streamed { frames, bytes }) => {
                assert!(!frames.is_empty());
                assert!(bytes > 0);
            }
            _ => panic!("unexpected remote read status for type {resp_type}"),
        }
    }
}

// =========================================================================
// 7. Unified General Physical Execution Engine (P0.2-P0.4) Operator Tests
// =========================================================================

#[test]
fn unified_engine_join_histogram_subquery_topk_labels_parity() {
    let base = 1_704_067_200_000i64;
    let steps = 10usize;
    let step_ms = 60_000i64;
    let end = base + ((steps - 1) as i64) * step_ms;

    let mut series = Vec::new();
    // 1. Wide-label info series + counter series for topology-reused VectorizedHashJoin (`group_left`)
    for pod in 0..8 {
        let pod_name = format!("pod-{pod}");
        let node_name = format!("node-{}", pod % 2);
        let ns_name = format!("ns-{}", pod % 3);
        let mut pts = Vec::new();
        for s in 0..steps + 5 {
            pts.push((
                base - 300_000 + (s as i64) * step_ms,
                (s * (pod + 1) * 10) as f64,
            ));
        }
        series.push(fseries(
            &[
                ("__name__", "req_total"),
                ("pod", &pod_name),
                ("namespace", &ns_name),
            ],
            &pts,
        ));
        let info_pts: Vec<(i64, f64)> = (0..steps)
            .map(|s| (base + (s as i64) * step_ms, 1.0))
            .collect();
        series.push(fseries(
            &[
                ("__name__", "pod_info"),
                ("pod", &pod_name),
                ("namespace", &ns_name),
                ("node", &node_name),
                ("owner", "deploy-a"),
                ("team", "core"),
            ],
            &info_pts,
        ));
    }

    // 2. Classic histogram buckets for topology-reused HistogramQuantile & HistogramFraction
    for svc in ["api", "web"] {
        let mul = if svc == "api" { 1.0 } else { 2.0 };
        for (le, cnt) in [("0.1", 10.0), ("0.5", 40.0), ("1", 90.0), ("+Inf", 100.0)] {
            let pts: Vec<(i64, f64)> = (0..steps + 5)
                .map(|s| {
                    (
                        base - 300_000 + (s as i64) * step_ms,
                        (s as f64) * cnt * mul,
                    )
                })
                .collect();
            series.push(fseries(
                &[("__name__", "lat_bucket"), ("service", svc), ("le", le)],
                &pts,
            ));
        }
    }

    // 3. Sparse ephemeral series (active on only 2 steps each) for sparse CSR & TopK tie-breaking
    for i in 0..20 {
        let inst = format!("ephem-{i:02}");
        let s0 = i % steps;
        let s1 = (i + 1) % steps;
        let mut pts = vec![
            (base + (s0 as i64) * step_ms, (i % 5 + 1) as f64),
            (base + (s1 as i64) * step_ms, (i % 5 + 2) as f64),
        ];
        pts.sort_by_key(|p| p.0);
        pts.dedup_by_key(|p| p.0);
        series.push(fseries(
            &[("__name__", "ephem_gauge"), ("instance", &inst)],
            &pts,
        ));
    }

    let db = MemDb::new(series);

    // Wide-label group_left join across full range -> single topology build!
    let (st, v) = eval_range(
        &db,
        "sum by (node) (rate(req_total[2m]) * on(pod, namespace) group_left(node, owner) pod_info)",
        base,
        end,
        step_ms,
    );
    assert_eq!(st, 200, "{v}");
    assert!(
        v.contains(r#""node":"node-0""#) && v.contains(r#""node":"node-1""#),
        "{v}"
    );

    // Topology-reused histogram_quantile + histogram_fraction over range
    let (st, v) = eval_range(
        &db,
        "histogram_quantile(0.95, sum by (service, le) (rate(lat_bucket[2m])))",
        base,
        end,
        step_ms,
    );
    assert_eq!(st, 200, "{v}");
    assert!(
        v.contains(r#""service":"api""#) && v.contains(r#""service":"web""#),
        "{v}"
    );

    let (st, v) = eval_range(
        &db,
        "histogram_fraction(0.1, 0.5, sum by (service, le) (rate(lat_bucket[2m])))",
        base,
        end,
        step_ms,
    );
    assert_eq!(st, 200, "{v}");
    assert!(v.contains(r#""0.3""#), "{v}");

    // Single-pass unified-grid Subquery over range & instant
    let (st, v) = eval_range(
        &db,
        "max_over_time(sum by (namespace) (rate(req_total[2m]))[4m:1m])",
        base,
        end,
        step_ms,
    );
    assert_eq!(st, 200, "{v}");
    assert!(v.contains(r#""namespace":"ns-0""#), "{v}");

    let (st, v) = eval_instant(
        &db,
        "avg_over_time(sum by (namespace) (rate(req_total[2m]))[5m:1m])",
        end,
    );
    assert_eq!(st, 200, "{v}");
    assert!(v.contains(r#""namespace":"ns-1""#), "{v}");

    // Streaming O(N log K) TopK / BottomK over sparse ephemeral series with ties
    let (st, v) = eval_range(&db, "topk(3, ephem_gauge)", base, end, step_ms);
    assert_eq!(st, 200, "{v}");
    assert!(v.contains(r#""resultType":"matrix""#), "{v}");

    let (st, v) = eval_instant(&db, "bottomk(2, ephem_gauge)", base + 2 * step_ms);
    assert_eq!(st, 200, "{v}");
    assert_eq!(v.matches(r#""metric":"#).count(), 2, "{v}");

    // Deduplicated label_replace (memoized by source value) & label_join + nested agg
    let (st, v) = eval_range(
        &db,
        r#"sum by (bucket) (label_replace(label_join(req_total, "joined", ":", "namespace", "pod"), "bucket", "$1", "namespace", "ns-([0-9]+)"))"#,
        base,
        end,
        step_ms,
    );
    assert_eq!(st, 200, "{v}");
    assert!(
        v.contains(r#""bucket":"0""#) && v.contains(r#""bucket":"2""#),
        "{v}"
    );

    // Nested aggregation (`avg(sum by (namespace) (rate(req_total[2m])))`)
    let (st, v) = eval_range(
        &db,
        "avg(sum by (namespace) (rate(req_total[2m])))",
        base,
        end,
        step_ms,
    );
    assert_eq!(st, 200, "{v}");
    assert_eq!(v.matches(r#""metric":"#).count(), 1, "{v}");
}

// =========================================================================
// 8. Deterministic Shrinking Property Tests (`B2`, `B4`–`B17`, `P1`–`P8`)
// =========================================================================

fn parse_prom_matrix_points(json: &str) -> BTreeMap<(String, String), String> {
    let mut out = BTreeMap::new();
    let mut rest = json;
    while let Some(mi) = rest.find(r#""metric":{"#) {
        let after_m = &rest[mi + 9..];
        let Some(me) = after_m.find('}') else { break };
        let metric = after_m[..=me].to_owned();
        rest = &after_m[me + 1..];
        if let Some(vi) = rest.find(r#""values":[["#)
            && rest[..vi].find(r#""metric":{"#).is_none()
        {
            let arr = &rest[vi + 10..];
            let Some(ae) = arr.find("]]") else { break };
            for pair in arr[..ae + 1].split("],[") {
                let p = pair.trim_matches(|c| c == '[' || c == ']');
                if let Some((ts, val)) = p.split_once(',') {
                    out.insert((metric.clone(), ts.to_owned()), val.to_owned());
                }
            }
            rest = &arr[ae + 2..];
        } else if let Some(vi) = rest.find(r#""value":["#)
            && rest[..vi].find(r#""metric":{"#).is_none()
        {
            let arr = &rest[vi + 9..];
            let Some(ae) = arr.find(']') else { break };
            if let Some((ts, val)) = arr[..ae].split_once(',') {
                out.insert((metric.clone(), ts.to_owned()), val.to_owned());
            }
            rest = &arr[ae + 1..];
        }
    }
    out
}

fn assert_range_matches_instant_ref(
    db: &MemDb,
    expr: &str,
    start: i64,
    steps: usize,
    step_ms: i64,
) {
    let end = start + ((steps - 1) as i64) * step_ms;
    let (st_r, body_r) = eval_range(db, expr, start, end, step_ms);
    let mut ref_pts = BTreeMap::new();
    let mut any_err = None;
    for s in 0..steps {
        let ts = start + (s as i64) * step_ms;
        let (st_i, body_i) = eval_instant(db, expr, ts);
        if st_i != 200 {
            any_err = Some((st_i, body_i));
            break;
        }
        for (k, v) in parse_prom_matrix_points(&body_i) {
            ref_pts.insert(k, v);
        }
    }
    if let Some((st_e, body_e)) = any_err {
        assert_eq!(st_r, st_e, "expr={expr} range={body_r} ref={body_e}");
        return;
    }
    assert_eq!(st_r, 200, "expr={expr} body={body_r}");
    let got_pts = parse_prom_matrix_points(&body_r);
    assert_eq!(
        got_pts, ref_pts,
        "0-ULP range vs 1-step parity mismatch for `{expr}`"
    );
}

#[test]
fn prop_b2_p2_canonical_key_64kib_and_batch_invariants() {
    use crate::{
        eval::pack_step_rows_auto,
        format::compare_canonical_keys,
        value::{
            canonical_drop_name, canonical_format_prom, canonical_from_labels, canonical_label,
            canonical_project, canonical_set_label,
        },
    };
    use zm_core::prop::{check, shrink_f64, shrink_u64, shrink_vec};

    // B2 + P2: >=64 KiB canonical key roundtrip, strict weak ordering, and live label_join >64 KiB.
    check(
        "b2_p2_canonical_64kib",
        24,
        |r| {
            let big_len = match r.next_usize(4) {
                0 => 65_535 + r.next_usize(512),
                1 => 65_536 + r.next_usize(4096),
                2 => 131_072 + r.next_usize(128),
                _ => r.next_usize(256),
            };
            let fill = (b'a' + (r.next_usize(26) as u8)) as char;
            let mut extra = r.label_set(4);
            let big_val = fill.to_string().repeat(big_len);
            extra.push(("payload".to_owned(), big_val));
            extra.sort_by(|a, b| a.0.cmp(&b.0));
            extra.dedup_by(|a, b| a.0 == b.0);
            (big_len, extra)
        },
        |(len, lbl)| {
            shrink_u64(*len as u64)
                .into_iter()
                .map(|l| {
                    let nl = l as usize;
                    let mut v = lbl.clone();
                    for (k, val) in &mut v {
                        if k == "payload" {
                            *val = "x".repeat(nl);
                        }
                    }
                    (nl, v)
                })
                .collect()
        },
        |(_, pairs)| {
            let labels = Labels::from_pairs(pairs.clone());
            let mut kb = Vec::new();
            canonical_from_labels(&labels, &mut kb);
            for (k, v) in pairs {
                if !v.is_empty() {
                    assert_eq!(
                        canonical_label(&kb, k),
                        v.as_str(),
                        "key={k} len={}",
                        v.len()
                    );
                }
            }
            let mut dropped = Vec::new();
            canonical_drop_name(&kb, &mut dropped);
            assert_eq!(canonical_label(&dropped, "__name__"), "");
            for (k, v) in pairs {
                if k != "__name__" && !v.is_empty() {
                    assert_eq!(canonical_label(&dropped, k), v.as_str());
                }
            }
            let mut projected = Vec::new();
            canonical_project(&kb, &["payload".to_owned()], false, false, &mut projected);
            let exp_payload = pairs
                .iter()
                .find(|(k, _)| k == "payload")
                .map_or("", |(_, v)| v.as_str());
            assert_eq!(canonical_label(&projected, "payload"), exp_payload);
            let mut updated = Vec::new();
            let big_new = "z".repeat(66_000);
            canonical_set_label(&kb, "big2", &big_new, &mut updated);
            assert_eq!(canonical_label(&updated, "big2").len(), 66_000);
            assert_eq!(compare_canonical_keys(&kb, &kb), std::cmp::Ordering::Equal);
            let o1 = compare_canonical_keys(&kb, &updated);
            let o2 = compare_canonical_keys(&updated, &kb);
            assert_eq!(o1.reverse(), o2);
            let prom = canonical_format_prom(&kb);
            assert!(prom.starts_with('{') && prom.ends_with('}'));
            true
        },
    );

    // Live PromQL label_join producing > 64 KiB label value must succeed without panic/truncation.
    let now = 1_704_067_200_000i64;
    let half = "a".repeat(35_000);
    let db = MemDb::new(vec![fseries(
        &[("__name__", "bigm"), ("x", &half), ("y", &half)],
        &[(now, 7.0)],
    )]);
    let (st, body) = eval_instant(&db, r#"label_join(bigm, "joined", "-", "x", "y")"#, now);
    assert_eq!(st, 200, "B2 label_join >64KiB failed: {body}");
    assert!(body.contains(&format!("{half}-{half}")));

    // P2: Dense / Sparse BatchValues packing preserves exact values, counts, and all_safe_finite.
    check(
        "p2_batch_values_invariants",
        64,
        |r| {
            let steps = 1 + r.next_usize(12);
            let n_series = r.next_usize(8);
            let rows: Vec<Vec<(u32, f64)>> = (0..n_series)
                .map(|_| {
                    let mut row = Vec::new();
                    for s in 0..steps {
                        if r.bool() {
                            row.push((s as u32, r.edge_f64()));
                        }
                    }
                    row
                })
                .collect();
            (steps, rows)
        },
        |(steps, rows)| {
            shrink_vec(rows, |row| {
                shrink_vec(row, |&(s, v)| {
                    shrink_f64(v).into_iter().map(|nv| (s, nv)).collect()
                })
            })
            .into_iter()
            .map(|nr| (*steps, nr))
            .collect()
        },
        |(steps, rows)| {
            let (bv, safe) = pack_step_rows_auto(*steps, rows);
            let expected_pts: usize = rows.iter().map(Vec::len).sum();
            assert_eq!(bv.total_points(), expected_pts);
            let expected_safe = rows
                .iter()
                .flatten()
                .all(|(_, v)| v.is_finite() && v.abs() < 1e290);
            assert_eq!(safe, expected_safe);
            for (si, row) in rows.iter().enumerate() {
                let mut seen = Vec::new();
                bv.for_each_present(si, |s, v| seen.push((s, v)));
                assert_eq!(seen.len(), row.len());
                for (&(es, ev), &(gs, gv)) in row.iter().zip(&seen) {
                    assert_eq!(es, gs);
                    assert_eq!(ev.to_bits(), gv.to_bits());
                    assert_eq!(
                        bv.value_at(si, es as usize).map(f64::to_bits),
                        Some(ev.to_bits())
                    );
                }
            }
            true
        },
    );
}

#[test]
fn prop_b4_b13_p6_p8_at_bounds_subquery_align_and_parser() {
    use crate::eval::align_subquery_start;
    use zm_core::prop::{check, shrink_i64, shrink_u64};

    // B4 + P8: Out-of-range `@` timestamps rejected; align_subquery_start never wraps or panics.
    check(
        "b4_p8_at_and_subquery_align",
        128,
        |r| {
            let start = r.edge_i64();
            let step = match r.next_usize(4) {
                0 => 1,
                1 => r.range_i64(1, 60_000),
                2 => r.edge_i64(),
                _ => i64::MAX / 2,
            };
            let oob_secs = match r.next_usize(3) {
                0 => 9_223_372_036_854_776.0 + (r.next_usize(10_000) as f64),
                1 => -9_223_372_036_854_776.0 - (r.next_usize(10_000) as f64),
                _ => 1e20 * if r.bool() { 1.0 } else { -1.0 },
            };
            (start, step, oob_secs)
        },
        |(s, st, oob)| {
            shrink_i64(*s)
                .into_iter()
                .map(|ns| (ns, *st, *oob))
                .collect()
        },
        |(start, step, oob_secs)| {
            let q = format!("up @ {oob_secs}");
            assert!(parse_expr(&q).is_err(), "B4 failed to reject OOB @: {q}");
            let aligned = align_subquery_start(*start, *step);
            if *step <= 0 {
                assert!(aligned.is_none());
            } else if let Some(a) = aligned {
                assert!(a > *start, "aligned={a} <= start={start}");
                assert_eq!(a.rem_euclid(*step), 0);
                assert!(i128::from(a) - i128::from(*start) <= i128::from(*step));
            }
            true
        },
    );

    // Extreme `@` exact 2^63 boundary & subquery near i64::MAX / i64::MIN must never wrap or hang.
    assert!(
        parse_expr("up @ 9223372036854775.808").is_err(),
        "B4 exact +2^63 ms boundary must be rejected"
    );
    assert!(
        parse_expr("up @ -9223372036854775.808").is_ok(),
        "B4 exact -2^63 ms (i64::MIN) boundary must be accepted"
    );
    let db = MemDb::new(vec![fseries(
        &[("__name__", "up")],
        &[(1_704_067_200_000, 1.0)],
    )]);
    for expr in [
        "up[1ms:1m] @ 9223372036854775",
        "up[1ms:1m] @ -9223372036854775",
        "max_over_time(up[1m:1m] @ 9223372036854775)",
    ] {
        let (st, _) = eval_instant(&db, expr, 1_704_067_200_000);
        assert!(matches!(st, 200 | 400 | 422), "expr={expr} st={st}");
    }

    // B13 + P6: Parser rejects duplicate non-zero offsets, scalar non-empty matching/group_left(lbl),
    // and deep ASTs beyond recursion cap while preserving Prometheus 3.17.0 parity.
    check(
        "b13_p6_parser_modifiers_and_depth",
        64,
        |r| {
            let d1 = 1 + r.next_usize(300);
            let d2 = 1 + r.next_usize(300);
            let lbl = format!("l{}", r.next_usize(16));
            let depth = 130 + r.next_usize(40);
            (d1, d2, lbl, depth)
        },
        |(d1, d2, lbl, depth)| {
            shrink_u64(*depth as u64)
                .into_iter()
                .filter(|&d| d >= 130)
                .map(|d| (*d1, *d2, lbl.clone(), d as usize))
                .collect()
        },
        |(d1, d2, lbl, depth)| {
            assert!(parse_expr(&format!("m offset {d1}s offset {d2}s")).is_err());
            assert!(parse_expr(&format!("m[5m] offset {d1}s offset {d2}s")).is_err());
            assert!(parse_expr(&format!("1 + on({lbl}) m")).is_err());
            assert!(parse_expr(&format!("1 + ignoring({lbl}) m")).is_err());
            assert!(parse_expr(&format!("1 + on() group_left({lbl}) m")).is_err());
            assert!(parse_expr(&format!("m + on() group_right({lbl}) 1")).is_err());
            // Upstream Prometheus 3.17.0 parity: empty `on()`/`ignoring()` on scalar ops & `offset 0 offset X` allowed.
            assert!(parse_expr("1 + on() m").is_ok());
            assert!(parse_expr("m offset 0 offset 1m").is_ok());
            let deep = format!("{}1{}", "(".repeat(*depth), ")".repeat(*depth));
            assert!(
                parse_expr(&deep).is_err(),
                "P6 AST depth {depth} should fail"
            );
            true
        },
    );
}

#[test]
fn prop_b5_p4_join_empty_many_dups_and_partition_parity() {
    use zm_core::prop::{check, shrink_f64, shrink_vec};

    let base = 1_704_067_200_000i64;
    let step_ms = 60_000i64;

    // B5: Duplicate series on `one` side MUST return 422 even when `many` side is empty!
    check(
        "b5_empty_many_side_dup_rejection",
        32,
        |r| {
            let group_val = format!("g{}", r.next_usize(8));
            let n_dups = 2 + r.next_usize(3);
            let card = *r.choose(&["group_left()", "group_right()", ""]);
            (group_val, n_dups, card)
        },
        |(g, n, c)| {
            if *n > 2 {
                vec![(g.clone(), 2, *c)]
            } else {
                vec![]
            }
        },
        |(g, n_dups, card)| {
            let mut series = Vec::new();
            let one_name = if *card == "group_right()" {
                "lhs_one"
            } else {
                "rhs_one"
            };
            for i in 0..*n_dups {
                series.push(fseries(
                    &[("__name__", one_name), ("k", g), ("dup", &format!("d{i}"))],
                    &[(base, (i + 1) as f64), (base + step_ms, (i + 2) as f64)],
                ));
            }
            let db = MemDb::new(series);
            let expr = if *card == "group_right()" {
                "lhs_one + on(k) group_right() empty_many"
            } else if *card == "group_left()" {
                "empty_many + on(k) group_left() rhs_one"
            } else {
                "empty_many + on(k) rhs_one"
            };
            let (st_i, body_i) = eval_instant(&db, expr, base);
            assert_eq!(st_i, 422, "B5 instant failed: expr={expr} body={body_i}");
            assert!(body_i.contains("found duplicate series"), "{body_i}");
            let (st_r, body_r) = eval_range(&db, expr, base, base + step_ms, step_ms);
            assert_eq!(st_r, 422, "B5 range failed: expr={expr} body={body_r}");
            true
        },
    );

    // P4: Partitioned join (unique fast path + colliding general path) & set ops match 1-step reference 0-ULP.
    check(
        "p4_partitioned_join_and_set_ops_parity",
        32,
        |r| {
            let steps = 2 + r.next_usize(4);
            let n_unique = 2 + r.next_usize(8);
            let vals: Vec<(f64, f64)> = (0..n_unique)
                .map(|_| {
                    let a = (r.range_i64(-50, 50) as f64) * 0.5;
                    let b = (r.range_i64(-50, 50) as f64) * 0.5;
                    (a, b)
                })
                .collect();
            let op = *r.choose(&["+", "*", ">", "> bool", "and", "or", "unless"]);
            (steps, vals, op)
        },
        |(steps, vals, op)| {
            let mut out: Vec<_> = shrink_vec(vals, |&(a, b)| {
                shrink_f64(a)
                    .into_iter()
                    .map(|na| (na, b))
                    .chain(shrink_f64(b).into_iter().map(|nb| (a, nb)))
                    .collect()
            })
            .into_iter()
            .filter(|v| !v.is_empty())
            .map(|v| (*steps, v, *op))
            .collect();
            if *steps > 2 {
                out.push((2, vals.clone(), *op));
            }
            out
        },
        |(steps, vals, op)| {
            let mut series = Vec::new();
            for (i, &(lv, rv)) in vals.iter().enumerate() {
                let k = format!("k{i}");
                let lpts: Vec<_> = (0..*steps)
                    .map(|s| (base + (s as i64) * step_ms, lv + s as f64))
                    .collect();
                let rpts: Vec<_> = (0..*steps)
                    .filter(|s| s % 2 == 0 || i % 2 == 0)
                    .map(|s| (base + (s as i64) * step_ms, rv + s as f64))
                    .collect();
                series.push(fseries(&[("__name__", "jl"), ("k", &k)], &lpts));
                series.push(fseries(&[("__name__", "jr"), ("k", &k)], &rpts));
            }
            // Add one disjoint-step duplicate group (spaced > 5m lookback) to exercise the unique/general split path with 200 OK!
            let far_step = 600_000i64;
            series.push(fseries(
                &[("__name__", "jl"), ("k", "split"), ("d", "0")],
                &[(base, 5.0)],
            ));
            series.push(fseries(
                &[("__name__", "jl"), ("k", "split"), ("d", "1")],
                &[(base + far_step, 9.0)],
            ));
            series.push(fseries(
                &[("__name__", "jr"), ("k", "split")],
                &[(base, 2.0), (base + far_step, 3.0)],
            ));
            let db = MemDb::new(series);
            let expr = if matches!(*op, "and" | "or" | "unless") {
                format!("jl {op} on(k) jr")
            } else {
                format!("jl {op} on(k) group_left() jr")
            };
            assert_range_matches_instant_ref(&db, &expr, base, *steps, step_ms);
            // Also verify exact 200 OK parity across the disjoint >5m-spaced step boundary:
            assert_range_matches_instant_ref(&db, &expr, base, 2, far_step);
            true
        },
    );
}

#[test]
fn prop_b6_b7_b8_p1_topk_err_scalar_mixed_neg_zero_and_soaref_parity() {
    use zm_core::prop::{check, shrink_f64, shrink_u64, shrink_vec};

    let base = 1_704_067_200_000i64;
    let step_ms = 60_000i64;

    // B6: topk/bottomk with k <= 0 evaluates child first and propagates child errors.
    check(
        "b6_topk_zero_propagates_child_error",
        24,
        |r| {
            let op = if r.bool() { "topk" } else { "bottomk" };
            let k = *r.choose(&["0", "-1", "-5", "NaN", "-Inf"]);
            (op, k)
        },
        |(op, k)| {
            let mut out = Vec::new();
            if *op != "topk" {
                out.push(("topk", *k));
            }
            if *k != "0" {
                out.push((*op, "0"));
            }
            out
        },
        |(op, k)| {
            let db = MemDb::new(vec![
                fseries(&[("__name__", "a"), ("g", "1")], &[(base, 1.0)]),
                fseries(&[("__name__", "b"), ("g", "1"), ("x", "1")], &[(base, 2.0)]),
                fseries(&[("__name__", "b"), ("g", "1"), ("x", "2")], &[(base, 3.0)]),
            ]);
            let expr = format!("{op}({k}, a + on(g) b)");
            let (st_i, _) = eval_instant(&db, &expr, base);
            let (st_r, _) = eval_range(&db, &expr, base, base + step_ms, step_ms);
            assert_eq!(st_i, 422, "B6 instant: {expr}");
            assert_eq!(st_r, 422, "B6 range: {expr}");
            true
        },
    );

    // B7: scalar() counts BOTH float and native histogram samples (1 float + >=1 hist => NaN).
    check(
        "b7_scalar_counts_floats_and_hists",
        24,
        |r| {
            (
                r.next_usize(3),
                r.next_usize(3),
                r.range_i64(-100, 100) as f64,
            )
        },
        |(nf, nh, fval)| {
            let mut out = Vec::new();
            for n in shrink_u64(*nf as u64) {
                out.push((n as usize, *nh, *fval));
            }
            for h in shrink_u64(*nh as u64) {
                out.push((*nf, h as usize, *fval));
            }
            for fv in shrink_f64(*fval) {
                out.push((*nf, *nh, fv));
            }
            out
        },
        |(nf, nh, fval)| {
            let mut series = Vec::new();
            for i in 0..*nf {
                series.push(fseries(
                    &[("__name__", "mix"), ("k", &format!("f{i}"))],
                    &[(base, *fval + i as f64)],
                ));
            }
            for i in 0..*nh {
                let h = make_exp_hist(
                    3.0,
                    6.0,
                    0,
                    0.001,
                    1.0,
                    vec![BucketSpan {
                        offset: 0,
                        length: 1,
                    }],
                    vec![2.0],
                    CounterResetHint::GaugeType,
                );
                series.push(SelectedSeries {
                    metric: lbls(&[("__name__", "mix"), ("k", &format!("h{i}"))]),
                    floats: Vec::new(),
                    histograms: vec![HPoint::at(base, h)],
                });
            }
            let db = MemDb::new(series);
            let (st, body) = eval_instant(&db, "scalar(mix)", base);
            assert_eq!(st, 200, "{body}");
            // Upstream Prometheus 3.17.0 `funcScalar` (`promql/functions.go:1407-1429`, `functions.test:2434`):
            // ignores native histograms (`s.H != nil`), returning the single float iff `nf == 1`, else NaN.
            if *nf == 1 {
                assert!(
                    !body.contains(r#""NaN""#),
                    "expected float scalar for nf=1 nh={nh}, got {body}"
                );
            } else {
                assert!(
                    body.contains(r#""NaN""#),
                    "B7 expected NaN for nf={nf} nh={nh}, got {body}"
                );
            }
            true
        },
    );

    // B8: -0.0 == +0.0 in sort, sort_desc, topk, bottomk (tie-breaking strictly by label order!).
    check(
        "b8_neg_zero_sort_and_topk_tiebreak",
        24,
        |r| {
            let n = 2 + r.next_usize(5);
            let signs: Vec<bool> = (0..n).map(|_| r.bool()).collect();
            signs
        },
        |v| {
            shrink_vec(v, |&b| if b { vec![false] } else { vec![] })
                .into_iter()
                .filter(|x| x.len() >= 2)
                .collect()
        },
        |signs| {
            let series: Vec<_> = signs
                .iter()
                .enumerate()
                .map(|(i, &neg)| {
                    fseries(
                        &[("__name__", "z"), ("k", &format!("k{i:02}"))],
                        &[(base, if neg { -0.0 } else { 0.0 })],
                    )
                })
                .collect();
            let db = MemDb::new(series);
            for expr in ["sort(z)", "sort_desc(z)"] {
                let (st, body) = eval_instant(&db, expr, base);
                assert_eq!(st, 200, "{body}");
                let pos0 = body.find(r#""k":"k00""#).unwrap();
                let pos1 = body.find(r#""k":"k01""#).unwrap();
                assert!(
                    pos0 < pos1,
                    "B8 {expr} broke label tiebreak on ±0.0: {body}"
                );
            }
            for expr in ["topk(1, z)", "bottomk(1, z)"] {
                let (st, body) = eval_instant(&db, expr, base);
                assert_eq!(st, 200, "{body}");
                assert!(
                    body.contains(r#""k":"k00""#),
                    "B8 {expr} must pick k00: {body}"
                );
            }
            true
        },
    );

    // P1: Range SoA SeriesBatch vs 1-step instant 0-ULP parity across Cliff 1/2/3/7 expressions!
    check(
        "p1_soa_range_vs_instant_parity",
        20,
        |r| {
            let n_series = 2 + r.next_usize(4);
            let steps = 3 + r.next_usize(4);
            let data: Vec<Vec<f64>> = (0..n_series)
                .map(|_| {
                    let mut acc = 10.0;
                    (0..steps + 8)
                        .map(|_| {
                            acc += (r.next_usize(20) as f64) * 0.5;
                            acc
                        })
                        .collect()
                })
                .collect();
            (steps, data)
        },
        |(steps, data)| {
            let mut out: Vec<_> = shrink_vec(data, |row| {
                shrink_vec(row, |&x| shrink_f64(x))
                    .into_iter()
                    .filter(|nr| nr.len() == row.len())
                    .collect()
            })
            .into_iter()
            .filter(|d| d.len() >= 2)
            .map(|d| (*steps, d))
            .collect();
            if *steps > 3 {
                out.push((3, data.clone()));
            }
            out
        },
        |(steps, data)| {
            let mut series = Vec::new();
            for (i, vals) in data.iter().enumerate() {
                let pts: Vec<_> = vals
                    .iter()
                    .enumerate()
                    .map(|(j, &v)| (base - 360_000 + (j as i64) * 60_000, v))
                    .collect();
                series.push(fseries(
                    &[
                        ("__name__", "p1_total"),
                        ("svc", &format!("s{}", i % 2)),
                        ("i", &format!("{i}")),
                    ],
                    &pts,
                ));
            }
            series.push(fseries(
                &[("__name__", "tiny"), ("svc", "s0")],
                &(0..*steps)
                    .map(|s| (base + (s as i64) * step_ms, 1.0))
                    .collect::<Vec<_>>(),
            ));
            let db = MemDb::new(series);
            for expr in [
                "sum by (svc) (rate(p1_total[3m])) + on(svc) group_left() (0 * timestamp(tiny))",
                "quantile(scalar(vector(0.75)), rate(p1_total[3m]))",
                r#"count_values by (svc) ("v", p1_total)"#,
                "p1_total smoothed",
                "predict_linear(p1_total[3m] offset 2m, 60)",
                "max_over_time(sum by (svc) (p1_total)[3m:1m])",
            ] {
                assert_range_matches_instant_ref(&db, expr, base, *steps, step_ms);
            }
            true
        },
    );
}

#[test]
fn prop_b9_b10_b11_b12_p5_histogram_quantile_dos_and_stdvar() {
    use crate::histogram::{QuantileNanInfo, classic_bucket_quantile};
    use std::time::Instant;
    use zm_core::prop::{check, shrink_f64, shrink_i64, shrink_u64};

    // B9: NHCB quantile(q):
    // 1. q < 0 / q > 1 returns -Inf/+Inf with QuantileNanInfo::None even with NaN observations.
    // 2. For q in (0, 1) with NaN observations where cnt < rank, returns (NaN, NanResult)
    //    even when the last bucket has upper == +Inf or lower == -Inf (must NOT early-return before cnt < rank!).
    // 3. When q lands in the +Inf bucket while total buckets < count (NaN skew), returns (b.lower, NanSkew).
    check(
        "b9_nhcb_quantile_inf_and_nan_rank",
        32,
        |r| {
            let neg = r.bool();
            let q_oob = if neg {
                -(0.01 + (r.next_usize(100) as f64) * 0.1)
            } else {
                1.01 + (r.next_usize(100) as f64) * 0.1
            };
            (neg, q_oob, 1.0 + (r.next_usize(50) as f64))
        },
        |(neg, q, c)| {
            shrink_f64(*q)
                .into_iter()
                .filter(|nq| (*nq < 0.0 && *neg) || (*nq > 1.0 && !*neg))
                .map(|nq| (*neg, nq, *c))
                .collect()
        },
        |(neg, q_oob, cnt)| {
            let h = FloatHistogram {
                count: *cnt + 1.0 + 10.0, // 10 NaN observations beyond buckets
                sum: f64::NAN,
                schema: -53,
                zero_threshold: 0.0,
                zero_count: 0.0,
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 2,
                }],
                positive_buckets: vec![*cnt, 1.0],
                negative_spans: Vec::new(),
                negative_buckets: Vec::new(),
                custom_values: vec![1.0],
                counter_reset_hint: CounterResetHint::GaugeType,
            };
            let (v, info) = h.quantile(*q_oob);
            assert_eq!(
                info,
                QuantileNanInfo::None,
                "B9 unexpected nan_info for oob q={q_oob}"
            );
            assert_eq!(
                v,
                if *neg {
                    f64::NEG_INFINITY
                } else {
                    f64::INFINITY
                }
            );
            // Rank past all finite+Inf buckets (cnt = *cnt + 1 < rank): must be (NaN, NanResult), NOT (1.0, None)!
            let q_past = ((*cnt + 5.0) / h.count).min(0.99);
            let (vp, ip) = h.quantile(q_past);
            assert!(
                vp.is_nan() && ip == QuantileNanInfo::NanResult,
                "B9 NHCB +Inf bucket returned early before cnt < rank: ({vp}, {ip:?})"
            );
            // Rank inside +Inf bucket with NaN skew: must return (1.0, NanSkew)!
            let q_in_inf = (*cnt + 0.5) / h.count;
            let (vi, ii) = h.quantile(q_in_inf);
            assert_eq!(
                (vi, ii),
                (1.0, QuantileNanInfo::NanSkew),
                "B9 NHCB +Inf bucket lost NanSkew"
            );
            // Single (-Inf, -1.0] bucket with cnt < rank: must also be (NaN, NanResult)!
            let h_neg_inf = FloatHistogram {
                count: 10.0,
                sum: f64::NAN,
                schema: -53,
                zero_threshold: 0.0,
                zero_count: 0.0,
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 1,
                }],
                positive_buckets: vec![1.0],
                negative_spans: Vec::new(),
                negative_buckets: Vec::new(),
                custom_values: vec![-1.0],
                counter_reset_hint: CounterResetHint::GaugeType,
            };
            let (vn, ineg) = h_neg_inf.quantile(0.5);
            assert!(
                vn.is_nan() && ineg == QuantileNanInfo::NanResult,
                "B9 NHCB -Inf bucket returned early before cnt < rank: ({vn}, {ineg:?})"
            );
            true
        },
    );

    // B10: classic_bucket_quantile with +Inf = NaN (incl. le <= 0 or zero-count first bucket) or interior NaN must return NaN.
    check(
        "b10_classic_quantile_nan_inf_bucket",
        32,
        |r| {
            let q = (r.next_usize(101) as f64) / 100.0;
            let b1 = 1.0 + (r.next_usize(50) as f64);
            let b2 = b1 + (r.next_usize(50) as f64);
            (q, b1, b2)
        },
        |(q, b1, b2)| {
            shrink_f64(*q)
                .into_iter()
                .filter(|nq| (0.0..=1.0).contains(nq))
                .map(|nq| (nq, *b1, *b2))
                .chain(
                    shrink_f64(*b1)
                        .into_iter()
                        .filter(|&nb| nb >= 1.0 && nb <= *b2)
                        .map(|nb| (*q, nb, *b2)),
                )
                .collect()
        },
        |(q, b1, b2)| {
            for mut buckets in [
                vec![(0.1, *b1), (0.5, *b2), (f64::INFINITY, f64::NAN)],
                vec![(-0.5, *b1), (0.5, *b2), (f64::INFINITY, f64::NAN)],
                vec![(0.1, 0.0), (0.5, *b2), (f64::INFINITY, f64::NAN)],
                vec![(0.1, f64::NAN), (0.5, *b2), (f64::INFINITY, *b2 + 5.0)],
            ] {
                let (v, _) = classic_bucket_quantile(*q, &mut buckets);
                assert!(
                    v.is_nan(),
                    "B10 expected NaN when classic bucket is NaN, got {v} for q={q}"
                );
            }
            true
        },
    );

    // B11: u32::MAX span length DoS must complete in < 50ms without panic/OOM/hang, and proto validator rejects overflow.
    check(
        "b11_histogram_span_dos_bounded",
        16,
        |r| {
            let huge_len = u32::MAX - (r.next_usize(100) as u32);
            let off = *r.choose(&[0i32, 1, -1, i32::MAX / 2, i32::MIN / 2]);
            (huge_len, off)
        },
        |(huge_len, off)| {
            shrink_u64(*huge_len as u64)
                .into_iter()
                .filter(|&l| l >= 1_000_000)
                .map(|l| (l as u32, *off))
                .chain(
                    shrink_i64(*off as i64)
                        .into_iter()
                        .map(|o| (*huge_len, o as i32)),
                )
                .collect()
        },
        |(huge_len, off)| {
            let t0 = Instant::now();
            let mut h1 = FloatHistogram {
                count: 1.0,
                sum: 1.0,
                schema: -53,
                zero_threshold: 0.0,
                zero_count: 0.0,
                positive_spans: vec![BucketSpan {
                    offset: *off,
                    length: *huge_len,
                }],
                positive_buckets: vec![1.0],
                negative_spans: Vec::new(),
                negative_buckets: Vec::new(),
                custom_values: vec![1.0, 2.0],
                counter_reset_hint: CounterResetHint::NotCounterReset,
            };
            let h2 = h1.clone();
            let _ = h1.detect_reset(&h2);
            let _ = h1.add(&h2);
            let _ = h1.quantile(0.5);
            let _ = h1.stdvar();
            assert!(
                t0.elapsed().as_millis() < 200,
                "B11 DoS hang detected: {:?}",
                t0.elapsed()
            );
            // Protobuf with span length = u32::MAX or length != buckets must fail cleanly in `check_spans`,
            // while a matching valid PbHistogram decodes cleanly!
            use crate::histogram::{PbCount, PbHistogram, PbSpan};
            use prost::Message;
            let mk_raw = |len: u32| {
                PbHistogram {
                    count: Some(PbCount::Float(1.0)),
                    schema: 0,
                    positive_spans: vec![PbSpan {
                        offset: 0,
                        length: len,
                    }],
                    positive_counts: vec![1.0],
                    ..Default::default()
                }
                .encode_to_vec()
            };
            assert!(
                FloatHistogram::from_proto_bytes(&mk_raw(1)).is_ok(),
                "valid PbHistogram must decode"
            );
            assert!(
                FloatHistogram::from_proto_bytes(&mk_raw(*huge_len)).is_err(),
                "B11 must reject u32::MAX proto span overflow"
            );
            assert!(
                FloatHistogram::from_proto_bytes(&mk_raw(10)).is_err(),
                "B11 must reject proto span/bucket count mismatch"
            );
            true
        },
    );

    // B12: stdvar on 2^514..2^620 exponential bounds (where upper*lower overflows f64::MAX) and custom ±Inf bounds.
    check(
        "b12_stdvar_large_exp_and_custom_inf",
        32,
        |r| {
            let schema = r.range_i64(-2, 4) as i32;
            let exp_pow = 520 + r.next_usize(100) as i32;
            let idx = if schema >= 0 {
                exp_pow << schema
            } else {
                exp_pow >> (-schema)
            };
            let c0 = 1.0 + (r.next_usize(10) as f64);
            let c1 = 1.0 + (r.next_usize(10) as f64);
            (schema, idx, c0, c1)
        },
        |(s, i, c0, c1)| {
            shrink_f64(*c0)
                .into_iter()
                .filter(|&x| x >= 1.0)
                .map(|x| (*s, *i, x, *c1))
                .collect()
        },
        |(schema, idx, c0, c1)| {
            let lo = crate::histogram::exp_bound(*idx - 1, *schema);
            let hi = crate::histogram::exp_bound(*idx, *schema);
            assert!(
                (lo * hi).is_infinite(),
                "test must exercise upper*lower overflow"
            );
            let mid = lo.sqrt() * hi.sqrt();
            let c_pow2 = (1u32 << ((*c0 as u32) & 3)) as f64;
            let h1 = make_exp_hist(
                c_pow2,
                mid * c_pow2,
                *schema,
                0.001,
                0.0,
                vec![BucketSpan {
                    offset: *idx,
                    length: 1,
                }],
                vec![c_pow2],
                CounterResetHint::GaugeType,
            );
            let sv1 = h1.stdvar();
            assert!(
                sv1.is_finite() && sv1 >= 0.0,
                "B12 2^600 single-bucket stdvar failed: {sv1}"
            );
            // Two adjacent schema=4 buckets near 2^514: upper*lower > f64::MAX, true stdvar is finite > 0!
            let idx2 = 514 << 4;
            let lo0 = crate::histogram::exp_bound(idx2 - 1, 4);
            let hi0 = crate::histogram::exp_bound(idx2, 4);
            let hi1 = crate::histogram::exp_bound(idx2 + 1, 4);
            let m0 = lo0 * (hi0 / lo0).sqrt();
            let m1 = hi0 * (hi1 / hi0).sqrt();
            let h2 = make_exp_hist(
                *c0 + *c1,
                m0 * *c0 + m1 * *c1,
                4,
                0.001,
                0.0,
                vec![BucketSpan {
                    offset: idx2,
                    length: 2,
                }],
                vec![*c0, *c1],
                CounterResetHint::GaugeType,
            );
            let sv2 = h2.stdvar();
            assert!(
                sv2.is_finite() && sv2 > 0.0,
                "B12 2^514 two-bucket stdvar failed: {sv2}"
            );
            let hc = FloatHistogram {
                count: 4.0,
                sum: 10.0,
                schema: -53,
                zero_threshold: 0.0,
                zero_count: 0.0,
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_buckets: vec![1.0, 2.0, 1.0],
                negative_spans: Vec::new(),
                negative_buckets: Vec::new(),
                custom_values: vec![f64::NEG_INFINITY, 2.5, f64::INFINITY],
                counter_reset_hint: CounterResetHint::GaugeType,
            };
            let sv_c = hc.stdvar();
            assert!(
                sv_c.is_finite() && sv_c >= 0.0,
                "B12 custom ±Inf stdvar failed: {sv_c}"
            );
            true
        },
    );
}

#[test]
fn prop_b14_b16_p3_hist_accumulator_kahan_and_warning_order() {
    use crate::histogram::HistAccumulator;
    use zm_core::prop::{check, shrink_f64};

    // B14 + P3: HistAccumulator preserves Kahan compensation across downscale merge, widen into zero, and custom reconcile merge.
    check(
        "b14_p3_hist_accumulator_kahan",
        32,
        |r| {
            let big = 1e16;
            // Odd integer 1..=9 guarantees non-zero Kahan rounding error when added to 1e16 (1 ULP = 2.0)!
            let tiny = (1 + 2 * r.next_usize(5)) as f64;
            let mode = r.next_usize(3);
            (big, tiny, mode)
        },
        |(big, tiny, mode)| {
            let mut out: Vec<_> = shrink_f64(*tiny)
                .into_iter()
                .filter(|&t| t >= 1.0 && (t as u64) % 2 == 1)
                .map(|t| (*big, t, *mode))
                .collect();
            if *mode > 0 {
                out.push((*big, *tiny, 0));
            }
            out
        },
        |(big, tiny, mode)| {
            match *mode {
                0 => {
                    // Custom reconcile merge: bucket 1 (`(1, 2]`) merges into bucket 0 (`(-Inf, 2]`).
                    let mk = |vals: Vec<f64>, b: Vec<f64>| FloatHistogram {
                        count: b.iter().sum(),
                        sum: b.iter().sum(),
                        schema: -53,
                        zero_threshold: 0.0,
                        zero_count: 0.0,
                        positive_spans: vec![BucketSpan {
                            offset: 0,
                            length: b.len() as u32,
                        }],
                        positive_buckets: b,
                        negative_spans: Vec::new(),
                        negative_buckets: Vec::new(),
                        custom_values: vals,
                        counter_reset_hint: CounterResetHint::GaugeType,
                    };
                    let mut acc = HistAccumulator::new(mk(vec![1.0, 2.0], vec![1.0, *big]), false);
                    acc.add(&mk(vec![1.0, 2.0], vec![0.0, *tiny])).unwrap();
                    acc.add(&mk(vec![2.0], vec![-*big])).unwrap();
                    let res = acc.finish();
                    assert_eq!(
                        res.positive_buckets[0],
                        1.0 + *tiny,
                        "B14 custom reconcile merge lost Kahan comp"
                    );
                }
                1 => {
                    // Downscale merge: schema=2 buckets idx=1 and idx=2 merge into schema=0 idx=1!
                    let h_hi1 = make_exp_hist(
                        1.0 + *big,
                        1.0 + *big,
                        2,
                        0.001,
                        0.0,
                        vec![BucketSpan {
                            offset: 1,
                            length: 2,
                        }],
                        vec![1.0, *big],
                        CounterResetHint::GaugeType,
                    );
                    let h_hi2 = make_exp_hist(
                        *tiny,
                        *tiny,
                        2,
                        0.001,
                        0.0,
                        vec![BucketSpan {
                            offset: 1,
                            length: 2,
                        }],
                        vec![0.0, *tiny],
                        CounterResetHint::GaugeType,
                    );
                    let h_lo = make_exp_hist(
                        -*big,
                        -*big,
                        0,
                        0.001,
                        0.0,
                        vec![BucketSpan {
                            offset: 1,
                            length: 1,
                        }],
                        vec![-*big],
                        CounterResetHint::GaugeType,
                    );
                    let mut acc = HistAccumulator::new(h_hi1, false);
                    acc.add(&h_hi2).unwrap();
                    acc.add(&h_lo).unwrap();
                    let res = acc.finish();
                    assert_eq!(
                        res.positive_buckets[0],
                        1.0 + *tiny,
                        "B14 downscale merge lost Kahan comp"
                    );
                }
                _ => {
                    // Widen into zero bucket: idx=1 `(1, 2]` moves into zero_count when zero_threshold widens to 4.0!
                    let h1 = make_exp_hist(
                        *big,
                        *big,
                        0,
                        0.001,
                        0.0,
                        vec![BucketSpan {
                            offset: 1,
                            length: 1,
                        }],
                        vec![*big],
                        CounterResetHint::GaugeType,
                    );
                    let h2 = make_exp_hist(
                        *tiny,
                        *tiny,
                        0,
                        0.001,
                        0.0,
                        vec![BucketSpan {
                            offset: 1,
                            length: 1,
                        }],
                        vec![*tiny],
                        CounterResetHint::GaugeType,
                    );
                    let h3 = make_exp_hist(
                        -*big,
                        -*big,
                        0,
                        4.0,
                        -*big,
                        Vec::new(),
                        Vec::new(),
                        CounterResetHint::GaugeType,
                    );
                    let mut acc = HistAccumulator::new(h1, false);
                    acc.add(&h2).unwrap();
                    acc.add(&h3).unwrap();
                    let res = acc.finish();
                    assert_eq!(
                        res.zero_count, *tiny,
                        "B14 widen into zero_count lost Kahan comp"
                    );
                }
            }
            true
        },
    );

    // B16 + P3: Schema-mismatch warning is preserved regardless of float-vs-hist arrival order!
    let now = 1_704_067_200_000i64;
    let exp_h = make_exp_hist(
        2.0,
        4.0,
        0,
        0.001,
        0.0,
        vec![BucketSpan {
            offset: 0,
            length: 1,
        }],
        vec![2.0],
        CounterResetHint::GaugeType,
    );
    let cust_h = FloatHistogram {
        count: 2.0,
        sum: 4.0,
        schema: -53,
        zero_threshold: 0.0,
        zero_count: 0.0,
        positive_spans: vec![BucketSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![2.0],
        negative_spans: Vec::new(),
        negative_buckets: Vec::new(),
        custom_values: vec![1.0],
        counter_reset_hint: CounterResetHint::GaugeType,
    };
    let s_float = fseries(&[("__name__", "mixw"), ("k", "f")], &[(now, 1.0)]);
    let s_exp = SelectedSeries {
        metric: lbls(&[("__name__", "mixw"), ("k", "e")]),
        floats: Vec::new(),
        histograms: vec![HPoint::at(now, exp_h)],
    };
    let s_cust = SelectedSeries {
        metric: lbls(&[("__name__", "mixw"), ("k", "c")]),
        floats: Vec::new(),
        histograms: vec![HPoint::at(now, cust_h)],
    };
    let perms = [
        vec![s_float.clone(), s_exp.clone(), s_cust.clone()],
        vec![s_exp.clone(), s_cust.clone(), s_float.clone()],
        vec![s_cust, s_float, s_exp],
    ];
    for p in perms {
        let db = MemDb::new(p);
        let (st, body) = eval_instant(&db, "sum(mixw)", now);
        assert_eq!(st, 200, "{body}");
        assert!(
            body.contains("mix of histograms and floats"),
            "B16 missing float/hist warn: {body}"
        );
        assert!(
            body.contains("exponential and custom buckets"),
            "B16 arrival order dropped schema mismatch warn: {body}"
        );
    }
}

#[test]
fn prop_b15_b17_p7_sample_limit_siblings_and_extreme_ts() {
    use crate::value::StepGrid;
    use zm_core::prop::{check, shrink_i64};

    // B15 + P7: Sibling evaluations & set ops charge cumulative samples (not overwritten),
    // and remote_read enforces histogram sample_size() against max_samples.
    let now = 1_704_067_200_000i64;
    let params = EvalParams {
        start_ms: now,
        end_ms: now,
        step_ns: 0,
        lookback_ns: 0,
        timeout_ns: 60_000_000_000,
        limit: 0,
        use_start: -1,
    };
    let extract_peak = |body: &str| -> i64 {
        let i = body.find(r#""peakSamples":"#).expect(body) + 14;
        let end = body[i..]
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(body.len() - i);
        body[i..i + end].parse::<i64>().unwrap()
    };
    check(
        "b15_sibling_samples_cumulative",
        16,
        |r| r.range_i64(4, 24) as usize,
        |&n| if n > 4 { vec![4, n / 2, n - 1] } else { vec![] },
        |&n| {
            let mut series = Vec::with_capacity(n * 3);
            for i in 0..n {
                for (m, v) in [("sa", 1.0), ("sb", 2.0), ("sc", 3.0)] {
                    series.push(fseries(
                        &[("__name__", m), ("k", &format!("k{i}"))],
                        &[(now, v)],
                    ));
                }
            }
            let db = MemDb::new(series);
            for expr in ["sa + sb", "sa and sb", "sa or sb", "sa unless sb"] {
                let out = evaluate_http(&db, expr, &params, "true");
                assert_eq!(out.status, 200);
                let body = String::from_utf8(out.body).unwrap();
                let peak = extract_peak(&body);
                assert!(
                    peak >= (2 * n) as i64,
                    "B15 sibling samples overwritten for `{expr}` (n={n}): peak={peak}"
                );
            }
            for expr in ["sa + (sb + sc)", "sa + (sb and sc)", "sa or (sb unless sc)"] {
                let out = evaluate_http(&db, expr, &params, "true");
                assert_eq!(out.status, 200);
                let body = String::from_utf8(out.body).unwrap();
                let peak = extract_peak(&body);
                assert!(
                    peak >= (3 * n) as i64,
                    "B15 nested sibling samples overwritten for `{expr}` (n={n}): peak={peak}"
                );
            }
            true
        },
    );

    // Remote read enforces native histogram sample_size() against max_samples!
    use prost::Message;
    #[derive(Clone, PartialEq, Message)]
    struct PbM {
        #[prost(int32, tag = "1")]
        t: i32,
        #[prost(string, tag = "2")]
        n: String,
        #[prost(string, tag = "3")]
        v: String,
    }
    #[derive(Clone, PartialEq, Message)]
    struct PbQ {
        #[prost(int64, tag = "1")]
        s: i64,
        #[prost(int64, tag = "2")]
        e: i64,
        #[prost(message, repeated, tag = "3")]
        m: Vec<PbM>,
    }
    #[derive(Clone, PartialEq, Message)]
    struct PbR {
        #[prost(message, repeated, tag = "1")]
        q: Vec<PbQ>,
        #[prost(int32, repeated, tag = "2")]
        rt: Vec<i32>,
    }
    let big_h = make_exp_hist(
        10.0,
        20.0,
        0,
        0.001,
        1.0,
        vec![BucketSpan {
            offset: 0,
            length: 16,
        }],
        vec![1.0; 16],
        CounterResetHint::GaugeType,
    );
    let h_db = MemDb::new(vec![SelectedSeries {
        metric: lbls(&[("__name__", "rrh")]),
        floats: Vec::new(),
        histograms: vec![HPoint::at(1000, big_h)],
    }]);
    let raw_req = PbR {
        q: vec![PbQ {
            s: 0,
            e: 2000,
            m: vec![PbM {
                t: 0,
                n: "__name__".into(),
                v: "rrh".into(),
            }],
        }],
        rt: vec![0],
    }
    .encode_to_vec();
    match execute_remote_read(&h_db, &raw_req, u64::MAX, 5, 100, 1 << 20) {
        RemoteReadStatus::Quota => {}
        other => panic!(
            "B15 remote_read should enforce histogram sample_size() limit, got {:?}",
            std::mem::discriminant(&other)
        ),
    }

    // B17: StepGrid & range functions never overflow i64 at extreme timestamps.
    check(
        "b17_extreme_i64_timestamps_panic_free",
        48,
        |r| {
            let t0 = r.edge_i64();
            let dt = r.range_i64(1, 300_000);
            let t1 = t0.saturating_add(dt);
            (t0, t1, dt)
        },
        |(t0, _t1, dt)| {
            shrink_i64(*t0)
                .into_iter()
                .map(|nt| (nt, nt.saturating_add(*dt), *dt))
                .collect()
        },
        |(t0, t1, dt)| {
            use crate::functions::{BorrowedRangeScratch, WinCtx, eval_window_mixed_slice};
            use crate::value::{Annotations, FPoint, SampleValue, WindowOp};
            let g = StepGrid::range(*t0, *t1, (*dt).max(1));
            for s in 0..g.count.min(4) {
                let exp_ts = (i128::from(g.start_ms) + i128::from(s as u64) * i128::from(g.step_ms))
                    .clamp(i128::from(i64::MIN), i128::from(i64::MAX))
                    as i64;
                assert_eq!(g.ts(s), exp_ts, "B17 StepGrid::ts mismatch at step={s}");
            }
            // Explicit StepGrid::ts clamping above i64::MAX:
            let g_hi = StepGrid::range(i64::MAX - 10, i64::MAX, 100);
            assert_eq!(g_hi.ts(0), i64::MAX - 10);
            assert_eq!(
                g_hi.ts(1),
                i64::MAX,
                "B17 StepGrid::ts must clamp at i64::MAX"
            );
            // Cross-zero wide span where `end_ms - start_ms` strictly exceeds `i64::MAX` (2^63 - 1):
            let (s_wide, e_wide, step_wide) = (i64::MIN + *dt, i64::MAX - *dt, 1i64 << 40);
            let g_wide = StepGrid::range(s_wide, e_wide, step_wide);
            let exp_wide = (((i128::from(e_wide) - i128::from(s_wide)) as u128)
                / (step_wide as u128)
                + 1) as usize;
            assert_eq!(
                g_wide.count, exp_wide,
                "B17 StepGrid::range count overflow/saturation mismatch"
            );
            assert_eq!(g_wide.ts(1), s_wide + step_wide);
            // Cross-zero `diff_secs` via `eval_window_mixed_slice(WindowOp::Irate)`:
            let pts = [
                FPoint {
                    ts: s_wide,
                    val: 10.0,
                    st: 0,
                },
                FPoint {
                    ts: e_wide,
                    val: 25.0,
                    st: 0,
                },
            ];
            let ctx = WinCtx {
                metric_name: "ex_total",
                arg_pos: 0,
                param_pos: 0,
                ts: e_wide,
                range_start: s_wide,
                range_end: e_wide,
                lookback_ms: 0,
                anchored: false,
                smoothed: false,
                use_st: false,
            };
            let (mut warned, mut scratch, mut annos) = (
                false,
                BorrowedRangeScratch::default(),
                Annotations::default(),
            );
            let expected_irate =
                15.0 / (((i128::from(e_wide) - i128::from(s_wide)) as f64) / 1000.0);
            match eval_window_mixed_slice(
                WindowOp::Irate,
                &pts,
                &[],
                &ctx,
                &mut warned,
                &mut scratch,
                &mut annos,
            ) {
                Some(SampleValue::Float(v)) => {
                    assert!(
                        v.is_finite()
                            && v > 0.0
                            && (v - expected_irate).abs() <= expected_irate * 1e-12,
                        "B17 diff_secs overflow/wrap in irate: got {v} expected {expected_irate}"
                    );
                }
                other => panic!("B17 irate cross-zero unexpected result: {other:?}"),
            }
            let db = MemDb::new(vec![fseries(
                &[("__name__", "ex_total")],
                &[(*t0, 10.0), (*t1, 25.0)],
            )]);
            for expr in [
                "rate(ex_total[10m])",
                "increase(ex_total[10m])",
                "delta(ex_total[10m])",
                "irate(ex_total[10m])",
                "idelta(ex_total[10m])",
                "predict_linear(ex_total[10m], 60)",
                "deriv(ex_total[10m])",
                "resets(ex_total[10m])",
                "changes(ex_total[10m])",
            ] {
                let (st, _) = eval_instant(&db, expr, *t1);
                assert!(
                    matches!(st, 200 | 422),
                    "B17 panic/error on {expr} @ {t1}: st={st}"
                );
            }
            true
        },
    );
}

#[ignore]
#[test]
fn bench_gauntlet_promql_cliffs() {
    use std::time::Instant;
    let base = 1_704_067_200_000i64;

    let bench_range =
        |name: &str, db: &MemDb, expr: &str, start: i64, end: i64, step: i64, iters: usize| {
            let (st, _) = eval_range(db, expr, start, end, step);
            assert_eq!(st, 200, "{name} warmup failed");
            let t0 = Instant::now();
            for _ in 0..iters {
                let (st, _) = eval_range(db, expr, start, end, step);
                assert_eq!(st, 200);
            }
            println!(
                "{name}: {:.2} ms",
                t0.elapsed().as_secs_f64() * 1000.0 / (iters as f64)
            );
        };

    // Cliffs 1 & 3: 5,000 series × 120 steps (rate, timestamp sibling, dynamic quantile, count_values)
    let (steps, step_ms) = (120usize, 60_000i64);
    let end = base + ((steps - 1) as i64) * step_ms;
    let mut s5k = Vec::with_capacity(5_010);
    for i in 0..5_000 {
        let pts: Vec<_> = (0..steps + 6)
            .map(|s| {
                (
                    base - 300_000 + (s as i64) * step_ms,
                    (s * 10 + (i % 7)) as f64,
                )
            })
            .collect();
        s5k.push(fseries(
            &[
                ("__name__", "http_requests_total"),
                ("svc", &format!("svc-{}", i % 10)),
                ("inst", &format!("i-{i}")),
            ],
            &pts,
        ));
    }
    for j in 0..10 {
        let pts: Vec<_> = (0..steps)
            .map(|s| (base + (s as i64) * step_ms, 1.0))
            .collect();
        s5k.push(fseries(
            &[("__name__", "tiny_m"), ("svc", &format!("svc-{j}"))],
            &pts,
        ));
    }
    let db5k = MemDb::new(s5k);
    bench_range(
        "cliff1_timestamp_baseline_pure",
        &db5k,
        "sum by (svc) (rate(http_requests_total[5m]))",
        base,
        end,
        step_ms,
        5,
    );
    bench_range(
        "cliff1_timestamp_sibling",
        &db5k,
        "sum by (svc) (rate(http_requests_total[5m])) + on(svc) group_left() (0 * timestamp(tiny_m))",
        base,
        end,
        step_ms,
        5,
    );
    bench_range(
        "cliff1_quantile_const",
        &db5k,
        "quantile(0.95, rate(http_requests_total[5m]))",
        base,
        end,
        step_ms,
        5,
    );
    bench_range(
        "cliff1_quantile_dynamic",
        &db5k,
        "quantile(scalar(vector(0.95)), rate(http_requests_total[5m]))",
        base,
        end,
        step_ms,
        5,
    );
    bench_range(
        "cliff3_count_values",
        &db5k,
        r#"count_values by (svc) ("v", http_requests_total)"#,
        base,
        end,
        step_ms,
        5,
    );

    // Cliff 2: smoothed vector selector (1 series × 10,000 samples × 1,001 steps)
    let sm_pts: Vec<_> = (0..10_000)
        .map(|i| (base + (i as i64) * 1_000, i as f64))
        .collect();
    let db_sm = MemDb::new(vec![fseries(&[("__name__", "sm")], &sm_pts)]);
    bench_range(
        "cliff2_smoothed",
        &db_sm,
        "sm smoothed",
        base,
        base + 10_000_000,
        10_000,
        20,
    );

    // Cliff 4: batch serialization & instant 20k series × 60 steps
    let s20k: Vec<_> = (0..20_000)
        .map(|i| {
            let pts: Vec<_> = (0..60)
                .map(|s| (base + (s as i64) * step_ms, (i + s) as f64))
                .collect();
            fseries(&[("__name__", "m"), ("k", &format!("k-{i:05}"))], &pts)
        })
        .collect();
    let db20k = MemDb::new(s20k);
    bench_range(
        "cliff4_to_batch_rows_range",
        &db20k,
        "m",
        base,
        base + 59 * step_ms,
        step_ms,
        3,
    );
    let _ = eval_instant(&db20k, "m", base);
    let t0 = Instant::now();
    for _ in 0..10 {
        let (st, _) = eval_instant(&db20k, "m", base);
        assert_eq!(st, 200);
    }
    println!(
        "cliff4_instant_20k: {:.2} ms",
        t0.elapsed().as_secs_f64() * 1000.0 / 10.0
    );

    // Cliff 5: 10k join + 1 disjoint duplicate group (>5m apart so valid 200 OK)
    let mut s_join = Vec::with_capacity(20_003);
    for i in 0..10_000 {
        let k = format!("k-{i:05}");
        let pts: Vec<_> = (0..60)
            .map(|s| (base + (s as i64) * step_ms, (s + 1) as f64))
            .collect();
        s_join.push(fseries(&[("__name__", "lhs"), ("k", &k)], &pts));
        s_join.push(fseries(&[("__name__", "rhs"), ("k", &k)], &pts));
    }
    s_join.push(fseries(
        &[("__name__", "lhs"), ("k", "dup"), ("d", "0")],
        &[(base, 1.0)],
    ));
    s_join.push(fseries(
        &[("__name__", "lhs"), ("k", "dup"), ("d", "1")],
        &[(base + 10 * step_ms, 2.0)],
    ));
    s_join.push(fseries(
        &[("__name__", "rhs"), ("k", "dup")],
        &[(base, 1.0), (base + 10 * step_ms, 2.0)],
    ));
    let db_join = MemDb::new(s_join);
    bench_range(
        "cliff5_join_1dup",
        &db_join,
        "lhs + on(k) rhs",
        base,
        base + 59 * step_ms,
        step_ms,
        3,
    );

    // Cliff 6: unless fanout (2k × 2k across 5 jobs × 60 steps)
    let mut s_set = Vec::with_capacity(4_000);
    for i in 0..2_000 {
        let pts: Vec<_> = (0..60)
            .map(|s| (base + (s as i64) * step_ms, 1.0))
            .collect();
        s_set.push(fseries(
            &[
                ("__name__", "sa"),
                ("job", &format!("j{}", i % 5)),
                ("i", &format!("{i}")),
            ],
            &pts,
        ));
        s_set.push(fseries(
            &[
                ("__name__", "sb"),
                ("job", &format!("j{}", i % 5)),
                ("i", &format!("{i}")),
            ],
            &pts,
        ));
    }
    let db_set = MemDb::new(s_set);
    bench_range(
        "cliff6_unless_fanout",
        &db_set,
        "sa unless on(job) sb",
        base,
        base + 59 * step_ms,
        step_ms,
        5,
    );

    // Cliff 1 subquery sparse (500 series × 60 steps, step=10m, [2m:1m])
    let s_sq: Vec<_> = (0..500)
        .map(|i| {
            let pts: Vec<_> = (0..600)
                .map(|m| (base - 120_000 + (m as i64) * 60_000, (m + i) as f64))
                .collect();
            fseries(&[("__name__", "sq_m"), ("i", &format!("{i}"))], &pts)
        })
        .collect();
    let db_sq = MemDb::new(s_sq);
    bench_range(
        "cliff1_subquery_sparse",
        &db_sq,
        "max_over_time(sq_m[2m:1m])",
        base,
        base + 59 * 600_000,
        600_000,
        3,
    );
}
