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
