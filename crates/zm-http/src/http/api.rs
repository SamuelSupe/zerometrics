use super::{access::Target, *};
use crate::cluster::wire::Scan;
use crate::model::SeriesId;
use crate::query::{self, Query, remote};
use crate::storage::{SelectionLimit, Snapshot, object::ColdFailure};
use std::cmp::Ordering;

const JSON_HEAD: &[u8] = b"{\"status\":\"success\",\"data\":[";
type JoinRes = std::result::Result<Result<Response>, tokio::task::JoinError>;
type Sels = Vec<query::Selector>;
type P = Path<String>;
type Q = RawQuery;

pub(super) struct Params(pub(super) Vec<(String, String)>);
impl Params {
    pub(super) fn parse(raw: Option<String>, b: Bytes) -> Self {
        let q = raw.as_deref().unwrap_or_default().as_bytes();
        let it = form_urlencoded::parse(&b).chain(form_urlencoded::parse(q));
        Self(it.map(|(k, v)| (k.into_owned(), v.into_owned())).collect())
    }
    pub(super) fn get(&self, n: &str) -> Option<&str> {
        self.0.iter().find(|p| p.0 == n).map(|p| p.1.as_str())
    }
    pub(super) fn limit(&self) -> Result<usize> {
        let Some(v) = self.get("limit").filter(|s| !s.is_empty()) else {
            return Ok(0);
        };
        let e = || anyhow::anyhow!("invalid parameter \"limit\": {v:?}");
        let n: i64 = v.parse().map_err(|_| e())?;
        ensure!(
            n >= 0,
            "invalid parameter \"limit\": limit must be non-negative"
        );
        Ok(usize::try_from(n).unwrap_or(usize::MAX))
    }
    pub(super) fn at(&self, n: &str, d: i64) -> Result<i64> {
        let v = self.get(n).filter(|s| !s.is_empty());
        v.map_or(Ok(d), promql_api::parse_http_timestamp)
    }
    pub(super) fn query(&self, range: bool, h: &HeaderMap) -> Result<Query> {
        let ks = "start,end,time,step,timeout,lookback_delta,limit";
        let it = ks.split(',').filter_map(|k| Some((k, self.get(k)?)));
        let mut o: BTreeMap<_, _> = it.collect();
        if let Some(v) = h.get("x-prometheus-use-start-timestamps") {
            o.insert("start_header", v.to_str()?);
        }
        let (q, st) = (
            self.get("query").unwrap_or(""),
            self.get("stats").unwrap_or(""),
        );
        Query::from_http(q, &o, range, now_ms(), st)
    }
    fn info_query(&self, kind: &Info) -> Result<InfoQuery> {
        let it = self.0.iter().filter(|p| p.0 == "match[]");
        let sels: Vec<_> = it.map(|p| p.1.clone()).collect();
        let ok = !matches!(kind, Info::Series) || !sels.is_empty();
        ensure!(ok, "no match[] parameter provided");
        let (lo, hi) = (self.at("start", i64::MIN)?, self.at("end", i64::MAX)?);
        ensure!(hi >= lo, "end timestamp must not be before start time");
        Ok(InfoQuery(sels, lo, hi, self.limit()?))
    }
}

#[derive(Debug)]
struct MetaErr(&'static str);
impl Display for MetaErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "metadata query {}", self.0)
    }
}
impl std::error::Error for MetaErr {}

pub(super) enum Info {
    Series,
    Names,
    Values(String),
}
struct InfoQuery(Vec<String>, i64, i64, usize);
enum InfoReq {
    Meta(usize, Option<String>, Option<Vec<String>>),
    Match(Info, InfoQuery),
}

macro_rules! info_ep {
    ($k:expr) => {
        |S(i): S<Inlet>, S(w): S<Ex>, RawQuery(r): RawQuery, b: Bytes| {
            dispatch_info(i, w, Params::parse(r, b), $k)
        }
    };
}

pub(super) fn query_routes() -> Router {
    #[derive(Serialize)]
    struct EmptyRules {
        groups: [(); 0],
    }
    routes!(Router::new();
        queries::CANCEL_PATH => post(queries::cancel),
        "/api/v1/query" => get(execute).post(execute), "/api/v1/query_range" => get(execute).post(execute),
        "/api/v1/read" => post(remote_read), "/api/v1/metadata" => get(info_ep!(None)),
        "/api/v1/format_query" => get(promql_api::format_query).post(promql_api::format_query),
        "/api/v1/parse_query" => get(promql_api::parse_query).post(promql_api::parse_query),
        "/api/v1/query_exemplars" => get(exemplars).post(exemplars),
        "/api/v1/rules" => get(|| async { success(EmptyRules { groups: [] }) }),
        "/api/v1/series" => get(info_ep!(Some(Info::Series))).post(info_ep!(Some(Info::Series))),
        "/api/v1/labels" => get(info_ep!(Some(Info::Names))).post(info_ep!(Some(Info::Names))),
        "/api/v1/label/{name}/values" => get(values).post(values), "/api/v1/status/queries" => get(queries::status),
    )
}
pub(super) fn to_rbac_scopes(
    filters: &[Vec<crate::tenant::LabelConstraint>],
) -> Vec<Vec<zm_promql::RbacMatcher>> {
    filters
        .iter()
        .map(|group| {
            group
                .iter()
                .map(|c| {
                    let op = match c.op {
                        crate::tenant::MatchOpKind::Eq => zm_promql::MatchOp::Equal,
                        crate::tenant::MatchOpKind::Neq => zm_promql::MatchOp::NotEqual,
                        crate::tenant::MatchOpKind::Re => zm_promql::MatchOp::Regexp,
                        crate::tenant::MatchOpKind::Nre => zm_promql::MatchOp::NotRegexp,
                    };
                    zm_promql::RbacMatcher::new(c.name.clone(), op, c.value.clone())
                })
                .collect()
        })
        .collect()
}

pub(super) fn rbac_scope_hash(scopes: &[Vec<zm_promql::RbacMatcher>]) -> u64 {
    if scopes.is_empty() {
        return 0;
    }
    // Canonicalize matcher and scope ordering so equivalent role sets hash identically.
    let mut canon: Vec<Vec<(&str, u8, &str)>> = scopes
        .iter()
        .map(|group| {
            let mut g: Vec<(&str, u8, &str)> = group
                .iter()
                .map(|m| (m.name.as_str(), m.op as u8, m.value.as_str()))
                .collect();
            g.sort_unstable();
            g.dedup();
            g
        })
        .collect();
    canon.sort_unstable();
    canon.dedup();
    let mut buf = b"zm-rbac-v1\0".to_vec();
    if let Ok(bytes) = serde_json::to_vec(&canon) {
        buf.extend_from_slice(&bytes);
    }
    let h = xxhash_rust::xxh3::xxh3_64(&buf);
    if h == 0 { 1 } else { h }
}

fn compile_rbac_selectors(
    filters: &[Vec<crate::tenant::LabelConstraint>],
) -> Result<Vec<zm_promql::CompiledSelector>> {
    ensure!(!filters.is_empty(), "empty RBAC label filters");
    let scopes = to_rbac_scopes(filters);
    let mut compiled = Vec::with_capacity(scopes.len());
    for group in scopes {
        ensure!(!group.is_empty(), "empty RBAC scope group");
        let matchers: Vec<zm_promql::Matcher> = group.iter().map(|m| m.to_matcher()).collect();
        compiled.push(zm_promql::CompiledSelector::from_matchers(matchers)?);
    }
    Ok(compiled)
}

fn selector_matches_key(sel: &zm_promql::CompiledSelector, key: &[u8]) -> bool {
    sel.matchers
        .iter()
        .enumerate()
        .all(|(i, m)| sel.matches(i, model::label(key, &m.name)))
}

fn selector_matches_pairs(sel: &zm_promql::CompiledSelector, labels: &[(String, String)]) -> bool {
    sel.matchers.iter().enumerate().all(|(i, m)| {
        let v = labels
            .iter()
            .find(|(k, _)| k == &m.name)
            .map_or("", |(_, v)| v.as_str());
        sel.matches(i, v)
    })
}

pub(super) fn batch_matches_rbac(
    batch: &crate::model::Batch,
    filters: &[Vec<crate::tenant::LabelConstraint>],
) -> bool {
    let Ok(sels) = compile_rbac_selectors(filters) else {
        return false;
    };
    for pts in batch.points.chunk_by(|a, b| a.key == b.key) {
        let key = batch.key_bytes(pts[0].key);
        if !sels.iter().any(|sel| selector_matches_key(sel, key)) {
            return false;
        }
    }
    true
}

pub(super) fn write_allowed_by_rbac(
    batch: &crate::model::Batch,
    exemplars: &[crate::storage::ExemplarInput],
    filters: &[Vec<crate::tenant::LabelConstraint>],
) -> bool {
    if !batch.metadata.is_empty() && batch.points.is_empty() {
        return false;
    }
    let Ok(sels) = compile_rbac_selectors(filters) else {
        return false;
    };
    for pts in batch.points.chunk_by(|a, b| a.key == b.key) {
        let key = batch.key_bytes(pts[0].key);
        if !sels.iter().any(|sel| selector_matches_key(sel, key)) {
            return false;
        }
    }
    for ex in exemplars {
        if !sels
            .iter()
            .any(|sel| selector_matches_pairs(sel, &ex.series_labels))
        {
            return false;
        }
    }
    true
}

fn collect_selector_strings(expr: &zm_promql::ast::Expr, out: &mut Vec<String>) {
    use zm_promql::ast::Expr;
    match expr {
        Expr::NumberLiteral(..) | Expr::StringLiteral(..) => {}
        Expr::VectorSelector(vs) => {
            let mut clean = vs.clone();
            clean.offset_ms = 0;
            clean.offset_expr = None;
            clean.timestamp_ms = None;
            clean.start_or_end = None;
            clean.anchored = false;
            clean.smoothed = false;
            out.push(zm_promql::format_expr(&Expr::VectorSelector(clean)));
        }
        Expr::MatrixSelector(ms) => {
            let mut clean = ms.vector.clone();
            clean.offset_ms = 0;
            clean.offset_expr = None;
            clean.timestamp_ms = None;
            clean.start_or_end = None;
            clean.anchored = false;
            clean.smoothed = false;
            out.push(zm_promql::format_expr(&Expr::VectorSelector(clean)));
        }
        Expr::Subquery(sq) => collect_selector_strings(&sq.expr, out),
        Expr::Paren(inner, _) => collect_selector_strings(inner, out),
        Expr::Unary { expr: inner, .. } => collect_selector_strings(inner, out),
        Expr::Binary { lhs, rhs, .. } => {
            collect_selector_strings(lhs, out);
            collect_selector_strings(rhs, out);
        }
        Expr::Aggregate {
            expr: inner, param, ..
        } => {
            if let Some(p) = param {
                collect_selector_strings(p, out);
            }
            collect_selector_strings(inner, out);
        }
        Expr::Call { args, .. } => {
            for a in args {
                collect_selector_strings(a, out);
            }
        }
    }
}

pub(super) fn cluster_routes(insert: bool) -> Router {
    let metrics = |S(i): S<Inlet>| async move {
        let mut body = i.gw().prometheus();
        body.push_str(&i.access.reload_state().prometheus_metrics());
        let ct = "text/plain; version=0.0.4; charset=utf-8";
        ([(header::CONTENT_TYPE, ct)], body).into_response()
    };
    let base = routes!(Router::new();
        "/metrics" => get(metrics),
        "/api/v1/status/cluster" => get(|S(i): S<Inlet>| async move { success(i.gw().status()) }),
        "/api/v1/admin/cluster/scale" => post(cluster_scale),
        "/api/v1/status/buildinfo" => get(diagnostics::buildinfo),
    );
    if insert {
        routes!(base; "/api/v1/write" => post(write), "/v1/metrics" => post(otlp::write))
    } else {
        base.merge(query_routes())
            .route("/api/v1/status/archive", get(cluster_archive))
    }
}

async fn cluster_scale(S(i): S<Inlet>, b: Bytes) -> Response {
    if i.context().is_label_restricted() {
        return Denied::Forbidden.into_response();
    }
    if b.len() > (1 << 20) {
        return error(
            SC::PAYLOAD_TOO_LARGE,
            "bad_data",
            "cluster scale payload exceeds 1 MiB",
        );
    }
    let req: crate::cluster::HttpScaleRequest = match serde_json::from_slice(&b) {
        Ok(r) => r,
        Err(e) => return bad(format!("invalid scale request: {e}")),
    };
    let access::Backend::Cluster(hub) = &i.access.backend else {
        return error(
            SC::BAD_REQUEST,
            "bad_data",
            "cluster scale endpoint is only available in cluster mode",
        );
    };
    match hub.handle_scale(req) {
        Ok((code, resp)) => (code, Json(resp)).into_response(),
        Err((code, msg)) => error(code, "bad_data", msg),
    }
}

async fn execute(S(i): S<Inlet>, S(mut q): S<Query>, S(w): S<Ex>) -> Response {
    let start = Instant::now();
    let stats = either!(Target &i.target; b => b.db.stats(); g => &g.stats);
    stats.queries.fetch_add(1, Relaxed);
    let r = match &i.target {
        Target::Local(b) => {
            let (snap, cache, sig, perm, until) =
                (b.db.snapshot(), i.lane.cache.clone(), w.1, w.3, w.2);
            q.timeout = until.saturating_duration_since(TInstant::now());
            if let Some(body) = cache.try_hit(&snap, &q, &sig) {
                q.profile.cache_hit.store(true, Relaxed);
                json_resp(200, body)
            } else {
                let job = spawn_blocking(move || {
                    let _p = perm;
                    q.timeout = until.saturating_duration_since(TInstant::now());
                    cache.evaluate(snap, q, sig).map(|(c, b)| json_resp(c, b))
                });
                finish_local(job.await, SC::INTERNAL_SERVER_ERROR, "internal")
            }
        }
        Target::Cluster(gw) => match gw.clone().query(q, w.2, w.1, w.3).await {
            Ok((st, body)) => json_resp(st, body),
            Err(e) => gw_err(gw, e),
        },
    };
    let ns = start.elapsed().as_nanos() as u64;
    stats.query_ns.fetch_add(ns, Relaxed);
    if !r.status().is_success() {
        stats.query_errors.fetch_add(1, Relaxed);
    }
    r
}
async fn remote_read(S(i): S<Inlet>, S(w): S<Ex>, h: HeaderMap, b: Bytes) -> Response {
    let ct = hdr(&h, header::CONTENT_TYPE).and_then(|v| v.split(';').next());
    let ce = hdr(&h, header::CONTENT_ENCODING);
    let ok = ct.is_some_and(|v| v.trim().eq_ignore_ascii_case("application/x-protobuf"))
        && !ce.is_some_and(|v| !v.eq_ignore_ascii_case("snappy"));
    if !ok {
        let m = "expected Snappy protobuf Remote Read";
        return error(SC::UNSUPPORTED_MEDIA_TYPE, "bad_data", m);
    }
    let inp = either!(Target &i.target; b => remote::Input::Local(b.db.snapshot()); g => remote::Input::Cluster(g.clone()));
    let rbac_scopes = i
        .context()
        .is_label_restricted()
        .then(|| to_rbac_scopes(&i.context().label_filters));
    let job = spawn_blocking(move || {
        let _p = w.3;
        remote::read_scoped(inp, &b, w.2, w.1, w.0, rbac_scopes.as_deref())
    });
    match job.await {
        Ok(Ok(mut d)) if !d.chunks => {
            let hs = [
                (header::CONTENT_TYPE, "application/x-protobuf"),
                (header::CONTENT_ENCODING, "snappy"),
            ];
            (hs, d.frames.pop().unwrap_or_default()).into_response()
        }
        Ok(Ok(d)) => {
            let s = tokio_stream::iter(d.frames.into_iter().map(Ok::<_, std::convert::Infallible>));
            let ct = "application/x-streamed-protobuf; proto=prometheus.ChunkedReadResponse";
            let hs = [
                (header::CONTENT_TYPE, HeaderValue::from_static(ct)),
                (header::CONTENT_LENGTH, d.bytes.into()),
            ];
            (hs, Body::from_stream(s)).into_response()
        }
        Ok(Err(e)) if e.is::<remote::Invalid>() => bad(e),
        Ok(Err(e)) if matches!(e.downcast_ref::<ColdFailure>(), Some(ColdFailure::Quota)) => {
            Denied::Quota.into_response()
        }
        _ => unavail("unavailable", "Remote Read coverage unavailable"),
    }
}
fn parse_lim(v: Option<&str>, p: &str) -> Result<Option<i64>> {
    let Some(s) = v.filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    s.parse()
        .map(Some)
        .map_err(|_| anyhow::anyhow!("{p} must be a number"))
}
async fn dispatch_info(i: Inlet, w: Ex, p: Params, kind: Option<Info>) -> Response {
    let req = match kind {
        None => {
            let parsed = (|| -> Result<(usize, Option<String>)> {
                let lim = parse_lim(p.get("limit"), "limit")?.and_then(|n| usize::try_from(n).ok());
                let _ = parse_lim(p.get("limit_per_metric"), "limit_per_metric")?;
                let f = p.get("metric").filter(|s| !s.is_empty()).map(str::to_owned);
                Ok((lim.unwrap_or(usize::MAX), f))
            })();
            let (lim, f) = match parsed {
                Ok(v) => v,
                Err(e) => return bad(e),
            };
            let rbac_sels = if i.context().is_label_restricted() {
                let scopes = to_rbac_scopes(&i.context().label_filters);
                let base_match: Vec<String> = match &f {
                    Some(metric) => {
                        let vs = zm_promql::ast::VectorSelector {
                            matchers: vec![zm_promql::Matcher::new(
                                model::NAME,
                                zm_promql::MatchOp::Equal,
                                metric.clone(),
                            )],
                            ..Default::default()
                        };
                        vec![zm_promql::format_expr(
                            &zm_promql::ast::Expr::VectorSelector(vs),
                        )]
                    }
                    None => Vec::new(),
                };
                match zm_promql::rbac::enforce_match_params_rbac(&base_match, &scopes) {
                    Ok(sels) => Some(sels),
                    Err(e) => return error(SC::FORBIDDEN, "forbidden", e),
                }
            } else {
                None
            };
            InfoReq::Meta(lim, f, rbac_sels)
        }
        Some(k) => {
            let mut q = match p.info_query(&k) {
                Ok(q) => q,
                Err(e) => return bad(e),
            };
            // Validate user match[] syntax before RBAC so syntax errors remain 400 while
            // RBAC denials return 403.
            for raw in &q.0 {
                if let Err(e) = zm_promql::parse_metric_selector(raw) {
                    return bad(format!("invalid match[] selector {raw:?}: {e}"));
                }
            }
            if i.context().is_label_restricted() {
                let scopes = to_rbac_scopes(&i.context().label_filters);
                match zm_promql::rbac::enforce_match_params_rbac(&q.0, &scopes) {
                    Ok(enforced) => q.0 = enforced,
                    Err(e) => return error(SC::FORBIDDEN, "forbidden", e),
                }
            }
            InfoReq::Match(k, q)
        }
    };
    run_info(i, req, w).await
}
async fn values(S(i): S<Inlet>, S(w): S<Ex>, Path(n): P, RawQuery(r): Q, b: Bytes) -> Response {
    match promql_api::normalize_label_name(&n) {
        Ok(n) => dispatch_info(i, w, Params::parse(r, b), Some(Info::Values(n))).await,
        Err(e) => bad(e),
    }
}
fn parse_exemplars_req(
    p: &Params,
    i: &Inlet,
) -> std::result::Result<(Vec<String>, i64, i64, usize), Response> {
    let (lo, hi) = (
        p.at("start", i64::MIN).map_err(bad)?,
        p.at("end", i64::MAX).map_err(bad)?,
    );
    if lo > hi {
        return Err(bad("end timestamp must not be before start timestamp"));
    }
    let lim = p.limit().map_err(bad)?;
    let q = p
        .get("query")
        .filter(|v| !v.is_empty())
        .ok_or_else(|| bad("missing query"))?;
    let ast = zm_promql::parse_expr(q).map_err(bad)?;
    let mut raw_sels = Vec::new();
    collect_selector_strings(&ast, &mut raw_sels);
    raw_sels.sort_unstable();
    raw_sels.dedup();
    if raw_sels.is_empty() {
        return Ok((raw_sels, lo, hi, lim));
    }
    if i.context().is_label_restricted() {
        let scopes = to_rbac_scopes(&i.context().label_filters);
        raw_sels = zm_promql::rbac::enforce_match_params_rbac(&raw_sels, &scopes)
            .map_err(|e| error(SC::FORBIDDEN, "forbidden", e))?;
    }
    Ok((raw_sels, lo, hi, lim))
}
async fn exemplars(S(i): S<Inlet>, S(w): S<Ex>, RawQuery(r): RawQuery, b: Bytes) -> Response {
    let p = Params::parse(r, b);
    let (raw_sels, lo, hi, lim) = match parse_exemplars_req(&p, &i) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if raw_sels.is_empty() {
        return success([(); 0]);
    }
    let sels: Sels = match raw_sels
        .iter()
        .map(|s| query::compile_selector(s))
        .collect()
    {
        Ok(c) => c,
        Err(e) => return bad(e),
    };
    match &i.target {
        Target::Local(local) => {
            if let Err(e) = check_live(&w.1, w.2) {
                return query_err(None, e, SC::BAD_REQUEST, "bad_data");
            }
            let snap = local.db.snapshot();
            let job = spawn_blocking(move || {
                let _p = w.3;
                check_live(&w.1, w.2)?;
                let refs: Vec<_> = sels
                    .iter()
                    .map(|s| {
                        (&s.matchers[..], move |idx: usize, v: &str| {
                            s.matches(idx, v)
                        })
                    })
                    .collect();
                let res = snap.query_exemplars(&refs, lo, hi, lim)?;
                Ok::<_, anyhow::Error>(success(res))
            });
            finish_local(job.await, SC::BAD_REQUEST, "bad_data")
        }
        Target::Cluster(_) => success([(); 0]),
    }
}

fn json_resp(code: u16, body: Bytes) -> Response {
    let st = SC::from_u16(code).unwrap_or(SC::INTERNAL_SERVER_ERROR);
    (st, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}
#[inline(always)]
fn next_pair<'a>(s: &mut &'a [u8]) -> Option<(&'a [u8], &'a [u8])> {
    if s.len() < 4 {
        return None;
    }
    let a = u16::from_le_bytes([s[0], s[1]]) as usize;
    let b = u16::from_le_bytes([s[2], s[3]]) as usize;
    let head = s.get(..4 + a + b)?;
    *s = &s[4 + a + b..];
    Some((&head[4..4 + a], &head[4 + a..]))
}
#[inline(always)]
fn cmp_keys(mut a: &[u8], mut b: &[u8]) -> Ordering {
    loop {
        match (next_pair(&mut a), next_pair(&mut b)) {
            (Some((ka, va)), Some((kb, vb))) => {
                let o = ka.cmp(kb).then_with(|| va.cmp(vb));
                if o != Ordering::Equal {
                    return o;
                }
            }
            (None, None) => return Ordering::Equal,
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
        }
    }
}
#[inline(always)]
fn push_json(out: &mut Vec<u8>, bytes: &[u8]) {
    if crate::kernel::is_json_safe(bytes) {
        out.push(b'"');
        out.extend_from_slice(bytes);
        out.push(b'"');
    } else if let Ok(s) = std::str::from_utf8(bytes) {
        let _ = serde_json::to_writer(out, s);
    }
}
fn merge_keys<'a>(a: &[&'a [u8]], b: &[&'a [u8]]) -> Vec<&'a [u8]> {
    let (mut out, mut i, mut j) = (Vec::with_capacity(a.len() + b.len()), 0, 0);
    while i < a.len() && j < b.len() {
        let o = cmp_keys(a[i], b[j]);
        out.push(if o == Ordering::Greater { b[j] } else { a[i] });
        i += usize::from(o != Ordering::Greater);
        j += usize::from(o != Ordering::Less);
    }
    out.extend_from_slice(&a[i..]);
    out.extend_from_slice(&b[j..]);
    out
}
fn sort_par<'a>(xs: &mut [&'a [u8]], depth: u8) -> Vec<&'a [u8]> {
    let mid = xs.len() / 2;
    let (l, r) = xs.split_at_mut(mid);
    if depth <= 1 {
        std::thread::scope(|s| {
            let h = s.spawn(|| l.sort_unstable_by(|a, b| cmp_keys(a, b)));
            r.sort_unstable_by(|a, b| cmp_keys(a, b));
            h.join().unwrap();
        });
        return merge_keys(l, r);
    }
    let (a, b) = std::thread::scope(|s| {
        let h = s.spawn(|| sort_par(l, depth - 1));
        let b = sort_par(r, depth - 1);
        (h.join().unwrap(), b)
    });
    merge_keys(&a, &b)
}
fn encode_series(sl: &[&[u8]], lead: &[u8], trail: &[u8]) -> Vec<u8> {
    let est: usize = sl.iter().map(|k| k.len() + (k.len() >> 2) + 16).sum();
    let mut out = Vec::with_capacity(lead.len() + trail.len() + est);
    out.extend_from_slice(lead);
    for (i, mut key) in sl.iter().copied().enumerate() {
        out.extend_from_slice(if i == 0 { b"{" } else { b",{" });
        let mut sep = false;
        while let Some((k, v)) = next_pair(&mut key) {
            if sep {
                out.push(b',');
            }
            sep = true;
            push_json(&mut out, k);
            out.push(b':');
            push_json(&mut out, v);
        }
        out.push(b'}');
    }
    out.extend_from_slice(trail);
    out
}
fn sort_all(mut xs: Vec<&[u8]>) -> Vec<&[u8]> {
    if xs.len() >= 4096 {
        return sort_par(&mut xs, 2);
    }
    xs.sort_unstable_by(|a, b| cmp_keys(a, b));
    xs
}
fn encode_all(sl: &[&[u8]]) -> Vec<u8> {
    if sl.len() < 4096 {
        return encode_series(sl, JSON_HEAD, b"]}");
    }
    let q = sl.len() / 4;
    let (a, b, c, d) = (&sl[..q], &sl[q..2 * q], &sl[2 * q..3 * q], &sl[3 * q..]);
    std::thread::scope(|s| {
        let t0 = s.spawn(|| encode_series(a, JSON_HEAD, b""));
        let t1 = s.spawn(|| encode_series(b, b",", b""));
        let t2 = s.spawn(|| encode_series(c, b",", b""));
        let p3 = encode_series(d, b",", b"]}");
        let (p0, p1, p2) = (t0.join().unwrap(), t1.join().unwrap(), t2.join().unwrap());
        [p0, p1, p2, p3].concat()
    })
}
fn stream_strs(mut items: Vec<&[u8]>, limit: usize) -> Response {
    items.sort_unstable();
    items.dedup();
    if limit != 0 {
        items.truncate(limit);
    }
    let cap = 32 + items.iter().map(|s| s.len() + 3).sum::<usize>();
    let mut out = Vec::with_capacity(cap);
    out.extend_from_slice(JSON_HEAD);
    for (i, s) in items.iter().enumerate() {
        if i != 0 {
            out.push(b',');
        }
        push_json(&mut out, s);
    }
    out.extend_from_slice(b"]}");
    json_resp(200, out.into())
}
pub(super) fn format_info_keys<'a>(
    kind: &Info,
    limit: usize,
    derived: impl IntoIterator<Item = String>,
    keys: impl IntoIterator<Item = &'a [u8]>,
    max_series: Option<usize>,
) -> Result<Response> {
    match kind {
        Info::Series => {
            let mut list = sort_all(keys.into_iter().collect());
            list.dedup_by(|a, b| cmp_keys(a, b) == Ordering::Equal);
            if let Some(m) = max_series {
                ensure!(list.len() <= m, "series selection limit exceeded");
            }
            if limit != 0 {
                list.truncate(limit);
            }
            Ok(json_resp(200, encode_all(&list).into()))
        }
        Info::Names => {
            let mut vals = Vec::new();
            for mut k in keys {
                while let Some((n, _)) = next_pair(&mut k) {
                    vals.push(n);
                }
            }
            Ok(stream_strs(vals, limit))
        }
        Info::Values(name) => {
            let own: Vec<_> = if name == model::NAME {
                derived.into_iter().collect()
            } else {
                Vec::new()
            };
            let (t, mut vals): (_, Vec<&[u8]>) =
                (name.as_bytes(), own.iter().map(String::as_bytes).collect());
            for mut k in keys {
                while let Some((n, v)) = next_pair(&mut k) {
                    if n == t {
                        if !v.is_empty() {
                            vals.push(v);
                        }
                        break;
                    }
                }
            }
            Ok(stream_strs(vals, limit))
        }
    }
}

fn format_meta<'a, I: IntoIterator<Item = (&'a String, &'a model::Metadata)>>(
    lim: usize,
    f: Option<&str>,
    m: I,
) -> Response {
    let it = m
        .into_iter()
        .filter(|(k, _)| f.is_none_or(|n| n == k.as_str()));
    let map: BTreeMap<_, _> = it.take(lim).map(|(k, v)| (k, [v])).collect();
    success(map)
}
fn check_live(c: &AtomicBool, until: TInstant) -> Result<()> {
    ensure!(!c.load(Relaxed), MetaErr("canceled"));
    ensure!(TInstant::now() < until, MetaErr("timed out"));
    Ok(())
}
fn finish_local(res: JoinRes, st: SC, kind: &str) -> Response {
    match res {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => query_err(None, e, st, kind),
        Err(e) => error(SC::INTERNAL_SERVER_ERROR, "internal", e),
    }
}

fn parse_visible_names_json(raw: &[u8]) -> Result<BTreeSet<String>> {
    #[derive(serde::Deserialize)]
    struct NamesResp {
        data: Vec<String>,
    }
    let parsed: NamesResp = serde_json::from_slice(raw)?;
    Ok(parsed.data.into_iter().collect())
}

fn select_scoped_metadata(
    snap: Snapshot,
    lim: usize,
    f: Option<String>,
    sels: Sels,
    w: Ex,
) -> Result<Response> {
    let (_p, check) = (w.3, || check_live(&w.1, w.2));
    check()?;
    let refs: Vec<_> = sels
        .iter()
        .map(|s| {
            (&s.matchers[..], move |idx: usize, v: &str| {
                s.matches(idx, v)
            })
        })
        .collect();
    let mut derived = BTreeSet::new();
    if snap.has_rollups() {
        let mem = snap.config().query_memory_mib << 20;
        let max = snap.config().query_max_series;
        for s in &sels {
            let ex = snap.derived(
                &s.matchers,
                i64::MIN,
                i64::MAX,
                mem,
                |idx, v| s.matches(idx, v),
                check,
            )?;
            derived.extend(ex.into_iter().map(|(k, _)| k));
            ensure!(derived.len() <= max, "too many derived series");
        }
    }
    let ex: Vec<Vec<u8>> = derived.into_iter().collect();
    let names_json =
        snap.label_values_matching_json(model::NAME, &refs, i64::MIN, i64::MAX, 0, &ex, check)?;
    let allowed = parse_visible_names_json(&names_json)?;
    let meta = snap.metadata();
    let filtered = meta.iter().filter(|(k, _)| allowed.contains(k.as_str()));
    Ok(format_meta(lim, f.as_deref(), filtered))
}

async fn run_info(i: Inlet, req: InfoReq, w: Ex) -> Response {
    match &i.target {
        Target::Local(b) => {
            if let Err(e) = check_live(&w.1, w.2) {
                return query_err(None, e, SC::BAD_REQUEST, "bad_data");
            }
            let snap = b.db.snapshot();
            let (kind, req) = match req {
                InfoReq::Meta(lim, f, None) => {
                    let _p = w.3;
                    return format_meta(lim, f.as_deref(), &*snap.metadata());
                }
                InfoReq::Meta(lim, f, Some(rbac_sels)) => {
                    let compiled: Sels = match rbac_sels
                        .iter()
                        .map(|s| query::compile_selector(s))
                        .collect()
                    {
                        Ok(c) => c,
                        Err(e) => return error(SC::FORBIDDEN, "forbidden", e),
                    };
                    let job =
                        spawn_blocking(move || select_scoped_metadata(snap, lim, f, compiled, w));
                    return finish_local(job.await, SC::BAD_REQUEST, "bad_data");
                }
                InfoReq::Match(k, q) => (k, q),
            };
            let sels: Result<Sels> = req.0.iter().map(|s| query::compile_selector(s)).collect();
            let compiled = match sels {
                Ok(c) => c,
                Err(e) => return bad(e),
            };
            let job = spawn_blocking(move || select_info(snap, req, compiled, kind, w));
            finish_local(job.await, SC::BAD_REQUEST, "bad_data")
        }
        Target::Cluster(gw) => {
            let (spec, lim, series, meta) = match req {
                InfoReq::Meta(lim, f, rbac_sels) => {
                    (Scan::Metadata, 0, false, Some((lim, f, rbac_sels)))
                }
                InfoReq::Match(k, InfoQuery(selectors, lo, hi, lim)) => {
                    for s in &selectors {
                        if let Err(e) = query::parse_selector(s) {
                            return bad(e);
                        }
                    }
                    let series = matches!(k, Info::Series);
                    let sc = match k {
                        Info::Series => Scan::Labels { selectors, lo, hi },
                        Info::Names => Scan::LabelNames { selectors, lo, hi },
                        Info::Values(name) => Scan::LabelValues {
                            name,
                            selectors,
                            lo,
                            hi,
                        },
                    };
                    (sc, lim, series, None)
                }
            };
            let _p = w.3;
            let allowed_metrics = if let Some((_, _, Some(ref selectors))) = meta {
                let lv_spec = Scan::LabelValues {
                    name: model::NAME.into(),
                    selectors: selectors.clone(),
                    lo: i64::MIN,
                    hi: i64::MAX,
                };
                let lv = match timeout_at(w.2, gw.scan(lv_spec, w.2, w.1.clone())).await {
                    Ok(Ok(d)) => d,
                    Ok(Err(_)) if w.1.load(Relaxed) => {
                        return unavail("canceled", "query canceled");
                    }
                    Ok(Err(e)) => return gw_err(gw, e),
                    Err(_) => return unavail("timeout", "query timed out"),
                };
                let set: BTreeSet<String> = lv
                    .derived
                    .into_iter()
                    .filter_map(|s| String::from_utf8(s).ok())
                    .collect();
                Some(set)
            } else {
                None
            };
            let data = match timeout_at(w.2, gw.scan(spec, w.2, w.1.clone())).await {
                Ok(Ok(d)) => d,
                Ok(Err(_)) if w.1.load(Relaxed) => return unavail("canceled", "query canceled"),
                Ok(Err(e)) => return gw_err(gw, e),
                Err(_) => return unavail("timeout", "query timed out"),
            };
            if let Some((lim, f, _)) = meta {
                if let Some(allowed) = allowed_metrics {
                    let filtered = data
                        .metadata
                        .iter()
                        .filter(|(k, _)| allowed.contains(k.as_str()));
                    return format_meta(lim, f.as_deref(), filtered);
                }
                return format_meta(lim, f.as_deref(), &data.metadata);
            }
            if !series {
                let take = if lim == 0 { usize::MAX } else { lim };
                let it = data
                    .derived
                    .into_iter()
                    .filter_map(|s| String::from_utf8(s).ok());
                return success(it.take(take).collect::<Vec<_>>());
            }
            if let Err(e) = data.rows.iter().try_for_each(|r| model::check_key(&r.key)) {
                return unavailable(gw, e);
            }
            let ks = data.rows.iter().map(|r| r.key.as_slice());
            format_info_keys(&Info::Series, lim, [], ks, None)
                .unwrap_or_else(|e| unavailable(gw, e))
        }
    }
}

fn select_info(snap: Snapshot, req: InfoQuery, sels: Sels, kind: Info, w: Ex) -> Result<Response> {
    let (_p, check) = (w.3, || check_live(&w.1, w.2));
    let (lo, hi, lim, max) = (req.1, req.2, req.3, snap.config().query_max_series);
    let refs: Vec<_> = sels
        .iter()
        .map(|s| (&s.matchers[..], move |i: usize, v: &str| s.matches(i, v)))
        .collect();
    if !matches!(kind, Info::Series) && (sels.is_empty() || !snap.has_rollups()) {
        let fast = match (&kind, sels.is_empty()) {
            (Info::Values(n), true) => snap.try_fast_label_values_json(n, lo, hi, lim)?,
            (Info::Names, true) => snap.try_fast_label_names_json(lo, hi, lim)?,
            (Info::Values(n), false) => {
                snap.try_fast_label_values_matching_json(n, &refs, lo, hi, lim)?
            }
            (Info::Names, false) => snap.try_fast_label_names_matching_json(&refs, lo, hi, lim)?,
            _ => None,
        };
        if let Some(b) = fast {
            return Ok(json_resp(200, b.into()));
        }
    }
    let mut derived = BTreeSet::new();
    if snap.has_rollups() {
        let mem = snap.config().query_memory_mib << 20;
        for s in &sels {
            let ex = snap.derived(&s.matchers, lo, hi, mem, |i, v| s.matches(i, v), check)?;
            derived.extend(ex.into_iter().map(|(k, _)| k));
            ensure!(derived.len() <= max, "too many derived series");
        }
    }
    let mut ex: Vec<Vec<u8>> = derived.into_iter().collect();
    let res = match &kind {
        Info::Values(n) => {
            Some(snap.label_values_matching_json(n, &refs, lo, hi, lim, &ex, check)?)
        }
        Info::Names => Some(snap.label_names_matching_json(&refs, lo, hi, lim, &ex, check)?),
        Info::Series if ex.is_empty() => {
            snap.try_series_matching_json(&refs, lo, hi, lim, max, check)?
        }
        Info::Series => None,
    };
    if let Some(b) = res {
        return Ok(json_resp(200, b.into()));
    }
    let mut ids: Vec<SeriesId> = vec![];
    for s in &sels {
        ids.extend(snap.try_matching(&s.matchers, usize::MAX, |i, v| s.matches(i, v), check)?);
    }
    if !sels.is_empty() {
        ids.sort_unstable();
        ids.dedup();
    }
    let mut present = Vec::new();
    for b in ids.chunks(1024) {
        check()?;
        present.clear();
        for (&id, ok) in b.iter().zip(snap.present(b, lo, hi)?) {
            if ok {
                present.push(id);
            }
        }
        if !present.is_empty() {
            ex.extend(snap.keys(&present));
            let ok = ex.len() <= max + 1024 || snap.config().cluster_ha.is_some();
            ensure!(ok, "series selection limit exceeded");
        }
    }
    format_info_keys(&kind, lim, [], ex.iter().map(Vec::as_slice), Some(max))
}

fn unavailable(db: &Gateway, e: impl Display) -> Response {
    db.metrics().incomplete.fetch_add(1, Relaxed);
    tracing::warn!(error = %e, "incomplete cluster query");
    with_retry(unavail("unavailable", "required data unavailable"))
}
fn query_err(gw: Option<&Gateway>, err: anyhow::Error, st: SC, kind: &str) -> Response {
    if let Some(c) = err.downcast_ref::<ColdFailure>() {
        return match (gw, c) {
            (Some(_), ColdFailure::Quota) => Denied::Quota.into_response(),
            (None, ColdFailure::Quota) => error(SC::TOO_MANY_REQUESTS, "execution", err),
            (Some(g), ColdFailure::Unavailable) => unavailable(g, err),
            (None, ColdFailure::Unavailable) => unavail("unavailable", err),
        };
    }
    if err.is::<SelectionLimit>() {
        return error(SC::UNPROCESSABLE_ENTITY, "execution", err);
    }
    if let Some(m) = err.downcast_ref::<MetaErr>() {
        return unavail(["timeout", "canceled"][(m.0 == "canceled") as usize], err);
    }
    gw.map_or_else(|| error(st, kind, &err), |g| unavailable(g, &err))
}
fn gw_err(gw: &Gateway, err: anyhow::Error) -> Response {
    query_err(Some(gw), err, SC::SERVICE_UNAVAILABLE, "unavailable")
}

async fn cluster_archive(S(i): S<Inlet>) -> Response {
    let (gw, dl) = (i.gw(), TInstant::now() + Duration::from_secs(15));
    let Ok(v) = gw.scan(Scan::Archive, dl, Arc::default()).await else {
        return unavailable(gw, "archive scan failed");
    };
    match decode_json_slices(&v.archives) {
        Ok(shards) => success(json!({"shards": shards})),
        Err(e) => unavailable(gw, e),
    }
}
