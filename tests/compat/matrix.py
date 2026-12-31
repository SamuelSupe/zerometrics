"""Targeted probes derived from the pinned reference registry, plus HTTP edges."""
import base64
import re
import struct
from e2e import field, varint, sample, snappy_literal

BASE=1_704_067_200_000
NOW=BASE+8*60_000
VECTOR="probe_total"
RANGE="probe_total[5m]"

def sliding():
    """Refresh a dashboard with counters that reset inside the shared history."""
    def batch(rows):
        symbols=["","__name__","calls_total","host","a","b","c","group","web","db"]
        payload=b"".join(field(4,s) for s in symbols)
        count=0
        for host,points in rows:
            labels=bytes([1,2,3,symbols.index(host),7,9 if host=="c" else 8])
            data=field(1,labels)
            for t,v in points:
                data+=field(2,sample(BASE+t*1000,v))
                count+=1
            payload+=field(5,data)
        return {"count":count,"block":base64.b64encode(snappy_literal(payload)).decode()}
    yield batch([(host,[(i*10,((i*j)%31)/7) for i in range(91)]) for j,host in enumerate("abc",1)])
    yield batch([("a",[(990,24.)])])
    funcs=("rate","irate","increase","delta","idelta","resets","changes","count_over_time",
           "min_over_time","max_over_time","sum_over_time","avg_over_time","last_over_time","present_over_time")
    expressions=[f"{f}(calls_total[5m])" for f in funcs]
    expressions.extend(f"{ag} by (group) (rate(calls_total[5m]))" for ag in ("sum","min","max","avg","count","group"))
    expressions.extend(["increase(calls_total[5m] @ end())","rate(calls_total[5m] offset 1m)",
                        "sum(rate(calls_total[5m]))+time()", "last_over_time(calls_total[5s])"])
    def request(expr,shift):
        return {"expr":expr,"range":True,"start":BASE+300_000+shift,"end":BASE+720_000+shift,
                "step":10_000,"ordered":True,"group_name":"sliding","success":True}
    for expr in expressions:
        for shift in (0,10_000,30_000):
            yield request(expr,shift)
    yield batch([("a",[(415,777.)])])
    for expr in ("sum by (group) (rate(calls_total[5m]))","increase(calls_total[5m])"):
        yield request(expr,30_000)
        yield request(expr,40_000)

def fixture():
    symbols=[""]
    def intern(s):
        if s not in symbols:symbols.append(s)
        return varint(symbols.index(s))
    records=[]
    count=0
    for name,instance in [(VECTOR,"a"),(VECTOR,"b"),("probe_hist","a"),("请求总量","a")]:
        labels={"__name__":name,"job":"test","instance":instance}
        if name=="请求总量":labels["服务"]="示例"
        refs=b"".join(intern(k)+intern(v) for k,v in sorted(labels.items()))
        row=field(1,refs)
        for i in range(13):
            when=BASE+60_000*i
            if name=="probe_hist":
                # Exponential histogram with two nonempty positive buckets.
                n=i+1
                h=b"\x08"+varint(3*n)+b"\x19"+struct.pack("<d",4*n)
                h+=field(11,b"\x08\x02\x10\x02")+field(12,varint(2*n)+varint(2*n))
                h+=b"\x78"+varint(when)
                row+=field(3,h)
            else:
                row+=field(2,sample(when,(i+1)*(1 if instance=="a" else 2))+b"\x18"+varint(BASE-60_000))
            count+=1
        records.append(field(5,row))
    payload=b"".join(field(4,s) for s in symbols)+b"".join(records)
    return {"count":count,"block":base64.b64encode(snappy_literal(payload)).decode()}

def function(name,sig):
    overrides={
        "absent":"missing", "absent_over_time":"missing[5m]",
        "clamp":"probe_total,1,10",
        "label_join":'probe_total,"result","/","job","instance"',
        "label_replace":'probe_total,"result","$1","instance","(.+)"',
        "scalar":"sum(probe_total)",
        "histogram_fraction":"1,2,probe_hist",
        "histogram_quantile":"0.75,probe_hist",
        "histogram_quantiles":'probe_hist,"quantile",0.5,0.95',
        "sort_by_label":'probe_total,"instance"',
        "sort_by_label_desc":'probe_total,"instance"',
        "double_exponential_smoothing":"probe_total[5m],0.2,0.1",
        "info":"probe_total",
        "predict_linear":"probe_total[5m],60",
    }
    if name in overrides:args=overrides[name]
    else:
        params={"vector":"probe_hist" if name.startswith("histogram_") else VECTOR,"matrix":RANGE,"scalar":"0.5"}
        args=",".join(params[t] for t in sig["args"] or [])
    return f"{name}({args})"

def operator(op):
    if op in ("and","or","unless"):return f'{VECTOR} {op} {VECTOR}{{instance="a"}}'
    if op in ("<",">","<=",">=","==","!="):return f"{VECTOR} {op} bool 9"
    if op in ("=~","!~"):return f'{VECTOR}{{instance{op}"a"}}'
    if op in (">/","</"):return f"probe_hist {op} 1.5"
    if op in ("bottomk","topk","limitk"):return f"{op}(1,{VECTOR})"
    if op in ("quantile","limit_ratio"):return f"{op}(0.5,{VECTOR})"
    if op=="count_values":return 'count_values("value",probe_total)'
    if op=="@":return f"{VECTOR} @ {NOW//1000-60}"
    if op in ("+","-","*","%","/","^","atan2","bitand","bitxor","bitor"):return f"{VECTOR} {op} 2"
    return f"{op}({VECTOR})"

def cases(info):
    yield fixture()
    syntax={
        "anchored":"increase(probe_total[5m] anchored)",
        "smoothed":"rate(probe_total[5m] smoothed)",
        "at_modifier":operator("@"),"negative_offset":"probe_total offset -1m",
        "bool":"probe_total > bool 10","by":"sum by (job) (probe_total)",
        "duration_expr":"max_over_time(probe_total[1m+4m])",
        "group_left":"probe_total / on(job) group_left sum by(job) (probe_total)",
        "group_right":"sum by(job) (probe_total) / on(job) group_right probe_total",
        "ignoring":"probe_total / ignoring(instance) group_left sum by(job) (probe_total)",
        "on":"probe_total + on(instance) probe_total",
        "offset":"probe_total offset 1m", "per_query_lookback_delta":"probe_total",
        "subqueries":"max_over_time(sum(probe_total)[5m:1m])",
        "unquoted_utf8_names":'请求总量{服务="示例"}',
        "without":"avg without(instance) (probe_total)",
        "delayed_name_removal":'count by(__name__) (rate(probe_total[3m]))',
        "per_step_stats":"probe_total",
        "type_and_unit_labels":"probe_total",
        **{op:f"probe_total + {op}(0) probe_total" for op in ("fill","fill_left","fill_right")},
    }
    def make(expr,ranged=False,**extra):
        return dict(expr=expr,range_=ranged,start=NOW-120_000 if ranged else NOW,end=NOW,step=30_000,
                    ordered=bool(re.match(r"^(sort|sort_desc|sort_by_label|sort_by_label_desc|topk|bottomk)\b",expr)),**extra)
    def query(expr,ranged=False,**extra):
        q=make(expr,ranged,**extra)
        q["range"]=q.pop("range_")
        return q
    for group,features in sorted(info["features"].items()):
        for name,enabled in sorted(features.items()):
            if group=="promql_functions":expr=function(name,info["signatures"][name])
            elif group=="promql_operators":expr=operator(name)
            elif group=="promql":expr=syntax[name]
            else:raise ValueError(group)
            params={}
            if name=="per_query_lookback_delta":
                params.update(lookback_delta="10s",time=NOW//1000+15)
            if name=="per_step_stats":params["stats"]="all"
            # These three options change execution semantics rather than
            # rejecting syntax. Compare their actual default behavior.
            success=enabled or name in ("per_step_stats","delayed_name_removal","type_and_unit_labels")
            yield query(expr,feature=name,group_name=group,enabled=enabled,params=params,success=success)
            if enabled:
                yield query(expr,True,feature=name,group_name=group,enabled=True,post=True,success=True,
                            params={"lookback_delta":"20s"} if name=="per_query_lookback_delta" else {})
    for ranged in (False,True):
        for key,values in {
            "limit":["1","0","-1","x"],"timeout":["10s","1.25","0","bad"],
            "lookback_delta":["90s","0.5","bad"],"stats":["true","all","any"],
        }.items():
            for val in values:
                yield query(VECTOR,ranged,group_name="http",params={key:val})
        for v in ("true","false","nope"):
            yield query("increase(probe_total[4m])",ranged,headers={"X-Prometheus-Use-Start-Timestamps":v},group_name="http")
        for expr in ("","sum(","unknownfn(probe_total)","probe_total + probe_total[1m]"):
            yield query(expr,ranged,group_name="http",success=False)
    for params in ({"start":"bad"},{"end":"bad"},{"end":0},{"step":"-1"},{"step":"0"},{"step":"wrong"},
                   {"step":"1ms"},{"step":"15s"},{"step":"0.125"},{"step":"1e100"},{"step":"1m30s"}):
        yield query(VECTOR,True,params=params,group_name="http")
    for time in ("bad","2024-01-01T00:08:00Z","1704067680.0009","1704067680.9998"):
        yield query(VECTOR,params={"time":time},group_name="http")
