"""Real Prometheus remote_read plus byte-level interoperability for both response modes."""
import argparse
import os
from pathlib import Path
import struct
import subprocess
import tempfile
import time

from multi import Cluster, get, otlp, single, tenancy
from e2e import field, http, port, process, query, series, snappy_literal, varint, wait_ready, write


def execute(w,q,root,helper,c=None):
    t=int(time.time()-95)*1000
    stale=struct.unpack("<d",struct.pack("<Q",0x7ff0000000000002))[0]
    payload=series({"__name__":"rr_total","job":"wire"},[(t-1,0),(t,1),(t+1,stale),(t+2,3),(t+3,4)])
    assert write(w,payload)[0]==204
    for i,nums in [(1,(5,8)),(0,(2,3))]:
        for f,n in zip([otlp.exponential,otlp.delta],nums):
            assert otlp.push(w,f((t+i*60000)*10**6,n))==0
    def verify():
        subprocess.run([helper,q,str(t)],env={**os.environ,"ZM_TEST_TOKEN":tenancy.bearer(scope="read")},check=True)
        assert get(q,"101","status/queries")["recent"][0]["kind"]=="remote_read"
    verify()
    name=field(2,"__name__")+field(3,"rr_total")
    sub=b"\x08"+varint(t)+b"\x10"+varint(t+2)+field(3,name)
    data=field(1,sub)
    headers={"Content-Encoding":"snappy","Content-Type":"application/x-protobuf"}
    def check(body,code,base=q):
        status,_,resp=http(base+"/api/v1/read",snappy_literal(body),headers)
        assert status==code,(status,code,resp[:100])
    check(data,200)
    check(data+b"\x10\x3c",400)
    check(field(1,field(3,b"\x08\x07"+name)),400)
    check(field(1,field(3,b"\x08\x02"+field(2,"job")+field(3,"["))),400)
    assert http(q+"/api/v1/read",b"invalid",headers)[0]==400
    assert http(q+"/api/v1/read",b"invalid",headers,auth=False)[0]==401
    assert http(q+"/api/v1/read",snappy_literal(data),dict(headers,**tenancy.headers(scope="write")),auth=False)[0]==403
    cfg=root/"client.yml"
    cfg.write_text(f"""
remote_read:
  - url: {q}/api/v1/read
    read_recent: true
    authorization:
      credentials: {tenancy.bearer(scope="read")}
    headers:
      X-Scope-OrgID: "101"
""")
    addr=f"127.0.0.1:{port()}"
    base="http://"+addr
    with process(["prometheus","--config.file="+str(cfg),"--storage.tsdb.path="+str(root/"remote-tsdb"),
                  "--web.listen-address="+addr],root/"prom.log") as p:
        wait_ready(p,base)
        for expr,expected in [('sum(rr_total{job=~"wi.*",env!="gone"})',"4"),
                              ('histogram_count(zm_latency)',"7"),('zm_delta_total',"11")]:
            rows=query(base,expr,t/1000+60,auth=False)
            assert len(rows)==1 and rows[0]["value"][1]==expected,(expr,rows)
        assert query(base,"rr_total",(t+1)/1000,auth=False)==[]
    print("real Prometheus read_recent, matching, histograms, stale markers and malformed requests passed")
    if c:
        check(data,404,w)
        # Both opens complete on disk, then the transport loses their
        # replies after a delay. Remote Read cannot restart a partial body.
        links = c.root/"links"
        links.mkdir(exist_ok=True)
        drops = [links/f"{node}-lose-open" for node in c.nodes[:2]]
        for flag in drops:
            flag.touch()
        check(data,200)
        assert not any(flag.exists() for flag in drops)
        c.stop(c.nodes[0],kill=True)
        verify()
        c.stop(c.nodes[1],kill=True)
        check(data,503)
        check(data+b"\x10\x01",503)
        print("remote read R=2 succeeded, missing coverage refused for both modes")


if __name__=="__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("--binary",required=True)
    args=ap.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        helper=root/"rr-verify"
        subprocess.run(["go","build","-mod=readonly","-o",helper,"../tests/compat/remote_read.go"],
                       check=True,cwd=Path(__file__).resolve().parents[1]/"bench")
        with single(args.binary,root/"local") as (_,q,_):
            execute(q,q,root/"local",helper)
        with Cluster(args.binary,root/"cluster",shards=2,slots=4) as c:
            c.launch()
            execute(c.urls[c.inserts[0]],c.urls[c.selects[1]],c.root,helper,c)
