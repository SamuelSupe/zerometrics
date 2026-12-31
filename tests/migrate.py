"""Remote protocol migration with lost ACKs and an incomplete last window."""
import argparse
import contextlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile
import threading
import time
from urllib.parse import urlsplit

from multi import Cluster, control, otlp, raw, series, single, tenancy, values


@contextlib.contextmanager
def relay(endpoint, cut):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*a):
            pass

        def do_POST(self):
            conn = HTTPConnection(urlsplit(endpoint).netloc,timeout=10)
            try:
                conn.request("POST",self.path,self.rfile.read(int(self.headers["Content-Length"])),dict(self.headers))
                reply = conn.getresponse()
                data = reply.read()
                calls.append(reply.status)
                if len(calls)==cut:
                    self.close_connection=True
                    return
                self.send_response(reply.status)
                for name,value in reply.getheaders():
                    if name.lower() in ("content-type","content-encoding") or name.lower().startswith("x-"):
                        self.send_header(name,value)
                self.send_header("Content-Length",str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            finally:
                conn.close()
    calls=[]
    with ThreadingHTTPServer(("127.0.0.1",0), Handler) as server:
        t=threading.Thread(target=server.serve_forever,daemon=True)
        t.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}",calls
        finally:
            server.shutdown()
            t.join()


def exercise(binary, root):
    project=Path(__file__).resolve().parents[1]
    tool,wire=root/"migrate",root/"verify"
    for dest,path in [(tool,"./cmd/zmmigrate"),(wire,"../tests/compat/remote_read.go")]:
        subprocess.run(["go","build","-mod=readonly","-o",dest,path],cwd=project/"bench",check=True)
    archive=root/"chunks"
    token=root/"bearer"
    def run(mode,*args,ok=True):
        p=subprocess.run([tool,mode,"-dir",archive,"-retries","0","-token-file",token,*map(str,args)],
                         text=True,capture_output=True,timeout=25)
        assert (p.returncode==0)==ok,(mode,p.stdout,p.stderr)
        return json.loads(p.stdout) if ok else p.stderr
    t=int(time.time()-95)*1000
    with single(binary,root/"local") as (_,s,_),relay(s,2) as (src,calls):
        token.write_text(tenancy.bearer(scope="read"))
        stale=struct.unpack("<d",struct.pack("<Q",0x7ff0000000000002))[0]
        assert raw(s,"101",series({"__name__":"rr_total","job":"wire"},
                         [(t-1,0),(t,1),(t+1,stale),(t+2,3),(t+3,4),(t+60001,9)])+
                         series({"__name__":"skip"},[(t,5)]))[0]==204
        for i,nums in [(1,(5,8)),(0,(2,3))]:
            for f,n in zip([otlp.exponential,otlp.delta],nums):
                assert otlp.push(s,f((t+i*60000)*10**6,n))==0
        opts=["-url",src+"/api/v1/read","-tenant","101","-window","30s",
              "-start-ms",t,"-end-ms",t+60000,"-match","__name__!~skip|bogus","-match","__name__=~.+"]
        run("export",*opts,ok=False)
        assert calls==[200,200] and not (archive/"manifest.json").exists()
        with (archive/"parts.jsonl").open("ab") as f:
            f.write(b'{"index":')
        run("export",*opts,"-end-ms",t+7,ok=False)
        r=run("export",*opts)
        assert r["parts"]==3 and r["samples"]==8 and len(calls)==4,(r,calls)
        pin=["-digest",r["digest"]]
        assert run("verify",*pin)==r
        assert run("export",*opts)==r and len(calls)==4
        print("uncommitted export suffix recovered, empty window, interval and filter pins verified")
    with Cluster(binary,root/"rf3",shards=2,slots=4) as c:
        token.write_text(tenancy.bearer(scope="write"))
        c.launch()
        q=c.urls[c.selects[1]]
        with relay(c.urls[c.inserts[0]],4) as (dst,calls):
            args=[*pin,"-url",dst+"/api/v1/write","-tenant","101","-batch-samples","2"]
            last=sorted(archive.glob("*.snappy"))[-1]
            data=last.read_bytes()
            last.write_bytes(data[:-1])
            run("import",*args,ok=False)
            assert not calls
            last.write_bytes(data)
            run("import",*args,"-digest","7"*64,ok=False)
            assert not calls
            run("import",*args,ok=False)
            assert calls==[204]*4,calls
            out=run("import",*args)
            assert out["resumed_after"]==2 and len(calls)==5,(out,calls)
            assert run("import",*args)["resumed_after"]==3 and len(calls)==5
            subprocess.run([wire,q,str(t)],env={**os.environ,"ZM_TEST_TOKEN":tenancy.bearer(scope="read")},check=True)
            assert not values(q,"101","skip",time=t/1000+1)
            assert not values(q,"101","rr_total",time=(t-1)/1000)
            assert values(q,"101","rr_total",time=t/1000+61)[0]["value"][1]=="4"
            print("late corruption blocked before any write, v2 lost ACK replayed, raw stale bits and histograms preserved")


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--binary",required=True)
    with tempfile.TemporaryDirectory() as tmp:
        exercise(parser.parse_args().binary,Path(tmp))
