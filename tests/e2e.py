"""Black box checks. Run on Linux inside OrbStack with the release binary and Prometheus 3.17.0 on PATH."""
import argparse
import tenancy
import contextlib
import json
import os
import pathlib
import random
import socket
import struct
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


# When the service runs through the cross-architecture loader, Python still
# sees the guest CPU. Only the optional kernel counter checks use this target.
KERNEL_ARCH = os.environ.get("ZM_TEST_ARCH", os.uname().machine)


def expect_byte_shuffle():
    # A cross-architecture runner can have a different CPU feature set.
    # Only require instruction extensions visible on the native test CPU.
    return KERNEL_ARCH == "aarch64" or (
        KERNEL_ARCH == os.uname().machine == "x86_64"
        and "ssse3" in pathlib.Path("/proc/cpuinfo").read_text().split())


def ports(count):
    # Bind the whole set at once, including gRPC. A listener using port 0
    # during simultaneous startup could claim a peer's pending HTTP address.
    with contextlib.ExitStack() as stack:
        listeners = [stack.enter_context(socket.socket()) for _ in range(count)]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        return [listener.getsockname()[1] for listener in listeners]


def port():
    return ports(1)[0]


def reserve_listener(candidates):
    # Keep a Linux abstract socket through exec and restarts. The TCP
    # reservation must be released before bind, so it cannot protect that
    # window across concurrent ARM and x86 test suites by itself.
    for _ in range(100):
        p = random.choice(candidates)
        lease = socket.socket(socket.AF_UNIX)
        held = socket.socket()
        try:
            lease.bind(f"\0zerometrics.cluster.{p}")
            held.bind(("0.0.0.0", p))
        except OSError:
            lease.close()
            held.close()
            continue
        return p, lease, held
    raise OSError("no local fixture ports")


def loopback_addrs(count, *, stack=None, candidates=range(15000, 31500)):
    if stack is None:
        return [f"127.0.0.1:{n}" for n in ports(count)]
    # The differential suite starts independent reference servers in
    # parallel. Keep their ports outside Linux's ephemeral client range.
    result = []
    for _ in range(count):
        n, lease, held = reserve_listener(candidates)
        stack.enter_context(lease)
        held.close()
        result.append(f"127.0.0.1:{n}")
    return result


def http(url, data=None, headers=None, timeout=10, *, auth=True):
    extra = tenancy.headers() if auth else {}
    req = urllib.request.Request(url, data=data, headers={**extra, **(headers or {})})
    try:
        response = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as err:
        response = err
    with response:
        return response.status, response.headers, response.read()


def wait_ready(proc, base, timeout=30):
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        if proc.poll() is not None:
            raise RuntimeError(f"{proc.args[0]} exited ({proc.returncode})")
        try:
            if http(base + "/-/ready", timeout=1)[0] == 200:
                return time.monotonic()-start
        except OSError:
            pass
        time.sleep(0.02)
    raise TimeoutError(base)


@contextlib.contextmanager
def process(command, log):
    with open(log, "ab") as out:
        p = subprocess.Popen(command, stdout=out, stderr=subprocess.STDOUT)
        try:
            yield p
        except BaseException:
            print(pathlib.Path(log).read_text()[-3000:])
            raise
        finally:
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(10)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()


def get(base, path, *, auth=True, headers=None, **params):
    status, _, data = http(base + "/api/v1/" + path + "?" + urllib.parse.urlencode(params, doseq=True),
                           auth=auth, headers=headers)
    assert status == 200, (status, data)
    result = json.loads(data)
    assert result["status"] == "success", result
    return result["data"]


def query(base, expr, at=None, *, auth=True):
    return get(base,"query",auth=auth,query=expr,**({} if at is None else {"time": at}))["result"]


def verify_sync_histogram(base):
    status,_,payload=http(base+"/metrics")
    assert status==200
    data={name:float(value) for line in payload.decode().splitlines()
          if line.startswith("zerometrics_wal_") for name,value in [line.rsplit(" ",1)]}
    prefix="zerometrics_wal_sync_duration_seconds"
    buckets={float(k.split('"')[1]):v for k,v in data.items() if k.startswith(prefix+"_bucket{")}
    assert 0.1 in buckets and buckets[float("inf")]==data[prefix+"_count"]>0
    counts=[buckets[k] for k in sorted(buckets)]
    assert counts==sorted(counts)
    assert data[prefix+"_count"]==data["zerometrics_wal_syncs_total"]
    assert data[prefix+"_sum"]==data["zerometrics_wal_sync_seconds_total"]>0


def varint(n):
    data=bytearray()
    while n>=128:
        data.append(128|(n&127))
        n >>= 7
    data.append(n)
    return bytes(data)


def field(tag, data):
    if isinstance(data, str):
        data=data.encode()
    return varint(tag*8+2)+varint(len(data))+data


def snappy_literal(data):
    n=len(data)-1
    size=max(1,(n.bit_length()+7)//8)
    header=bytes([n<<2]) if n<60 else bytes([(59+size)<<2])+n.to_bytes(size,"little")
    return varint(len(data))+header+data


def sample(t, v):
    return b"\x09"+struct.pack("<d", v)+b"\x10"+varint(t)


def series(labels, samples):
    pairs = b"".join(field(1,field(1,k)+field(2,v)) for k,v in sorted(labels.items()))
    return field(1,pairs+b"".join(field(2,sample(t,v)) for t,v in samples))


def write(base, data, version=1, *, auth=True, headers=None):
    proto="prometheus.WriteRequest" if version==1 else "io.prometheus.write.v2.Request"
    return http(base+"/api/v1/write",snappy_literal(data),{
        "Content-Type":"application/x-protobuf;proto="+proto, "Content-Encoding":"snappy",
        "X-Prometheus-Remote-Write-Version":"0.1.0" if version==1 else "2.0.0", **(headers or {})}, auth=auth)


class Fixture(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type","text/plain; version=0.0.4; charset=utf-8")
        self.end_headers()
        self.wfile.write(b'# HELP zm_probe_total Probe\n# TYPE zm_probe_total counter\nzm_probe_total{host="h1"} 123\n')

    def log_message(self,*args):
        pass


def real_sender(prometheus, tmp, base, read_base=None):
    fixture = ThreadingHTTPServer(("127.0.0.1",0),Fixture)
    threading.Thread(target=fixture.serve_forever,daemon=True).start()
    addr=f"127.0.0.1:{port()}"
    config = tmp / "prometheus.yml"
    config.write_text(f"""
global:
  scrape_interval: 1s
  scrape_timeout: 900ms
scrape_configs:
  - job_name: probe
    static_configs:
      - targets: ['127.0.0.1:{fixture.server_port}']
remote_write:
  - url: {base}/api/v1/write
    authorization:
      credentials: {tenancy.bearer(scope="write")}
    headers:
      X-Scope-OrgID: "101"
    protobuf_message: prometheus.WriteRequest
    write_relabel_configs:
      - target_label: transport
        replacement: v1
    queue_config:
      batch_send_deadline: 100ms
  - url: {base}/api/v1/write
    authorization:
      credentials: {tenancy.bearer(scope="write")}
    headers:
      X-Scope-OrgID: "101"
    protobuf_message: io.prometheus.write.v2.Request
    write_relabel_configs:
      - target_label: transport
        replacement: v2
    queue_config:
      batch_send_deadline: 100ms
""")
    try:
        with process([prometheus, "--config.file="+str(config),"--storage.tsdb.path="+str(tmp/"prom"),
                      "--web.listen-address="+addr],tmp/"prom.log") as prom:
            wait_ready(prom,"http://"+addr)
            for _ in range(200):
                result=query(read_base or base,'zm_probe_total{host="h1"}')
                observed={r["metric"]["transport"]:r["value"][1] for r in result}
                if observed=={"v1":"123","v2":"123"}:
                    assert get(read_base or base,"label/transport/values",**{"match[]":"zm_probe_total"})==["v1","v2"]
                    assert query("http://"+addr,"sum(zm_probe_total)")[0]["value"][1]=="123"
                    print("real Prometheus Remote Write v1 and v2:",observed,flush=True)
                    return
                time.sleep(0.1)
            raise AssertionError(observed)
    finally:
        fixture.shutdown()
        fixture.server_close()

def admission(binary,tmp):
    config=tenancy.local(tmp,max_request_mib=1,max_ingest_mib=1)
    addr=f"127.0.0.1:{port()}"
    base="http://"+addr
    cmd=[binary,"--config",str(config),"--data-dir",str(tmp/"admission"),
         "--http-addr",addr,"--grpc-addr","127.0.0.1:0"]
    with process(cmd,tmp/"small.log") as server:
        wait_ready(server,base)
        t=int(time.time()*1000)-50_000
        labels={"__name__":"admission_total"}
        # Decoding fits the HTTP limit. The queued model needs more than 1 MiB.
        payload=series(labels,((t+i,i) for i in range(40_000)))
        status,headers,_=write(base,payload)
        assert status==503 and headers["Retry-After"]=="1",status
        assert http(base+"/-/ready")[0]==200 and not query(base,"admission_total")
        assert write(base,series(labels,[(t,0.)]))[0]==204
        symbols=b"".join(field(4,s) for s in ("","__name__","admission_total"))
        def v2(points):
            return symbols+field(5,field(1,b"\x01\x02")+b"".join(field(2,sample(at,v)) for at,v in points))
        for points,status,accepted in [
            ([(t,1.),(t+1,2.)],400,1),
            ([(t+1,2.)],204,1),
            ([(t-8_000_000,19.)],400,0),
        ]:
            actual,headers,_=write(base,v2(points),2)
            assert actual==status,(actual,status)
            for kind,written in [("Samples",accepted),("Histograms",0),("Exemplars",0)]:
                assert headers[f"X-Prometheus-Remote-Write-{kind}-Written"]==str(written),headers
        points=query(base,"admission_total[5m]")[0]["values"]
        assert [float(v) for _,v in points]==[0.,2.],points
        print("backpressure, v2 partial feedback, idempotent replay and time rejection passed")


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--binary", default="zerometrics")
    parser.add_argument("--prometheus", default="prometheus")
    args=parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="zm-test-") as path:
        tmp=pathlib.Path(path)
        admission(args.binary,tmp)
        addr=f"127.0.0.1:{port()}"
        base="http://"+addr
        cmd=[args.binary,"--config",tenancy.local(tmp),"--data-dir",str(tmp/"db"),"--http-addr",addr,"--grpc-addr","127.0.0.1:0"]
        with process(cmd,tmp/"server.log") as proc:
            wait_ready(proc,base)
            assert query(base,"1+1")[1]=="2"
            assert get(base,"rules")=={"groups":[]}
            assert get(base,"query_exemplars",query="absent(up)")==[]
            assert http(base+"/api/v1/query_exemplars",b"query=invalid%28")[0]==400
            start=(int(time.time())-90)*1000
            labels={"__name__":"zm_requests_total","service":"api"}
            raw=series(labels,[(start+i*15000,100 if i==0 else 101) for i in range(5)])
            assert write(base,raw)[0]==204
            assert write(base,raw)[0]==204
            assert query(base,"increase(zm_requests_total[1m])",(start+65000)/1000)[0]["value"][1]=="0"
            assert http(base+"/api/v1/admin/tsdb/checkpoint",b"")[0]==200
            assert write(base,series(labels,[(start+35000,102)]))[0]==204
            assert query(base,"zm_requests_total",(start+35000)/1000)[0]["value"][1]=="102"
            for h in ("east.1", "东", "api"):
                assert write(base,series({"__name__":"zm_unicode","host":h},[(start+55000,2)]))[0]==204
            for expr,want in [(r'zm_unicode{host=~"\\w+"}',["api"]),
                              (r'zm_unicode{host=~"\\Qeast.1\\E"}',["east.1"]),
                              ('zm_unicode{host!~".+[0-9]",missing=""}',["api","东"])]:
                assert get(base,"label/host/values",**{"match[]":expr})==want
                assert sorted(s["host"] for s in get(base,"series",**{"match[]":expr}))==want
                assert sorted(s["metric"]["host"] for s in query(base,expr))==want
            verify_sync_histogram(base)
            real_sender(args.prometheus,tmp,base)
            # Kill immediately after receiving a synchronous success response.
            tail=series(labels,[(start+80000,112)])
            assert write(base,tail)[0]==204
            proc.kill()
            proc.wait()
        with process(cmd,tmp/"server.log") as proc:
            seconds=wait_ready(proc,base)
            assert query(base,"zm_requests_total")[0]["value"][1]=="112"
            assert len(query(base,"zm_probe_total"))==2
            assert write(base,tail)[0]==204
            assert get(base,"status/tsdb")["storage"]["duplicates"]==1
            body=urllib.parse.urlencode({"query":"zm_requests_total","start":start/1000,"end":(start+80000)/1000,"step":"5s"}).encode()
            result=http(base+"/api/v1/query_range",body,{"Content-Type":"application/x-www-form-urlencoded"})
            values=json.loads(result[2])["data"]["result"][0]["values"]
            assert len(values)==17 and values[7][1]=="102" and values[-1][1]=="112",values
            print(f"SIGKILL recovery + replay + duplicate suppression + corrected range passed, ready in {seconds:.3f}s")


if __name__=="__main__":
    main()
