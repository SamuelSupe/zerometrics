"""Trusted ingress requires the pinned gateway certificate on both protocols."""
import argparse
import http.client
import json
from pathlib import Path
import socket
import ssl
import subprocess
import tempfile
import time
from urllib.parse import urlparse

import grpc
from e2e import loopback_addrs
from multi import Cluster, eventually, otlp, process, tenancy


class Gateway:
    def __init__(self, root):
        self.dir = root/"mtls"
        subprocess.run(["bash",Path(__file__).resolve().parents[1]/"scripts/cluster-dev-certs.sh",
                        self.dir,"server","ingress","other"],check=True,capture_output=True)
        self.auth = dict(mode="trusted_gateway_mtls", identity_dir=str(self.dir), gateway_identity="ingress")

    @staticmethod
    def headers(tenant="101", scope="read"):
        return {"x-scope-orgid":tenant,"x-zm-auth-epoch":"1","x-zm-subject":"test-ingress",
                "x-zm-scope":scope,"x-zm-expiry":str(int(time.time())+60)}

    def http(self, addr, path, headers=None, cert="ingress"):
        ctx=ssl.create_default_context(cafile=self.dir/"ca.crt")
        if cert:
            ctx.load_cert_chain(self.dir/(cert+".crt"),self.dir/(cert+".key"))
        host,p=addr.split(":")
        conn=http.client.HTTPSConnection("server",int(p),timeout=4,context=ctx)
        conn._create_connection=lambda _addr,*args:socket.create_connection((host,int(p)),*args)
        try:
            conn.request("GET",path,headers=headers or {})
            with conn.getresponse() as r:
                return r.status,r.read()
        finally:
            conn.close()

    def rpc(self, addr, cert, t):
        creds=grpc.ssl_channel_credentials((self.dir/"ca.crt").read_bytes(),(self.dir/(cert+".key")).read_bytes(),
                                           (self.dir/(cert+".crt")).read_bytes())
        with grpc.secure_channel(addr,creds,options=(("grpc.ssl_target_name_override","server"),)) as ch:
            return otlp.MetricsServiceStub(ch).Export(otlp.delta(t,8),metadata=tuple(self.headers(scope="write").items()),timeout=6)

    def exercise(self, addr, rpc):
        uri="/api/v1/query?query=zm_delta_total"
        eventually(lambda:self.http(addr,"/-/ready")[0]==200)
        for cert in (None,"other"):
            try:
                self.http(addr,uri,self.headers(),cert)
            except (OSError,http.client.HTTPException):
                pass
            else:
                raise AssertionError("untrusted gateway opened HTTP")
        assert self.http(addr,uri)[0]==401
        assert self.http(addr,uri,self.headers(scope="write"))[0]==403
        assert self.http(addr,uri,self.headers(tenant="808"))[0]==403
        assert self.http(addr,uri,{**self.headers(),"x-zm-expiry":"1"})[0]==401
        t=time.time_ns()-10**9
        try:
            self.rpc(rpc,"other",t)
        except grpc.RpcError as e:
            assert e.code()==grpc.StatusCode.UNAUTHENTICATED, e
        else:
            raise AssertionError("untrusted gateway opened OTLP")
        assert not self.rpc(rpc,"ingress",t).partial_success.rejected_data_points
        code,body=self.http(addr,uri,self.headers())
        assert code==200 and json.loads(body)["data"]["result"][0]["value"][1]=="8", (code,body)
        print("pinned mTLS HTTP and OTLP gRPC, expiry, tenant scope and denial passed")


def run(binary):
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        g=Gateway(root)
        web,rpc=loopback_addrs(2)
        cfg=tenancy.local(root,auth=g.auth)
        with process([binary,"--config",cfg,"--data-dir",str(root/"node"),"--http-addr",web,"--grpc-addr",rpc],root/"server.log"):
            g.exercise(web,rpc)
    with tempfile.TemporaryDirectory() as tmp,Cluster(binary,tmp,shards=2) as c:
        g=Gateway(Path(tmp))
        c.cfg["auth"]=g.auth
        c.config()
        for n in c.stores:
            c.start(n,"--bootstrap")
        for n in c.inserts+c.selects:
            c.start(n)
        for n in c.processes:
            eventually(lambda:g.http(urlparse(c.urls[n]).netloc,"/-/ready")[0]==200)
        g.exercise(urlparse(c.urls[c.selects[0]]).netloc,c.grpc[c.inserts[0]])


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--binary",required=True)
    run(parser.parse_args().binary)
