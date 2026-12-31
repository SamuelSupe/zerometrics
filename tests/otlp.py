"""OTLP interoperability. Requires the Python OpenTelemetry SDK and otelcol."""
import argparse
import gzip
import pathlib
import socket
import tempfile
import time

import grpc
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter as GrpcExporter
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter as HttpExporter
from opentelemetry.exporter.otlp.proto.http import Compression
from opentelemetry.proto.collector.metrics.v1 import metrics_service_pb2 as svc
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2_grpc import MetricsServiceStub
from opentelemetry.proto.metrics.v1 import metrics_pb2 as pb
import tenancy
from e2e import port, http, query, process, wait_ready, get


def sdk_export(base, grpc_addr, read_base=None):
    exporters = [
        HttpExporter(headers=tenancy.headers(), endpoint=base+"/v1/metrics", compression=Compression.Gzip),
        GrpcExporter(headers=tenancy.metadata(), endpoint=grpc_addr, insecure=True, compression=grpc.Compression.Gzip)
    ]
    for transport, exporter in zip(["http","grpc"],exporters):
        reader=PeriodicExportingMetricReader(exporter,export_interval_millis=600000)
        provider=MeterProvider(resource=Resource({"service.name":"zm-test","service.instance.id":transport}),
                              metric_readers=[reader])
        meter=provider.get_meter("zm.e2e","1")
        meter.create_counter("sdk_events_total").add(23,{"region":"north"})
        meter.create_histogram("sdk_seconds").record(1.5)
        assert provider.force_flush()
        provider.shutdown()
    series=query(read_base or base,'sdk_events_total{job="zm-test",region="north"}')
    assert {s['metric']['instance']:s['value'][1] for s in series}=={"http":"23","grpc":"23"},series
    assert query(read_base or base,"sum(histogram_count(sdk_seconds))")[0]["value"][1]=="2"
    print("OpenTelemetry SDK HTTP + gRPC gzip, resource identity and explicit histograms passed")


def request(metric):
    return svc.ExportMetricsServiceRequest(resource_metrics=[
        pb.ResourceMetrics(scope_metrics=[pb.ScopeMetrics(metrics=[metric])])
    ])


def delta(t, value, name="zm_delta_total"):
    p=pb.NumberDataPoint(start_time_unix_nano=t-60*10**9,time_unix_nano=t,as_int=value)
    return request(pb.Metric(name=name, sum=pb.Sum(aggregation_temporality=1,is_monotonic=True,data_points=[p])))


def exponential(t, n):
    p=pb.ExponentialHistogramDataPoint(start_time_unix_nano=t-60*10**9,time_unix_nano=t,
        count=n,sum=n*1.5,scale=1,positive=pb.ExponentialHistogramDataPoint.Buckets(offset=1,bucket_counts=[n]))
    return request(pb.Metric(name="zm_latency",exponential_histogram=pb.ExponentialHistogram(
        aggregation_temporality=1,data_points=[p])))


def push(url,req):
    code,_,res=http(url+"/v1/metrics",gzip.compress(req.SerializeToString()),
                    {"Content-Type":"application/x-protobuf","Content-Encoding":"gzip"})
    assert code==200,(code,res)
    return svc.ExportMetricsServiceResponse.FromString(res).partial_success.rejected_data_points


def summary_and_stale(base, t, read_base=None):
    def summary(at, count, total, median):
        point=pb.SummaryDataPoint(time_unix_nano=at, count=count, sum=total, quantile_values=[
            pb.SummaryDataPoint.ValueAtQuantile(quantile=.5, value=median)])
        return request(pb.Metric(name="zm_summary", summary=pb.Summary(data_points=[point])))

    assert push(base,summary(t,3,9,3))==0
    assert push(base,summary(t,3,9,3))==0
    assert push(base,summary(t,5,120,10))==1
    assert push(base,summary(t+1,3,9,3))==1  # distinct nanos in the same millisecond
    assert push(base,summary(t-8_000*10**9,3,9,3))==1
    assert query(read_base or base,"zm_summary_sum")[0]["value"][1]=="9"
    # The conflicting count must prevent the new sum and quantile from leaking.
    old=request(pb.Metric(name="zm_summary_count",gauge=pb.Gauge(data_points=[
        pb.NumberDataPoint(time_unix_nano=t+1_000_000,as_int=6)])))
    assert push(base,old)==0
    assert push(base,summary(t+1_000_000,7,210,9))==1
    assert query(read_base or base,"zm_summary_sum")[0]["value"][1]=="9"
    assert query(read_base or base,"zm_summary")[0]["value"][1]=="3"
    for k in range(3):
        msg=exponential(t+(k-2)*60*10**9, k+2)
        metric=msg.resource_metrics[0].scope_metrics[0].metrics[0]
        metric.name="zm_stale_delta_hist"
        if k==1:metric.exponential_histogram.data_points[0].flags=1
        assert push(base,msg)==0
    assert query(read_base or base,"histogram_count(zm_stale_delta_hist)")[0]["value"][1]=="4"
    assert query(read_base or base,"histogram_sum(zm_stale_delta_hist)")[0]["value"][1]=="6"
    assert not query(read_base or base,"zm_stale_delta_hist",t//10**9-60)
    print("OTLP Summary atomic rejection, exact nanosecond collisions and stale Delta reset passed")


def collector(tmp,base,grpc_addr):
    ep=port()
    config=tmp/"collector.yaml"
    config.write_text(f"""
receivers:
  otlp:
    protocols:
      http:
        endpoint: 127.0.0.1:{ep}
exporters:
  otlp_grpc:
    endpoint: {grpc_addr}
    headers:
      x-scope-orgid: "101"
      authorization: "Bearer {tenancy.bearer(scope='write')}"
    tls:
      insecure: true
    sending_queue:
      enabled: false
service:
  telemetry:
    metrics:
      level: none
  pipelines:
    metrics:
      receivers: [otlp]
      exporters: [otlp_grpc]
""")
    with process(["otelcol","--config",str(config)],tmp/"collector.log") as col:
        for _ in range(100):
            assert col.poll() is None,"collector exited"
            try:
                with socket.create_connection(("127.0.0.1",ep),timeout=0.2):
                    break
            except OSError:
                time.sleep(0.05)
        assert push(f"http://127.0.0.1:{ep}",delta(time.time_ns(),37,"zm_collector_total"))==0
        assert query(base,"zm_collector_total")[0]["value"][1]=="37"
        print("OTel Collector HTTP to gRPC forwarding passed")


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--binary",default="zerometrics")
    args=ap.parse_args()
    with tempfile.TemporaryDirectory(prefix="zm-otel-") as path:
        tmp=pathlib.Path(path)
        addr=f"127.0.0.1:{port()}"
        grpc_addr=f"127.0.0.1:{port()}"
        base="http://"+addr
        cmd=[args.binary,"--config",tenancy.local(tmp),"--data-dir",str(tmp/"db"),"--http-addr",addr,"--grpc-addr",grpc_addr]
        t=(int(time.time())-10)*10**9+41
        with process(cmd,tmp/"server.log") as proc:
            wait_ready(proc,base)
            sdk_export(base,grpc_addr)
            collector(tmp,base,grpc_addr)
            for msg in [delta,exponential]:
                assert push(base,msg(t-120*10**9,10))==0
            assert http(base+"/api/v1/admin/tsdb/checkpoint",b"")[0]==200
            for msg in [delta,exponential]:
                assert push(base,msg(t,4))==0
            proc.kill()
            proc.wait()
        with process(cmd,tmp/"server.log") as proc:
            wait_ready(proc,base)
            with grpc.insecure_channel(grpc_addr) as channel:
                client=MetricsServiceStub(channel)
                for msg in [delta,exponential]:
                    for data in [msg(t,4),msg(t-60*10**9,6)]:
                        assert client.Export(data,timeout=5,metadata=tenancy.metadata()).partial_success.rejected_data_points==0
                assert client.Export(delta(t,5),timeout=5,metadata=tenancy.metadata()).partial_success.rejected_data_points==1
            for expr in ["zm_delta_total","histogram_count(zm_latency)"]:
                values=get(base,"query_range",query=expr,start=t//10**9-120,end=t//10**9,step="60s")["result"][0]["values"]
                assert [p[1] for p in values]==["10","16","20"],values
            assert query(base,"histogram_sum(zm_latency)")[0]["value"][1]=="30"
            assert push(base,delta(t-90*10**9,3))==1
            summary_and_stale(base,t)
            assert http(base+"/v1/metrics",b"{}",{"Content-Type":"application/json"})[0]==415
            print("delta retry, out-of-order sums + native histograms, partial rejection and crash recovery passed")

if __name__=="__main__":
    main()
