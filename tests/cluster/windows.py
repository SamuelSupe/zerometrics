"""Run the window differential suite across real RPC, with and without leaf kernels."""
from cluster import Cluster, main, series, write
from e2e import KERNEL_ARCH, process, wait_ready
import collections
import json
import os
import time
import batch


def windows(c):
    c.cfg["write_mode"] = os.getenv("ZM_COMPAT_WRITE_MODE", "quorum")
    c.config()
    origin = (int(time.time())-950)*1000
    addr = c.external_address()
    path = c.root/"prom.yml"
    path.write_text("storage:\n  tsdb:\n    out_of_order_time_window: 2h\n")
    ref = "http://"+addr
    with Cluster(c.binary, c.root/"rust", shards=c.cfg["shard_count"], cluster_id="rust",
                 mode=c.cfg["write_mode"]) as rust, process(
            ["prometheus", "--web.listen-address="+addr, "--config.file="+str(path),
             "--storage.tsdb.path="+str(c.root/"prom"), "--web.enable-remote-write-receiver",
             "--log.level=error"], c.root/"reference.log") as proc:
        c.launch()
        c.stop(c.selects[-1])
        c.start(c.selects[-1], "--no-batch-queries")
        c.wait()
        rust.launch(flags=["--no-zerolang"])
        wait_ready(proc, ref)
        pushed, raw, disabled = c.urls[c.selects[0]], c.urls[c.selects[-1]], rust.urls[rust.selects[0]]
        count = samples = 0

        def send(rows):
            payload = b"".join(series(labels, pts) for labels, pts in rows)
            for u in [ref, c.urls[c.inserts[0]], rust.urls[rust.inserts[0]]]:
                code, _, data = write(u, payload)
                assert code == 204, (u, code, data)
            for instance in (c, rust):
                admitted = instance.wait_ingress(instance.inserts[0])
                if instance.cfg["write_mode"] == "async":
                    assert admitted, "float fixture did not reach buffered admission"

        def compare(cases):
            nonlocal count, samples
            for case in cases:
                want, a, b, d = [batch.query(url, case) for url in [ref, pushed, raw, disabled]]
                if want[0] != 200 or not batch.equal(want, a) or a != b or a != d:
                    (c.root/"failure.json").write_text(json.dumps([case, want, a, b, d]))
                    raise AssertionError((case, str(want)[:150], str(a)[:150], str(b)[:150], str(d)[:150]))
                samples += batch.check_float_samples(case["expr"], want, a)
                count += 1

        rows = list(batch.sample_set(origin))
        send(rows)
        for t in [0, 10_000, 20_000]:
            send([({"__name__":"zm_scrape", "host":str(i)}, [(origin+t, float(i+t))]) for i in range(211)])
        # Exercise a real cache hit across different read tickets. Backfill
        # one already-registered series inside the same PromQL window and
        # compare it to Prometheus and both uncached raw and Rust paths.
        repeated = dict(expr="sum(count_over_time(zm_scrape[30s]))", range=True, ordered=False,
                        start=origin, end=origin+10_000, step=5000)
        compare([repeated])
        def hits():
            return sum(batch.metrics(c.urls[n])["zerometrics_window_cache_hits_total"] for n in c.stores)

        previous = hits()
        compare([repeated])
        assert hits() > previous
        # Both writes are after the window. The second is late by more than
        # five seconds, so a single global high-water mark would drop the hit.
        for t in [45_000, 30_000]:
            send([({"__name__":"zm_scrape", "host":str(i)}, [(origin+t, float(i+t))]) for i in range(211)])
        previous = hits()
        compare([repeated])
        assert hits() > previous
        before = batch.query(pushed, repeated)
        send([({"__name__":"zm_scrape", "host":"0"}, [(origin+5000, 123.)])])
        compare([repeated])
        assert batch.query(pushed, repeated) != before
        checks = list(batch.cases(origin))
        compare(checks[::5])
        for instance in [c, rust]:
            instance.admin("checkpoint")
        compare(checks)
        send([(k, [(origin+261_123, 8192.), (origin+528_000, 16.)]) for k, _ in rows[:4]])
        affected = [x for x in checks if "zm_wave_total" in x["expr"] and x["range"]]
        compare(affected)
        for instance in [c, rust]:
            instance.admin("checkpoint")
        compare(affected)
        for url in [pushed, raw, disabled]:
            m = batch.metrics(url)
            assert (m["zerometrics_batch_queries_total"] == 0 if url == raw else
                    m["zerometrics_batch_queries_total"] > count//2 and m["zerometrics_batch_fallbacks_total"] > 0), m
            print("windows, fallbacks", m["zerometrics_batch_queries_total"], m["zerometrics_batch_fallbacks_total"])
        for instance in [c, rust]:
            calls = collections.Counter()
            proofs = folds = 0
            for n in instance.stores:
                metrics = batch.metrics(instance.urls[n])
                proofs += metrics["zerometrics_window_input_only_rows_total"]
                folds += metrics["zerometrics_window_folds_total"]
                calls.update({k.split('"')[1]: v for k, v in metrics.items() if 'kernel="' in k})
            assert proofs > 0, "no independent window input votes"
            if len(instance.stores) == 3:
                assert folds > 0, "no complete vector reduced in storage"
            print("independent row votes and complete reductions", proofs, folds)
            if calls and instance == rust:
                assert not any(calls.values()), calls
            if calls and instance == c and KERNEL_ARCH in ("aarch64", "x86_64"):
                assert all(calls[k] > 0 for k in batch.query_leaves(calls)), calls
                selected = batch.metrics(pushed)
                counter = 'zerometrics_zerolang_calls_total{kernel="accumulate"}'
                assert selected[counter] + calls["accumulate"] > 0, (selected, calls)
                print("coordinator and storage accumulate", selected[counter], calls["accumulate"])
                print("nonzero leaf counts", {k:v for k,v in calls.items() if v})
        print(samples, "float samples matched Prometheus timestamps and binary64 values")
        print(count, "queries equivalent across Prometheus, distributed pushdown, raw and Rust")


if __name__ == "__main__":
    main(windows)
