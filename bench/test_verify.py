from pathlib import Path
import json
import struct
import tempfile
import unittest
from unittest.mock import patch
from report import client_queue, confirmed
from stalls import investigate
from verify import audit
from cluster.stability import slowest, stability
from cluster.observed import accounting, hot_windows, observed, quota_stalls
from cluster.durability import async_drained, reference_drained
from cluster.check_tiered import check_parallelism, write_stages


class RollingRateTest(unittest.TestCase):
    def test_panel_repeats_use_the_scheduled_query_end_per_tenant(self):
        load = dict(start_ms=120000, dense=True, warm=10, panels=2, duration=50,
                    query_period_ms=10000, query={"failures": 0})
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)/"bench.json"
            for t in ("101", "202"):
                # Scheduled ends are 90, 120, 120, 120 and 150 seconds.
                path.with_suffix(f".{t}.json").write_text(json.dumps(
                    {"query_latency_us": [5000]*4 + [1000]*4 + [6000]*2}))
            groups = hot_windows(path, {"101": load, "202": load})
        self.assertEqual(groups["new_range"], dict(queries=12, p50_ms=5, p99_ms=6))
        self.assertEqual(groups["repeated_range"], dict(queries=8, p50_ms=1, p99_ms=1))

    def test_catch_up_burst_crossing_boundary_does_not_hide_gap(self):
        # Two fixed bins each have three replies. A sliding window inside
        # the run can miss both bursts, even with tied replies on each side.
        self.assertEqual(slowest([1, 2, 2, 13, 13, 14], 20, 10), (0, 3))
        self.assertEqual(slowest([0, 0, 10, 10, 20], 20, 10), (2, 0))
        self.assertEqual(slowest([10, 11, 19], 20, 10), (0, 0))

    def test_merge_out_of_order_acks_and_exclude_tail(self):
        def tenant(times):
            return dict(batch=100, duration=12, offered=100, fixed_window=True, unsent=0,
                        write={"failures": 0}, stopped=False, write_latency_us=times)
        loads = {"101": tenant([2_100_000] + [100_000]*10 + [1_000_000]),
                 "202": tenant([100_000]*11 + [1_100_000])}
        result = stability(loads)
        self.assertEqual(result["max_ack_gap_ms"], 1900)
        self.assertEqual(result["min_rolling_1s_per_second"], 0)
        # The three replies up to and including 1.1 s precede the
        # slowest 10 seconds. Two more arrive at or after the deadline.
        self.assertEqual(result["min_rolling_10s_per_second"], 190)
        self.assertEqual(result["peak_scheduled_unacked"], 300)
        loads["202"]["write_latency_us"].pop()
        with self.assertRaises(ValueError):
            stability(loads)


class LedgerTest(unittest.TestCase):
    def test_http_latency_uses_the_delay_of_the_same_request(self):
        sent = dict(write_wakeup_latency_us=[10, 200], write_queue_latency_us=[20, 800],
                    write_latency_us=[700, 900], write=dict(queue_p99_ms=0.8),
                    write_breakdown=dict(request_p99_ms=0.68))
        phases = write_stages(sent)
        self.assertEqual(phases["request"], [680, 100])
        self.assertEqual(phases["encode"], [10, 600])
        with self.assertRaises(AssertionError):
            write_stages(dict(sent, write_queue_latency_us=[800, 20]))

    def test_stall_overlap_uses_scheduled_intervals_and_ignores_prefill(self):
        report = dict(barrier=dict(measured_start_ms=1000), duration=300, loads={"101": {}},
                      query=dict(p99_ms=90))
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)/"run.json"
            path.with_suffix(".phases.log").write_text(
                "insert-0 1970-01-01T00:00:00.990Z DEBUG slow quota group queue_ms=0 work_ms=100\n"
                "insert-0 1970-01-01T00:00:01.165Z DEBUG slow quota group queue_ms=50 work_ms=15\n"
                "store-0 1970-01-01T00:00:01.220Z DEBUG slow journal barrier persist_ms=50 apply_ms=160\n")
            # Batch 0 overlaps the queue but ends before the commit begins.
            # Batch 1 meets the latency threshold exactly. Batch 2 starts later.
            # The 90 ms panel finished before the ledger stall. Both panels
            # intersect persistence at 10–60 ms, well before the log event.
            path.with_suffix(".101.json").write_text(json.dumps(dict(
                batch=2000, offered=20000, write_latency_us=[110000, 100000, 110000],
                measured_start_ms=1000, panels=50, query_period_ms=10000,
                query_latency_us=[110000, 90000] + [1000]*98)))
            self.assertEqual(quota_stalls(path, report),
                             dict(bin_ms=10, slow_groups=1, tenants={"101": dict(over_100ms=2, overlaps=1)},
                                  hot_at_or_above_p99=dict(requests=2, ledger_overlap=1,
                                                           journal_overlap=2, both=1)))

    def test_runtime_overrides_at_a_single_server_or_sender_void_a_pair(self):
        for mode in ("async", "asynchronous"):
            go = dict(GOMAXPROCS=4)
            servers = {f"{role}-{i}" for role, n in (("insert", 2), ("select", 2), ("store", 3))
                       for i in range(n)}
            env = {n: dict(go, TOKIO_WORKER_THREADS=4) if mode == "async" else go for n in servers}
            env.update({"sender-101": go, "sender-202": go})
            run = dict(runtime_workers=4, process_cpus=4, cpu_ids=[2, 3, 4, 5], runtime_settings=env,
                       write_mode=mode, inserts=2, selects=2, stores=3)
            check_parallelism(run)
            for child in ("store-1", "sender-202"):
                with self.assertRaises(AssertionError):
                    check_parallelism(dict(run, runtime_settings={**env, child: dict(env[child], GOMAXPROCS=2)}))

    def test_http_success_and_replication_do_not_hide_an_unflushed_third_copy(self):
        nodes = {f"store-{i}": dict(storage_wal_pending_entries=0, storage_wal_pending_bytes=0,
                                    storage_wal_pending_since_ms=0, storage_wal_buffered_entries_total=7,
                                    storage_wal_flushed_entries_total=7) for i in range(3)}
        for i in range(2):
            nodes[f"insert-{i}"] = dict(async_pending_requests=0, async_pending_samples=0,
                                         async_failed_requests_total=0, async_failed_samples_total=0,
                                         async_accepted_samples_total=50, async_applied_samples_total=50)
        row = dict(async_progress=nodes, samples_inserted_total=100, write_queue_bytes=0)
        nodes["store-2"]["storage_wal_flushed_entries_total"] = 6
        self.assertTrue(async_drained(row, 100, disk=False))
        self.assertFalse(async_drained(row, 100))
        nodes["store-2"]["storage_wal_flushed_entries_total"] = 7
        self.assertTrue(async_drained(row, 100))
        row["applied_by_tenant"] = {"101": 51, "202": 49}
        self.assertFalse(async_drained(row, 100))
        row["applied_by_tenant"] = {"101": 50, "202": 50}
        self.assertTrue(async_drained(row, 100))
        nodes["insert-1"]["async_pending_requests"] = 1
        self.assertFalse(async_drained(row, 100))
        nodes["insert-1"].update(async_pending_requests=0, async_failed_requests_total=1)
        self.assertFalse(async_drained(row, 100))

    def test_accounting_keeps_charged_approved_and_downloaded_separate(self):
        # A metered scan may be dropped while the credit is in transit.
        report = dict(before={"101": dict(requests=5, downloadedBytes=500, approvedRequests=5, approvedBytes=500)},
                      after={"101": dict(requests=7, downloadedBytes=750, approvedRequests=8, approvedBytes=900)},
                      ledgers={"101": dict(chargedRequestsTotal=4, chargedColdBytesTotal=450)})
        result = accounting(report)["101"]
        self.assertEqual(result["requests"], dict(physical=2, approved=3, charged=4, excess=2))
        self.assertEqual(result["downloadedBytes"], dict(physical=250, approved=400, charged=450, excess=200))

    def test_replica_rows_in_memory_are_not_a_durable_history_barrier(self):
        nodes = {f"store-{i}": dict(vm_rows_received_by_storage_total=120, vm_rows_added_to_storage_total=120,
                                    storage_rows_inmemory=0, storage_rows_small=40, storage_rows_big=80)
                 for i in range(3)}
        nodes.update({f"insert-{i}": dict(vm_rpc_rows_sent_total=180) for i in range(2)})
        row = dict(counters=nodes)
        self.assertTrue(reference_drained(row, 120))
        nodes["store-2"].update(storage_rows_inmemory=5, storage_rows_small=35)
        self.assertFalse(reference_drained(row, 120))
        nodes["store-2"].update(storage_rows_inmemory=0, storage_rows_small=40)
        nodes["insert-0"]["vm_rpc_rows_incompletely_replicated_total"] = 1
        self.assertFalse(reference_drained(row, 120))

    def test_reference_diagnostics_follow_slowest_replica_and_ignore_prepare_and_drain(self):
        def sample(t, added, rss):
            return dict(unix_ms=t*1000, processes={"vmstorage": dict(rss_bytes=rss<<20, cpu_seconds=t, write_bytes=0)},
                        sender_cpu_seconds=t/2,
                        guest=dict(cpu_seconds=t*3, available_kib=5000*1024,
                                   cgroup={"cpu.stat": {"usage_usec": t*1_600_000}}),
                        counters={f"store-{i}": dict(vm_rows_added_to_storage_total=n, vm_pending_rows=i*rss)
                                  for i, n in enumerate(added)}
                        | {f"insert-{i}": dict(vm_rpc_rows_pending=rss+i) for i in range(2)})

        with tempfile.TemporaryDirectory() as path:
            report = Path(path)/"vm.json"
            report.write_text(json.dumps(dict(stage="failed", duration=300, offered=1_000_000, workers=96,
                write_mode="asynchronous", barrier={"measured_start_ms": 100_000},
                trace=[sample(99, [0, 0, 0], 800), sample(101, [40, 50, 60], 10),
                       sample(399, [607, 700, 338], 20), sample(401, [700]*3, 700)])))
            result = observed(report)
            self.assertFalse(result["reported_pass"])
            self.assertEqual(result["peak_rss_mib"], 20)
            self.assertEqual(result["vm_peak"], dict(rpc_pending_replica_rows=41, pending_rows_single_store=40,
                                                     in_memory_rows_single_store=None))
            self.assertEqual(result["service"]["observed_added_per_s"], 1)
            self.assertEqual(result["service"]["interval_s"], 298)
            self.assertEqual(result["service"]["sender_cores"], .5)
            self.assertEqual(result["service"]["cgroup_cores"], 1.6)
            self.assertEqual(result["service"]["outside_cgroup_cores"], 1.4)

    def test_peak_uses_only_complete_timed_intervals_and_overlapping_cpu_samples(self):
        with tempfile.TemporaryDirectory() as path:
            root=Path(path)
            # The first 5-second maximum overlaps warmup and the last
            # includes crash preparation. Neither belongs to the audit.
            (root/"client.log").write_text(
                "elapsed=-1s ack=9000 queue_max_ms=91\n"
                "elapsed=4s ack=14000 queue_max_ms=500\n"
                "elapsed=9s ack=19000 queue_max_ms=123\n"
                "elapsed=14s ack=24000 queue_max_ms=50\n"
                "elapsed=19s ack=29000 queue_max_ms=800\n")
            rows=[dict(time=100+t,cpu=[t*3,0,0,t,0,0,0,0],
                       resources={"cpu_us":t*1_000_000},generator={"cpu_us":t*500_000})
                  for t in range(0,19,3)]
            result=client_queue(root,1000,10,15,100,rows,4)
            peak=result["peak_complete_interval"]
            self.assertEqual((peak["start_s"],peak["end_s"],peak["queue_max_ms"]),(4,9,123))
            self.assertEqual((peak["sample_start_s"],peak["sample_end_s"]),(3,9))
            self.assertEqual(peak["other_guest_cpus_estimated"]["mean"],1.5)
            self.assertEqual(result["oldest_estimate_ms"],0)

    def test_lag_and_response_time_can_each_exceed_budget_in_one_dashboard_wave(self):
        with tempfile.TemporaryDirectory() as path:
            root=Path(path)
            (root/"samples.jsonl").write_text("")
            (root/"load.json").write_text(json.dumps(dict(
                base_ms=0,warm=0,seconds=20,dashboard_round_max_ms=[11000,2000])))
            with (root/"acked.bin").open("wb") as f:
                f.write(b"ZMAC0001")
                # Two overlapping waves span 0..12s. A request can start in
                # one and finish in the other, but it only counts once.
                for i,(sec,queue,rest) in enumerate([(1,120,5),(6,3,110),(10,105,120),
                                                    (15,80,40),(16,50,50)]):
                    due=sec*1_000_000
                    f.write(struct.pack("<IIqqII",i,0,due,due+(queue+rest)*1000,0,queue*1000))
            info=investigate(root)
        self.assertEqual(info["over_100ms"],4)
        self.assertEqual(info["over_100ms_before_encoding"],2)
        self.assertEqual(info["over_100ms_from_encoding"],2)
        self.assertEqual(info["over_100ms_both"],1)
        self.assertEqual(info["over_100ms_only_in_sum"],1)
        self.assertEqual(info["dashboard"]["overlap"],3)
        self.assertEqual(info["dashboard"]["ordinary_fraction"],0)
        self.assertEqual(info["dashboard"]["seconds"],12)

    def test_warmup_ack_cannot_replace_a_timed_ack_at_the_deadline(self):
        report=dict(pools=200, warm=1, seconds=1, base_ms=0)
        with tempfile.TemporaryDirectory() as path:
            with (Path(path)/"acked.bin").open("wb") as f:
                f.write(b"ZMAC0001")
                for i in range(9,20):
                    due=i*100_000
                    ack=due+(100_000 if i in (9,19) else 1000)
                    f.write(struct.pack("<IIqqII",i,0,due,ack,0,0))
            data=confirmed(Path(path),report)
        self.assertEqual(data["scheduled_ack_points"],20_000)
        self.assertEqual(data["wall_clock_points"],20_000)
        self.assertEqual(data["warmup_carry_points"],2_000)
        self.assertEqual(data["scheduled_after_stop_points"],2_000)
        self.assertEqual(data["scheduled_wall_clock_sps"],18_000)
        self.assertEqual(data["schedule_boundary_mismatches"],0)

    def test_five_minute_ledger_counts_all_dashboard_waves(self):
        report = dict(pools=200, warm=0, seconds=300, base_ms=0,
                      dashboard_round_max_ms=[15.]*29+[43.])
        with tempfile.TemporaryDirectory() as path:
            with (Path(path)/"acked.bin").open("wb") as f:
                f.write(b"ZMAC0001")
                for i in range(3000):
                    due=i*100_000
                    f.write(struct.pack("<IIqqII",i,0,due,due+1200,0,0))
            data=confirmed(Path(path),report)
        self.assertEqual(data["complete_ten_minute_windows"],[])
        cohort,=data["complete_five_minute_windows"]
        self.assertEqual(cohort["query_max_ms"],43.)
        self.assertEqual(cohort["wall_clock_points"],6_000_000)

    def test_rounded_intervals_move_one_batch_across_each_boundary(self):
        report=dict(pools=10200, warm=30, seconds=600, base_ms=0)
        with tempfile.TemporaryDirectory() as path:
            with (Path(path)/"acked.bin").open("wb") as f:
                f.write(b"ZMAC0001")
                for seq,due in ((15300,29_999_995),(321300,629_999_899)):
                    f.write(struct.pack("<IIqqII",seq,0,due,due+5000,0,0))
            data=confirmed(Path(path),report)
        self.assertEqual(data["schedule_boundary_mismatches"],2)
        self.assertEqual(data["scheduled_wall_clock_points"],0)

    def test_complete_cohort_with_late_ack_and_partial_next_window(self):
        # The last ACK is outside the wall-clock window. A repeated response
        # cannot fill a gap in the following, interrupted cohort.
        report = dict(pools=200, warm=0, seconds=1200, base_ms=0,
                      dashboard_round_max_ms=[31.5]*60+[0]*60)
        with tempfile.TemporaryDirectory() as path:
            with (Path(path)/"acked.bin").open("wb") as f:
                f.write(b"ZMAC0001")
                for i in [*range(6000),6001,6001]:
                    due=i*100_000
                    latency=120_000 if i==5999 else 1234
                    f.write(struct.pack("<IIqqII",i,0,due,due+latency,0,0))
            data=confirmed(Path(path),report)
        self.assertEqual(data["duplicate_acks"],1)
        self.assertEqual(data["scheduled_ack_points"],6001*2000)
        self.assertEqual(data["scheduled_wall_clock_points"],6001*2000)
        self.assertEqual(data["complete_ten_minute_windows"],[dict(
            start_second=0,scheduled_points=6000*2000,wall_clock_points=5999*2000,
            p99_ms=1.234,max_ms=120,over_100ms=1,query_max_ms=31.5)])


class PostRestartTest(unittest.TestCase):
    def test_churn_partial_sweep_and_missing_replacement(self):
        # 3 sweeps, plus one 2000-series batch. The last 2 pools rotate
        # identities on every sweep. Their registration samples stay visible.
        report = dict(series=4000, batch=2000, ack_including_warm=14000,
                      start_ms=1798373100000, offered=2000, round=13,
                      churn_every=2, panel_seed=12)
        def read(_base, expr, _at, *, auth):
            self.assertTrue(auth)
            if expr.startswith("count("):
                if 'pool="0"' in expr:
                    self.assertIn("== 17)", expr)
                    count=1000
                elif 'pool="1"' in expr:
                    self.assertIn("== 5)", expr)
                    count=1000
                else:
                    self.assertIn("== 1)", expr)
                    count=3999 if 'pool="3"' in expr else 4000
                return [{"value":[0,str(count)]}]
            size=999 if 'generation="3"' in expr else 1000
            return [{"metric":{"instance":f"host-{i}"},"value":[0,"1"]} for i in range(size)]
        with patch("verify.query", read):
            result = audit("example",report,1,"all")
        self.assertEqual(result["expected_points"],30000)
        self.assertEqual(result["series_checked"],10000)
        self.assertEqual(result["missing"],1)
        self.assertEqual(result["extra"],0)
        self.assertEqual(result["bad_pools"],1)


if __name__=="__main__":
    unittest.main()
