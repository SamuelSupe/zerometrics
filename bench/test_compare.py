"""Boundary cases for the performance verdict, using synthetic measurements."""
import unittest
import access
from pathlib import Path
from unittest.mock import patch
from compare import check, compare, compare_switch


def trial(engine, rate, failed=None, enabled=True, cpu=4):
    return dict(name=f"{engine}-{rate}", engine=engine, offered=rate,
        server_sha256=engine, generator_sha256="sender", kernel="linux", arch="aarch64",
        cpu_count=18, mount=["vdb", "btrfs"], seconds=300, warm_seconds=30,
        series=10_000_000, batch=2000, panels=50, period_ms=10_000, workers=40,
        varied=True, measured_ack_sps=rate, status="failed" if failed else "passed",
        failed=failed or [], missing=[], zerolang=enabled, cpu={"cpu_mean":cpu},
        write={"p99_ms":120 if failed else 50}, query={"p99_ms":200})


def bracket(rate):
    out=[]
    for engine,low,high in (("zm",rate,7_000_000),("vm",2_500_000,3_000_000)):
        for _ in range(2):
            out.extend((trial(engine,low),trial(engine,high,["write p99"])))
    return out


class VerdictTest(unittest.TestCase):
    def test_replay_only_the_generated_tenant_baseline(self):
        for window in (None, "48h"):
            path = access.standalone("http://127.0.0.1:8428", window=window)
            self.addCleanup(access._scratch.cleanup)
            flags = ["--wal", "async", "--config", path, "--no-zerolang"]
            recorded = access.settings(flags)
            self.assertEqual(access.standard_flags(flags, recorded, window),
                             ["--wal", "async", "--no-zerolang"])
            self.assertNotIn("key_ref", recorded["auth"])
            recorded["tenants"][0]["quotas"] = {"concurrent_queries": 2}
            with self.assertRaises(ValueError):
                access.standard_flags(flags, recorded, window)

    def test_dense_input_with_short_panel_history_cannot_set_a_ceiling(self):
        row=trial("vm",2_500_000)
        row.update(workload="remote_write",dense=True,mode="async-1s")
        cmd=dict(server=["vm","-inmemoryDataFlushInterval=1s","-search.latencyOffset=0s"],
                 requested_restart="clean",drain_timeout=300,audit="all")
        with patch("compare.read",return_value=cmd), patch("compare.summarize",return_value=row):
            for prepared,points in [(False,1013),(True,1012),(True,405)]:
                row.update(prepared=prepared,panel_seed=points)
                with self.assertRaises(ValueError):
                    check(Path("vm"))
            row.update(prepared=True,panel_seed=1013)
            self.assertEqual(check(Path("vm")),row)

    def test_exactly_twice_the_upper_offer_still_needs_more_evidence(self):
        result=compare(bracket(6_000_000),300,2)
        self.assertGreater(result["stable_ratio"],2)
        self.assertEqual(result["status"],"not established")
        rows=bracket(6_100_000)
        self.assertEqual(compare(rows,300,2)["status"],"passed")
        rows[0]["measured_ack_sps"]=5_990_000
        self.assertEqual(compare(rows,300,2)["status"],"not established")

    def test_cannot_bound_vm_with_invalid_or_inconsistent_results(self):
        for failure in (["query failures"],["incorrect series counts"],["incomplete write schedule"]):
            rows=bracket(6_100_000)
            rows[-1]["failed"]=failure
            self.assertEqual(compare(rows,300,2)["status"],"incomplete")
        rows=bracket(6_100_000)
        rows[-1]["missing"]=["sender CPU headroom"]
        self.assertEqual(compare(rows,300,2)["status"],"incomplete")
        rows[-1]=trial("vm",3_000_000)
        self.assertEqual(compare(rows,300,2)["status"],"incomplete")

    def test_different_workloads_and_unpaired_runs_are_not_comparable(self):
        rows=bracket(6_100_000)
        rows[-1]["varied"]=False
        with self.assertRaises(ValueError):
            compare(rows,300,2)
        on=trial("zm",2_000_000,cpu=3)
        off=trial("zm",2_000_000,enabled=False,cpu=4)
        with self.assertRaises(ValueError):
            compare_switch([on,on,off,off],300,2)
        result=compare_switch([on,off,off,on],300,2)
        self.assertAlmostEqual(result["median_cpu_saving_fraction"],.25)
        off["server_sha256"]="different"
        with self.assertRaises(ValueError):
            compare_switch([on,off,off,on],300,2)


if __name__=="__main__":
    unittest.main()
