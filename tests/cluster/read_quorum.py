"""A single stalled replica must not consume the whole query deadline."""
import argparse
from pathlib import Path
import tempfile
import time

from shared_nothing import clean, cluster, counters, eventually, get, http, metric, write


def reads(binary, root):
    with cluster(binary,root,"reads",raw=True) as c:
        c.launch()
        w,q = c.urls[c.inserts[0]],c.urls[c.selects[0]]
        stamp = int(time.time()-10)*1000
        assert write(w,metric(stamp,3)+metric(stamp,5,"other"))[0]==204
        clean(c)
        links=c.root/"links"
        links.mkdir(exist_ok=True)
        def value():
            row,=get(q,"query",query="sum(sync_total) + sum(other)",time=stamp/1000,timeout="950ms")["result"]
            assert row["value"][1]=="8",row
        def counter(url,name):
            metric=b"zerometrics_"+name.encode()+b" "
            code,_,data=http(url+"/metrics")
            assert code==200
            return int(next(line[len(metric):] for line in data.splitlines() if line.startswith(metric)))

        def released():
            return all(counter(c.urls[n],"read_snapshots")==0 for n in c.nodes)
        value()
        slow=c.nodes[-1]
        path=links/f"select-0--{slow}-pause-scan"
        second=links/f"select-0--{c.nodes[0]}-pause-scan"
        path.touch()
        value()
        eventually(released,3)
        second.touch()
        assert http(q+"/api/v1/query?query=absent(sync_total)&timeout=450ms")[0]==503
        eventually(released,3)
        second.unlink()
        path.unlink()
        opening=links/f"{slow}-pause-read"
        opening.touch()
        value()
        eventually(released,3)
        opening.unlink()

        # If a replica times out only on the first selector, later selectors
        # still use the original responders. A new query can use it again.
        prior=counter(c.urls[slow],"raw_response_bytes_total")
        once=links/f"select-0--{slow}-pause-first-scan"
        once.touch()
        value()
        assert not once.exists()
        assert counter(c.urls[slow],"raw_response_bytes_total")==prior
        value()
        assert counter(c.urls[slow],"raw_response_bytes_total")>prior
        assert counter(q,"degraded_read_vectors_total")>=3
        eventually(released,3)
        print("stalled scan and open, insufficient coverage, fixed expression cohort and renewed reads passed")


def folded_reads(binary, root):
    with cluster(binary, root, "folded", mode="async") as c:
        c.launch()
        w, q = c.urls[c.inserts[0]], c.urls[c.selects[0]]
        start = int(time.time()) - 45
        body = b"".join(metric((start + i * 5)*1000, i) for i in range(3))
        assert write(w, body)[0] == 204
        c.wait_ingress(c.inserts[0])
        links = c.root / "links"
        links.mkdir(exist_ok=True)
        def check():
            row, = get(q, "query_range", query="sum(count_over_time(sync_total[30s]))",
                       start=start, end=start+10, step=5, timeout="1500ms")["result"]
            assert [v for _, v in row["values"]] == ["1", "2", "3"], row
        def counts():
            return {n: counters(c.urls[n], "window_folds_total", "raw_response_bytes_total")
                    for n in c.stores}
        check()
        before = counts()
        active, = [n for n, (folds, _) in before.items() if folds]
        # Independent input votes can finish before the sole evaluator. Keep
        # a healthy result past the original 100ms grace without rereading.
        slow = links / f"select-0--{active}-delay-window"
        slow.touch()
        check()
        slow.unlink()
        after = counts()
        assert after[active][0] > before[active][0]
        assert all(after[n][1] == before[n][1] for n in c.stores)
        # With the evaluator gone, the surviving pinned readers must supply
        # raw inputs. A fresh expression may use all three again.
        blocked = links / f"select-0--{active}-pause-first-scan"
        blocked.touch()
        check()
        fallback = counts()
        assert not blocked.exists() and fallback[active] == after[active]
        assert all(fallback[n][1] > after[n][1] for n in c.stores if n != active)
        check()
        assert counts()[active][0] > fallback[active][0]
        print("slow and missing evaluators preserved ordered results and the fixed reader set")


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--binary",required=True)
    with tempfile.TemporaryDirectory() as tmp:
        binary = p.parse_args().binary
        reads(binary,Path(tmp))
        folded_reads(binary,Path(tmp))
