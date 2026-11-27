"""Measure old controller functions with generated scheduler/catalogue data; no service calls."""
import argparse
import gc
import json
import resource
import tempfile
import time
from pathlib import Path

from rdfproduction.jobs.monitor import MonitorOperations
from rdfproduction.partitioning import _make_partitions


def measure(n, directory, mode):
    metrics = {"roots": n, "mode": mode}
    def timed(label, fn):
        start = time.monotonic()
        result = fn()
        metrics[label] = time.monotonic() - start
        return result

    if mode == "catalogue":
        from rdfanalyzer_cms.rucio_discovery import query_rucio

        class Client:
            def list_replicas(self, dataset):
                for i in range(n):
                    lfn = f"/store/mc/DY/file-{i:09}.root"
                    yield {"name": lfn, "bytes": 400000000, "states": {f"T2_US_site{j}": "AVAILABLE" for j in range(3)}, "pfns": {
                        f"root://site{j}.example//{lfn[1:]}": {"rse": f"T2_US_site{j}", "type": "DISK"}
                        for j in range(3)}}

        result = timed("discovery_s", lambda: query_rucio("/DY/Scale/NANOAOD", 2, client=Client()))
        cache = Path(directory) / "inventory.json"
        def write():
            with cache.open("w") as out:
                json.dump(result, out)
        timed("cache_write_s", write)
        metrics["groups"] = len(result["groups"])
        metrics["cache_bytes"] = cache.stat().st_size
        del result
        gc.collect()
        def read():
            with cache.open() as stream:
                return json.load(stream)
        timed("cache_read_s", read)
    else:
        files = [f"/store/mc/DY/file-{i:09}.root" for i in range(n)]
        plan = timed("plan_s", lambda: _make_partitions(files, "file", 1, 1))
        class Monitor(MonitorOperations):
            _run_dir = directory
        mon = Monitor()
        jobs = {str(i): dict(status="submitted", retries=0, cluster="239811", proc=i,
                             job_dir=f"/release/skim/DY/job_{i}") for i in range(len(plan))}
        state = {"datasets": {"DY": {"jobs": jobs}}}
        timed("save_s", lambda: mon._save_state(state))
        metrics["state_bytes"] = Path(mon._state_file).stat().st_size
        del jobs, state, files, plan
        gc.collect()
        state = timed("load_s", mon._load_state)
        timed("summary_s", lambda: mon._status_summary(state))
        state["datasets"]["DY"]["jobs"]["0"]["status"] = "done"
        timed("one_completion_checkpoint_s", lambda: mon._save_state(state))
    metrics["rss_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return metrics


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("mode", choices=["monitor", "catalogue"])
    ap.add_argument("roots", type=int)
    args = ap.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        print(json.dumps(measure(args.roots, directory, args.mode), sort_keys=True))
