"""Measure the production v1 index publisher/reader from verified in-memory jobs."""
import argparse
import gc
import json
import resource
import tempfile
import time
from pathlib import Path

from rdfproduction.output_index import _publish_index, load_verified_output_index


def bench(count, directory):
    start = time.perf_counter()
    jobs, originals = {}, {}
    for index in range(count):
        path = f"/output/SyntheticMC/meta_{index:09}.root"
        bounds = {"files": ["fixture-input"], "tree": "Events",
                  "range": [index * 16, index * 16 + 16]}
        originals[path] = {"global_index": index, "file_entries": {}, "outputs": {"meta": path},
                           "partition": bounds}
        jobs[str(index)] = {"original": path, "partition": bounds, "outputs": {"meta": path},
                            "signatures": {path: {"size": 128}}, "config_sha256": "f"*64}
    ready = time.perf_counter()
    with tempfile.TemporaryDirectory(dir=directory) as temporary:
        dest = Path(temporary)/"index.json"
        result = _publish_index(dest, {"execution_id": "a"*64},
                                {"execution_id":"b"*64, "bundle_id":"c"*64,
                                 "partitions":[None]*count},
                                {"SyntheticMC":{"jobs":jobs,"originals":originals}})
        fingerprint = result["index_id"]
        del jobs, originals, result
        gc.collect()
        published = time.perf_counter()
        assert load_verified_output_index(dest)["index_id"] == fingerprint
        return {"partitions": count, "construct_seconds":ready-start,
                "publish_and_release_seconds":published-ready,
                "load_and_validate_seconds":time.perf_counter()-published,
                "bytes":dest.stat().st_size,
                "peak_rss_kib":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("count", type=int)
    parser.add_argument("--scratch", default=None)
    args = parser.parse_args()
    print(json.dumps(bench(args.count, args.scratch)))
