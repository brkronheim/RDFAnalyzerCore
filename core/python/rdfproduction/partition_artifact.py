"""Portable single-bin product used by the deterministic controller qualification."""
import json
import math


def artifact_bytes(partition_id, sample, file_id, start, stop, events, sumw, sumw2, *, attempt_id):
    if (not isinstance(attempt_id, str) or not attempt_id or type(start) is not int or type(stop) is not int or
            start < 0 or stop <= start or type(events) is not int or not 0 <= events <= stop-start or
            not math.isfinite(sumw) or not math.isfinite(sumw2) or sumw2 < 0):
        raise ValueError("Invalid worker count or signed moment")
    record = {"schema": "rdf-partition-moments-v2", "partition_id": partition_id, "attempt_id": attempt_id,
              "sample": sample, "file_id": file_id, "start": start, "stop": stop,
              "events": events, "sumw": float(sumw), "sumw2": float(sumw2)}
    return json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
