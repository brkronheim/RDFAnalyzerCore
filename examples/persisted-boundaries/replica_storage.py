"""Measure generator-weight storage alternatives on the same NanoAOD prefix."""
import argparse
import json
from pathlib import Path
import time

import awkward as ak
import numpy as np
import uproot


def measure(source, output, entries):
    output.mkdir(parents=True)
    names = ("event", "genWeight", "LHEPdfWeight", "LHEScaleWeight", "PSWeight")
    with uproot.open(source, object_cache=None, array_cache=None) as root:
        arrays = root["Events"].arrays(names, entry_stop=entries, how=dict)
        root_bytes = root.file.source.num_requested_bytes
    values = {name: np.asarray(ak.to_numpy(arrays[name])) for name in names}
    # This local control changes only the inclusive generator convention.
    # Detector factors, sample normalizations and physics prescription are absent.
    nominal = values["genWeight"].astype(np.float64)[:, None]
    raw = dict(values)
    formed = {"event": values["event"]}
    sign = np.sign(nominal)
    for name in names[2:]:
        formed[name] = (nominal * values[name]).astype(np.float32)
        sign_only = (sign * values[name]).astype(np.float32)
        if np.array_equal(formed[name], sign_only):
            raise ValueError("No distinction between full and sign conventions")
    stats = {}
    for name, data in (("raw_vectors_plus_gen_weight", raw), ("formed_signed_members", formed)):
        dest = output / (name + ".npz")
        cpu = time.process_time()
        np.savez_compressed(dest, **data)
        write_cpu = time.process_time() - cpu
        with np.load(dest, allow_pickle=False) as restored:
            if any(not np.array_equal(data[key], restored[key]) for key in data):
                raise ValueError("Generator storage changed the values")
        stats[name] = {"bytes": dest.stat().st_size, "write_cpu_s": write_cpu,
                       "uncompressed_bytes": sum(value.nbytes for value in data.values())}
    stats.update(entries=entries, root_requested_bytes=root_bytes,
                 members={b: values[b].shape[1] for b in names[2:]})
    (output / "results.json").write_text(json.dumps(stats, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--entries", type=int, default=20000)
    args = parser.parse_args()
    measure(args.source, args.output, args.entries)
