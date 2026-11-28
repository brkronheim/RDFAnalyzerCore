"""Compare the same persisted V+jets row tree with checked NumPy archives."""
import argparse
import json
from pathlib import Path
import resource
from statistics import median
import time

import awkward as ak
import numpy as np
import uproot


TREE = "JointIterationRows"
EVENT_FIELDS = ("rdfvjet_iteration_entry", "run", "luminosityBlock", "event")
FILLS = "joint_hist_fills"


def timed(operation):
    start_cpu = time.process_time()
    start = time.monotonic()
    value = operation()
    return value, {"cpu_s": time.process_time() - start_cpu,
                   "wall_s": time.monotonic() - start}


def flatten(tree, first=None, stop=None, identity_only=False):
    columns = EVENT_FIELDS if identity_only else (*EVENT_FIELDS, FILLS)
    fields = tree.arrays(columns, entry_start=first, entry_stop=stop, how=dict)
    output = {field: ak.to_numpy(fields[field]) for field in EVENT_FIELDS}
    if not identity_only:
        counts = ak.to_numpy(ak.num(fields[FILLS]))
        if (counts % 4).any():
            raise ValueError("Malformed joint fill record")
        output["offsets"] = np.r_[0, counts.cumsum(dtype=np.int64)]
        output["fills"] = ak.to_numpy(ak.flatten(fields[FILLS]))
    return output


def read_npz(path, first=None, stop=None, identity_only=False):
    with np.load(path, allow_pickle=False) as archive:
        output = {field: archive[field][first:stop] for field in EVENT_FIELDS}
        if not identity_only:
            offsets = archive["offsets"]
            left, right, _ = slice(first, stop).indices(len(offsets)-1)
            output["fills"] = archive["fills"][offsets[left]:offsets[right]]
            output["offsets"] = offsets[left:right+1] - offsets[left]
        return output


def verify(observed, expected):
    if observed.keys() != expected.keys():
        raise ValueError("Readback stream has a different schema")
    for key, value in expected.items():
        if value.dtype != observed[key].dtype or not np.array_equal(value, observed[key]):
            raise ValueError(f"Readback differs for {key}")


def root_read(path, first=None, stop=None, identity_only=False):
    with uproot.open(path, object_cache=None, array_cache=None) as root:
        data = flatten(root[TREE], first, stop, identity_only)
        return data, root.file.source.num_requested_bytes


def packet_layouts(arrays, output):
    # An offline storage experiment. The event loop continues to use ROOT's
    # existing packed Snapshot. All layouts must recover every exact lane.
    packets = arrays["fills"].reshape(-1, 4)
    counts = np.diff(arrays["offsets"]) // 4
    events = np.repeat(np.arange(len(counts), dtype=np.int32), counts)
    row, component, lane = packets[:, :3].astype(np.int32).T
    if not np.array_equal(np.stack([row, component, lane], axis=1), packets[:, :3]):
        raise ValueError("Non-integral packed coordinate")
    weight = packets[:, 3].copy()
    n_lanes = int(lane.max()) + 1
    ids = {key: arrays[key] for key in EVENT_FIELDS}

    def wide():
        stored_rows = np.full((len(counts), n_lanes), -1, dtype=np.int32)
        stored_components = np.zeros_like(stored_rows)
        stored_weights = np.zeros(stored_rows.shape)
        stored_rows[events, lane] = row
        stored_components[events, lane] = component
        stored_weights[events, lane] = weight
        return dict(ids, rows=stored_rows, components=stored_components, weights=stored_weights)

    def indexed():
        order = np.lexsort((events, lane))
        return dict(ids, events=events[order], rows=row[order], components=component[order],
                    weights=weight[order], lane_starts=np.r_[0, np.bincount(lane, minlength=n_lanes).cumsum()])

    def hybrid():
        # Same exact row/component coordinate may occur in many lanes. Use
        # references only within each event, keeping a weight per actual fill.
        coordinates, inverse = np.unique(np.stack([events, row, component], axis=1),
                                         axis=0, return_inverse=True)
        return dict(ids, coordinates=coordinates, positions=inverse.astype(np.int32),
                    lanes=lane.astype(np.int16), weights=weight)

    measurements = {}
    for name, pack in (("wide", wide), ("lane_indexed", indexed), ("hybrid", hybrid)):
        path = output / (name + ".npz")
        packed, encode = timed(pack)
        _, write = timed(lambda: np.savez_compressed(path, **packed))

        def read():
            with np.load(path, allow_pickle=False) as replay:
                for key in EVENT_FIELDS:
                    if not np.array_equal(replay[key], ids[key]):
                        raise ValueError(f"Event identity changed for {key}")
                weights = replay["weights"]
                if name == "wide":
                    e, l = np.where(replay["rows"] >= 0)
                    columns = [e, replay["rows"][e, l], replay["components"][e, l], l, weights[e, l]]
                elif name == "lane_indexed":
                    e = replay["events"]
                    l = np.repeat(np.arange(n_lanes), np.diff(replay["lane_starts"]))
                    order = np.lexsort((l, e))
                    columns = [e[order], replay["rows"][order], replay["components"][order], l[order], weights[order]]
                else:
                    e, r, c = replay["coordinates"][replay["positions"]].T
                    columns = [e, r, c, replay["lanes"], weights]
                return np.stack(columns, axis=1)

        reconstructed, decode = timed(read)
        original = np.column_stack([events, packets])
        if not np.array_equal(reconstructed, original):
            raise ValueError(f"Packet inventory, order or contents changed for {name}")
        measurements[name] = {"bytes": path.stat().st_size, "encode": encode,
                              "zip_write": write, "read_rebuild": decode,
                              "uncompressed_payload_bytes": sum(v.nbytes for v in packed.values())}
    return measurements


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--trials", type=int, default=5)
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    with uproot.open(args.root) as root:
        tree = root[TREE]
        root_compressed = {key: tree[key].compressed_bytes for key in (*EVENT_FIELDS, FILLS)}
        root_uncompressed = {key: tree[key].uncompressed_bytes for key in root_compressed}
    (arrays, original_read), conversion = timed(lambda: root_read(args.root))
    count = len(arrays["event"])
    if not count or not np.isfinite(arrays["fills"]).all():
        raise ValueError("Fixture must contain finite, nonempty physics rows")
    study = {"root": {"file_bytes": args.root.stat().st_size, "payload_compressed": root_compressed,
                      "payload_uncompressed": root_uncompressed},
             "events": count, "fills": len(arrays["fills"]) // 4,
             "conversion_decode": conversion, "conversion_root_read_bytes": original_read,
             "array_bytes": sum(value.nbytes for value in arrays.values()),
             "trials": []}
    archives = {}
    for name, writer in (("npz", np.savez), ("npz_compressed", np.savez_compressed)):
        path = args.output / f"{name}.npz"
        _, write = timed(lambda: writer(path, **arrays))
        study[name] = {"bytes": path.stat().st_size, "write": write}
        archives[name] = path

    for case, first, stop, identity_only in (("all", None, None, False),
                                             ("ids", None, None, True),
                                             ("window", count//2, count//2 + min(16, count//2), False)):
        expected, _ = root_read(args.root, first, stop, identity_only)
        for trial in range(args.trials):
            readers = ["root", *archives]
            if trial % 2:
                readers.reverse()
            for name in readers:
                if name == "root":
                    (data, nbytes), metrics = timed(lambda: root_read(args.root, first, stop, identity_only))
                else:
                    data, metrics = timed(lambda: read_npz(archives[name], first, stop, identity_only))
                    nbytes = None  # ZIP logical members are not physical I/O accounting.
                verify(data, expected)
                study["trials"].append(dict(trial=trial, format=name, case=case,
                                             root_requested_bytes=nbytes, **metrics))
    study["median_seconds"] = {
        f"{case}/{fmt}": {key: median(row[key] for row in study["trials"]
                                     if row["case"] == case and row["format"] == fmt)
                         for key in ("cpu_s", "wall_s")}
        for case in ("all", "ids", "window") for fmt in ("root", *archives)
    }
    study["packet_layouts"] = packet_layouts(arrays, args.output)
    study["peak_rss_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    (args.output / "results.json").write_text(json.dumps(study, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()

