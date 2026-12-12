"""Summarize raw timing JSONL, report dispersion and test startup-plus-linear scaling."""
import argparse
from collections import defaultdict
import json
from pathlib import Path

import numpy as np


def spread(values):
    return {name: float(value) for name, value in
            zip(("p25", "median", "p75"), np.quantile(values, (.25, .5, .75)))}


def fit_scaling(groups):
    counts = np.asarray(sorted(groups))
    times = [np.asarray(groups[n]) for n in counts]
    medians = np.asarray([np.median(t) for t in times])
    seconds_per_million, setup = np.polyfit(counts / 1e6, medians, 1)
    model = setup + seconds_per_million * counts / 1e6
    long_slope, _ = np.polyfit(counts[-3:] / 1e6, medians[-3:], 1)
    generator = np.random.default_rng(340)
    samples = np.array([np.median(generator.choice(t, size=(2000, len(t)), replace=True), axis=1)
                        for t in times])
    bootstrap = np.polyfit(counts / 1e6, samples, 1)[0]
    return {"fixed_s": float(setup), "per_event_us": float(seconds_per_million),
            "asymptotic_hz": float(1e6 / seconds_per_million),
            "bootstrap_slope_us_95": np.quantile(bootstrap, (.025, .975)).tolist(),
            "largest_three_slope_us": float(long_slope),
            "wall_residual_s": dict(zip(counts.tolist(), (medians - model).tolist()))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", nargs="+", type=Path)
    args = parser.parse_args()
    report, scaling = {}, defaultdict(lambda: defaultdict(list))
    for path in args.results:
        groups = defaultdict(list)
        for line in path.read_text().splitlines():
            row = json.loads(line)
            key = (row["workload"], row["mode"], row.get("family", "-"), row["events"],
                   row.get("varied_directions", row.get("variations")))
            groups[key].append(row)
            if "wall_hz" in row:
                group = (path.stem, *key[:3], key[4])
                scaling[group][key[3]].append(row["wall_s"])
        for key, rows in groups.items():
            scalars = ("wall_s", "user_cpu_s", "system_cpu_s", "rss_kib", "graph_s",
                       "ready_s", "library_s", "explicit_compile_s", "jit_probe_s",
                       "analyzer_run_s", "first_action_s", "output_s",
                       "first_execution_hz", "wall_hz", "warm_hz")
            stats = {"runs": len(rows)}
            for field in scalars:
                if field in rows[0]:
                    stats[field] = spread([r[field] for r in rows])
            if "execution_s" in rows[0]:
                stats["first_execution_s"] = spread([r["execution_s"][0] for r in rows])
                stats["initial_booking_s"] = spread([r["booking_s"][0] for r in rows])
                if len(rows[0]["execution_s"]) > 1:
                    stats["warm_execution_s"] = spread([np.median(r["execution_s"][1:]) for r in rows])
            else:
                stats["initial_booking_s"] = spread([r["booking_s"] for r in rows])
                if rows[0]["warm_s"]:
                    stats["warm_execution_s"] = spread([np.median(r["warm_s"]) for r in rows])
            report["/".join(map(str, (path.stem, *key)))] = stats
    print(json.dumps({"measurements": report, "scaling": {
        "/".join(map(str, key)): fit_scaling(values) for key, values in scaling.items()
        if len(values) >= 4
    }}, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
