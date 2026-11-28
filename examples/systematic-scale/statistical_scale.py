"""Stress the sealed W50 Combine card and real ROOT shape-validation path.

Uses the archived model as a seed and adds synthetic shape or lnN effects.
The artificial effects test scaling only and have no physics interpretation.
"""
import argparse
from collections import Counter
from contextlib import contextmanager
from copy import deepcopy
import json
from pathlib import Path
import resource
import subprocess
import sys
import time


@contextmanager
def measure(report, phase):
    wall, cpu = time.perf_counter(), time.process_time()
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    yield
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    report[phase] = {
        "wall_s": time.perf_counter() - wall,
        "cpu_s": time.process_time() - cpu + after.ru_utime + after.ru_stime - children.ru_utime - children.ru_stime,
        "rss_kib": max(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss, after.ru_maxrss),
    }


def extended(contract, reference, extra, kind):
    from numpy import column_stack

    contract = deepcopy(contract)
    table = {
        key: column_stack((row["contents"][1:-1], row["sumw2"][1:-1]))
        for key, row in reference.items()
    }
    channels = list(contract["channels"])
    groups = {"DYJets": "DYJets", "TTbar": "ttbar", "Other": "other"}
    processes = list(groups)
    for index in range(extra):
        name = f"Bench{index:05d}"
        channel = channels[index % len(channels)]
        process = processes[index % len(processes)]
        group = groups[process]
        normalization = kind == "normalization"
        spec = {"name": name, "kind": "luminosity" if normalization else "synthetic",
                "channel": channel.split("_njet")[0], "process_group": group}
        effects = {ch: {} for ch in channels}
        for ch in channels:
            for proc in processes:
                identity = index % 20 == 0 and ch != channel and proc == process
                state = "inapplicable"
                if normalization:
                    state = "normalization_only"
                elif ch == channel and proc == process:
                    state = "varied"
                elif identity:
                    state = "intentional_nominal"
                effects[ch][proc] = {"state": state}
                if normalization:
                    effects[ch][proc]["factor"] = 1 + (index % 23 + 1) / 1000
                elif state != "inapplicable":
                    key = f"{ch}/{proc}"
                    nominal = table[key]
                    for direction, sign in (("Up", 1), ("Down", -1)):
                        shifted = nominal.copy()
                        if not identity:
                            shift = 1 + sign * (index % 23 + 1) / 1000
                            shifted[:, 0] *= shift
                            shifted[:, 1] *= shift * shift
                        table[f"{key}_{name}{direction}"] = shifted
        contract["nuisances"].append(dict(name=name, type="lnN" if normalization else "shape",
                                           correlation_id="2022_preEE/W50/"+name,
                                           production_spec=spec, effects=effects))
    return contract, table


def run(stage, destination, model_code, extra, kind):
    sys.path.insert(0, str(model_code))
    from build_model import card_text, write_shapes
    from card_oracle import compare_shapes, identity, integrals, parse_card, read_root_shapes, read_table
    from verify_model import verify_bindings

    source = stage / "model"
    destination.mkdir(parents=True)
    reports = {}
    with measure(reports, "load_seed"):
        contract = json.loads((source / "contract.json").read_text())
        reference = read_table(source / "reference_shapes.tsv")
    with measure(reports, "expand_contract"):
        contract, shapes = extended(contract, reference, extra, kind)
    card = destination / "card.txt"
    shape_table = destination / "shapes.tsv"
    root_file = destination / "shapes.root"
    with measure(reports, "card_build"):
        card.write_text(card_text(contract))
    with measure(reports, "shape_table"):
        write_shapes(shape_table, contract, shapes)
    with measure(reports, "root_write"):
        subprocess.run([stage / "native" / "write_shapes", shape_table, root_file], check=True)
    with measure(reports, "parse_card"):
        parsed, bindings = parse_card(card)
    with measure(reports, "read_root"):
        observed = read_root_shapes(root_file)
    with measure(reports, "validate_bins"):
        compare_shapes(observed, read_table(shape_table))
    with measure(reports, "applicability_and_correlation"):
        resolved = verify_bindings(parsed, bindings, contract, observed)
    with measure(reports, "verify_integrals"):
        yields = integrals(observed, parsed, bindings)
    with measure(reports, "semantic_id"):
        digest = identity(dict(parsed=parsed, bindings=list(bindings.items()), resolved=resolved,
                               shapes=identity(observed), rates=yields))
    states = Counter(e["state"] for n in resolved.values() for e in n["applications"].values())
    report = dict(extra=extra, fixture=kind, nuisances=len(resolved), shape_count=len(observed),
                  process_count=len(contract["processes"]), channels=len(contract["channels"]),
                  card_bytes=card.stat().st_size, shape_table_bytes=shape_table.stat().st_size,
                  root_bytes=root_file.stat().st_size, applicability=dict(states),
                  semantic_sha256=digest, timing=reports)
    (destination / "measurement.json").write_text(json.dumps(report, indent=2)+"\n")
    print(json.dumps(report), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--model-code", type=Path)
    parser.add_argument("--extra", type=int, default=0)
    parser.add_argument("--kind", choices=("shape", "normalization"), default="shape")
    args = parser.parse_args()
    run(args.stage.resolve(), args.output, (args.model_code or args.stage/"model").resolve(),
        args.extra, args.kind)
