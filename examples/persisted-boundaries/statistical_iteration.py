"""Measure W50 card edits and replica recipes without rerunning event physics."""
import argparse
from copy import deepcopy
import json
from pathlib import Path
import resource
import subprocess
import sys
import time

import numpy as np
import ROOT


def timed(operation):
    start = time.monotonic()
    cpu = time.process_time()
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    result = operation()
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    return result, {
        "wall_s": time.monotonic() - start,
        "cpu_s": (time.process_time() - cpu + after.ru_utime - children.ru_utime
                  + after.ru_stime - children.ru_stime),
    }


def edited_templates(contract, shapes, edit):
    """The original templates remain the oracle for every edited shape."""
    edited = deepcopy(contract)
    result = dict(shapes)
    if edit == "lnN":
        for nuisance in edited["nuisances"]:
            if nuisance["production_spec"]["kind"] == "luminosity":
                for effects in nuisance["effects"].values():
                    for effect in effects.values():
                        effect["factor"] = 1.02
    elif edit == "layout":
        edited["channels"] = dict(reversed(list(edited["channels"].items())))
    elif edit == "correlation":
        source = next(n for n in edited["nuisances"] if n["name"] == "JES_Absolute")
        edited["nuisances"].remove(source)
        for active in edited["channels"]:
            clone = deepcopy(source)
            name = "JES_Absolute_" + active
            clone.update(name=name, correlation_id="2022_preEE/W50/" + name)
            clone["production_spec"].update(name=name, channel=active.split("_njet")[0],
                                            correlation="independent across channels in benchmark edit")
            for ch, effects in clone["effects"].items():
                for proc, effect in effects.items():
                    if ch == active:
                        for direction in ("Up", "Down"):
                            before = f"{ch}/{proc}_{source['name']}{direction}"
                            after = f"{ch}/{proc}_{name}{direction}"
                            result[after] = result.pop(before)
                    else:
                        effects[proc] = {"state": "inapplicable"}
            edited["nuisances"].append(clone)
    else:
        raise ValueError(f"Unknown edit {edit}")
    return edited, result


def write_tsv(path, shapes):
    with path.open("w") as stream:
        for key, shape in sorted(shapes.items()):
            vectors = [" ".join(map(str, shape[k])) for k in ("edges", "contents", "sumw2")]
            stream.write("\t".join([key, *vectors]) + "\n")


def replica_recipes(out, pdf_bank):
    from build_model import rows_from_bank
    from card_oracle import digest

    # These disjoint ranges retain all physical rows in a coarse diagnostic.
    # This exercise does not prescribe the PDF uncertainty for the W50 Z fit.
    with ROOT.TFile.Open(str(pdf_bank)) as bank:
        schema = json.loads(str(bank.Get("__vjet_joint_schema_v1").GetString()))
        labels = ["Nominal"] + [label for label in schema["labels"] if label.startswith("pdf_")]
        if len(labels) != 104:
            raise ValueError("Expected the qualified one-plus-103 member fixture")
        rows = bank.Get("vjet_joint_sumw").GetAxis(0).GetNbins()
        groups = [list(range(i, min(i + 100, rows))) for i in range(0, rows, 100)]
        projection, project_time = timed(lambda: rows_from_bank(
            bank, {"diagnostic": {"source_rows": groups}}, labels, schema["labels"]))
    raw = np.stack([projection[label] for label in labels])
    if np.count_nonzero(raw[1:, :, 0] != raw[0, :, 0]) == 0:
        raise ValueError("Replica fixture has no distinct physical member values")
    path = out / "replica-moments.npz"
    bank_digest = digest(pdf_bank)
    _, encoding = timed(lambda: np.savez_compressed(
        path, labels=labels, moments=raw, source_sha256=bank_digest,
        row_bounds=np.asarray([(group[0], group[-1] + 1) for group in groups])))

    def load_and_reduce():
        with np.load(path, allow_pickle=False) as saved:
            if (saved["source_sha256"].item() != bank_digest
                    or saved["labels"].tolist() != labels
                    or not np.array_equal(saved["moments"], raw)):
                raise ValueError("Replica representation changed")
            members = saved["moments"][1:, :, 0]
        low, high = members.min(axis=0), members.max(axis=0)
        subset = members[::2].max(axis=0)
        # Covariance alternative using the same persisted member yields.
        eigenvalues = np.linalg.eigvalsh(np.cov(members, rowvar=False))
        if not np.any(high != subset) or not np.all(np.isfinite(eigenvalues)):
            raise ValueError("Replica edit is not distinguished by the probe")
        return {"envelope_changed_bins": int(np.count_nonzero(high != subset)),
                "envelope_width": float(np.linalg.norm(high - low)),
                "largest_covariance_eigenvalue": float(eigenvalues[-1])}

    recipe, read_reduce = timed(load_and_reduce)
    return {"labels": len(labels), "bins": len(groups), "signed_moment_bytes": raw.nbytes,
            "source_bytes": pdf_bank.stat().st_size, "source_sha256": bank_digest,
            "npz_bytes": path.stat().st_size, "project": project_time, "encode": encoding,
            "decode_and_reduce": read_reduce, "recipe": recipe}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", type=Path, required=True)
    parser.add_argument("--model", type=Path, required=True)
    parser.add_argument("--pdf-bank", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--trials", type=int, default=3)
    args = parser.parse_args()
    sys.path.insert(0, str(args.model.resolve()))
    from build_model import card_text, project
    from card_oracle import compare_shapes, integrals, parse_card, read_table, read_root_shapes
    from verify_model import compare_production_anchors, verify_bindings

    args.output.mkdir(parents=True)
    contract = json.loads((args.stage / "model" / "contract.json").read_text())
    reference = read_table(args.stage / "model" / "reference_shapes.tsv")
    writer = args.stage / "native" / "write_shapes"
    rows = []
    for trial in range(args.trials):
        baseline = args.output / f"{trial}-materialize"
        _, project_time = timed(lambda: project(args.stage, baseline))
        if (baseline / "card.txt").read_bytes() != (args.stage / "model" / "reference_card.txt").read_bytes():
            raise ValueError("Reprojected card differs from the release")
        compare_production_anchors(read_table(baseline / "shapes.tsv"), reference)
        rows.append({"trial": trial, "edit": "materialize", **project_time})
        for edit in ("lnN", "layout", "correlation"):
            out = args.output / f"{trial}-{edit}"
            out.mkdir()

            def replay():
                source = read_table(baseline / "shapes.tsv")
                updated, shapes = edited_templates(contract, source, edit)
                (out / "card.txt").write_text(card_text(updated))
                write_tsv(out / "shapes.tsv", shapes)
                subprocess.run([writer, out / "shapes.tsv", out / "shapes.root"], check=True)
                card, bindings = parse_card(out / "card.txt")
                persisted = read_root_shapes(out / "shapes.root")
                compare_shapes(persisted, shapes)
                verify_bindings(card, bindings, updated, persisted)
                integrals(persisted, card, bindings)

            _, replay_time = timed(replay)
            rows.append({"trial": trial, "edit": edit, **replay_time,
                         "shape_bytes": (out / "shapes.root").stat().st_size})
    pdf = replica_recipes(args.output, args.pdf_bank)
    (args.output / "results.json").write_text(json.dumps({"trials": rows, "replicas": pdf},
                                                         indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()

