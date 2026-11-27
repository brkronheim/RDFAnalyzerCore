"""Summarize the V+jets action-removal control runs. Input directories use
{release,count}-{joint,ordinary,counts,joint-ordinary,production,production-ordinary}.
Fit counters and plan bindings come from the consumer's measure_top_demand.py.
Runtime-to-plan column joins below require a unique native and structural definition.
"""
import argparse
import csv
import json
from collections import Counter
from pathlib import Path


def read_table(path):
    with path.open() as f:
        return list(csv.DictReader(f, delimiter="\t"))


def times(receipt):
    return dict(cpu=receipt["cores"], **{k: round(receipt[k], 4) for k in
                ("cpu_s", "wall_s", "before_loop_cpu_s", "loop_cpu_s", "loop_wall_s",
                 "after_loop_cpu_s", "peak_rss_mib")})


def summarize(root, case, verify_products):
    counted = root / ("count-" + case)
    timed = root / ("release-" + case)
    receipt = json.loads((counted / "receipt.json").read_text())
    timing = json.loads((timed / "receipt.json").read_text())
    assert receipt["records_md5"] == timing["records_md5"]
    assert receipt["evaluations"] == timing["evaluations"]
    assert receipt["event_loops"] == timing["event_loops"] == 1
    plan = json.loads((counted / "plan.json").read_text())
    records = plan["records"]
    defines = {rec["id"]: rec for rec in records if rec["kind"] == "define"}
    column_occurrences = Counter(rec["name"] for rec in defines.values())
    nodes = read_table(counted / "counts.nodes.tsv")
    labels = {n["native_id"]: n["column"] for n in nodes}
    occurrences = Counter(labels.values())
    edges = read_table(counted / "counts.edges.tsv")
    impl = Counter()
    calls = Counter()
    updates = Counter()
    external = Counter()
    consumers = {}
    for edge in edges:
        column = labels.get(edge["native_id"], "<unknown>")
        n = int(edge["calls"])
        impl[edge["kind"]] += n
        calls[column] += n
        updates[column] += n - int(edge["stamp_hits"])
        consumer = labels.get(edge["parent_id"], "<external>")
        if edge["parent_id"] == "0":
            external[column] += n
        consumers.setdefault(column, Counter())[consumer] += n
    result = dict(case=case, timing=[times(timing)], readers=impl,
                  fits={r["physical"]: r["calls"] for r in receipt["evaluations"]},
                  scope_counts=receipt.get("scope_counts"), digest=receipt["records_md5"])
    repeat = root / ("release2-" + case) / "receipt.json"
    if repeat.exists():
        r = json.loads(repeat.read_text())
        assert r["records_md5"] == timing["records_md5"] and r["evaluations"] == receipt["evaluations"]
        result["timing"].append(times(r))
    # Use the production action's port labels for the same columns even if the
    # action was intentionally removed from this control.
    prod = json.loads((root / "release-production" / "plan.json").read_text())
    action = next(r for r in prod["records"] if r["kind"]=="action" and r["name"]=="vjet_joint")
    lanes = [r for r in prod["records"] if r["kind"]=="lane" and r["action_id"]==action["id"]]
    if verify_products:
        import ROOT
        from compare_worker_products import compare
        from measure_top_demand import probe_quantities
        compare(timed, counted)
        diag = timed / "diagnostics.root"
        assert diag.exists() == (counted / "diagnostics.root").exists()
        if diag.exists():
            assert probe_quantities(diag) == probe_quantities(counted / "diagnostics.root")
        with ROOT.TFile.Open(str(counted / "meta.root")) as source:
            bank = source.Get("vjet_joint_count")
            result["joint_fills"] = int(bank.GetEntries()) if bank else 0
        result["physics_checks"] = dict(
            counted_vs_release_products="identical", ordinary_outputs="identical" if diag.exists() else "absent",
            golden_bank=Path(receipt["reference_products"]).name if receipt.get("reference_products") else None,
            ordinary_vs_reference=receipt.get("ordinary_histogram_parity"),
            histograms=receipt.get("histogram_entries", {}))
    result["columns"] = {}
    names = list(action["inputs"]) + [
        "bkg_packet_fitbin", "vjet_reco_pt_bin", "vjet_ttbar_reco",
        "vjet_ttbar_reco_AbsoluteUp", "vjet_ttbar_reco_jerUp",
        "vjet_ttbar_reco_mean_pt","vjet_ttbar_reco_mean_pt_AbsoluteUp",
        "vjet_ttbar_reco_mean_pt_jerUp",
    ]
    for name in names:
        assert column_occurrences[name] == 1, (case, name, "structural")
        if calls[name]:
            assert occurrences[name] == 1, (case, name, "native")
        d = next(r for r in defines.values() if r["name"]==name)
        info = dict(producer=d["id"], calls=calls[name], stale_stamp=updates[name],
                    external=external[name], parents=consumers.get(name,{}))
        if name in action["inputs"]:
            pos = action["inputs"].index(name)
            info.update(port=pos, input_positions=len(d["inputs"]), unique_inputs=len(set(d["inputs"])),
                        lanes=sum(any(path and path[0]==pos for path in lane["paths"].values())
                                  for lane in lanes))
        result["columns"][name] = info
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--cases",nargs="+",default=("joint","ordinary","counts","joint-ordinary","production","production-ordinary"))
    parser.add_argument("--verify-products", action="store_true")
    args = parser.parse_args()
    print(json.dumps([summarize(args.root,c,args.verify_products) for c in args.cases], indent=2))
