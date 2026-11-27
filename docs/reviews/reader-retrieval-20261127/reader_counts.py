"""Summarize the three qualified raw reader receipts without relying on event-level timing."""
import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import json
from pathlib import Path


def read_tsv(path):
    with path.open() as f:
        yield from csv.DictReader(f, delimiter="\t")


def read_json(path):
    return json.loads(path.read_text())


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def add(table, key, count):
    table[key].update(count)


def summarize(directory, stock=False):
    plan = read_json(directory / "plan.json")
    receipt = read_json(directory / "receipt.json")
    nodes_path = directory / "counts.nodes.tsv"
    edges_path = directory / "counts.edges.tsv"
    nodes = {int(r["native_id"]): r for r in read_tsv(nodes_path)}
    records = defaultdict(list)
    for record in plan["records"]:
        if record.get("id", "").startswith("p"):
            records[record["name"]].append(record)
    edges = defaultdict(Counter)
    producers, slots, kinds = (defaultdict(Counter) for _ in range(3))
    representations = defaultdict(Counter)
    observed = defaultdict(set)
    totals = Counter()
    contexts = defaultdict(Counter)
    for row in read_tsv(edges_path):
        i, parent = int(row["native_id"]), int(row["parent_id"])
        name = nodes[i]["column"]
        observed[name].add(i)
        values = Counter(calls=int(row["calls"]), stamp_hits=int(row["stamp_hits"]),
                         same_edge_entry=int(row["same_edge_entry"]))
        totals.update(values)
        add(producers, i, values)
        add(edges, (i, parent), values)
        add(kinds, row["kind"], values)
        add(slots, row["slot"], values)
        contexts[i][parent] += values["calls"]
        representations[i][row["kind"]] += values["calls"]

    def identifier(i):
        name = nodes[i]["column"]
        matches = records[name]
        record = matches[0] if len(matches) == len(observed[name]) == 1 else {}
        return {"native": i, "column": name, "value_type": nodes[i]["value_type"],
                "plan_physical_name_match": record.get("id"), "booking_kind": record.get("kind")}

    def counter_info(i):
        counts = producers[i]
        parents = sorted(contexts[i], key=lambda p: (-contexts[i][p], p))
        return dict(**identifier(i), **counts, by_reader=dict(representations[i]),
                    parent_contexts=len(parents),
                    first_three_parents=[
                        dict(native=p, column=nodes[p]["column"] if p else None, **edges[i, p])
                        for p in parents[:3]])

    group = defaultdict(Counter)
    group_reads = defaultdict(Counter)
    for i, counts in producers.items():
        key = identifier(i)["booking_kind"] or "unmatched"
        group[key].update(counts)
        group_reads[key].update(representations[i])
    by_calls = sorted(producers, key=lambda i: (-producers[i]["calls"], i))
    by_repeats = sorted(producers, key=lambda i: (-producers[i]["same_edge_entry"], i))
    fields = ["binary_sha256", "command", "cores", "cpu_s", "wall_s", "elapsed_s", "peak_rss_mib",
              "maxrss_mib", "loop_cpu_s", "loop_wall_s", "before_loop_cpu_s", "after_loop_cpu_s"]
    out = {
        "scratch_directory": str(directory), "raw_tsv_sha256": {
            "nodes": sha256(nodes_path), "edges": sha256(edges_path)},
        "reader_implementations": kinds, "slots": slots, "totals": totals,
        "actual_update_dispatches": totals["calls"] if stock else totals["calls"] - totals["stamp_hits"],
        "plan_records_md5": plan["provenance"]["observation.records_md5"], "loops": plan["event_loops"],
        "instrumented_worker_resources": {k: receipt[k] for k in fields if k in receipt},
        "observed_native_producers": len(producers), "edges_aggregated_over_slots": len(edges),
    }
    if directory.name == "full":
        out.update(
            by_booking_kind=group, implementations_by_booking_kind=group_reads,
            ranked_native_producers=[counter_info(i) for i in by_calls[:16]],
            cumulative_calls_top_n={n: sum(producers[i]["calls"] for i in by_calls[:n])
                                    for n in (1, 10, 100, 1000)},
            top_same_edge_entry=[dict(**identifier(i), **producers[i]) for i in by_repeats[:6]],
            counted_fits=[dict(**counter_info(i), evaluations=evaluation["calls"],
                               structural_producer=evaluation["producer_id"],
                               branch=evaluation["branch_id"])
                          for evaluation in plan["evaluations"]
                          for i in observed.get(evaluation["physical"], [])],
            zero_call_fits=[r["physical"] for r in plan["evaluations"] if r["calls"] == 0],
            outside_observed_update=sum(v["calls"] for (i, p), v in edges.items() if p == 0),
        )
    return out, edges


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="Scratch root with full, stock and imt-fullfile-measured")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    outputs = {}
    canonical = None
    for name in ("full", "stock", "imt-fullfile-measured"):
        result, edges = summarize(args.root / name, stock=name == "stock")
        if canonical is None:
            canonical = edges
        elif canonical != edges:
            raise ValueError(f"Producer/parent-edge counts differ in {name}")
        outputs[name] = result
    outputs["edge_equality"] = ("All observed native producer and enclosing-update pairs agree exactly "
                                "in calls, equal-entry stamps and consecutive same-edge entry across runs.")
    outputs["multislot_physics"] = read_json(args.root / "imt-fullfile-measured/comparison.json")
    args.output.write_text(json.dumps(outputs, indent=2) + "\n")


if __name__ == "__main__":
    main()
