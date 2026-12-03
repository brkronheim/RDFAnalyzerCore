"""Inspect observations written by an RDFAnalyzer worker (no ROOT runtime required)."""

import argparse
from bisect import bisect_left
from collections import defaultdict
import gzip
import hashlib
import json
from pathlib import Path

from rdfplan_structural import STRUCTURAL_SCHEMAS, PRODUCT_STATES, format_demand, format_graph, inspect_graph, producer_demand, structural_stats


PRODUCERS = {"define", "per_sample", "redefine", "mask"}

def load_plan(path, metadata=None):
    raw = Path(path).read_bytes()
    if raw.startswith(b"\x1f\x8b"):
        raw = gzip.decompress(raw)
    plan = json.loads(raw)
    if not isinstance(plan, dict) or plan.get("schema") not in {"rdf-observational-plan-v1", *STRUCTURAL_SCHEMAS}:
        raise ValueError("Expected an rdf-observational-plan v1, v2 or v3 worker observation")
    if plan.get("mode") not in {"summary", "full"} or not isinstance(plan.get("records"), list):
        raise ValueError("Malformed worker observation")
    if metadata is not None:
        plan["matched_leaf"] = verify_leaf(plan, raw, metadata)
    return plan


def verify_leaf(plan, raw, metadata):
    """Match recorded booking bytes and available run evidence to one ROOT leaf."""
    from metadata_io import load_metadata_records

    keys = plan.get("provenance", {})
    if plan["status"] != "completed" or not (keys.get("job.logical_id") or keys.get("config.hash")):
        raise ValueError("Plan has no completed worker identity to match")
    record_hash = keys.get("observation.records_md5")
    if plan["mode"] == "full":
        # The native v1–v3 writers place the records array last. Its digest covers the exact
        # serialized bytes inside the brackets, including any JSON escapes.
        marker = b',"records":['
        before, found, records = raw.rstrip().partition(marker)
        if not found or not before or not records.endswith(b"]}"):
            raise ValueError("Expected the original native plan serialization to verify records")
        digest = hashlib.md5(records[:-2]).hexdigest()
        if not record_hash or record_hash != digest:
            raise ValueError("Plan records differ from the recorded digest")
        evaluation_hash = keys.get("observation.evaluations_md5")
        if evaluation_hash or "evaluations" in plan or "evaluation_unmatched" in plan:
            prefix = b'"evaluation_unmatched":'
            _, found, fields = before.rpartition(b',' + prefix)
            if not found or "evaluations" not in plan or "evaluation_unmatched" not in plan:
                raise ValueError("Expected the original native evaluation serialization")
            if hashlib.md5(prefix + fields).hexdigest() != evaluation_hash:
                raise ValueError("Plan evaluations differ from the recorded digest")
    summary = keys.get("observation.run_summary")
    if summary is not None:
        observed = "/".join(str(plan.get(k)) for k in ("schema", "mode", "event_loops", "slots"))
        if observed != summary:
            raise ValueError("Plan schema, mode, loop count or slots differ from the recorded run summary")
    matches = [leaf for leaf in load_metadata_records(str(metadata))
               if all(leaf["provenance"].get(k) == v for k, v in keys.items())
               and leaf["provenance"].get("observation.run_summary") == summary
               and leaf["provenance"].get("observation.records_md5") == record_hash
               and leaf["provenance"].get("observation.evaluations_md5") == keys.get("observation.evaluations_md5")]
    if len(matches) != 1:
        raise ValueError(f"Expected one matching metadata leaf, found {len(matches)}")
    return {"job": matches[0]["id"], "sample": matches[0]["sample"], "records_md5": record_hash,
            "run_summary_bound": summary is not None}


def inspect(plan, *, output=None, column=None, label=None, producer=None, branch=None, lane=None):
    """Follow v2 construction IDs or, for a v1 file, qualified booking-name matches."""
    if plan["schema"] in STRUCTURAL_SCHEMAS and any((output, column, producer, branch, lane)):
        return inspect_graph(plan, output=output, column=column, label=label, producer=producer, branch=branch, lane=lane)
    if producer or branch or lane:
        raise ValueError("Structural IDs require a v2 worker observation")
    if not (output or column):
        if label:
            raise ValueError("Select an output or column when requesting a label")
        return plan
    if plan["mode"] != "full":
        raise ValueError("A selection requires a full worker observation")
    records = plan["records"]
    producers = defaultdict(list)
    products = defaultdict(list)
    targets = []
    for i, record in enumerate(records):
        kind, name = record["kind"], record["name"]
        if kind in PRODUCERS:
            producers[name].append(i)
        if kind in PRODUCT_STATES:
            products[name].append(i)
        if output:
            match = kind == "action" and (name == output or any(
                key.startswith("output.") and value == output for key, value in record["attributes"].items()
            ))
        else:
            match = kind in PRODUCERS | PRODUCT_STATES | {"mapping", "mask_mapping"} and column in {name, record["logical"]}
        if match and (label is None or label == record["label"] or label in record["labels"]):
            targets.append(i)
    if not targets:
        raise ValueError("No matching recorded booking or product. Use a full plan to list observed names.")

    # The ND manager appends contiguous per-axis mappings immediately before
    # its Book record. Never join mappings using only a repeated action name.
    action_states = []
    product_candidates = set()
    selected = set()
    boundaries = set()
    pending = list(targets)
    parents = defaultdict(list)
    while pending:
        index = pending.pop()
        if index in selected:
            continue
        selected.add(index)
        record = records[index]
        inputs = [record["name"]] if record["kind"] in {"mapping", "mask_mapping"} else record["inputs"]
        if record["kind"] == "action":
            offset = index - 1
            axes = []
            while offset >= 0:
                axis = records[offset]
                if axis["kind"] != "action_input" or axis["name"] != record["name"]:
                    break
                if len(axis["inputs"]) != len(axis["labels"]):
                    raise ValueError("Recorded label and input arrays have different lengths")
                axes.append(axis)
                offset -= 1
            if axes:
                inputs = []
                for axis in reversed(axes):
                    groups = defaultdict(list)
                    for lane, physical in zip(axis["labels"], axis["inputs"]):
                        groups[physical].append(lane)
                    for physical, lanes in groups.items():
                        if label is None or label in lanes:
                            action_states.append({"action_booking": index, "axis": axis["logical"],
                                                  "physical": physical, "labels": lanes})
                            if physical:
                                inputs.append(physical)
        for physical in inputs:
            matches = producers[physical]
            count = bisect_left(matches, index)
            if count == 1:
                parents[index].append(matches[0])
                pending.append(matches[0])
            elif count > 1:
                boundaries.add((physical, "multiple prior bookings; branch identity unavailable"))
            else:
                boundaries.add((physical, "source or unobserved producer"))
            candidates = products.get(physical, ())
            prior = bisect_left(candidates, index)
            if prior and count <= 1:
                product_candidates.update(candidates[:prior])
            elif prior:
                boundaries.add((physical, "product ownership ambiguous across bookings"))
    if column:
        for i in targets:
            physical = records[i]["name"]
            candidates = products.get(physical, ())
            if candidates and len(producers[physical]) <= 1:
                product_candidates.update(k for k in candidates if k not in selected)
            elif candidates:
                boundaries.add((physical, "product ownership ambiguous across bookings"))
    depths = {i: 0 for i in targets}
    frontier = list(targets)
    for child in frontier:
        for parent in parents[child]:
            if parent not in depths:
                depths[parent] = depths[child] + 1
                frontier.append(parent)
    return {
        "schema": "rdf-plan-inspection-v1", "status": plan["status"],
        "context": plan["context"], "event_loops": plan["event_loops"], "slots": plan["slots"],
        "scope": plan["stage_semantics"],
        **({"matched_leaf": plan["matched_leaf"]} if "matched_leaf" in plan else {}),
        "matches": targets, "action_states": action_states,
        "records": [dict(records[i], booking=i, depth=depths[i]) for i in sorted(selected)],
        "product_candidates": [dict(records[i], booking=i) for i in sorted(product_candidates)],
        "boundaries": [{"column": name, "detail": why} for name, why in sorted(boundaries)],
        "prior_filter_candidates": [dict(r, booking=i) for i, r in enumerate(records[:max(targets)])
                                    if r["kind"] == "filter"],
        "opaque_bookings_in_worker": sum(r["kind"] == "opaque" for r in records),
    }


def booking_stats(plan):
    """Count physical names within each observed action/axis, without assuming purity."""
    if plan["mode"] != "full":
        raise ValueError("Booking statistics require a full worker observation")
    by_axis = defaultdict(lambda: {"logical_bindings": 0, "physical_names": 0})
    labels = set()
    registrations = set()
    for record in plan["records"]:
        if record["kind"] == "mapping":
            registrations.add((record["logical"], record["label"], record["name"]))
        if record["kind"] == "lane":
            labels.add(record["label"])
        if record["kind"] != "action_input":
            continue
        if len(record["labels"]) != len(record["inputs"]):
            raise ValueError("Recorded label and input arrays have different lengths")
        labels.update(record["labels"])
        axis = by_axis[record["logical"]]
        axis["logical_bindings"] += len(record["labels"])
        axis["physical_names"] += len(set(filter(None, record["inputs"])))
    return {**({"structural": structural_stats(plan)} if plan["schema"] in STRUCTURAL_SCHEMAS else {}),
            "registered_labels": sorted({label for _, label, _ in registrations}),
            "registered_logical_label_name_tuples": len(registrations),
            "registered_logical_physical_name_pairs": len({(logical, name) for logical, _, name in registrations}),
            "observed_action_labels": sorted(labels), "observed_axis_totals": dict(by_axis),
            "bookings": plan["counts"], "event_loops": plan["event_loops"], "slots": plan["slots"],
            "scope": "Physical names counted separately per action and axis. Event evaluations unknown."}


def format_plan(report, limit=20):
    if report["schema"] == "rdf-plan-inspection-v2":
        return format_graph(report, limit)
    def add_section(items):
        items = list(items)
        rows.extend(items[:limit] if limit else items)
        if limit and len(items) > limit:
            rows.append(f"  … {len(items) - limit} more (use --json or --limit 0)")
    rows = [f"Worker {report['status']}   RDF loops {report['event_loops']}   slots {report['slots']}"]
    context = report.get("context", {})
    if context:
        rows.append("  ".join(f"{key}={value}" for key, value in context.items()))
    if "matched_leaf" in report:
        leaf = report["matched_leaf"]
        rows.append(f'Matched ROOT leaf  {leaf["sample"]}  {leaf["job"]}')
    if "counts" in report:
        rows.append("Observed bookings  " + ", ".join(f"{k}={v}" for k, v in report["counts"].items()))
        rows.append("Scope  " + report["stage_semantics"])
        add_section(_describe(r) for r in report["records"]
                    if r["kind"] in {"action", "opaque"} | PRODUCT_STATES)
    else:
        rows.append("Scope  " + report["scope"])
        rows.append("Dependencies below match recorded physical names. Raw branches and callable bodies can hide inputs.")
        add_section(f"  {s['axis']} <- {s['physical']}  labels={_names(s['labels'])}"
                    for s in report["action_states"])
        add_section(_describe(r) for r in sorted(report["records"], key=lambda r: (r["depth"], r["booking"])))
        add_section("  Candidate by physical name: " + _describe(r) for r in report["product_candidates"])
        prior = report["prior_filter_candidates"]
        if prior:
            rows.append(f"{len(prior)} earlier row filters (applicability to this branch unknown)")
            add_section("  " + _describe(r) for r in prior)
        add_section(f"  {r['column']}  ({r['detail']})" for r in report["boundaries"])
        rows.append(f"Worker-wide opaque bookings  {report['opaque_bookings_in_worker']}")
    return "\n".join(rows)


def _names(values):
    head = ", ".join(values[:10])
    return head + (f" … ({len(values)} total)" if len(values) > 10 else "")


def _describe(record):
    text = f"[{record['kind']}] {record['name']}"
    if record["label"]:
        text += f" ({record['label']})"
    if record["role"]:
        text += f"  {record['role']}"
    if record["inputs"]:
        text += " <- " + _names(record["inputs"])
    if record["labels"]:
        text += "  labels=" + _names(record["labels"])
    if record["detail"]:
        text += "  " + record["detail"]
    if record["attributes"]:
        text += "  " + json.dumps(record["attributes"], sort_keys=True)
    return text


def read_products(path):
    """Read per-leaf resolution evidence through the normal metadata verifier."""
    from metadata_io import load_metadata_records

    jobs = []
    for leaf in load_metadata_records(str(path)):
        inventory = leaf["provenance"].get("observation.products.v1")
        jobs.append({"sample": leaf["sample"], "job": leaf["id"],
                     "products": None if inventory is None else json.loads(inventory)})
    return jobs


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--output", help="Exact recorded action name or persisted output key")
    selection.add_argument("--demand", metavar="COLUMN_OR_ID",
                           help="Explain recorded consumers and measured invocations for a column or producer ID")
    selection.add_argument("--producer", help="Inspect a structural producer ID")
    selection.add_argument("--branch", help="Inspect an RDF branch and the operations it owns")
    selection.add_argument("--lane", help="Trace an execution-derived lane ID")
    selection.add_argument("--column", help="Logical or physical producer name")
    parser.add_argument("--label", help="Select a recorded systematic label")
    parser.add_argument("--metadata", type=Path, help="Match original plan to a worker or merged ROOT leaf")
    view = parser.add_mutually_exclusive_group()
    view.add_argument("--models", action="store_true", help="Inspect bound models, ordered features and resource identity")
    view.add_argument("--decisions", action="store_true", help="Inspect applied, disabled and fallback product decisions")
    view.add_argument("--resources", nargs="?", const="", metavar="ROLE_OR_DIGEST",
                      help="Trace a booked output or column to observed calibration, fit and model resources")
    parser.add_argument("--model-bundle", type=Path, help="With --models, verify model bytes against this staged bundle")
    view.add_argument("--normalization", nargs="?", const="", metavar="RECEIPT",
                      help="Explain an --output in --metadata ROOT, optionally through a published normalization receipt")
    view.add_argument("--stats", action="store_true", help="Summarize observed histogram lane bindings")
    view.add_argument("--products", action="store_true",
                        help="Read per-job CMS product inventories from worker or merged ROOT metadata")
    parser.add_argument("--json", action="store_true", help="Print machine-readable observations")
    parser.add_argument("--limit", type=int, default=20, help="Maximum rows per text section (0 for all)")
    args = parser.parse_args(argv)
    if args.limit < 0:
        parser.error("--limit must be nonnegative")
    if args.model_bundle and not args.models:
        parser.error("--model-bundle requires --models")
    try:
        if args.normalization is not None:
            if not args.output or not args.metadata or args.label:
                parser.error("--normalization requires --output KEY and --metadata ROOT and takes no lane label")
            from rdf_normalization import format_normalization, inspect_normalization
            result = inspect_normalization(load_plan(args.plan, args.metadata), args.metadata,
                                           Path(args.normalization) if args.normalization else None, args.output)
            print(json.dumps(result, indent=2) if args.json else format_normalization(result))
            return
        if args.resources is not None:
            if args.demand or args.branch:
                parser.error("Select an output, lane, column or producer for resource ancestry")
            from rdfplan_physics import format_resources, resource_query
            result = resource_query(load_plan(args.plan, args.metadata), name=args.resources,
                                    output=args.output, label=args.label, lane=args.lane,
                                    column=args.column, producer=args.producer)
            print(json.dumps(result, indent=2) if args.json else format_resources(result, args.limit))
            return
        if args.models or args.decisions:
            if args.demand or args.branch:
                parser.error("Select an output, lane, column or producer for a physics query")
            from rdfplan_physics import format_physics, physics_query
            result = physics_query(load_plan(args.plan, args.metadata), "models" if args.models else "decisions",
                                   bundle=args.model_bundle, output=args.output, label=args.label, lane=args.lane,
                                   column=args.column, producer=args.producer)
            print(json.dumps(result, indent=2) if args.json else format_physics(result, args.limit))
            return
        if args.demand:
            if args.stats or args.products:
                parser.error("--demand cannot be combined with --stats or --products")
            report = producer_demand(load_plan(args.plan, args.metadata), args.demand, label=args.label)
            print(json.dumps(report, indent=2) if args.json else
                  format_demand(report, args.limit if "column" in report else 0))
            return
        if args.products:
            if args.output or args.column or args.producer or args.branch or args.lane or args.label or args.stats or args.metadata:
                parser.error("--products reads per-job inventories and takes no graph selection")
            jobs = read_products(args.plan)
            if args.json:
                print(json.dumps(jobs, indent=2))
            else:
                for job in jobs:
                    print(f"{job['sample']}  {job['job']}")
                    if job["products"] is None:
                        print("  product inventory unavailable")
                    elif not job["products"]:
                        print("  no products recorded")
                    else:
                        for product in job["products"]:
                            print(" ", json.dumps(product, sort_keys=True))
            return
        if args.stats:
            if args.output or args.column or args.producer or args.branch or args.lane or args.label:
                parser.error("--stats summarizes the whole worker")
            plan = load_plan(args.plan, args.metadata)
            stats = booking_stats(plan)
            if "matched_leaf" in plan:
                stats["matched_leaf"] = plan["matched_leaf"]
            if args.json:
                print(json.dumps(stats, indent=2))
            else:
                if "structural" in stats:
                    print("Structural identities  " + ", ".join(f"{k}={v}" for k, v in stats["structural"].items()))
                print(f'{len(stats["registered_labels"])} explicitly registered variation labels')
                print(f'{len(stats["observed_action_labels"])} labels in observed action axes or packed lanes')
                for axis, counts in stats["observed_axis_totals"].items():
                    print(f'  {axis}  {counts["logical_bindings"]} bindings, {counts["physical_names"]} physical names')
                print(stats["scope"])
            return
        report = inspect(load_plan(args.plan, args.metadata), output=args.output, column=args.column, label=args.label,
                         producer=args.producer, branch=args.branch, lane=args.lane)
    except (ImportError, OSError, KeyError, RuntimeError, TypeError, ValueError) as error:
        parser.exit(2, f"rdfplan: {error}\n")
    print(json.dumps(report, indent=2) if args.json else format_plan(report, args.limit))


if __name__ == "__main__":
    main()
