"""Pack accepted controller roots into stable Boundary D scientific shards."""

from __future__ import annotations

import argparse
import json
import os
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory

from run_bundle import content_digest, write_json

from .joint_rows_packing import bounded_groups, preserve_groups
from .partition_store import partition_id
from .prepared_input import digest_value, ledger_inputs, require, source_identity

INVENTORY_SCHEMA = "rdf-vjet-d-source-inventory-v1"
PLAN_SCHEMA = "rdf-vjet-d-shard-plan-v1"
SHARD_SCHEMA = "rdf-vjet-d-scientific-shard-v1"
SOURCE_FIELDS = {"sha256", "tree", "entries", "bytes", "era"}
OPTIONAL_SOURCE_FIELDS = {"key", "capture_ms", "retained_bytes", "split_ranges"}
METRICS = {"bytes", "entries", "capture_ms", "retained_bytes"}


def _positive(value):
    return type(value) is int and value > 0


def _name(value):
    return isinstance(value, str) and bool(value.strip())


def _file_id(item):
    return f"{item['sha256']}#{item['tree']}"


def _source_id(item):
    return content_digest(source_identity({"bytes": item["bytes"], "input": item}))


def _source_key(item):
    return item.get("key", _file_id(item))


def _member_order(item):
    return (item["file_id"], item["start"], item["stop"], item["partition_id"])


def canonical_inventory(inventory):
    """Normalize a path-independent, independently accepted source inventory."""
    require(set(inventory) == {"schema", "files"} and inventory["schema"] == INVENTORY_SCHEMA,
            "Unsupported source inventory")
    files = inventory["files"]
    require(isinstance(files, list) and files, "Expected a nonempty source inventory")
    seen_ids, seen_keys = set(), set()
    for item in files:
        require(isinstance(item, dict) and SOURCE_FIELDS <= set(item) <= SOURCE_FIELDS | OPTIONAL_SOURCE_FIELDS,
                "Unexpected source metadata")
        digest_value(item["sha256"])
        require(all(_name(item[k]) for k in ("tree", "era")) and _name(_source_key(item)),
                "Missing source tree, era or key")
        require(_positive(item["entries"]) and _positive(item["bytes"]), "Invalid source size")
        for metric in ("capture_ms", "retained_bytes"):
            if metric in item:
                require(_positive(item[metric]), f"Invalid estimated {metric}")
        require(type(item.get("split_ranges", False)) is bool, "Invalid split_ranges flag")
        sid, key = _file_id(item), _source_key(item)
        require(sid not in seen_ids and key not in seen_keys, "Duplicate source or logical key")
        seen_ids.add(sid)
        seen_keys.add(key)
    require(len({item["era"] for item in files}) == 1, "A shard plan must have one era")
    return {"schema": INVENTORY_SCHEMA, "files": sorted(files, key=_file_id)}


def inventory_identity(inventory):
    """Pin canonical inventory content independently of input row order."""
    return content_digest(canonical_inventory(inventory))


def _ceilings(policy):
    ceilings = dict(policy.get("ceilings", {}))
    if "metric" in policy:
        ceilings[policy["metric"]] = policy["target"]
    return ceilings


def _policy(policy, files):
    require(isinstance(policy, dict) and bool(policy) and
            set(policy) <= {"max_files", "metric", "target", "ceilings"}, "Unexpected shard policy")
    if "max_files" in policy:
        require(_positive(policy["max_files"]), "Expected a positive file cap")
    ceilings = policy.get("ceilings", {})
    require(isinstance(ceilings, dict) and all(
        metric in METRICS and _positive(limit) for metric, limit in ceilings.items()), "Invalid packing ceilings")
    if "metric" in policy or "target" in policy:
        metric = policy.get("metric")
        require(metric in METRICS and _positive(policy.get("target")), "Expected a supported metric and positive target")
        require(metric not in ceilings, "Duplicate shard work limit")
    for metric in _ceilings(policy):
        require(all(metric in item for item in files), f"Missing source planning metadata for {metric}")
    require("max_files" in policy or _ceilings(policy), "Expected a file cap or work limit")
    return dict(policy)


def shard_identity(campaign, sample, era, members):
    """Scientific recipe identity. Recompute content identity after capture."""
    return content_digest({"schema": SHARD_SCHEMA, "campaign": campaign, "sample": sample, "era": era,
                           "members": sorted(members, key=_member_order)})


def _check_coverage(by_source, sources):
    require(set(by_source) == set(sources), "Inventory and accepted roots cover different sources")
    for fid, item in sources.items():
        cursor = 0
        for member in sorted(by_source[fid], key=_member_order):
            require(member["start"] == cursor, "Accepted source roots are overlapping or leave gaps")
            cursor = member["stop"]
        require(cursor == item["entries"], "Accepted source roots do not tile the entire source")
        if item.get("split_ranges", False):
            require(len(by_source[fid]) > 1, "A split source must have multiple accepted ranges")


def _unit_key(item, member):
    key = _source_key(item)
    if item.get("split_ranges", False):
        return (key, member["start"], member["stop"])
    return (key, None, None)


def _group_units(by_source, sources):
    units = {}
    for fid, members in by_source.items():
        item = sources[fid]
        for member in members:
            units.setdefault(_unit_key(item, member), []).append(member)
    return units


def _carry_previous(previous, units):
    old_sources = {_file_id(item): item for item in previous["sources"]}
    old_buckets = []
    for shard in previous["shards"]:
        former = {}
        for member in shard["members"]:
            fid = member["file_id"]
            key = _unit_key(old_sources[fid], member)
            former[key] = (fid, *key[1:])
        old_buckets.append(former.items())
    current = {key: (members[0]["file_id"], *key[1:]) for key, members in units.items()}
    buckets, remaining = preserve_groups(old_buckets, current)
    return buckets, {key: units[key] for key in remaining}


def _shard(campaign, sample, era, keys, units):
    members = sorted((member for key in keys for member in units[key]), key=_member_order)
    return {"shard_id": shard_identity(campaign, sample, era, members), "members": members}


def _shard_key(shard):
    return _member_order(shard["members"][0])


def verify_plan(plan, expected):
    """Validate a pinned recipe, including exact coverage reconstructed offline."""
    keys = {"schema", "campaign", "sample", "era", "inventory_id", "controller_plan_digest", "policy",
            "parent_plan_id", "sources", "shards", "plan_id"}
    require(set(plan) == keys and plan["schema"] == PLAN_SCHEMA, "Unsupported D shard plan")
    require(plan["plan_id"] == digest_value(expected) ==
            content_digest({k: v for k, v in plan.items() if k != "plan_id"}), "Changed D shard plan ID")
    campaign, sample, era = (plan[k] for k in ("campaign", "sample", "era"))
    require(all(_name(name) for name in (campaign, sample, era)), "Missing campaign, sample or era")
    digest_value(plan["controller_plan_digest"])
    if plan["parent_plan_id"] is not None:
        digest_value(plan["parent_plan_id"])
    inventory = canonical_inventory({"schema": INVENTORY_SCHEMA, "files": plan["sources"]})
    require(inventory["files"] == plan["sources"] and content_digest(inventory) == plan["inventory_id"],
            "Changed or noncanonical source inventory")
    require(plan["sources"][0]["era"] == era, "Source era differs from plan")
    _policy(plan["policy"], plan["sources"])
    sources = {_file_id(item): item for item in plan["sources"]}
    source_ids = {fid: _source_id(item) for fid, item in sources.items()}
    by_source, unit_locations = defaultdict(list), {}
    require(isinstance(plan["shards"], list) and plan["shards"], "Empty D shard plan")
    for shard in plan["shards"]:
        require(set(shard) == {"shard_id", "members"} and isinstance(shard["members"], list) and shard["members"],
                "Malformed D shard")
        members = shard["members"]
        expected_shard = shard_identity(campaign, sample, era, members)
        require(shard["shard_id"] == expected_shard and members == sorted(members, key=_member_order),
                "Wrong D shard membership identity or order")
        for member in members:
            require(set(member) == {"partition_id", "source_id", "file_id", "start", "stop"}, "Malformed shard member")
            fid, start, stop = member["file_id"], member["start"], member["stop"]
            require(fid in sources and member["source_id"] == source_ids[fid], "Wrong source identity in D shard")
            item = sources[fid]
            require(type(start) is int and type(stop) is int and 0 <= start < stop <= item["entries"] and
                    member["partition_id"] == partition_id(campaign, sample, fid, start, stop),
                    "Wrong accepted controller interval in D shard")
            key = _unit_key(item, member)
            require(unit_locations.setdefault(key, expected_shard) == expected_shard,
                    "A whole source packing unit crosses D shards")
            if item.get("split_ranges", False):
                require(len(members) == 1, "An exceptional range must be captured alone")
            by_source[fid].append(member)
    require(plan["shards"] == sorted(plan["shards"], key=_shard_key), "Noncanonical D shard order")
    _check_coverage(by_source, sources)
    return plan


def open_plan(path, expected):
    """Read a saved scientific recipe with its separately supplied pin."""
    return verify_plan(json.loads(Path(path).read_bytes()), expected)


def write_plan(path, document):
    """Publish a recipe atomically and preserve earlier generations."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=f".{destination.name}.", dir=destination.parent) as staging:
        recipe = Path(staging) / "plan.json"
        write_json(recipe, document)
        os.link(recipe, destination)


def _pack_pending(units, sources, policy):
    normal = []
    for key, members in sorted(units.items(), key=lambda item: min(map(_member_order, item[1]))):
        if key[1] is not None:
            # An exceptional range uses the existing range capture path.
            yield [key]
        else:
            normal.append(key)
    yield from bounded_groups(normal, max_files=policy.get("max_files"), ceilings=_ceilings(policy),
                              weight=lambda key, metric: sources[units[key][0]["file_id"]][metric])


def plan(ledger, expected_plan_digest, inventory, expected_inventory_id, policy, *, previous=None, expected_previous_id=None):
    """Pack whole prepared files and retain existing buckets by stable source key.

    Previous shards keep surviving members. A replacement that reuses an
    explicit inventory key returns to the same bucket. New sources are packed
    separately, so additions preserve existing products. Targets guide new
    buckets and do not trigger automatic repacking of sealed ones.
    """
    inventory = canonical_inventory(inventory)
    require(content_digest(inventory) == digest_value(expected_inventory_id), "Changed source inventory ID")
    policy = _policy(policy, inventory["files"])
    sources = {_file_id(item): item for item in inventory["files"]}
    source_ids = {fid: _source_id(item) for fid, item in sources.items()}
    descriptors = {fid: {"era": item["era"], "entries": item["entries"], "size": item["bytes"]}
                   for fid, item in sources.items()}
    by_source, scopes = defaultdict(list), set()
    try:
        for scope in ledger_inputs(ledger, expected_plan_digest, descriptors):
            inp, authority = scope["input"], scope["authority"]
            fid = _file_id(inp)
            start, stop = inp["ranges"][0]
            scopes.add((authority["campaign"], scope["sample"], scope["era"]))
            by_source[fid].append({"partition_id": authority["partition"], "source_id": source_ids[fid],
                                   "file_id": fid, "start": start, "stop": stop})
    except KeyError as error:
        raise ValueError("Accepted root source is absent from inventory") from error
    require(len(scopes) == 1, "Expected accepted roots for one campaign, sample and era")
    campaign, sample, era = scopes.pop()
    _check_coverage(by_source, sources)
    units = _group_units(by_source, sources)
    require((previous is None) == (expected_previous_id is None), "A prior plan requires an independent pin")
    if previous is None:
        buckets, remaining = [], units
    else:
        old = verify_plan(previous, expected_previous_id)
        require((campaign, sample, era) == (old["campaign"], old["sample"], old["era"]),
                "Prior plan scope differs from current accepted roots")
        buckets, remaining = _carry_previous(old, units)
        # Apply explicit ceilings independently within each carried bucket so
        # a source replacement cannot silently create an over-limit group.
        # The traditional target and file-cap remain new-packing controls.
        if policy.get("ceilings"):
            buckets = [bounded for bucket in buckets
                       for bounded in bounded_groups(bucket, max_files=None, ceilings=policy["ceilings"],
                             weight=lambda key, metric: sources[units[key][0]["file_id"]][metric])]
    buckets.extend(_pack_pending(remaining, sources, policy))
    shards = sorted((_shard(campaign, sample, era, keys, units) for keys in buckets), key=_shard_key)
    result = {"schema": PLAN_SCHEMA, "campaign": campaign, "sample": sample, "era": era,
              "inventory_id": expected_inventory_id, "controller_plan_digest": expected_plan_digest,
              "parent_plan_id": expected_previous_id, "policy": policy, "sources": inventory["files"],
              "shards": shards}
    result["plan_id"] = content_digest(result)
    return verify_plan(result, result["plan_id"])


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="command", required=True)
    build = commands.add_parser("plan")
    for name in ("ledger", "inventory", "destination"):
        build.add_argument(name, type=Path)
    build.add_argument("--expect-controller", required=True)
    build.add_argument("--expect-inventory", required=True)
    build.add_argument("--max-files", type=int)
    build.add_argument("--metric", choices=sorted(METRICS))
    build.add_argument("--target", type=int)
    build.add_argument("--ceiling", action="append", default=[], metavar="METRIC=LIMIT")
    build.add_argument("--previous", type=Path)
    build.add_argument("--expect-previous")
    inventory_pin = commands.add_parser("inventory-id")
    inventory_pin.add_argument("inventory", type=Path)
    check = commands.add_parser("verify")
    check.add_argument("document", type=Path)
    check.add_argument("--expect", required=True)
    args = cli.parse_args(argv)
    try:
        if args.command == "inventory-id":
            print(inventory_identity(json.loads(args.inventory.read_bytes())))
            return
        if args.command == "verify":
            result = open_plan(args.document, args.expect)
        else:
            inventory = json.loads(args.inventory.read_bytes())
            previous = json.loads(args.previous.read_bytes()) if args.previous else None
            policy = {key: getattr(args, key) for key in ("max_files", "metric", "target")
                      if getattr(args, key) is not None}
            if args.ceiling:
                ceilings = {}
                for pair in args.ceiling:
                    metric, sep, limit = pair.partition("=")
                    require(sep and metric not in ceilings, "Expected a unique METRIC=LIMIT ceiling")
                    ceilings[metric] = int(limit)
                policy["ceilings"] = ceilings
            result = plan(args.ledger, args.expect_controller, inventory, args.expect_inventory, policy,
                          previous=previous, expected_previous_id=args.expect_previous)
            write_plan(args.destination, result)
    except (KeyError, OSError, ValueError) as error:
        cli.exit(1, f"D scientific shard plan: {error}\n")
    print(json.dumps({"plan_id": result["plan_id"], "sources": len(result["sources"]),
                      "shards": len(result["shards"])}, sort_keys=True))


if __name__ == "__main__":
    main()
