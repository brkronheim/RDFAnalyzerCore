"""Inspect ID edges captured during native RDataFrame construction."""

from collections import Counter, defaultdict, deque


STRUCTURAL_SCHEMAS = {"rdf-observational-plan-v2", "rdf-observational-plan-v3"}

PRODUCT_STATES = {
    "applied", "disabled", "inapplicable", "identity", "intentional_identity",
    "fallback", "allowed_fallback", "missing_optional", "missing_required",
}


class Graph:
    def __init__(self, plan):
        self.plan = plan
        self.nodes = {}
        self.actions = []
        self.lanes = defaultdict(list)
        self.axes = defaultdict(list)
        self.products = defaultdict(list)
        for record in plan["records"]:
            ident = record.get("id")
            if ident:
                if ident in self.nodes:
                    raise ValueError(f"Duplicate structural ID {ident}")
                self.nodes[ident] = record
            kind = record["kind"]
            if kind == "action":
                self.actions.append(record)
            elif kind == "action_input":
                self.axes[record.get("action_id")].append(record)
            elif kind == "lane":
                self.lanes[record["action_id"]].append(record)
            elif kind in PRODUCT_STATES and record.get("producer_id"):
                self.products[record["producer_id"]].append(record)

    def node(self, ident, *, kind=None):
        row = self.nodes.get(ident)
        if row is None or (kind and row["kind"] != kind):
            raise ValueError(f"Unknown {kind or 'structural'} ID {ident}")
        return row

    def member(self, lane, role, path):
        """Verify the stored endpoint from actual ordered action and producer inputs."""
        ident = lane["action_id"]
        action = self.node(ident, kind="action")
        if not action.get("branch_id") or lane.get("branch_id") != action["branch_id"]:
            raise ValueError(f"Lane {lane['id']} disagrees with its action branch")
        if not path or set(lane["paths"]) != set(lane["roles"]):
            raise ValueError(f"Invalid role paths in lane {lane['id']}")
        chain = [ident]
        for index in path:
            if type(index) is not int or index < 0:
                raise ValueError(f"Invalid input index in lane {lane['id']} role {role}")
            inputs = self.node(ident).get("input_ids", [])
            if index >= len(inputs) or not inputs[index]:
                ident = ""
                break
            ident = inputs[index]
            self.node(ident)
            chain.append(ident)
        if ident != (lane["roles"].get(role) or ""):
            raise ValueError(f"Lane endpoint disagrees with its input path: {lane['id']} {role}")
        return {"role": role, "path": path, "chain": chain, "producer_id": ident}

    def evaluation(self, producer):
        matches = [r for r in self.plan.get("evaluations", ())
                   if r["producer_id"] == producer["id"]]
        if not matches:
            return None
        if len(matches) != 1 or self.plan["status"] != "completed":
            raise ValueError(f"Expected one completed measurement for {producer['id']}")
        row = matches[0]
        if any(row[field] != producer[key] for field, key in
               (("branch_id", "branch_id"), ("physical", "name"), ("logical", "logical"), ("label", "label"))):
            raise ValueError(f"Evaluation does not match booking {producer['id']}")
        slots = row["slots"]
        if [v["slot"] for v in slots] != list(range(self.plan["slots"])):
            raise ValueError(f"Unaligned evaluation slots for {producer['id']}")
        for field in ("calls", "elapsed_ns"):
            if field == "elapsed_ns" and field not in row and all(field not in v for v in slots):
                continue
            if (any(type(v.get(field)) is not int or v[field] < 0 for v in slots)
                    or type(row.get(field)) is not int or sum(v[field] for v in slots) != row[field]):
                raise ValueError(f"Invalid per-slot {field} for {producer['id']}")
        return row

    def branch_chain(self, ident):
        rows = []
        seen = set()
        while ident:
            if ident in seen:
                raise ValueError(f"Cycle in structural branch ancestry at {ident}")
            seen.add(ident)
            row = self.node(ident, kind="branch")
            rows.append(row)
            ident = row.get("parent_branch_id")
        return rows


def output_matches(row, output):
    return row["name"] == output or any(
        key.startswith("output.") and value == output for key, value in row["attributes"].items()
    )


def inspect_graph(plan, *, output=None, column=None, label=None, producer=None, branch=None, lane=None):
    if plan["mode"] != "full":
        raise ValueError("A structural selection requires a full worker observation")
    graph = Graph(plan)
    selections = [output, column, producer, branch, lane]
    if sum(value is not None for value in selections) != 1:
        raise ValueError("Select exactly one output, column, producer, branch or lane")
    if label and not (output or column):
        raise ValueError("Select an output or column when requesting a systematic label")
    starts, routes, axis_states, action_rows = [], [], [], []
    available = []
    route_ids = set()
    scope_ids = set()
    boundaries = []
    unbound_products = []
    if branch:
        branches = graph.branch_chain(branch)
        ops = [r["id"] for r in graph.nodes.values()
               if r.get("branch_id") == branch and r["kind"] != "branch"]
        return {"schema": "rdf-plan-inspection-v2", "evidence": "structural", "status": plan["status"],
                "branches": branches, "owned_ids": ops, "branch": branch,
                **({"matched_leaf": plan["matched_leaf"]} if "matched_leaf" in plan else {})}
    if producer:
        row = graph.node(producer)
        if row["kind"] in {"branch", "action", "lane"}:
            raise ValueError(f"{producer} is not a producer")
        starts.append(producer)
    elif column:
        for row in plan["records"]:
            if column not in (row.get("name"), row.get("logical")):
                continue
            if label and row.get("label") != label:
                continue
            if row["kind"] in PRODUCT_STATES and not row.get("producer_id"):
                unbound_products.append(row)
                continue
            ident = row.get("producer_id") or row.get("id")
            if ident and graph.node(ident)["kind"] not in {"branch", "action", "lane"}:
                starts.append(ident)
        if not starts and not unbound_products:
            raise ValueError("No structural producer or product decision matches that column and label")
    else:
        lane_row = graph.node(lane, kind="lane") if lane else None
        candidates = ([graph.node(lane_row["action_id"], kind="action")] if lane_row
                      else [r for r in graph.actions if output_matches(r, output)])
        for action in candidates:
            aid = action.get("id")
            lanes = [r for r in graph.lanes.get(aid, ()) if (not lane or r["id"] == lane)
                     and (not label or r["label"] == label)]
            axes = graph.axes.get(aid, ()) if aid else ()
            selected_axes = []
            for axis in axes:
                ids = axis.get("input_ids", [])
                if len(ids) != len(axis["inputs"]) or len(ids) != len(axis["labels"]):
                    raise ValueError(f"Unaligned native axis bindings for {aid}")
                for logical, physical, pid in zip(axis["labels"], axis["inputs"], ids):
                    if label and logical != label:
                        continue
                    selected_axes.append({"action_id": aid, "axis": axis["logical"], "label": logical,
                                          "physical": physical, "candidate_producer_id": pid,
                                          "binding": "pretransport_request"})
                    if not pid and physical:
                        boundaries.append({"kind": "unbound_axis", "name": physical, "action_id": aid})
            # Ordinary Python histogram actions book one physical value/weight pair.
            attrs = action["attributes"]
            direct_label = attrs.get("variation") if attrs.get("producer.operation") == "histo1d" else None
            if label and not lanes and not selected_axes and label != direct_label:
                continue
            axis_states.extend(selected_axes)
            action_rows.append(action)
            available.extend({"action_id": aid, "id": r["id"], "label": r["label"]}
                             for r in graph.lanes.get(aid, ()))
            if action.get("branch_id"):
                scope_ids.add(action["branch_id"])
            else:
                boundaries.append({"kind": "unknown_action_branch", "name": action["name"]})
            if lane or label:
                nominal = next((n for n in graph.lanes.get(aid, ()) if n["label"] == "Nominal"), None)
                nominal_roles = ({role: graph.member(nominal, role, path)["producer_id"]
                                  for role, path in nominal["paths"].items()} if nominal else {})
                for r in lanes:
                    if not r["paths"]:
                        boundaries.append({"id": r["id"], "kind": "opaque_lane", "name": r["label"]})
                    members = [graph.member(r, role, path) for role, path in r["paths"].items()]
                    # Every intermediate is a real edge on the selected route. Expanding an
                    # entire packet here would incorrectly pull in all other variation lanes.
                    internal = {ident for m in members for ident in m["chain"][:-1]}
                    for member in members:
                        route_ids.update(member["chain"][1:])
                        pid = member["producer_id"]
                        nominal_id = nominal_roles.get(member["role"])
                        member["nominal_producer_id"] = nominal_id
                        member["nominal_comparison"] = ("unknown" if not pid or not nominal_id
                                                        else "shared" if pid == nominal_id else "distinct")
                        if pid and pid not in internal:
                            starts.append(pid)
                        if not pid:
                            boundaries.append({"kind": "unresolved_lane_route", "lane": r["id"],
                                               "role": member["role"]})
                    routes.append({"id": r["id"], "action_id": aid, "branch_id": r["branch_id"],
                                   "label": r["label"], "attributes": r["attributes"], "members": members})
            if not (label or lane) or not lanes:
                starts.extend(i for i in action.get("input_ids", ()) if i)
        if not action_rows:
            raise ValueError("No observed action or lane matches that persisted key and label")
    def ancestors(roots):
        found = dict.fromkeys(roots)
        pending = deque(found)
        while pending:
            row = graph.node(pending.popleft())
            for ident in row.get("input_ids", ()):
                if ident and ident not in found:
                    found[ident] = None
                    pending.append(ident)
        return found

    selected = ancestors(starts)
    rows = [graph.node(i) for i in selected]
    rows.extend(graph.node(i) for i in sorted(route_ids) if i not in selected)
    branch_rows = {}
    for bid in sorted(scope_ids | {r["branch_id"] for r in rows if r.get("branch_id")}):
        for r in graph.branch_chain(bid):
            branch_rows[r["id"]] = r
    for r in rows:
        if r["kind"] in {"opaque_input", "define_expression"}:
            boundaries.append({"id": r["id"], "kind": r["kind"], "name": r["name"]})
    for r in branch_rows.values():
        if r.get("detail") == "opaque":
            boundaries.append({"id": r["id"], "kind": "opaque_branch", "name": r["name"]})
    filters = [graph.node(r["filter_id"]) for r in branch_rows.values() if r.get("filter_id")]
    acceptance = ancestors(r["id"] for r in filters)
    # A union gate can read other variation lanes before the action runs.
    # Keep the gate's dependencies separate from this lane's value/weight.
    value_ids = {r["id"] for r in rows}
    gate_rows = [graph.node(i) for i in acceptance if i not in value_ids]
    return {"schema": "rdf-plan-inspection-v2", "evidence": "structural" if rows or scope_ids else "unbound", "status": plan["status"],
            "row_filter_producer_ids": list(acceptance), "additional_row_filter_producers": gate_rows,
            "row_filter_boundaries": [{"id": i, "kind": graph.node(i)["kind"], "name": graph.node(i)["name"]}
                                      for i in acceptance if graph.node(i)["kind"] in {"opaque_input", "define_expression"}],
            "row_filter_products": [p for i in acceptance for p in graph.products.get(i, ())],
            "context": plan.get("context", {}), "event_loops": plan["event_loops"], "slots": plan["slots"],
            **({"matched_leaf": plan["matched_leaf"]} if "matched_leaf" in plan else {}),
            "actions": action_rows, "available_lanes": available, "lanes": routes, "axis_states": axis_states,
            "producers": rows, "branches": list(branch_rows.values()), "row_filters": filters,
            "products": [p for r in rows for p in graph.products.get(r["id"], ())], "unbound_products": unbound_products,
            "boundaries": boundaries}


def structural_stats(plan):
    graph = Graph(plan)
    kinds = Counter(r["kind"] for r in graph.nodes.values())
    return {"branches": kinds["branch"], "actions": kinds["action"], "lanes": kinds["lane"],
            "unscoped_actions": sum(not action.get("id") for action in graph.actions),
            "opaque_hook_records": sum(r["kind"] == "opaque" for r in plan["records"]),
            "producers_including_input_boundaries": len(graph.nodes) - kinds["branch"] - kinds["action"] - kinds["lane"],
            "source_inputs": kinds["source"], "opaque_inputs": kinds["opaque_input"],
            "opaque_branches": sum(r.get("detail") == "opaque" for r in graph.nodes.values() if r["kind"] == "branch"),
            "opaque_expressions": kinds["define_expression"]}


def _describe_producer(row):
    attrs = row["attributes"]
    prefix = f"{row['id']} {row['name']} ({row.get('branch_id')})"
    if "producer.operation" not in attrs:
        return prefix + " <- " + ", ".join(i or "?" for i in row.get("input_ids", ())[:12])
    inputs = []
    for index, (column, producer) in enumerate(zip(row["inputs"], row.get("input_ids", ()))):
        value_type = attrs.get(f"producer.input_type.{index}", "?")
        inputs.append(f"{column} [{producer or '?'}, {value_type}]")
    symbol = attrs.get("producer.symbol") or attrs.get("producer.module")
    impl = attrs["producer.implementation"] + (f" {symbol}" if symbol else "")
    return f"{prefix} [{impl} -> {attrs.get('producer.output_type', '?')}] <- " + ", ".join(inputs)


def format_graph(report, limit=20):
    rows = [f"RDF bookings ({report['evidence']})   worker {report['status']}"]
    if "branch" in report:
        rows.append("Branch lineage   " + " <- ".join(f"{r['id']} ({r['detail']})" for r in report["branches"]))
        owned = report["owned_ids"]
        rows.append(f"{len(owned)} owned operations   " + " ".join(owned[:limit] if limit else owned))
        return "\n".join(rows)
    rows.append("Producer IDs identify bookings. Native callable bodies and event decisions are unobserved.")
    if report.get("matched_leaf"):
        rows.append(f"Bound ROOT leaf   {report['matched_leaf']['job']}")
    producers = {r["id"]: r for r in report["producers"]}
    for action in report["actions"]:
        keys = [v for k, v in action["attributes"].items() if k.startswith("output.")]
        rows.append(f"{', '.join(keys) or action['name']}   action {action.get('id') or '?'}   branch {action.get('branch_id') or '?'}")
    if report["available_lanes"] and not report["lanes"]:
        rows.append(f'{len(report["available_lanes"])} packed lanes (select a label or lane ID)')
    for lane in report["lanes"]:
        rows.append(f"Lane {lane['id']}   {lane['label']}   {lane['attributes']}")
        for member in lane["members"]:
            r = producers.get(member["producer_id"], {})
            path = ".".join(map(str, member["path"]))
            rows.append(f"  {member['role']:<24} [{path}]   {r.get('id', '?')}  {r.get('name', 'unresolved')}  {r.get('branch_id', '')}  {member['nominal_comparison']} vs nominal")
    if report["row_filters"]:
        rows.append(f'Event acceptance includes {len(report["row_filter_producer_ids"])} producer IDs across branch gates')
    for title, lines in (
        ("Requested axes before transport (candidate binding)", (f"{r['axis']} {r['label']} -> {r['candidate_producer_id']} {r['physical']}" for r in report["axis_states"])),
        ("Branch row filters", (f"{r['id']} {r['name'] or 'filter'} ({r.get('branch_id')})"
                                + (" <- " + ", ".join(r["inputs"]) if r.get("inputs") else "")
                                for r in report["row_filters"])),
        ("Producer inputs", (_describe_producer(r) for r in producers.values())),
        ("Attached product decisions", (f"{r['producer_id']} {r['name']} {r['kind']} {r['role']} {r['attributes']}" for r in report["products"])),
        ("Product decisions without an owning producer", (f"{r['name']} {r['kind']} {r['detail']}" for r in report["unbound_products"])),
        ("Opaque row-gate inputs", (f"{r['id']} {r['kind']} {r['name']}" for r in report["row_filter_boundaries"])),
        ("Opaque boundaries", (f"{r.get('id', '')} {r['kind']} {r.get('name', r.get('role', ''))}" for r in report["boundaries"])),
    ):
        values = list(lines)
        if values:
            rows.append(f"{title} ({len(values)})")
            rows.extend("  " + value for value in (values[:limit] if limit else values))
            if limit and len(values) > limit:
                rows.append(f"  … {len(values) - limit} more")
    return "\n".join(rows)


def producer_demand(plan, producer_id, *, label=None):
    """Explain downstream demand by a recorded producer ID or column name."""
    if plan["schema"] not in STRUCTURAL_SCHEMAS or plan["mode"] != "full":
        raise ValueError("Demand requires a full structural worker plan (v2 or v3)")
    graph = Graph(plan)
    if producer_id in graph.nodes:
        if label is not None:
            raise ValueError("--label selects a column name, not a structural ID")
        return _producer_demand(graph, producer_id)

    column = producer_id
    producers = [r for r in graph.nodes.values() if r["kind"] not in {"branch", "action", "lane"}]
    mapping_rows = [r for r in plan["records"] if r["kind"] in {"mapping", "mask_mapping"}]
    mappings = [r for r in mapping_rows if r.get("producer_id")]
    if label is None:
        bindings = [(r["id"], r) for r in producers]
        aliases = [(r["producer_id"], r) for r in mappings if r["logical"] == column]
    else:
        bindings = [(r["id"], r) for r in producers if r["label"] == label
                    or (label == "Nominal" and not r["label"] and r["name"] == column)]
        bindings.extend((r["producer_id"], r) for r in mappings if r["label"] == label)
        aliases = []
    exact = {ident for ident, row in bindings if row["name"] == column}
    candidates = exact or {ident for ident, row in bindings + aliases if row["logical"] == column}
    if not candidates:
        if any(not r.get("producer_id") and column in (r["logical"], r["name"])
               and (label is None or r["label"] == label) for r in mapping_rows):
            raise ValueError(f"Column {column!r} has a recorded mapping without producer ownership. "
                             "Inspect the consuming output with --output and --label.")
        qualifier = "" if label is None else f" and label {label!r}"
        raise ValueError(f"No recorded producer for column {column!r}{qualifier}. "
                         "Check the spelling and enable a full worker observation.")
    if len(candidates) != 1:
        rows = [graph.node(ident) for ident in sorted(candidates)[:5]]
        examples = ", ".join(f"{r['name']} [{r['label'] or 'Nominal'}, {r['id']}, {r.get('branch_id')}]"
                             for r in rows)
        raise ValueError(f"Column {column!r} matches {len(candidates)} bookings. "
                         f"Use --label, an exact physical name or a recorded ID. Matches: {examples}")
    ident, = candidates
    if graph.node(ident)["kind"] == "alias":
        raise ValueError(f"Alias {column!r} can resolve differently on each branch. "
                         "Inspect the consuming output with --output to resolve its physical operand.")
    report = _producer_demand(graph, ident)
    report["column"] = column
    report["requested_label"] = label
    report["products"] = graph.products.get(ident, [])
    report["mapped_labels"] = sorted({r["label"] for r in mappings if r["producer_id"] == ident
                                      and (column in (r["logical"], r["name"]) or
                                           r["logical"] == report["producer"]["logical"])})
    return report


def _producer_demand(graph, producer_id):
    plan = graph.plan
    producer = graph.node(producer_id)
    if producer["kind"] in {"branch", "action", "lane"}:
        raise ValueError(f"{producer_id} is not a producer")
    consumers = defaultdict(list)
    for child_id, child in graph.nodes.items():
        for slot, parent_id in enumerate(child.get("input_ids", ())):
            if parent_id:
                consumers[parent_id].append((child_id, slot))

    reachable = {producer_id}
    pending = deque(reachable)
    while pending:
        for child_id, _ in consumers[pending.popleft()]:
            if child_id not in reachable:
                reachable.add(child_id)
                pending.append(child_id)

    actions = []
    for action in graph.actions:
        aid = action.get("id")
        if not aid:
            continue
        gates = [b["filter_id"] for b in graph.branch_chain(action["branch_id"])
                 if b.get("filter_id") in reachable]
        if aid not in reachable and not gates:
            continue
        lanes = []
        unresolved_lanes = []
        for lane in graph.lanes[aid]:
            members = [graph.member(lane, role, path) for role, path in lane["paths"].items()]
            # Expanding a row or packet containing all lanes would ascribe every
            # shape in its input to every label. Only expand terminal role values.
            transport = {i for m in members for i in m["chain"][:-1]}
            roles = [m["role"] for m in members if producer_id in m["chain"] or
                     (m["producer_id"] not in transport and m["producer_id"] in reachable)]
            if roles:
                lanes.append({"lane_id": lane["id"], "label": lane["label"], "roles": roles})
            if not members or any(not m["producer_id"] for m in members):
                unresolved_lanes.append(lane["id"])
        actions.append({"id": aid, "branch_id": action["branch_id"], "name": action["name"],
                        "value_dependency": aid in reachable, "filter_ids": gates,
                        "lanes": lanes, "unresolved_lanes": unresolved_lanes})
    edges = [{"consumer_id": child, "operand": slot} for child, slot in consumers[producer_id]]
    return {"producer": producer, "direct_edges": edges,
            "direct_consumers": len({child for child, _ in consumers[producer_id]}),
            "actions": actions, "evaluation": graph.evaluation(producer),
            "unscoped_actions_in_worker": sum(not a.get("id") for a in graph.actions),
            **({"matched_leaf": plan["matched_leaf"]} if "matched_leaf" in plan else {})}


def format_demand(report, limit=0):
    producer = report["producer"]
    if "column" in report:
        rows = [_describe_producer(producer)]
        if "producer.operation" not in producer["attributes"] and producer["inputs"]:
            rows.append("Ordered inputs: " + ", ".join(producer["inputs"]))
        if report["requested_label"] or producer["label"]:
            rows.append("Selected label: " + (report["requested_label"] or producer["label"]))
        labels = report["mapped_labels"]
        if labels:
            rows.append("Recorded labels for this column binding: " + _demand_labels(labels, limit))
        for key, value in producer["attributes"].items():
            if key.startswith(("resource.", "producer.resource.")):
                rows.append(f"  {key} = {value}")
        for item in report["products"]:
            rows.append(f"  Product {item['name']} [{item['kind']}] {item['attributes']}")
        if report.get("matched_leaf"):
            rows.append(f"Bound ROOT leaf {report['matched_leaf']['job']}")
    else:
        rows = [f"{producer['id']} {producer['name']} on {producer['branch_id']}"]
    rows.append(f"Direct booking demand: {report['direct_consumers']} consumers, "
                f"{len(report['direct_edges'])} operand positions")
    for a in report["actions"]:
        labels = _demand_labels([row["label"] for row in a["lanes"]], limit)
        rows.append(f"{a['id']} {a['name']} on {a['branch_id']}: value dependency={a['value_dependency']}, "
                    f"{len(a['filter_ids'])} dependent row gates, {len(a['lanes'])} mapped lanes")
        if labels:
            rows.append("  " + labels)
        if a["unresolved_lanes"]:
            rows.append(f"  {len(a['unresolved_lanes'])} lanes with unknown routing")
    if report["unscoped_actions_in_worker"]:
        rows.append(f"{report['unscoped_actions_in_worker']} unscoped actions in worker")
    evaluation = report["evaluation"]
    rows.append("Observed callable invocations: " +
                (str(evaluation["calls"]) if evaluation is not None else "unmeasured"))
    return "\n".join(rows)


def _demand_labels(labels, limit):
    if limit and len(labels) > limit:
        return ", ".join(labels[:limit]) + f" … ({len(labels)} total)"
    return ", ".join(labels)
