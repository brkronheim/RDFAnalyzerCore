"""Verify the executed terminal range gate of a shared Boundary D capture."""
from hashlib import sha256

from rdfplan_boundary import identity
from rdfplan_structural import Graph

SCHEMA = "rdf-vjet-joint-range-execution-v1"
COLUMNS = ("rdfvjet_iteration_entry", "run", "luminosityBlock", "event", "joint_hist_fills")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def decoded_rows_digest(tree):
    """Hash canonical single-slot decoded rows across ROOT container encodings."""
    import awkward as ak
    import numpy as np

    count = tree.num_entries
    h = sha256(b"rdf-vjet-joint-decoded-rows-v1\n" + count.to_bytes(8, "little"))
    for name, dtype in zip(COLUMNS[:4], ("<u8", "<u4", "<u4", "<u8"), strict=True):
        h.update(np.asarray(tree[name].array(library="np"), dtype=dtype).tobytes())
    fills = tree[COLUMNS[-1]].array()
    h.update(np.asarray(ak.num(fills), dtype="<u8").tobytes())
    h.update(np.asarray(ak.flatten(fills), dtype="<f8").tobytes())
    return h.hexdigest()


def science_identity(scope, dependency, schema_hash, rows_hash):
    return identity({"schema": "rdf-vjet-joint-partition-science-v1",
                     "scope": {**scope, "authority": {k: v for k, v in scope["authority"].items() if k != "id"}},
                     "dependency_sha256": dependency, "schema_sha256": schema_hash,
                     "decoded_rows_sha256": rows_hash})


def expected_gate(pid, first, stop):
    return f"vjet_joint_range.{pid}.{first}.{stop}"


def verify_gate(plan, member, scope):
    """Follow the worker-observed action into its actual filtered branch."""
    require(plan["status"] == "completed" and plan["mode"] == "full"
            and plan["event_loops"] == 1 and plan["slots"] == 1, "Need one completed observed RDF loop")
    authority = scope["authority"]
    first, stop = scope["input"]["ranges"][0]
    pid = authority["partition"]
    require(member["partition_id"] == pid and member["first_entry"] == first and member["stop_entry"] == stop
            and type(member["admitted"]) is int and 0 <= member["admitted"] <= stop - first
            and member["status"] == 0, "Shared worker did not complete this exact partition")
    graph = Graph(plan)
    action = graph.node(member["action_id"], kind="action")
    attrs = action["attributes"]
    require(action["name"] == f"vjet_joint_rows.{pid}" and action["inputs"] == list(COLUMNS)
            and len(action["input_ids"]) == len(COLUMNS) and all(action["input_ids"])
            and (attrs["partition_id"], attrs["first_entry"], attrs["stop_entry"], attrs["tree"])
            == (pid, str(first), str(stop), "JointIterationRows"),
            "Snapshot is not owned by the requested partition")
    branch, *parents = graph.branch_chain(action["branch_id"])
    gate = graph.node(branch["filter_id"], kind="filter")
    require(gate["branch_id"] == branch["id"] and gate["name"] == expected_gate(pid, first, stop)
            and gate["inputs"] == [COLUMNS[0]] and gate["input_ids"] == [action["input_ids"][0]],
            "Snapshot does not use its observed executable entry gate")
    science = [candidate for candidate in graph.actions if candidate["name"] == "vjet_joint"]
    require(bool(parents) and len(science) == 1 and attrs.get("science_action") == "vjet_joint"
            and parents[0]["id"] == science[0]["branch_id"], "Range gate has no verified physics parent")
    sink_hooks = [r for r in plan["records"] if r["kind"] == "opaque"
                  and r.get("name") == "VjetJointIterationRows"
                  and r.get("role") == "vjetJointIterationRows"]
    require(len(sink_hooks) == 1 and sink_hooks[0]["branch_id"] == parents[0]["id"],
            "Joint-row output hook is not registered on the admitted physics branch")
    packet = graph.node(action["input_ids"][-1], kind="define")
    anchor = science[0]
    require(packet["name"] == COLUMNS[-1] and packet["branch_id"] == parents[0]["id"] and
            (anchor["input_ids"] == packet["input_ids"] or anchor["input_ids"] == [packet["id"]]),
            "Snapshot packet does not match the anchored producer inputs")
    for name, source_id in zip(COLUMNS[1:4], action["input_ids"][1:4], strict=True):
        require(graph.node(source_id, kind="source")["name"] == name, "Snapshot event key is not the source key")
    entry = graph.node(action["input_ids"][0], kind="define")
    require(entry["name"] == COLUMNS[0] and entry["inputs"] == ["rdfentry_"] and len(entry["input_ids"]) == 1
            and graph.node(entry["input_ids"][0], kind="source")["name"] == "rdfentry_",
            "Range gate is not backed by the observed physical entry column")
    return attrs


def check_rows(source_tree, saved, first, stop, admitted):
    """Match every row to the original physical entry and require observed completeness."""
    import numpy as np

    tokens = saved[COLUMNS[0]].array(library="np")
    require(len(tokens) == admitted and (len(tokens) == 0 or
            (tokens[0] >= first and tokens[-1] < stop and np.all(tokens[1:] > tokens[:-1]))),
            "Persisted rows differ from observed admitted count, order or range")
    fields = COLUMNS[1:4]
    values = {name: saved[name].array(library="np") for name in fields}
    keys = set(zip(*(values[name] for name in fields)))
    require(len(keys) == admitted, "Nonunique persisted physical event keys")
    matched = set()
    offset, index = first, 0
    for raw in source_tree.iterate(fields, entry_start=first, entry_stop=stop, step_size=100_000, library="np"):
        end = offset + len(raw[fields[0]])
        limit = int(np.searchsorted(tokens, end))
        positions = tokens[index:limit].astype(np.int64) - offset
        for name in fields:
            require(np.array_equal(raw[name][positions], values[name][index:limit]),
                    "Persisted event differs from its physical source entry")
        for key in zip(*(raw[name] for name in fields)):
            if key in keys:
                require(key not in matched, "Ambiguous physical event key in source range")
                matched.add(key)
        offset, index = end, limit
    require(offset == stop and index == admitted and matched == keys, "Missing physical row proof")
