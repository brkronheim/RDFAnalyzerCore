"""Physics evidence from the native plan's ordered operand and product records."""
import re

from collections import defaultdict

from rdfplan_structural import Graph, PRODUCT_STATES, inspect_graph


def _operand(graph, record, position):
    i = int(position)
    ids = record.get("input_ids", ())
    inputs = record["inputs"]
    if i < 0 or i >= len(inputs) or len(ids) != len(inputs):
        raise ValueError(f"Invalid operand {position} on {record.get('id')}")
    return {"physical": inputs[i], "producer_id": ids[i] or None}


def _model(graph, row, prefix):
    attrs = {k[len(prefix):]: v for k, v in row["attributes"].items() if k.startswith(prefix)}
    size = int(attrs["feature_count"])
    expected = [attrs[f"expected_feature.{i}"] for i in range(size)]
    pack = _operand(graph, row, attrs["pack_input"])
    gate = _operand(graph, row, attrs["gate_input"])
    result = {"score_producer": row["id"], "score": row["name"], "branch": row["branch_id"],
              "state": row.get("label"), "member": prefix.strip("."),
              "backend": attrs["backend"], "provider": attrs["provider"],
              "precision": attrs["precision"], "output": attrs["output"],
              "gate": gate, "gate_false": attrs["gate_false"], "feature_input": pack,
              "expected_feature_order": expected,
              "resource": {k[9:]: v for k, v in attrs.items() if k.startswith("resource.")},
              "ordered_features": None, "feature_evidence": "packed components unobserved"}
    # A raw row matrix can have the right width without having the right order.
    producer = graph.node(pack["producer_id"]) if pack["producer_id"] else {}
    if attrs["feature_layout"] == "pack" and producer.get("attributes", {}).get("pack.layout") == "scalars":
        if len(producer["inputs"]) != size:
            raise ValueError(f"Feature count disagrees with booked scalar pack on {row['id']}")
        result["ordered_features"] = [
            {"index": i, "model_feature": feature, **_operand(graph, producer, i)}
            for i, feature in enumerate(expected)]
        result["feature_evidence"] = "ordered operands of scalar RDF pack"
        logical = [graph.node(f["producer_id"]).get("logical") if f["producer_id"] else None
                   for f in result["ordered_features"]]
        # A known permutation is inconsistent. Aliases or opaque sources do
        # not provide enough evidence to assert a logical name match.
        if len(set(expected)) == size and set(logical) == set(expected) and logical != expected:
            raise ValueError(f"Feature order disagrees with booked scalar pack on {row['id']}: "
                             f"expected {expected}, observed {logical}")
    return result


def physics_query(plan, query, *, bundle=None, **selection):
    """List applicable evidence, separating value inputs from union-filter inputs."""
    if query not in {"models", "decisions"}:
        raise ValueError("Unknown physics query")
    if plan["mode"] != "full":
        raise ValueError("Physics ancestry requires a full plan")
    if plan["schema"] == "rdf-observational-plan-v1":
        return {"status": "archived plan has no structural producer bindings", "value": [], "acceptance": []}
    if query == "models" and plan["schema"] == "rdf-observational-plan-v2":
        return {"status": "archived v2 plan has no typed model contract", "value": [], "acceptance": []}
    graph = Graph(plan)
    selected = any(v is not None for v in selection.values())
    report = {}
    if selected:
        report = inspect_graph(plan, **selection)
        values = report.get("producers", ())
        acceptance = report.get("additional_row_filter_producers", ())
    else:
        values, acceptance = graph.nodes.values(), ()
    result = {"query": query, "scope": "selection" if selected else "worker",
              "matched_leaf": plan.get("matched_leaf"), "value": [], "acceptance": []}
    bundle_checks = {}

    def collect(rows, direct=()):
        if query == "decisions":
            return [decision for r in rows for decision in graph.products.get(r["id"], ())]
        projections = defaultdict(list)
        # A combined vector may reach a consumer intact or through a supported
        # component projection. A mixed path must retain both possibilities.
        intact_uses = set(direct)
        for r in rows:
            member = r.get("attributes", {}).get("model.output_index")
            if member is None:
                intact_uses.update(r.get("input_ids", ()))
                continue
            parent = _operand(graph, r, 0)["producer_id"]
            if parent is None:
                continue
            if "model." + member + ".backend" not in graph.node(parent)["attributes"]:
                raise ValueError(f"Projection {r['id']} has no corresponding model member")
            projections[parent, member].append({"name": r["name"], "id": r["id"]})
        out = []
        for r in rows:
            for key in sorted(r.get("attributes", {})):
                if re.fullmatch(r"model\.(?:\d+\.)?backend", key):
                    m = _model(graph, r, key[:-len("backend")])
                    if key != "model.backend":
                        member = key.split(".")[1]
                        if selected and r["id"] not in intact_uses and (r["id"], member) not in projections:
                            continue
                        m["projected_outputs_in_scope"] = projections[r["id"], member]
                    if bundle is not None:
                        from rdfplan_resources import verify_model_in_bundle
                        digest = m["resource"]["sha256"]
                        if digest not in bundle_checks:
                            bundle_checks[digest] = verify_model_in_bundle(digest, bundle)
                        m["bundle_verification"] = bundle_checks[digest]
                    out.append(m)
        return out
    direct = {r["id"] for r in values if r["id"] == selection.get("producer") or
              (selection.get("column") is not None and selection["column"] in (r["name"], r.get("logical")))}
    if report.get("lanes"):
        direct.update(m["producer_id"] for lane in report["lanes"] for m in lane["members"])
    else:
        direct.update(i for action in report.get("actions", ()) for i in action.get("input_ids", ()))
    result["value"] = collect(values, direct)
    if query == "models" and report:
        # A union filter and the value can use different projections of the
        # very same score vector. Resolve each scope before removing overlap.
        models = collect([graph.node(i) for i in report.get("row_filter_producer_ids", ())])
        present = {(m["score_producer"], m["member"]) for m in result["value"]}
        result["acceptance"] = [m for m in models if (m["score_producer"], m["member"]) not in present]
    else:
        result["acceptance"] = collect(acceptance)
    if query == "decisions":
        # An unbound failure is a job-level fact. Never assign it to an arbitrary template.
        result["unbound_in_worker"] = [r for r in plan["records"] if r["kind"] in PRODUCT_STATES
                                       and not r.get("producer_id")]
    result["status"] = ("recorded" if result["value"] or result["acceptance"] else
                        "no bound " + query + " recorded in scope")
    return result


def resource_query(plan, *, name=None, **selection):
    """Join actual resource observations to their structural producer bindings."""
    graph = Graph(plan)
    decisions = physics_query(plan, "decisions", **selection)
    if decisions.get("scope") is None:
        return {"status": decisions["status"], "scope": None, "selection": selection,
                "matched_leaf": plan.get("matched_leaf"), "resources": []}
    models = physics_query(plan, "models", **selection)
    groups = {}
    for section in ("value", "acceptance", "unbound_in_worker"):
        for decision in decisions.get(section, ()):
            attrs = decision.get("attributes", {})
            resource = {key[9:]: value for key, value in attrs.items() if key.startswith("resource.")}
            if not resource and attrs.get("payload_md5"):
                resource = {"kind": "correctionlib", "md5": attrs["payload_md5"],
                            "path": attrs.get("payload_path", "")}
            if not resource:
                continue
            _append_resource(groups, graph, name, decision["role"], resource, section,
                             decision.get("producer_id"), decision["kind"], decision["detail"], attrs)
        for model in models.get(section, ()):
            resource = {"kind": model["backend"], **model["resource"]}
            _append_resource(groups, graph, name, model["member"], resource, section,
                             model["score_producer"], "bound", model["gate_false"], model)
    bound = any(binding["producer_id"] for group in groups.values() for binding in group["bindings"])
    status = ("recorded" if bound else "recorded only as unbound worker evidence" if groups
              else "no matching bound resource evidence")
    return {"status": status,
            "scope": decisions.get("scope"), "selection": {key: value for key, value in selection.items()
                                                         if value is not None},
            "matched_leaf": plan.get("matched_leaf"), "resources": list(groups.values())}


def _append_resource(groups, graph, name, role, resource, section, ident, state, reason, contract):
    kind = resource.get("kind", "unspecified")
    digest = resource.get("sha256") or resource.get("md5")
    algorithm = "sha256" if resource.get("sha256") else "md5" if digest else None
    identity = resource.get("identity")
    if name and name not in (role, digest, identity, kind):
        return
    # Paths are operational evidence. Group byte-identical resources across
    # paths and states without conflating unsigned or disabled bindings.
    key = (kind, algorithm, digest) if digest else (kind, role, identity, state)
    group = groups.setdefault(key, {"kind": kind, "digest": digest, "algorithm": algorithm,
                                    "identity": identity, "identities": [], "paths": [], "bindings": []})
    if identity and identity not in group["identities"]:
        group["identities"].append(identity)
    if resource.get("path") and resource["path"] not in group["paths"]:
        group["paths"].append(resource["path"])
    producer = graph.node(ident) if ident else None
    group["bindings"].append({
        "role": role, "scope": section, "state": state, "reason": reason,
        "producer_id": ident, "producer": producer["name"] if producer else None,
        "physical_label": producer.get("label") if producer else None,
        "branch": producer.get("branch_id") if producer else None,
        "ordered_inputs": [_operand(graph, producer, i) for i in range(len(producer["inputs"]))]
        if producer else [],
        "contract": contract,
    })


def format_resources(result, limit):
    lines = [result["status"]]
    for resource in result["resources"][:limit or None]:
        identity = (f'{resource["algorithm"]}={resource["digest"]}' if resource["digest"]
                    else resource["identity"] or "no file digest recorded")
        lines.append(f'{resource["kind"]}  {identity}  ({len(resource["bindings"])} bindings)')
        if resource["digest"] and resource["identities"]:
            lines.append("  " + ", ".join(resource["identities"]))
        for path in resource["paths"][:limit or None]:
            lines.append(f"  {path}")
        for binding in resource["bindings"][:limit or None]:
            physical = binding["producer"] or "unbound"
            label = binding["physical_label"] or "nominal or unlabelled"
            branch = f' branch={binding["branch"]}' if binding["branch"] else ""
            lines.append(f'  {binding["role"]}  {physical} [{label}]{branch}  {binding["scope"]}  '
                         f'{binding["state"]}  {binding["reason"]}')
            inputs = ", ".join(item["physical"] for item in binding["ordered_inputs"])
            if inputs:
                lines.append("    ordered inputs  " + inputs)
            contract = binding["contract"]
            if "expected_feature_order" in contract:
                lines.append("    expected feature order  " + ", ".join(contract["expected_feature_order"]))
            if contract.get("ordered_features"):
                lines.append("    resolved features  " + ", ".join(
                    feature["physical"] for feature in contract["ordered_features"]))
            fields = {"era", "epoch", "correction", "dtype", "met_type", "payload_type",
                      "systematic", "execution", "applicability", "fallback", "provider", "resource.evidence"}
            for key, value in contract.items():
                if key.startswith(("fit.", "calibration.")) or key in fields:
                    lines.append(f"    {key}  {value}")
    return "\n".join(lines)


def format_physics(result, limit):
    lines = [result["status"]]
    for section, title in (("value", "Values"), ("acceptance", "Additional union-gate inputs"),
                           ("unbound_in_worker", "Unbound decisions in worker")):
        rows = result.get(section, [])
        if not rows:
            continue
        lines.append(f"{title} ({len(rows)})")
        for r in rows[:limit or None]:
            if "backend" not in r:
                lines.append(f"  {r.get('producer_id', '?')}  {r['name']}  {r['kind']}  {r['role']}  {r['detail']}")
                for k, v in sorted(r.get("attributes", {}).items()):
                    lines.append(f"    {k} = {v}")
                continue
            resource = r["resource"]
            lines.extend([f"  {r['score_producer']} {r['score']}  {r['member']}  {r['backend']} / {r['provider']} / {r['precision']}",
                          f"    {resource['path']}  sha256={resource['sha256']}  {resource['recovery']}",
                          f"    {r['output']}  gate {r['gate']['physical']} ({r['gate']['producer_id']})  false result {r['gate_false']}",
                          "    " + r["feature_evidence"]])
            if "projected_outputs_in_scope" in r:
                outputs = ", ".join(p["name"] for p in r["projected_outputs_in_scope"])
                lines.append("    Projected outputs in scope  " + (outputs or "combined operand only"))
            if r["ordered_features"] is None:
                lines.append("    Expected model order  " + ", ".join(r["expected_feature_order"]))
            else:
                lines.extend(f"    [{f['index']}] {f['model_feature']} <- {f['physical']} ({f['producer_id'] or 'unresolved'})"
                             for f in r["ordered_features"])
            if "bundle_verification" in r:
                lines.append(f"    Bundle verification  {r['bundle_verification']}")
        if limit and len(rows) > limit:
            lines.append(f"  … {len(rows) - limit} more")
    return "\n".join(lines)
