"""Identify a persisted projection of the *actual* ordered inputs to an RDF action.

The graph proves structural references; native callers must independently seal
their executable, runtime, settings and any hidden dependencies. Input descriptors
are identities of verified bytes, never instructions to look up mutable aliases.
"""
import argparse
from collections import defaultdict, deque
from graphlib import TopologicalSorter
import hashlib
import json
from pathlib import Path
import re

from rdfplan_structural import Graph, STRUCTURAL_SCHEMAS, PRODUCT_STATES


def _require(value, message):
    if not value:
        raise ValueError(message)


def identity(value):
    body = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return hashlib.sha256(body).hexdigest()


def file_sha256(path):
    return fingerprint(path)["sha256"]


def fingerprint(path, *, md5=False):
    hashes = {"sha256": hashlib.sha256()}
    if md5:
        hashes["md5"] = hashlib.md5(usedforsecurity=False)
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024*1024), b""):
            for digest in hashes.values():
                digest.update(block)
    return {k: h.hexdigest() for k,h in hashes.items()}


def _sha(value):
    _require(isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value), "Expected a lowercase SHA-256 digest")


def _evidence(e):
    keys = {"schema","inputs","columns","components","resources","settings","coverage","opaque"}
    _require(set(e)==keys and e["schema"]=="rdf-boundary-evidence-v1", "Unknown or incomplete dependency evidence schema")
    _require(isinstance(e["inputs"],list) and e["inputs"], "Ordered input/range evidence is required")
    ranges=defaultdict(list)
    for src in e["inputs"]:
        _require(set(src)=={"sha256","tree","ranges","entries"} and isinstance(src["tree"],str) and src["tree"],
                 "Expected input content hash, tree, entries and ordered half-open ranges")
        _sha(src["sha256"])
        _require(type(src["entries"]) is int and src["entries"]>=0 and isinstance(src["ranges"],list) and src["ranges"],
                 "Missing input entry/range scope")
        for interval in src["ranges"]:
            _require(len(interval)==2 and all(type(i) is int for i in interval) and
                     0<=interval[0]<interval[1]<=src["entries"], "Invalid input entry range")
            ranges[src["sha256"],src["tree"]].append(interval)
    for intervals in ranges.values():
        ordered=sorted(intervals)
        _require(all(a[1]<=b[0] for a,b in zip(ordered,ordered[1:])), "Overlapping input ranges")
    _require(isinstance(e["components"],dict) and e["components"], "Upstream implementation/runtime identities are required")
    for h in e["components"].values():
        _sha(h)
    _require(isinstance(e["resources"],dict) and isinstance(e["settings"],dict), "Expected resource/config inventory")
    for resource in e["resources"].values():
        if isinstance(resource,dict):
            _require(set(resource)<= {"md5","sha256"} and "sha256" in resource, "Invalid resource fingerprint")
            if "md5" in resource:
                _require(re.fullmatch("[0-9a-f]{32}",resource["md5"]), "Expected a legacy payload MD5")
            _sha(resource["sha256"])
        else:
            _sha(resource)
    coverage=e["coverage"]
    _require(coverage["status"] in ("complete","approved_partial"), "Unqualified input coverage")
    expected={"status","partition_manifest_sha256"}
    if coverage["status"]=="approved_partial":
        expected.add("approval_sha256")
        _sha(coverage["approval_sha256"])
    _require(set(coverage)==expected, "Incomplete or unexpected coverage evidence")
    _sha(coverage["partition_manifest_sha256"])
    opaque=e["opaque"]
    if opaque is not None:
        _require(set(opaque)=={"policy","sha256"} and opaque["policy"]=="sealed-upstream-capsule",
                 "Unknown opaque implementation policy")
        _sha(opaque["sha256"])
    columns=e["columns"]
    _require(isinstance(columns,list) and columns and all(set(c)=={"name","type"} and
             all(isinstance(x,str) and x for x in c.values()) for c in columns), "Missing physical output column types")
    _require(len({c["name"] for c in columns})==len(columns),"Duplicate persisted output column")


def _semantics(row):
    attrs=dict(row.get("attributes",{}))
    # A relocated byte-identical resource is the same scientific input. Remove
    # only locators accompanied by an observed digest verified against evidence.
    if attrs.get("payload_md5"):
        attrs.pop("payload_path",None)
    for k in list(attrs):
        if k.endswith("resource.sha256"):
            attrs.pop(k[:-6]+"path",None)
    return {k:row.get(k,"") for k in ("kind","name","logical","label","role","detail")} | {
        "attributes":attrs, "labels":row.get("labels",[])}


def resolve(plan, action, evidence, positions=None):
    """Return the digest and an inspectable description. Never take IDs as semantic hashes."""
    _evidence(evidence)
    _require(plan.get("schema") in STRUCTURAL_SCHEMAS and plan.get("mode")=="full"
             and plan.get("status")=="completed","A completed full structural plan is required")
    graph=Graph(plan)
    candidates=[r for r in graph.actions if action in (r["id"],r["name"])]
    _require(len(candidates)==1,f"Expected one structural action for {action}")
    root=candidates[0]
    pos=list(range(len(root["inputs"]))) if positions is None else list(positions)
    _require(pos and all(type(i) is int and 0<=i<len(root["inputs"]) for i in pos)
             and len(pos)==len(set(pos)),"Invalid persisted action input positions")
    _require(len(root["input_ids"])==len(root["inputs"]), "Action operands are incomplete")
    _require([root["inputs"][i] for i in pos]==[c["name"] for c in evidence["columns"]],
             "Persisted schema differs from ordered physical action inputs")
    for i,column in zip(pos,evidence["columns"]):
        typed=root["attributes"].get(f"producer.input_type.{i}") if "attributes" in root else None
        if typed:
            _require(column["type"]==typed, f"Physical storage input type differs for {column['name']}: expected {typed}")
    # Canonical labels follow a deterministic walk from the boundary. Two
    # separately booked producers remain distinct even with identical semantics.
    queue=deque()
    numbering={}
    opaque=[]
    def ref(ident):
        if not ident:
            opaque.append("unresolved operand")
            return None
        graph.node(ident)
        if ident not in numbering:
            numbering[ident]=len(numbering)
            queue.append(ident)
        return numbering[ident]
    graph.node(root["branch_id"],kind="branch")
    graph.branch_chain(root["branch_id"])
    roots=[ref(root["input_ids"][i]) for i in pos]
    branch=ref(root["branch_id"])
    lanes=[]
    for lane in sorted(graph.lanes[root["id"]],key=lambda l:int(l["attributes"]["index"])):
        paths={}
        for role,path in sorted(lane["paths"].items()):
            member=graph.member(lane,role,path)
            if path[0] in pos:
                paths[role]={"path":[pos.index(path[0]),*path[1:]],"producer":ref(member["producer_id"])}
        if paths:
            lanes.append(dict(label=lane["label"],attributes=lane["attributes"],members=paths))
    _require(len({l["attributes"]["index"] for l in lanes})==len(lanes), "Duplicate lane position")
    _require(len({l["label"] for l in lanes})==len(lanes), "Duplicate lane label")
    occurrence={}
    seen=defaultdict(int)
    # Two identical-looking native bookings can contain different implementations
    # or captures. Their occurrence within that particular scope disambiguates
    # their references without including unrelated booking IDs or stage numbers.
    for r in plan["records"]:
        if not r.get("id") or r["kind"] in ("action","lane"):
            continue
        scope=r.get("parent_branch_id") if r["kind"]=="branch" else r.get("branch_id")
        key=(scope,r["kind"],r.get("name",""),r.get("logical",""),r.get("label",""),r.get("detail",""))
        occurrence[r["id"]]=seen[key]
        seen[key]+=1
    barriers=defaultdict(list)
    unbound_products=defaultdict(list)
    for r in plan["records"]:
        if r["kind"]=="opaque":
            barriers[r.get("branch_id")].append(_semantics(r))
        elif r["kind"] in PRODUCT_STATES and not r.get("producer_id"):
            unbound_products[r.get("branch_id")].append(r)
    _require(None not in barriers and "" not in barriers, "Opaque section lacks an identifiable scope")
    producer_inputs={}
    rows=[]
    consumed_resources=set()
    for h in evidence["resources"].values():
        consumed_resources.update(h.values() if isinstance(h,dict) else [h])
    def validate_resources(row):
        for key,value in row.get("attributes",{}).items():
            if key=="payload_md5" or key.endswith("resource.sha256"):
                _require(value and value in consumed_resources,f"Consumed resource {value} missing from closure")
    while queue:
        ident=queue.popleft()
        row=graph.node(ident)
        sem=_semantics(row)
        sem["scope_occurrence"]=occurrence[ident]
        if row["kind"]=="branch":
            graph.branch_chain(ident)
            sem["parent"]=ref(row["parent_branch_id"]) if row.get("parent_branch_id") else None
            sem["filter"]=ref(row["filter_id"]) if row.get("filter_id") else None
            if row.get("filter_id"):
                f=graph.node(row["filter_id"],kind="filter")
                _require(f["branch_id"]==ident, "Filter does not own child branch")
            _require(row["detail"]!="filter" or sem["filter"] is not None,"Unbound filter branch")
            sem["opaque_sections"]=sorted(barriers[ident],key=identity)
            sem["unbound_products"]=[]
            # A legacy decision without a producer reference cannot safely be
            # attached to one value. Include it conservatively in the branch.
            for product in [*unbound_products[ident],*unbound_products.get(None,()),*unbound_products.get("",())]:
                validate_resources(product)
                _require(product["kind"]!="missing_required",f"Missing required physics product {product['name']}")
                sem["unbound_products"].append(_semantics(product))
                opaque.append("unbound product")
            sem["unbound_products"].sort(key=identity)
            if barriers[ident] or row["detail"] not in ("root","filter","fork"):
                opaque.append("branch section")
        else:
            _require(row["kind"] not in ("lane","action") and row.get("branch_id"),
                     "Expected owned upstream producer")
            graph.node(row["branch_id"],kind="branch")
            validate_resources(row)
            sem["branch"]=ref(row["branch_id"])
            ins=row["inputs"]
            ids=row["input_ids"]
            _require(len(ins)==len(ids),"Producer operand positions differ")
            sem["inputs"]=[[name,ref(i)] for name,i in zip(ins,ids)]
            producer_inputs[ident]=[i for i in ids if i]
            sem["products"]=[]
            for p in graph.products[ident]:
                validate_resources(p)
                _require(p["kind"]!="missing_required",f"Missing required physics product {p['name']}")
                sem["products"].append(_semantics(p))
            sem["products"].sort(key=identity)
            if row["kind"] not in ("source","alias"):
                # A signature, operation name, or label cannot identify an arbitrary callable,
                # its captures, or a resolved configuration constant's value.
                opaque.append("implementation or captures")
        rows.append(sem)
    tuple(TopologicalSorter(producer_inputs).static_order())
    _require(not opaque or evidence["opaque"] is not None, "Opaque upstream work requires a sealed upstream capsule")
    # Registry declarations can be attached to the same producer by another
    # consumer. Only executed lane paths and physical operands prove a mapping
    # was used by this particular persisted projection.
    dependencies={"schema":"rdf-persisted-dependency-closure-v1","sample_context":plan.get("context",{}),
                  "evidence":evidence,"ordered_outputs":roots,"branch":branch,"nodes":rows,"lanes":lanes}
    return {"schema":"rdf-boundary-identity-v1","dependency_sha256":identity(dependencies),
            "dependencies":dependencies,"diagnostics":{"upstream_nodes":len(rows),"lanes":len(lanes),
            "opaque_observations":len(opaque),"opaque_handling":"sealed-capsule" if opaque else "none"}}


def verify_evidence_files(evidence, *, inputs, components, resources, capsule=None):
    """Compare a live materialization's actual files against its independently retained recipe.

    The caller identifies which files constituted the upstream-only execution capsule.
    A byte comparison cannot prove that arbitrary native code declared all its captures.
    """
    _evidence(evidence)
    _require(len(evidence["inputs"])==len(inputs), "Wrong number of input files")
    for descriptor,path in zip(evidence["inputs"],inputs):
        _require(file_sha256(path)==descriptor["sha256"],f"Wrong source bytes: {path}")
    for label,files in (("components",components),("resources",resources)):
        expected=evidence[label]
        _require(set(expected)==set(files),f"Missing or unexpected {label}")
        for role,path in files.items():
            promised=expected[role]
            if isinstance(promised,str):
                promised={"sha256":promised}
            _require(fingerprint(path,md5="md5" in promised)==promised,
                     f"Changed {label} bytes for {role}: {path}")
    if evidence["opaque"] is not None:
        _require(capsule is not None and file_sha256(capsule)==evidence["opaque"]["sha256"],
                 "Opaque upstream capsule bytes do not match")
    else:
        _require(capsule is None, "Unexpected upstream capsule")


def artifact_receipt(path, dependency):
    """Bind stored bytes to an independently computed prospective dependency identity."""
    _sha(dependency)
    return {"schema":"rdf-persisted-artifact-v1","dependency_sha256":dependency,
            "sha256":file_sha256(path),"size":Path(path).stat().st_size}


def verify_artifact(path, expected, dependency):
    _sha(dependency)
    _require(set(expected)=={"schema","dependency_sha256","size","sha256"}
             and expected["schema"]=="rdf-persisted-artifact-v1","Unexpected persisted artifact receipt schema")
    _require(expected["dependency_sha256"]==dependency,
             f"Upstream dependency identity changed: stored {expected['dependency_sha256']}, requested {dependency}")
    _require(Path(path).stat().st_size==expected["size"], f"Persisted artifact size changed: {path}")
    observed=artifact_receipt(path,dependency)
    _require(observed==expected, f"Persisted artifact bytes changed: {path}")
    return observed


if __name__=="__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("plan",type=Path)
    ap.add_argument("action")
    ap.add_argument("evidence",type=Path)
    ap.add_argument("--positions",type=int,nargs="+")
    ap.add_argument("--output",type=Path)
    args=ap.parse_args()
    result=resolve(json.loads(args.plan.read_text()),args.action,json.loads(args.evidence.read_text()),args.positions)
    if args.output:
        args.output.write_text(json.dumps(result,sort_keys=True)+"\n")
    print(result["dependency_sha256"])
