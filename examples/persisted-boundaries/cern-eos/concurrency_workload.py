"""Fixed inputs and result checks shared by all arms of the CERN EOS ladder."""
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import time

from rdfproduction.joint_rows import open_request, verify
from run_bundle import file_digest, write_json
from run_pair import stable_stat


LADDER = (1, 4, 8, 16)
ORDER = tuple((n, arm) for index, n in enumerate(LADDER)
              for arm in (("fresh", "replay") if index % 2 == 0 else ("replay", "fresh")))
HOST = "hepcms-rubin.umd.edu"
ENDPOINT = "eoshome-b.cern.ch:1094"
EOS_DIR = "/eos/user/b/bkronhei/rdf-boundary-d-eos-20261128-07976e27-b3a1344b"
PLACEMENT_SHA = "6a8dd50f9d725890db99317d512d23c7225ba9627aa795b6bfc2f68d452af63c"
EDIT = "2,1,1,*,3"
XRD = "/cvmfs/cms.cern.ch/el9_amd64_gcc11/external/xrootd/5.7.2-bdeecf35946e4279bb4e035d424d9ff2"
DEADLINE = 90
PAYLOAD_GUARD = {"fresh": 32_000_000, "replay": 2_000_000}


def inventory(path):
    return {"path": str(Path(path).resolve(strict=True)), "sha256": file_digest(path)}


def check_inventory(entries):
    for name, item in entries.items():
        path = Path(item["path"])
        if path.resolve(strict=True) != path or file_digest(path) != item["sha256"]:
            raise ValueError(f"Changed pinned local artifact: {name}")


def checked_placement(path):
    if file_digest(path) != PLACEMENT_SHA:
        raise ValueError("The EOS placement differs from the exact serial readback receipt")
    doc = json.loads(Path(path).read_text())
    if doc["endpoint"] != ENDPOINT or doc["path"] != EOS_DIR:
        raise ValueError("Wrong CERN personal EOS route")
    return doc


def eos_stats(objects, env):
    start = time.monotonic()
    for role, item in objects.items():
        request = ["/usr/bin/xrdfs", ENDPOINT, "stat", item["lfn"]]
        out = subprocess.check_output(request, env=env, text=True, timeout=15)
        if stable_stat(out) != stable_stat(item["stat"]):
            raise ValueError(f"EOS placement changed for {role}")
    return time.monotonic() - start


def check_release(paths, product, scope, source):
    start = time.monotonic()
    with open_request(paths["request"]) as (_, config, spec, lease):
        if (spec["input"]["ranges"], int(config["threads"])) != ([[0, 20000]], 1):
            raise ValueError("Expected the exact one-slot DY interval")
        if spec["bytes"] != source["bytes"] or spec["input"]["sha256"] != source["sha256"]:
            raise ValueError("EOS source does not match the local verified lease")
        lease.check()
    release = verify(paths["product"], expected=product, request=paths["request"])
    if release["scope_id"] != scope:
        raise ValueError("EOS product scope differs from the released scope")
    return time.monotonic() - start


def event_keys(path):
    groups = {"admitted": [], "holdout": []}
    for line in path.read_text().splitlines():
        kind, run, lumi, event = line.split()
        fields = tuple(map(int, (run, lumi, event)))
        if kind not in groups or any(value < 0 for value in fields):
            raise ValueError("Invalid terminal event witness")
        groups[kind].append(fields)
    result = {}
    for kind, values in groups.items():
        if len(set(values)) != len(values):
            raise ValueError(f"Duplicated {kind} event identity")
        result[kind] = sorted(values)
    return result


class Oracle:
    def __init__(self, paths):
        import ROOT

        self.root = ROOT
        module = importlib.util.spec_from_file_location("compare_worker_products", paths["comparator"])
        self.comparison = importlib.util.module_from_spec(module)
        module.loader.exec_module(self.comparison)
        self.reference = self.signature(paths["reference"])
        self.keys = event_keys(Path(paths["event_keys"]))
        if (len(self.keys["admitted"]), len(self.keys["holdout"])) != (1715, 448):
            raise ValueError("Wrong event-key inventory")

    def signature(self, path):
        with self.root.TFile.Open(str(path)) as opened:
            return (json.loads(str(opened.Get("__vjet_joint_schema_v1").GetString())),
                    *(self.comparison.histogram_signature(opened.Get(key))
                      for key in ("vjet_joint_count", "vjet_joint_sumw")))

    def verify(self, output):
        if self.signature(output / "output.root") != self.reference:
            raise ValueError(f"Joint bank differs from the pinned reference at {output}")
        if event_keys(output / "events.txt") != self.keys:
            raise ValueError(f"Admitted or holdout physical event keys differ at {output}")


def native_command(arm, paths, uri, out):
    target = out / "output.root"
    if arm == "replay":
        attest = Path(paths["product"]) / "attestation"
        return ([paths["projector"], uri, str(attest / "labels.txt"), str(attest / "schema.json"),
                 "1", EDIT, str(target)], out)
    with open_request(paths["request"]) as (request, config, _, _):
        config.update(fileList=uri, saveDirectory=str(out), saveFile=str(out / "unused-skim.root"),
                      metaFile=str(target), observationalPlan="disabled", vjetJointIterationEdits=EDIT,
                      rootInputBackend="root", treeCachePrefetchNextFile="0")
        for key in ("observationalPlanFile", "vjetJointIterationRowsFile"):
            config.pop(key, None)
        write_json(out / "worker.yaml", config)
        return [paths["worker"], str(out / "worker.yaml")], Path(request["stage"]) / "resources/bundle"


def parse_receipt(arm, object_spec, out, cpu):
    log = (out / "worker.log").read_text()
    expected_path = object_spec["lfn"]
    opens = [line.split()[1:] for line in log.splitlines() if line.startswith("xrd_open ")]
    closes = [line.split()[1:] for line in log.splitlines() if line.startswith("xrd_close ")]
    errors = [line for line in log.splitlines() if line.startswith("xrd_error ")]
    max_opens = 1 if arm == "fresh" else 2
    if (not 1 <= len(opens) <= max_opens or len(opens) != len(closes) or
            any("/" + parts[0].lstrip("/") != expected_path for parts in [*opens, *closes]) or
            any(int(parts[2]) != object_spec["bytes"] for parts in opens) or errors):
        raise ValueError(f"Unexpected XrdCl targets, opens, sizes or I/O errors in {out}")
    servers = sorted({parts[1] for parts in opens})
    if any(not re.fullmatch(r"[A-Za-z0-9.-]+\.cern\.ch:\d+", server) for server in servers):
        raise ValueError(f"Unexpected data endpoint in {out}")
    payload = sum(int(parts[1]) + int(parts[2]) for parts in closes)
    if not 0 < payload <= PAYLOAD_GUARD[arm]:
        raise ValueError(f"Observed XrdCl payload exceeds the worker guard in {out}: {payload}")
    root_reads = re.findall(r'process_ROOT_bytes_read=(\d+)|"input_bytes":(\d+)', log)
    usage = dict(item.split("=") for item in (out / "time.txt").read_text().split())
    action_marker = "vjet_run_result" if arm == "fresh" else "projection_metrics"
    action = json.loads(next(line.split("=", 1)[1] for line in log.splitlines()
                             if line.startswith(action_marker + "=")))
    if arm == "fresh" and (not action["success"] or action["event_loops"] != 1):
        raise ValueError("Fresh worker did not complete exactly one event loop")
    if arm == "replay" and action["rows"] != 448:
        raise ValueError("Replay holdout count differs from the pinned reference")
    return {"cpu_affinity": cpu, "wall_s": float(usage["wall"]),
            "cpu_s": float(usage["user"]) + float(usage["sys"]),
            "peak_kib": int(usage["peak_kib"]), "root_read_bytes": max(int(a or b) for a, b in root_reads),
            "xrdcl_payload_bytes": payload, "xrdcl_opens": len(opens),
            "xrdcl_scalar_reads": sum(int(parts[3]) for parts in closes),
            "xrdcl_vector_reads": sum(int(parts[4]) for parts in closes),
            "xrdcl_vector_segments": sum(int(parts[5]) for parts in closes),
            "xrdcl_data_endpoints": servers, "xrdcl_errors": len(errors),
            "xrdcl_login_spans": [line.split()[1:] for line in log.splitlines()
                                  if line.startswith("xrd_connect ")],
            "action_metrics": action, "physics": "PASS",
            "output_sha256": file_digest(out / "output.root"),
            "witness_sha256": file_digest(out / "events.txt")}
