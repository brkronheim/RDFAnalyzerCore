"""Run one serial CERN EOS fresh/replay comparison for the qualified DY holdout."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import time

from rdfproduction.joint_rows import open_request, verify
from run_bundle import file_digest, write_json


def stable_stat(output):
    fields = dict(line.split(":", 1) for line in output.splitlines() if ":" in line)
    return {name: fields[name].strip() for name in ("Id", "Size", "MTime", "CTime")}


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence_directory", type=Path)
    parser.add_argument("--work-name", default="pair")
    args = parser.parse_args()
    base = args.evidence_directory.resolve(strict=True)
    product_root = base.parent
    local = json.loads((product_root / "facility/plan.json").read_text())["plan"]
    placement = json.loads((base / "placement.json").read_text())
    approved = json.loads((product_root / "xrootd/prepared/plan.json").read_text())["plan"]
    for key in ("product_id", "scope_id"):
        if placement[key] != approved[key]:
            raise ValueError(f"Wrong EOS placement {key}")
    if placement["endpoint"] != "eoshome-b.cern.ch:1094" or set(placement["objects"]) != {"source", "rows", "evidence"}:
        raise ValueError("Unexpected EOS placement")
    if socket.getfqdn() != local["site"] or local["slots"] != 1 or local["edit"] != "2,1,1,*,3":
        raise ValueError("Wrong host or workload")
    proof_start = time.monotonic()
    release = verify(local["product"], expected=placement["product_id"], request=local["request"])
    proof_local_s = time.monotonic() - proof_start
    for key in ("projector", "reference", "comparator"):
        if file_digest(local[key]) != local[f"{key}_sha256"]:
            raise ValueError(f"Local pinned {key} changed")
    env = os.environ.copy()
    env["X509_USER_PROXY"] = subprocess.check_output(["/usr/bin/voms-proxy-info", "-path"], text=True).strip()
    client = Path("/cvmfs/cms.cern.ch/el9_amd64_gcc11/external/xrootd/5.7.2-bdeecf35946e4279bb4e035d424d9ff2")
    child_env = {
        **env,
        "LD_LIBRARY_PATH": f"{client}/lib64:" + env["LD_LIBRARY_PATH"],
        "XRD_CLIENTMONITOR": str(base / "xrd_monitor-5.so"),
        "XRD_REQUESTTIMEOUT": "30",
        "XRD_CONNECTIONWINDOW": "10",
        "XRD_CONNECTIONRETRY": "1",
    }
    affinity = os.sched_getaffinity(0)
    cpu = 27 if 27 in affinity else min(affinity)

    def check_placement(role):
        item = placement["objects"][role]
        path = placement["path"] + "/" + Path(approved["objects"][role]["lfn"]).name
        if any(item[key] != approved["objects"][role][key] for key in ("bytes", "sha256")):
            raise ValueError(f"Wrong EOS placed bytes for {role}")
        if item["lfn"] != path or item["url"] != f"root://{placement['endpoint']}/{path}":
            raise ValueError(f"Wrong EOS locator for {role}")
        start = time.monotonic()
        current = subprocess.check_output(["/usr/bin/xrdfs", placement["endpoint"], "stat", path],
                                          env=env, text=True, timeout=15)
        if stable_stat(current) != stable_stat(item["stat"]):
            raise ValueError(f"EOS placement changed for {role}")
        return time.monotonic() - start

    def signature(path):
        with ROOT.TFile.Open(str(path)) as opened:
            return (json.loads(str(opened.Get("__vjet_joint_schema_v1").GetString())),
                    *(comparison.histogram_signature(opened.Get(key)) for key in ("vjet_joint_count", "vjet_joint_sumw")))

    # ROOT for validation is local. Measured subprocesses inherit the pinned monitor and client.
    import ROOT
    module = importlib.util.spec_from_file_location("compare_worker_products", local["comparator"])
    comparison = importlib.util.module_from_spec(module)
    module.loader.exec_module(comparison)
    reference = signature(local["reference"])
    report = {"status": "RUNNING", "placement_sha256": file_digest(base / "placement.json"),
              "product_id": release["product_id"], "scope_id": release["scope_id"], "root_version": str(ROOT.gROOT.GetVersion()),
              "client_path": str(client), "cpu_affinity": cpu, "slots": 1,
              "input_range": approved["entries"], "edit": local["edit"],
              "local_release_verification_wall_s": proof_local_s, "arms": []}
    name = args.work_name
    if not re.fullmatch(r"pair[-a-zA-Z0-9_]*", name):
        raise ValueError("Choose a new pair directory name under the qualification area")
    out = base / name
    out.mkdir()
    for arm, role in (("fresh", "source"), ("replay", "rows")):
        arm_dir = out / arm
        arm_dir.mkdir()
        (arm_dir / ".rootrc").write_text(f"NetXNG.ClientMonitor: {base / 'xrd_monitor-5.so'}\n")
        uri = placement["objects"][role]["url"]
        result = arm_dir / "output.root"
        pre = {role: check_placement(role)}
        if arm == "replay":
            pre["evidence"] = check_placement("evidence")
        with open_request(local["request"]) as (request, config, _, _):
            if arm == "fresh":
                config.update(fileList=uri, saveDirectory=str(arm_dir), saveFile=str(arm_dir / "unused-skim.root"),
                              metaFile=str(result), observationalPlan="disabled", vjetJointIterationEdits=local["edit"],
                              rootInputBackend="root", treeCachePrefetchNextFile="0")
                for key in ("observationalPlanFile", "vjetJointIterationRowsFile"):
                    config.pop(key, None)
                config_path = arm_dir / "worker.yaml"
                write_json(config_path, config)
                command = [request["worker"], config_path]
                cwd = Path(request["stage"]) / "resources/bundle"
            else:
                attest = Path(local["product"]) / "attestation"
                command = [local["projector"], uri, attest / "labels.txt", attest / "schema.json",
                           "1", local["edit"], result]
                cwd = arm_dir
            measure = ["/usr/bin/time", "-f", "wall=%e user=%U sys=%S peak_kib=%M",
                       "-o", arm_dir / "time.txt", "/usr/bin/taskset", "-c", str(cpu)]
            with (arm_dir / "worker.log").open("w") as log:
                subprocess.run([*measure, *command], check=True, timeout=150, cwd=cwd,
                               env={**child_env, "HOME": str(arm_dir), "TMPDIR": str(arm_dir)},
                               stdout=log, stderr=subprocess.STDOUT)
        post = check_placement(role)
        if signature(result) != reference:
            raise ValueError(f"{arm} differs from the pinned fresh bank")
        logs = (arm_dir / "worker.log").read_text()
        path = placement["objects"][role]["lfn"]
        opened = [line.split()[1:] for line in logs.splitlines() if line.startswith("xrd_open ")]
        closed = [line.split()[1:] for line in logs.splitlines() if line.startswith("xrd_close ")]
        # ROOT may use a double slash before the EOS LFN in its URL.
        normalize = lambda name: "/" + name.lstrip("/")
        opens = [parts for parts in opened if normalize(parts[0]) == path]
        closes = [parts for parts in closed if normalize(parts[0]) == path]
        if not opens or len(opens) != len(closes):
            raise ValueError(f"{arm} lacks matched XrdCl open/close evidence for its EOS path")
        root_reads = re.findall(r'process_ROOT_bytes_read=(\d+)|"input_bytes":(\d+)', logs)
        usage = dict(item.split("=") for item in (arm_dir / "time.txt").read_text().split())
        record = {"arm": arm, "url": uri, "checks_before_wall_s": pre, "check_after_wall_s": post,
                  "wall_s": float(usage["wall"]), "cpu_s": float(usage["user"]) + float(usage["sys"]),
                  "peak_kib": int(usage["peak_kib"]), "root_read_bytes": max(int(a or b) for a, b in root_reads),
                  "xrdcl_payload_bytes": sum(int(parts[1])+int(parts[2]) for parts in closes),
                  "xrdcl_scalar_reads": sum(int(parts[3]) for parts in closes),
                  "xrdcl_vector_reads": sum(int(parts[4]) for parts in closes),
                  "xrdcl_vector_segments": sum(int(parts[5]) for parts in closes),
                  "xrdcl_opens": len(opens), "data_servers": sorted({parts[1] for parts in opens}),
                  "xrdcl_connect": [line.split()[1:] for line in logs.splitlines()
                                    if line.startswith("xrd_connect ")],
                  "xrdcl_observed_errors": sum(line.startswith("xrd_error ") for line in logs.splitlines()),
                  "physics": "EXACT", "output_sha256": file_digest(result)}
        for line in logs.splitlines():
            if line.startswith("projection_metrics="):
                record["projection"] = json.loads(line.split("=", 1)[1])
            elif line.startswith("vjet_run_result="):
                result_summary = json.loads(line.split("=", 1)[1])
                record["analysis_wall_s"] = result_summary["timings"]["analysis_wall_s"]
                record["event_loops"] = result_summary["event_loops"]
        report["arms"].append(record)
        write_json(out / "report.json", report)
        print(json.dumps(record), flush=True)
    report["status"] = "CERN_EOS_SINGLE_WORKER_VERIFIED"
    write_json(out / "report.json", report)
    print(report["status"], flush=True)


if __name__ == "__main__":
    run()
