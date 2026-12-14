#!/usr/bin/env python3
"""Exercise scored sites, latency changes and disconnects in xrd_private_sites.sh."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
import time


def link_bytes():
    counters = {}
    for site in ("a", "b"):
        data = json.loads(subprocess.check_output(["ip", "-j", "-s", "link", "show", "dev", f"host-{site}"]))[0]
        statistics = data.get("stats64") or data["stats"]
        counters[site] = {direction: statistics[direction]["bytes"] for direction in ("rx", "tx")}
    return counters


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("agc", "worker", "template", "reference", "adaptor"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    parser.add_argument("--cpu", required=True)
    parser.add_argument("--lanes", nargs="+", default=("fixed", "ranked", "hedge", "disconnect"),
                        choices=("fixed", "ranked", "hedge", "disconnect", "exhausted"))
    parser.add_argument("--read-timeout", default="4")
    parser.add_argument("--worker-timeout", type=int, default=100)
    args = parser.parse_args()
    sys.path.insert(0, str(args.agc / "benchmarks"))
    from agc_compare import compare, digest
    from process_metrics import run_monitored
    from worker_config import read_config, write_config

    fixture = Path(os.environ["RDF_XRD_FIXTURE"])
    if (os.readlink("/proc/self/ns/net") != os.environ.get("RDF_XRD_FIXTURE_NETNS")
            or not (fixture / "source-sha256.txt").exists()):
        raise RuntimeError("run only from the verified private site fixture")
    base = read_config(args.template)
    reference = json.loads(args.reference.read_text())
    ranking = fixture / "ranking.txt"
    now = int(time.time())
    ranking.write_text("# rdf-xrd-site-rankings-v1\n"
                       "endpoint 10.193.0.2 private-a\nendpoint 10.193.0.6 private-b\n"
                       f"site lab private-a 15 10 {now}\nsite lab private-b 80 10 {now}\n")
    env = dict(os.environ, RDF_XRD_READ_AUDIT="1", RDF_XRD_FILE_TELEMETRY="1",
               LD_PRELOAD=str(args.adaptor.resolve()), OMP_NUM_THREADS="1")
    env.pop("RDF_XRD_LOCATE_TIMEOUT_SECONDS", None)
    receipt = {"worker_sha256": digest(args.worker), "adaptor_sha256": digest(args.adaptor),
               "template_sha256": digest(args.template), "reference_sha256": digest(args.reference),
               "runs": []}
    for lane in args.lanes:
        directory = fixture / lane
        directory.mkdir()
        fixed_source = lane in ("fixed", "exhausted")
        source = "10.193.0.2" if fixed_source else "127.0.0.1"
        config, result = directory / "analysis.yaml", directory / "result.json"
        write_config(base | {
            "fileList": [f"root://{source}:19121//events/verified.root"],
            "rootInputBackend": "xrd-adaptor", "xrdInitialLocateSeconds": "0" if fixed_source else "3",
            "xrdSourceProbeIntervalSeconds": "0" if fixed_source else "1", "xrdReadDiagnostics": "1",
            "xrdSiteOrigin": "lab", "xrdSiteRankingFile": str(ranking),
            "xrdReadTimeoutSeconds": args.read_timeout, "xrdOpenTimeoutSeconds": "8",
            "xrdReadPolicy": "adaptive",
            "xrdMaxReadSources": "1" if lane in ("fixed", "disconnect", "exhausted") else "2",
            "treeCachePrefetchNextFile": "0", "treeCacheAsyncOpenNext": "0",
            "metaFile": str(directory / "metadata.root"), "saveFile": str(directory / "unused.root"),
        }, config)
        fault = {}
        before = link_bytes()
        done = threading.Event()

        def inject():
            log = directory / "stdout.log"
            start = time.monotonic()
            while not done.wait(.015):
                if not log.exists():
                    continue
                lines = log.read_text()
                read = re.search(r"full read result .*site=private-a .*status=ok winner=yes bytes=([0-9]{6,})", lines)
                if read is None or (lane == "hedge" and "site=private-b action=added" not in lines):
                    continue
                change = (["tc", "qdisc", "replace", "dev", "host-a", "root", "netem", "delay", "1600ms"]
                          if lane == "hedge" else ["ip", "link", "set", "dev", "host-a", "down"])
                response = subprocess.run(change, capture_output=True, text=True)
                fault.update(after_window_bytes=int(read[1]), seconds_since_worker_start=time.monotonic() - start,
                             status=response.returncode, stderr=response.stderr)
                return

        changer = None
        if lane in ("hedge", "disconnect", "exhausted"):
            changer = threading.Thread(target=inject)
            changer.start()
        try:
            command = ["taskset", "-c", args.cpu, "stdbuf", "-oL", str(args.worker), str(config), str(result)]
            measured = run_monitored(command, directory, env, args.worker_timeout, cpu_list=args.cpu)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
            measured = {"failed": str(error), "wall_s": error.worker_wall_s,
                        "aggregate_cpu_s": error.aggregate_cpu_s}
        finally:
            after = link_bytes()
            done.set()
            if changer:
                changer.join()
            if lane == "hedge":
                subprocess.run(["tc", "qdisc", "del", "dev", "host-a", "root"], capture_output=True)
            if lane in ("disconnect", "exhausted"):
                subprocess.run(["ip", "link", "set", "dev", "host-a", "up"], check=True)

        parity = None
        if result.exists():
            values = json.loads(result.read_text())
            parity = compare(reference, values)
            if (not parity["equal"] or values["event_loops"] != 1
                    or values["bookkeeping"] != reference["bookkeeping"]):
                raise RuntimeError(f"{lane} violated the AGC output contract")
        if lane == "exhausted":
            stderr = (directory / "stderr.log").read_text()
            if (not fault or fault["status"] != 0 or result.exists()
                    or "Input coverage is incomplete: TBranch" not in stderr
                    or "non-zero exit status 1." not in measured.get("failed", "")):
                raise RuntimeError("exhausted sources did not fail with an ordinary input coverage error")
        logs = (directory / "stdout.log").read_text().splitlines()
        traffic = [dict((k, int(v)) for k, v in re.findall(r"(\w+)=(\d+)", line))
                   for line in logs if line.startswith("[XrdAdaptor] read-traffic ")]
        receipt["runs"].append({"lane": lane, "fault": fault, "parity": parity, "process": measured,
                                "site_link_bytes": {site: {direction: traffic - before[site][direction]
                                    for direction, traffic in counters.items()} for site, counters in after.items()},
                                "traffic": traffic, "decisions": [line for line in logs if
                                "read-audit" in line or "role=primary file=" in line]})
        (fixture / "site-results.json").write_text(json.dumps(receipt, indent=2) + "\n")
        print(lane, measured["wall_s"], bool(parity), fault, flush=True)


if __name__ == "__main__":
    main()
