#!/usr/bin/env python3
"""Validate AGC runs under faults on verified private XRootD links."""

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
    result = {}
    for site in ("a", "b"):
        data = json.loads(subprocess.check_output(["ip", "-j", "-s", "link", "show", f"host-{site}"]))[0]
        statistics = data.get("stats64") or data["stats"]
        result[site] = {direction: statistics[direction]["bytes"] for direction in ("rx", "tx")}
    return result


def change_link(fixture, site, action):
    device = f"host-{site}"
    if action in ("slow", "clear"):
        namespace = int((fixture / site / "namespace.pid").read_text())
        operation = (["replace", "dev", f"site-{site}", "root", "netem", "limit", "12000", "delay", "1050ms"]
                     if action == "slow" else ["del", "dev", f"site-{site}", "root"])
        command = ["nsenter", "-t", str(namespace), "-n", "tc", "qdisc", *operation]
    else:
        command = ["ip", "link", "set", "dev", device, action]
    subprocess.run(command, check=True, capture_output=True)


def inject_fault(fixture, lane, log, stop, events, exhaust_during_root_open):
    start = time.monotonic()
    primary = re.compile(r"full read result handle=(\d+).*site=private-([ab]) .*status=ok winner=yes bytes=(\d+)")
    queued = re.compile(r"full read queued handle=(\d+) window=(\d+).*site=private-([ab]) .*bytes=(\d+)")
    seen_primary = {}
    with log.open() as stream:
        matched = None
        while not matched and not stop.wait(.005):
            for line in stream:
                success = primary.search(line)
                if success:
                    identity = (success[1], success[2])
                    seen_primary[identity] = seen_primary.get(identity, 0) + int(success[3])
                request = queued.search(line)
                if request:
                    advanced = seen_primary.get((request[1], request[3]), 0)
                    if lane == "exhaust" and exhaust_during_root_open:
                        # A later fixture file is already connected and its
                        # fourth request is still reading ROOT metadata.
                        trigger = (int(request[1]) > 1 and int(request[2]) == 4
                                   and advanced > 0 and int(request[4]) < 65_536)
                    else:
                        required = 2_000_000 if lane == "exhaust" else 1
                        trigger = int(request[4]) >= 100_000 and advanced >= required
                    if trigger:
                        matched = request
                        break
    if matched is None:
        return
    handle, active = matched[1], matched[3]
    alternate = "b" if active == "a" else "a"

    def change(site, action):
        change_link(fixture, site, action)
        events.append({"site": site, "action": action, "seconds": time.monotonic() - start,
                        "handle": int(handle), "prior_successful_bytes": seen_primary[(handle, active)],
                       "in_flight_window_bytes": int(matched[4])})

    if lane == "slow-recover":
        change(active, "slow")
        if not stop.wait(4):
            change(active, "clear")
            if not stop.wait(1):
                change(alternate, "slow")
                if not stop.wait(4):
                    change(alternate, "clear")
    else:
        change(active, "down")
        if lane == "exhaust":
            change(alternate, "down")
        elif not stop.wait(15):
            change(active, "up")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("agc", "worker", "template", "reference"):
        parser.add_argument(f"--{argument}", type=lambda p: Path(p).resolve(), required=True)
    parser.add_argument("--cpus", required=True, help="taskset CPU list")
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--baseline-delay-ms", type=int, default=0)
    parser.add_argument("--files", nargs="+", default=("verified.root", "second.root"))
    parser.add_argument("--lanes", nargs="+", default=("root", "ranked", "slow-recover", "disconnect", "exhaust"),
                        choices=("root", "ranked", "slow-recover", "disconnect", "exhaust"))
    parser.add_argument("--exhaust-during-root-open", action="store_true",
                        help="target an in-flight metadata read on a later fixture file")
    args = parser.parse_args()
    if args.exhaust_during_root_open and "exhaust" not in args.lanes:
        parser.error("the root-open witness requires the exhaust lane")
    sys.path.insert(0, str(args.agc / "benchmarks"))
    from agc_compare import compare, digest
    from process_metrics import run_monitored
    from worker_config import read_config, write_config

    fixture = Path(os.environ["RDF_XRD_FIXTURE"])
    if (os.readlink("/proc/self/ns/net") != os.environ.get("RDF_XRD_FIXTURE_NETNS")
            or not (fixture / "source-sha256.txt").exists()):
        raise RuntimeError("run only inside the verified private-site fixture")
    if len(set(args.files)) != len(args.files) or any(
            not re.fullmatch(r"[A-Za-z0-9_.-]+\.root", name) for name in args.files):
        parser.error("provide unique ROOT file names without directory components")
    replica_hashes = {}
    for name in args.files:
        paths = [fixture / site / "data/events" / name for site in ("a", "b")]
        first, second = map(digest, paths)
        if first != second:
            raise ValueError(f"{name}: replicas have different SHA-256 digests")
        replica_hashes[name] = first

    base = read_config(args.template)
    oracle = json.loads(args.reference.read_text())
    ranking = fixture / "ranking.txt"
    now = int(time.time())
    ranking.write_text("# rdf-xrd-site-rankings-v1\nendpoint 10.193.0.2 private-a\n"
                       "endpoint 10.193.0.6 private-b\n"
                       f"site lab private-a 15 10 {now}\nsite lab private-b 80 10 {now}\n")
    env = dict(os.environ, RDF_XRD_READ_AUDIT="1", RDF_XRD_FILE_TELEMETRY="1",
               RDF_XRD_READ_AUDIT_DRAIN_SECONDS="12", OMP_NUM_THREADS="1")
    env.pop("RDF_XRD_LOCATE_TIMEOUT_SECONDS", None)
    receipt = {"worker_sha256": digest(args.worker), "reference_sha256": digest(args.reference),
               "replica_sha256": replica_hashes, "threads": args.threads, "runs": []}
    failed = False
    if not 0 <= args.baseline_delay_ms <= 1000:
        parser.error("provide a private one-way link delay between 0 and 1000 ms")
    if args.baseline_delay_ms:
        for site in ("a", "b"):
            subprocess.run(["tc", "qdisc", "replace", "dev", f"host-{site}", "root", "netem",
                            "delay", f"{args.baseline_delay_ms}ms"], check=True)

    for lane in args.lanes:
        directory = fixture / lane
        directory.mkdir()
        host = "10.193.0.2" if lane == "root" else "127.0.0.1"
        config, result = directory / "analysis.yaml", directory / "result.json"
        write_config(base | {
            "threads": str(args.threads),
            "fileList": [f"root://{host}:19121//events/{file}" for file in args.files],
            "rootInputBackend": "root" if lane == "root" else "xrd-adaptor",
            "xrdInitialLocateSeconds": "3", "xrdSourceProbeIntervalSeconds": "1", "xrdReadDiagnostics": "1",
            "xrdSiteOrigin": "lab", "xrdSiteRankingFile": str(ranking),
            "xrdOpenTimeoutSeconds": "6", "xrdReadTimeoutSeconds": "8",
            "xrdMaxReadSources": "1" if lane == "disconnect" else "2",
            "treeCachePrefetchNextFile": "0", "treeCacheAsyncOpenNext": "0", "treeCacheStats": "0",
            "metaFile": str(directory / "metadata.root"), "saveFile": str(directory / "unused.root"),
        }, config)
        log = directory / "stdout.log"
        log.touch()
        events, errors = [], []
        stopped = threading.Event()

        def inject():
            try:
                inject_fault(fixture, lane, log, stopped, events, args.exhaust_during_root_open)
            except subprocess.CalledProcessError as error:
                errors.append(str(error))

        changer = None
        before = link_bytes()
        if lane in ("slow-recover", "disconnect", "exhaust"):
            changer = threading.Thread(target=inject)
            changer.start()
        cmd = ["taskset", "-c", args.cpus, "stdbuf", "-oL", str(args.worker), str(config), str(result)]
        try:
            observed = run_monitored(cmd, directory, env, 180, cpu_list=args.cpus, sample_interval_s=.25)
            exit_status = 0
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
            observed = {"error": str(error), "wall_s": error.worker_wall_s,
                        "aggregate_cpu_s": error.aggregate_cpu_s}
            exit_status = getattr(error, "returncode", None)
        finally:
            after = link_bytes()
            stopped.set()
            if changer:
                changer.join()
                for site, action in {item["site"]: item["action"] for item in events}.items():
                    if action in ("down", "slow"):
                        change_link(fixture, site, "up" if action == "down" else "clear")

        valid = json.loads(result.read_text()) if result.exists() else None
        diagnostics = (directory / "stderr.log").read_text()
        parity = bool(valid and compare(oracle, valid)["equal"] and valid["bookkeeping"] == oracle["bookkeeping"]
                      and valid["event_loops"] == 1)
        traffic = [dict((k, int(v)) for k, v in re.findall(r"(\w+)=(\d+)", line))
                   for line in log.read_text().splitlines() if line.startswith("[XrdAdaptor] read-traffic ")]
        failure_stage = None
        interrupted_root_open = []
        if lane == "exhaust":
            for line in diagnostics.splitlines():
                if not line.startswith("[RDFTelemetry] "):
                    continue
                item = json.loads(line.split(" ", 1)[1])
                if (item["schema"] == "rdf.xrd_file.v1" and item["status"] == "open_failed"
                        and item["transport_id"] and item["root_init_ns"] and item["demand"]["failed_calls"]):
                    interrupted_root_open.append(item)
            if "Input coverage is incomplete: RDFXrdFile::ReadForeground" in diagnostics:
                failure_stage = "foreground-read"
            elif any(f"Input coverage is incomplete: {location}:" in diagnostics
                     for location in ("TBranch::GetBasket", "TBranchElement::GetBasket")):
                failure_stage = "root-basket-read"
            elif "XrdCl could not open" in diagnostics and '"status":"open_failed"' in diagnostics:
                failure_stage = "open"
            unavailable_sites = {event["site"] for event in events if event["action"] == "down"}
            transport_drained = bool(traffic and traffic[-1].get("full_outstanding") == 0
                                     and traffic[-1].get("reserved_transport_bytes") == 0)
            accepted = bool(unavailable_sites == {"a", "b"} and exit_status == 1
                            and not result.exists() and failure_stage and transport_drained
                            and (not args.exhaust_during_root_open or interrupted_root_open))
        else:
            accepted = parity and exit_status == 0 and (changer is None or bool(events))
        if lane in ("slow-recover", "disconnect"):
            verdict = "hedge_wins" if lane == "slow-recover" else "replacement_wins"
            accepted &= bool(traffic and traffic[-1][verdict] > 0 and traffic[-1]["full_outstanding"] == 0
                             and traffic[-1]["reserved_transport_bytes"] == 0)
        if errors:
            accepted = False
        failed |= not accepted
        receipt["runs"].append({"lane": lane, "passed": accepted, "parity": parity, "exit_status": exit_status,
                                "failure_stage": failure_stage, "interrupted_root_open": interrupted_root_open,
                                "process": observed, "faults": events, "fault_errors": errors, "traffic": traffic,
                                "site_link_bytes": {site: {direction: value - before[site][direction]
                                                         for direction, value in counters.items()}
                                                    for site, counters in after.items()}})
        (fixture / "multisite-results.json").write_text(json.dumps(receipt, indent=2) + "\n")
        print(lane, exit_status, parity, accepted, events, flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
