"""Join production records for inspection without acquiring workflow locks."""

from base64 import urlsafe_b64encode
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import statistics
import subprocess

from run_bundle import content_digest

from .output_index import _output_lineage, _output_path, _partition, _read_config, load_verified_output_index
from native_config_io import job_config_path

from .condor_site import condor_run, monitoring_command, scheduler_route
from .stage_lifecycle import CONTROLLER_RECORD, SCHEMA as LIFECYCLE_SCHEMA

SCHEMA = "rdf-production-observation-v1"
SCHEDULER_STATUS = {
    1: "QUEUED", 2: "RUNNING", 3: "REMOVED", 4: "EXITED", 5: "HELD",
    6: "TRANSFERRING", 7: "SUSPENDED",
}
ATTRIBUTES = (
    "ClusterId ProcId JobStatus ExitCode ExitBySignal ExitSignal HoldReason "
    "HoldReasonCode RemoveReason QDate JobCurrentStartDate CompletionDate RemoteWallClockTime "
    "RemoteUserCpu RemoteSysCpu NumJobStarts MemoryUsage PeakMemoryUsage RequestCpus MaxRuntime LastRemoteHost Out Err"
).split()


def _stamp(epoch, source):
    return {"epoch": epoch, "source": source} if isinstance(epoch, (int, float)) and epoch > 0 else None


def _mtime(path):
    try:
        return _stamp(path.stat().st_mtime, "filesystem_mtime")
    except FileNotFoundError:
        return None


def _duration(first, last):
    if not first or not last or last["epoch"] < first["epoch"]:
        return None
    return {"seconds": last["epoch"] - first["epoch"],
            "sources": [first["source"], last["source"]]}


def _id(cluster, proc):
    return (str(cluster), int(proc))


def _fault(ad, stderr):
    if re.search(r"TBasket|TBranch::GetBasket|TFile::ReadBuffer|basket.*read", stderr, re.I):
        return "ROOT_READ_FAILURE"
    if re.search(r"XrdCl.*(?:timeout|expired)|Operation expired", stderr, re.I):
        return "XROOTD_TIMEOUT"
    if re.search(r"GLIBCXX_|ModuleNotFoundError|symbol lookup error|cannot open shared object file", stderr):
        return "RUNTIME_ENVIRONMENT"
    if re.search(r"segmentation (?:violation|fault)|Aborted \(core dumped\)", stderr, re.I) or ad.get("ExitBySignal"):
        return "WORKER_CRASH"
    if ad.get("JobStatus") == 5:
        return "SCHEDULER_HOLD"
    return "REASON_UNKNOWN"


class Production:
    """A query-local observation over a locator file and existing authorities."""

    def __init__(self, locator):
        self.locator = Path(locator).resolve()
        self.reads = set()
        self.issues = []
        self.observed = datetime.now(timezone.utc).timestamp()
        try:
            spec = self.json(self.locator)
            if spec is None:
                raise ValueError(f"Cannot read production locator {self.locator}")
            if spec["schema"] != "rdf-production-locator-v1":
                raise ValueError("Unsupported production locator schema")
            self.production_id = spec["production_id"]
            self.stages = spec["stages"]
            self.source = spec.get("source", {})
            self.current_release = self.path(spec.get("current_release"))
            self.launch_limits_record = self.path(spec.get("launch_limits_record"))
        except KeyError as exc:
            raise ValueError(f"Missing locator field {exc}") from exc
        for name, stage in self.stages.items():
            deps = stage.get("requires", [])
            if len(set(deps)) != len(deps) or set(deps) - self.stages.keys():
                raise ValueError(f"Invalid upstream stages for {name}")
        self.order = {}
        remaining = dict(self.stages)
        while remaining:
            eligible = [name for name, spec in remaining.items()
                        if all(dep in self.order for dep in spec.get("requires", []))]
            if not eligible:
                raise ValueError("Cycle in production stage references")
            for name in eligible:
                self.order[name] = remaining.pop(name)
        self.ads = {}
        self.schedds = {}
        self.queue_state = "NOT_QUERIED"

    def path(self, path):
        return self.locator.parent / path if path else None

    def json(self, path, reader=None):
        if path is None:
            return None
        try:
            data = reader(path) if reader else json.loads(path.read_bytes())
            self.reads.add(str(path))
            if not isinstance(data, dict):
                raise ValueError("Expected a JSON object")
            return data
        except FileNotFoundError:
            return None
        except (OSError, ValueError) as exc:
            self.issues.append({"record": str(path), "reason": str(exc)})
            return None

    def batch(self, stage):
        run_dir = self.path(stage["run_dir"])
        prepared = self.json(run_dir / "submission_manifest.json") or {}
        submitted = self.json(run_dir / "submitted.json") or {}
        if prepared and not submitted:
            journal = self.json(run_dir / "submission_journal.json") or {}
            accepted = {name: state["cluster_id"] for name, state in journal.get("batches", {}).items()
                        if state.get("state") == "accepted" and state.get("cluster_id")}
            submitted["datasets"] = [dict(row, cluster_id=accepted[row["dataset_name"]])
                                     for row in prepared["datasets"] if row["dataset_name"] in accepted]
        route = submitted.get("scheduler")
        if not route:
            journal = self.json(run_dir / "submission_journal.json") or {}
            route = journal.get("identity", {}).get("scheduler", {}).get("route")
        if route:
            self.schedds[run_dir] = route
        monitor = self.json(run_dir / "monitor_state.json") or {}
        identity = self.json(run_dir / "rdf_production.json") or {}
        return run_dir, prepared.get("datasets", []), submitted.get("datasets", []), monitor.get("datasets", {}), identity

    def ads_for(self, run_dir):
        route = self.schedds.get(run_dir, {})
        return self.ads.setdefault(route.get("schedd"), {})

    def scheduler(self, batches, supplied=None, live=False):
        if supplied:
            self.reads.add(str(supplied))
            known = {route["schedd"] for route in self.schedds.values()}
            for row in json.loads(supplied.read_bytes()):
                schedd = row.get("GlobalJobId", "").partition("#")[0]
                self.ads.setdefault(schedd if schedd in known else None, {})[
                    _id(row["ClusterId"], row["ProcId"])] = row
            self.queue_state = "CAPTURE"
        if not live:
            return
        routes = {}
        for data in batches.values():
            route = self.schedds.get(data[0])
            routes.setdefault(route["schedd"] if route else None, []).append(data)
        states = set()
        for group in routes.values():
            route = self.schedds.get(group[0][0])
            try:
                with scheduler_route(route):
                    state = self._query_scheduler(group)
                if state:
                    states.add(state)
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
                self.issues.append({"record": monitoring_command(route) if route else "condor_q", "reason": str(exc)})
                states.add("UNAVAILABLE")
        if states:
            self.queue_state = states.pop() if len(states) == 1 else "PARTIAL"

    def _query_scheduler(self, group):
        clusters = {str(row["cluster_id"]) for _, _, submitted, _, _ in group for row in submitted}
        clusters.update(str(job["cluster"]) for _, _, _, monitor, _ in group
                        for dataset in monitor.values() for job in dataset["jobs"].values())
        clusters = {cluster for cluster in clusters if cluster.isdecimal() and cluster.isascii()}
        run_paths = [data[0] / "condor_submissions" for data in group if data[2] or data[3]]
        if not (clusters or run_paths):
            return None
        terms = [f"member(ClusterId, {{{','.join(sorted(clusters, key=int))}}})"] if clusters else []
        for path in run_paths:
            pattern = "^" + re.escape(str(path)).replace(r"\/", "/") + "/"
            terms.append("regexp(" + json.dumps(pattern) + ", Err)")
        attrs = ATTRIBUTES + ["JobBatchName", "GlobalJobId"]
        ads = self.ads_for(group[0][0])
        state = "UNAVAILABLE"
        route = self.schedds.get(group[0][0])
        tools = ("condor_q", "condor_history") if route else ("condor_history", "condor_q")
        for executable in tools:
            if route and executable == "condor_history" and clusters <= {key[0] for key in ads}:
                break
            try:
                raw = condor_run([executable, "-constraint", " || ".join(terms), "-json",
                                  "-attributes", ",".join(attrs)], check=True, capture_output=True,
                                 text=True, timeout=15).stdout
                for row in json.loads(raw or "[]"):
                    if route and row.get("GlobalJobId", "").partition("#")[0] != route["schedd"]:
                        raise ValueError("Condor returned a ClassAd from a different schedd")
                    ads[_id(row["ClusterId"], row["ProcId"])] = row
                if executable == "condor_q":
                    state = "LIVE"
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                self.issues.append({"record": monitoring_command(route) if route else executable,
                                    "reason": str(exc)})
        return state

    def lookup_partition(self, stage, scheduler_id):
        cluster, proc = scheduler_id.split(".")
        key = _id(cluster, proc)
        _, _, submitted, monitor, _ = self.batch(self.stages[stage])
        for sample, dataset in monitor.items():
            for slot, attempt in dataset["jobs"].items():
                if key == _id(attempt["cluster"], attempt["proc"]):
                    return sample, slot
        for dataset in submitted:
            if any(key == _id(dataset["cluster_id"], job["job_index"]) for job in dataset["jobs"]):
                return dataset["dataset_name"], str(proc)
        raise ValueError(f"No original or currently tracked logical slot for scheduler job {scheduler_id}")

    def _receipt(self, spec, upstream):
        path = self.path(spec.get("record"))
        kind = spec["kind"]
        record = self.json(path, load_verified_output_index if kind == "batch" else None)
        if record is None:
            return None, None
        if kind == "merge":
            index_stage = spec["index_stage"]
            expected = upstream[index_stage].get("product_id")
            unsigned = {k: v for k, v in record.items() if k != "receipt_id"}
            if (not expected or record.get("schema") != "rdf-verified-merge-v1"
                    or record.get("index_id") != expected
                    or record.get("receipt_id") != content_digest(unsigned)):
                self.issues.append({"record": str(path), "reason": "Merge receipt or upstream identity differs"})
                return None, None
        if kind == "publication" and (not record.get("schema") or not record.get("corrections")):
            self.issues.append({"record": str(path), "reason": "Incomplete release index"})
            return None, None
        completed = None
        if kind == "batch":
            directory = self.path(spec["run_dir"])
            execution = self.json(directory / "execution_identity.json")
            if execution and execution.get("execution_id") != record["execution_id"]:
                self.issues.append({"record": str(path), "reason": "Index belongs to a different execution"})
                return None, None
            controller = self.json(self.path(spec["run_dir"]) / "published_output_index.json") or {}
            if controller.get("index_id") == record["index_id"] and controller.get("path") == str(path):
                completed = controller.get("accepted_at_epoch")
        stamp = _stamp(completed, "explicit_event") or _mtime(path)
        return record, stamp

    def attempt(self, key, retries=None, *, run_dir):
        ad = self.ads_for(run_dir).get(key, {})
        return {"cluster": key[0], "proc": key[1], "retry": retries,
                "scheduler_state": SCHEDULER_STATUS.get(ad.get("JobStatus"), "UNOBSERVED"),
                "exit_code": ad.get("ExitCode"), "exit_signal": ad.get("ExitSignal"),
                "hold_reason": ad.get("HoldReason"),
                "hold_reason_source": "condor_classad" if ad.get("HoldReason") else None, "hold_reason_code": ad.get("HoldReasonCode"), "remove_reason": ad.get("RemoveReason"),
                "submitted": _stamp(ad.get("QDate"), "condor_qdate"),
                "started": _stamp(ad.get("JobCurrentStartDate"), "condor_current_start"),
                "exited": _stamp(ad.get("CompletionDate"), "condor_completion"),
                "scheduler_worker_wall_seconds": ad.get("RemoteWallClockTime"),
                "starts": ad.get("NumJobStarts"),
                "memory_peak_reported": ad.get("PeakMemoryUsage"),
                "memory_scheduler_mib": ad.get("MemoryUsage"),
                "requested_cpus": ad.get("RequestCpus"),
                "requested_runtime_seconds": ad.get("MaxRuntime"),
                "worker_host": ad.get("LastRemoteHost"),
                "worker_cpu_seconds": sum(ad[k] for k in ("RemoteUserCpu", "RemoteSysCpu") if k in ad)
                if "RemoteUserCpu" in ad or "RemoteSysCpu" in ad else None}

    def _batch_summary(self, data, record):
        run_dir, prepared, submitted, monitor, identity = data
        relevant = {_id(row["cluster_id"], job["job_index"])
                    for row in submitted for job in row["jobs"]}
        relevant.update(_id(job["cluster"], job["proc"])
                        for dataset in monitor.values() for job in dataset["jobs"].values())
        ads = self.ads_for(run_dir)
        relevant.update(key for key, ad in ads.items()
                        if Path(ad.get("Err") or ".").is_relative_to(run_dir / "condor_submissions"))
        counts = Counter()
        current = {(sample, slot): job for sample, dataset in monitor.items()
                   for slot, job in dataset["jobs"].items()}
        for row in submitted:
            for job in row["jobs"]:
                index = job["job_index"]
                current.setdefault((row["dataset_name"], str(index)), {
                    "status": "submitted", "cluster": row["cluster_id"], "proc": index,
                })
        for job in current.values():
            state = job["status"]
            key = _id(job["cluster"], job["proc"])
            ad = ads.get(key, {})
            scheduler = SCHEDULER_STATUS.get(ad.get("JobStatus"))
            if state in {"done", "perm_fail"}:
                status = {"done": "VERIFIED", "perm_fail": "FAILED"}[state]
            elif state == "retry_deferred":
                status = "RETRY_DEFERRED"
            elif scheduler == "EXITED" and ad.get("ExitCode") == 0:
                status = "WORKER_COMPLETE"
            elif scheduler in {"HELD", "REMOVED", "EXITED"}:
                status = "RECOVERY_PENDING"
            elif state == "resubmitting":
                status = "RETRYING"
            elif scheduler:
                status = scheduler
            else:
                status = "RUNNING_RECORDED" if state == "running" else "UNOBSERVED"
            counts[status] += 1
            if job.get("retries", 0) and state not in {"done", "perm_fail"}:
                counts["RETRY_ATTEMPTS_ACTIVE"] += 1
        attempts = [self.attempt(key, run_dir=run_dir) for key in sorted(relevant)]
        expected = sum(row["job_count"] for row in prepared or submitted) if prepared or submitted else None
        if record:
            expected = sum(len(row["originals"]) for row in record["datasets"].values())
        accepted = sum(len(row["jobs"]) for row in record["datasets"].values()) if record else 0
        retries = sum(job.get("retries", 0) > 0 for dataset in monitor.values()
                      for job in dataset["jobs"].values())
        return {"run_dir": str(run_dir), "spec_id": identity.get("spec_id"),
                "scheduler": self.schedds.get(run_dir),
                "monitoring_command": monitoring_command(self.schedds[run_dir]) if run_dir in self.schedds else None,
                "expected_original_partitions": expected, "accepted_leaves": accepted,
                "current_leaf_slots": len(current) or None,
                "monitor_verified_leaves": counts["VERIFIED"], "partition_states": dict(counts),
                "submission_admission": {row["dataset_name"]: row["admission"] for row in submitted
                                         if "admission" in row},
                "current_slots_with_retry": retries, "attempts": attempts}

    def workflow_metadata(self, spec):
        root = self.path(spec.get("snakemake_state"))
        paths = (([spec["record"]] if spec.get("record") else []) + spec.get("outputs", []))
        targets = spec.get("snakemake_targets")
        if root is None or not (targets or paths) or not root.is_dir():
            return None
        limit = (os.pathconf(root, "PC_NAME_MAX") if os.name == "posix" else 255) - 1
        limit = limit if limit > 0 else 254

        def read_target(tokens):
            for token in tokens:
                enc = urlsafe_b64encode(token.encode()).decode()
                parts = [enc[i:i + limit] for i in range(0, len(enc), limit)]
                key = Path(*("@" + part for part in parts[:-1]), parts[-1])
                done = self.json(root / "metadata" / key) or {}
                marker = root / "incomplete" / key
                incomplete = self.json(marker) is not None
                if done or incomplete:
                    return (token, done, incomplete,
                            _mtime(marker) if incomplete else _stamp(done.get("starttime"), "snakemake_recorded_start"),
                            None if incomplete else _stamp(done.get("endtime"), "snakemake_output_mtime"))
            return None

        candidates = [[token] for token in targets] if targets else [
            [str(self.path(path)), os.path.relpath(self.path(path), root.parent)] for path in paths
        ]
        records = [record for tokens in candidates if (record := read_target(tokens))]
        if not records:
            return None
        incomplete = [token for token, _, marker, _, _ in records if marker]
        starts = [start for _, _, _, start, _ in records if start]
        ends = [end for _, _, _, _, end in records if end]
        rules = sorted({done["rule"] for _, done, _, _, _ in records if done.get("rule")})
        return {"rule": rules[0] if len(rules) == 1 else None,
                "inputs": sorted({path for _, done, _, _, _ in records for path in done.get("input") or []}),
                "recorded_outputs": [token for token, _, _, _, _ in records],
                "incomplete_outputs": incomplete,
                "incomplete_marker": bool(incomplete),
                "recorded_start": min(starts, key=lambda value: value["epoch"]) if starts else None,
                "recorded_end": max(ends, key=lambda value: value["epoch"]) if len(ends) == len(candidates) else None}

    def stage_events(self, spec, name, batch):
        invocation = self.json(self.path(spec.get("lifecycle_record"))) or {}
        if invocation and (invocation.get("schema") != LIFECYCLE_SCHEMA
                           or invocation.get("stage") != spec.get("lifecycle_stage", name)):
            self.issues.append({"record": str(self.path(spec["lifecycle_record"])),
                                "reason": "Lifecycle receipt belongs to another stage"})
            invocation = {}
        controller = self.json(batch[0] / CONTROLLER_RECORD) if batch else None
        controller = controller or {}
        if controller and (controller.get("schema") != LIFECYCLE_SCHEMA
                           or not batch[4].get("spec_id")
                           or controller.get("spec_id") != batch[4]["spec_id"]):
            self.issues.append({"record": str(batch[0] / CONTROLLER_RECORD),
                                "reason": "Lifecycle record belongs to another controller execution"})
            controller = {}
        return [*controller.get("events", []), *invocation.get("events", [])], invocation.get("runtime")

    def view(self, *, live=False, supplied=None):
        batches = {name: self.batch(spec) for name, spec in self.order.items() if spec["kind"] == "batch"}
        self.scheduler(batches, supplied, live)
        result = {}
        for name, spec in self.order.items():
            deps = spec.get("requires", [])
            workflow = self.workflow_metadata(spec)
            incomplete = [dep for dep in deps if result[dep]["status"] not in {"ACCEPTED", "PUBLISHED"}]
            record, stamp = self._receipt(spec, result)
            kind = spec["kind"]
            events, recorded_runtime = self.stage_events(spec, name, batches.get(name))
            event_by_kind = {event["kind"]: event for event in events}
            product_id = next((record[key] for key in ("index_id", "receipt_id", "release_id", "product_id")
                               if record and key in record and (key != "index_id" or kind == "batch")), None)
            # A marker is reported separately from a digest-checked index or receipt.
            markers = [self.path(path) for path in spec.get("outputs", [])]
            present = [path for path in markers if path.is_file()]
            if markers and len(markers) == len(present):
                times = [stamped for path in present if (stamped := _mtime(path))]
                if len(times) == len(markers):
                    stamp = max(times, key=lambda value: value["epoch"])
            batch = self._batch_summary(batches[name], record) if name in batches else {}
            counts = batch.get("partition_states", {})
            status, reason = "READY", "REASON_UNKNOWN"
            if record is not None and kind == "batch" and any(
                row.get("failures") for row in record["datasets"].values()
            ):
                status, reason = "BLOCKED", "PARTIAL_PRODUCT_INDEX"
            elif record is not None and kind in {"batch", "merge", "publication"} and not incomplete:
                status, reason = ("PUBLISHED" if kind == "publication" else "ACCEPTED"), "RECEIPT_PRESENT"
            elif incomplete:
                status, reason = "BLOCKED", "UPSTREAM_INCOMPLETE"
            elif "RUNTIME_REJECTED" in event_by_kind:
                status, reason = "FAILED", "RUNTIME_PREFLIGHT_REJECTED"
            elif "LAUNCH_FAILED" in event_by_kind or event_by_kind.get("EXITED", {}).get("exit_code", 0) != 0:
                status, reason = "FAILED", "STAGE_LAUNCH_OR_EXECUTION_FAILED"
            elif workflow and workflow["incomplete_marker"] and kind != "batch":
                status, reason = "INCOMPLETE", "SNAKEMAKE_INCOMPLETE_MARKER"
            elif counts.get("FAILED"):
                status, reason = "FAILED", "CONTROLLER_PERMANENT_FAILURE"
            elif counts.get("RETRY_DEFERRED"):
                status, reason = "RETRYING", "WAITING_QUEUE_ADMISSION"
            elif counts.get("RECOVERY_PENDING") and not (counts.get("RETRYING") or counts.get("RETRY_ATTEMPTS_ACTIVE")):
                status, reason = "BLOCKED", "ATTEMPT_AWAITING_CONTROLLER_DECISION"
            elif counts.get("RETRYING") or counts.get("RETRY_ATTEMPTS_ACTIVE"):
                status, reason = "RETRYING", "CONTROLLER_OR_SCHEDULER_RECOVERY_EVIDENCE"
            elif counts.get("RUNNING"):
                status, reason = "RUNNING", "CURRENT_ATTEMPT_RUNNING"
            elif counts.get("RUNNING_RECORDED"):
                status, reason = "RUNNING_RECORDED", "CONTROLLER_LAST_REPORTED_RUNNING"
            elif counts.get("QUEUED"):
                status, reason = "QUEUED", "CONDOR_IDLE"
            elif counts.get("VERIFIED") or counts.get("WORKER_COMPLETE"):
                status, reason = "VERIFYING", "AWAITING_COMPLETE_PRODUCT_INDEX"
            elif stamp:
                status, reason = ("ACCEPTED", "ANALYSIS_RECEIPT_RECORDED") if record is not None else (
                    "WORKER_COMPLETE", "WORKFLOW_OUTPUTS_PRESENT")
                # Where the workflow's downstream rule consumes the outputs directly,
                # their presence is its re-entry gate, without a product authentication claim.
                if record is None and spec.get("outputs_are_gate"):
                    status, reason = "ACCEPTED", "WORKFLOW_FILE_GATE"
            elif batch.get("attempts"):
                status, reason = "SUBMITTED", "REASON_UNKNOWN"
            elif kind == "publication":
                status, reason = "PUBLICATION_READY", "DECLARED_GATES_PRESENT"
            timestamps = {"accepted": stamp if status in {"ACCEPTED", "PUBLISHED"} else None}
            if workflow:
                timestamps.update(stage_started=workflow["recorded_start"],
                                  stage_finished=workflow["recorded_end"])
            perf = self.json(self.path(spec.get("performance"))) or {}
            if perf.get("product_id") == product_id and product_id:
                for field, key in (("stage_started", "start_time"), ("stage_finished", "end_time")):
                    if perf.get(key):
                        timestamps[field] = _stamp(datetime.fromisoformat(perf[key]).timestamp(), "explicit_event")
            # An older accepted receipt can coexist with a later rerun attempt.
            # Expose each as evidence without attributing the new timing to it.
            matching_invocation = (
                timestamps["accepted"] is None or "LAUNCHED" not in event_by_kind
                or event_by_kind["LAUNCHED"]["epoch"] <= timestamps["accepted"]["epoch"]
            )
            for transition, label in (
                ("RUNNABLE", "runnable"), ("LAUNCHED", "launcher_started"),
                ("PREPARED", "prepared"), ("SUBMISSION_RECORDED", "submission_recorded"),
                ("STARTED", "stage_started"), ("EXITED", "stage_finished"),
            ):
                if transition in event_by_kind and (matching_invocation
                    or transition in {"PREPARED", "SUBMISSION_RECORDED"}):
                    timestamps[label] = _stamp(event_by_kind[transition]["epoch"], "explicit_event")
            if product_id and kind == "batch" and events:
                cache = self.json(batches[name][0] / "output_validation.json") or {}
                verified = []
                if record:
                    for sample, dataset in record.get("datasets", {}).items():
                        for slot, leaf in dataset["jobs"].items():
                            match = cache.get("jobs", {}).get(json.dumps([sample, slot]), {})
                            contract = match.get("contract", {})
                            attempt = [contract.get(key) for key in ("cluster", "proc", "retries")]
                            if attempt == leaf["attempt"] and match.get("files") == leaf["signatures"]:
                                stamp = _stamp(match.get("verified_at_epoch"), "explicit_event")
                                if stamp:
                                    verified.append(stamp)
                if verified:
                    timestamps["last_product_verification_observed"] = max(verified, key=lambda e: e["epoch"])
            all_attempts = batch.get("attempts", [])
            submitted = [row["submitted"] for row in all_attempts if row["submitted"]]
            timestamps["submitted"] = min(submitted, key=lambda event: event["epoch"]) if submitted else None
            started = [row["started"] for row in all_attempts if row["started"]]
            timestamps["started"] = min(started, key=lambda event: event["epoch"]) if started else None
            exits = [row["exited"] for row in all_attempts if row["exited"]]
            timestamps["last_observed_exit"] = max(exits, key=lambda event: event["epoch"]) if exits else None
            accepted_upstream = [result[dep]["timestamps"]["accepted"] for dep in deps]
            ready = (max(accepted_upstream, key=lambda event: event["epoch"])
                     if deps and all(accepted_upstream) else None)
            timestamps["last_required_acceptance"] = ready
            runtime = recorded_runtime or self.json(self.path(spec.get("runtime_record")))
            result[name] = {"stage_id": f"{self.production_id}/{name}", "rule": spec.get("rule"),
                            "kind": kind, "status": status, "reason": reason, "requires": deps,
                            "missing_dependencies": incomplete, "record": str(self.path(spec["record"]))
                            if spec.get("record") else None, "product_id": product_id,
                            "outputs_expected": len(markers), "outputs_present": len(present),
                            "timestamps": timestamps, "snakemake": workflow, "runtime": runtime, "events": events, **batch}
        return result

    def concurrency_view(self, stages):
        ready = []
        active = []
        launched = []
        for name, stage in stages.items():
            counts = stage.get("partition_states", {})
            if stage["status"] == "READY":
                ready.append(name)
            if counts.get("RUNNING") or counts.get("QUEUED") or counts.get("TRANSFERRING"):
                active.append(name)
            kinds = {row["kind"] for row in stage.get("events", [])}
            if ("LAUNCHED" in kinds
                    and not kinds.intersection({"EXITED", "RUNTIME_REJECTED", "LAUNCH_FAILED"})):
                launched.append(name)
        return {"runnable_from_locator": ready, "condor_active_from_classads": active,
                "rule_launched_end_unobserved": launched,
                "limits": self.json(self.launch_limits_record),
                "local_launcher_occupancy": None}

    def envelope(self, **fields):
        return {"schema": SCHEMA, "production_id": self.production_id,
                "observed_epoch": self.observed, "scheduler_observation": self.queue_state,
                "issues": self.issues, "records_read": sorted(self.reads), **fields}

    def release(self):
        record = self.json(self.current_release)
        return {"path": str(self.current_release), "index": record} if self.current_release else None


def descendants(stages, root):
    reached = {root}
    for name, stage in stages.items():
        if reached.intersection(stage["requires"]):
            reached.add(name)
    return [name for name, stage in stages.items()
            if name != root and name in reached and stage["status"] == "BLOCKED"]


def blocking_stages(stages, stage_name):
    unresolved = {}
    pending = list(stages[stage_name]["missing_dependencies"])
    while pending:
        name = pending.pop()
        if name in unresolved:
            continue
        stage = stages[name]
        unresolved[name] = {key: stage[key] for key in ("status", "reason", "missing_dependencies")}
        pending.extend(stage["missing_dependencies"])
    return unresolved


def timing(stages, now):
    result = {}
    for name, stage in stages.items():
        stamps = stage["timestamps"]
        ready = stamps.get("runnable") or stamps["last_required_acceptance"]
        submit = stamps["submitted"]
        attempts = stage.get("attempts", [])
        queue = [_duration(ad["submitted"], ad["started"]) for ad in attempts if ad["starts"] in (None, 1)]
        queue = [d["seconds"] for d in queue if d]
        worker = [ad["scheduler_worker_wall_seconds"] for ad in attempts
                  if ad["scheduler_worker_wall_seconds"] is not None and ad["exited"]]
        result[name] = {"ready_to_submit": _duration(ready, submit),
                        "runnable_to_launch": _duration(stamps.get("runnable"), stamps.get("launcher_started")),
                        "launch_to_submit": _duration(stamps.get("launcher_started"), submit),
                        "dataset_admission_wait_seconds": {
                            sample: info["wait_seconds"] for sample, info in stage.get("submission_admission", {}).items()
                        },
                        "last_verification_to_accept": _duration(stamps.get("last_product_verification_observed"),
                                                                 stamps["accepted"]),
                        "ready_wait_at_observation": _duration(ready, _stamp(now, "observation"))
                        if stage["status"] in {"READY", "PUBLICATION_READY"} else None,
                        "queue_median_seconds": statistics.median(queue) if queue else None,
                        "queue_attempts_observed": len(queue),
                        "worker_median_seconds": statistics.median(worker) if worker else None,
                        "worker_attempts_observed": len(worker),
                        "failed_attempt_cpu_seconds": sum(ad["worker_cpu_seconds"] for ad in attempts
                                                          if ad["worker_cpu_seconds"] is not None
                                                          and (ad["exit_signal"] or ad["exit_code"] not in (0, None))),
                        "last_observed_exit_to_accept": _duration(stamps["last_observed_exit"], stamps["accepted"]),
                        "upstream_acceptance_to_completion": _duration(ready, stamps["accepted"]),
                        "upstream_acceptance_to_rule_start": _duration(ready, stamps.get("stage_started")),
                        "measured_stage_execution": _duration(stamps.get("stage_started"), stamps.get("stage_finished"))}
    return result


def partition_view(production, stage_name, sample, slot, *, live=False, supplied=None):
    spec = production.stages[stage_name]
    if spec["kind"] != "batch":
        raise ValueError(f"{stage_name} is not a partitioned batch")
    batch = production.batch(spec)
    production.scheduler({stage_name: batch}, supplied, live)
    run_dir, prepared, submitted, monitor, _ = batch
    plan_row = next((row for row in submitted + prepared if row["dataset_name"] == sample), {})
    job = next((j for j in plan_row.get("jobs", []) if str(j["job_index"]) == slot), None)
    index, _ = production._receipt(spec, {})
    accepted = (index or {}).get("datasets", {}).get(sample, {})
    originals = accepted.get("originals", {})
    root = next((path for path, row in originals.items()
                 if job and row["global_index"] == job["global_index"]), None)
    state = monitor.get(sample, {})
    current = state.get("jobs", {})
    selected = current.get(slot)
    # Without an index the staged original config identifies the parent output.
    original_partition = originals[root]["partition"] if root else None
    if root is None and job and job.get("job_dir"):
        path = Path(job["job_dir"])
        if path.is_relative_to(run_dir / "condor_submissions"):
            try:
                config_file = job_config_path(path)
                config, _ = _read_config(config_file)
                production.reads.add(str(config_file))
                root = _output_path(config, "meta")
                original_partition = _partition(config)
            except (OSError, ValueError):
                pass
    leaf_record = accepted.get("jobs", {}).get(slot) or accepted.get("failures", {}).get(slot)
    if root is None and selected and originals:
        try:
            root, _ = _output_lineage(selected["meta"], originals)
            original_partition = originals[root]["partition"]
        except ValueError:
            pass
    if root is None and leaf_record:
        root = leaf_record["original"]
        original_partition = originals[root]["partition"]
    if not (selected or job or root):
        raise ValueError(f"No partition evidence for {stage_name}/{sample}/{slot}")
    parent_job = next((j for j in plan_row.get("jobs", [])
                       if root and originals.get(root, {}).get("global_index") == j["global_index"]), job)
    attempts = {}
    logs = run_dir / "condor_submissions" / sample / "condor_logs"

    def add_attempt(key, retry, logical_slot):
        entry = production.attempt(key, retry, run_dir=run_dir)
        entry["logical_slot"] = logical_slot
        ad = production.ads_for(run_dir).get(key, {})
        observed_path = Path(ad.get("Err") or ".")
        path = (observed_path if observed_path.parent == logs else logs / f"log_{key[0]}_{key[1]}.stderr")
        # Inspect bounded tails only for the selected lineage and only when useful.
        stderr = ""
        if entry["exit_code"] != 0 or entry["scheduler_state"] == "HELD" or entry["exit_signal"]:
            try:
                with path.open("rb") as stream:
                    stream.seek(max(0, path.stat().st_size - 16384))
                    stderr = stream.read(16384).decode(errors="replace")
                production.reads.add(str(path))
            except OSError:
                pass
        entry["fault"] = (_fault(ad, stderr) if entry["exit_code"] != 0 else None)
        entry["source_files_in_diagnostics"] = sorted(set(re.findall(r"/store/[^\s\"']+?\.root", stderr)))
        entry["stderr"] = str(path) if path.is_file() else None
        if not entry["hold_reason"] and entry["exit_code"] not in (0, None):
            log = logs / f"log_{key[0]}.log"
            try:
                with log.open("rb") as stream:
                    stream.seek(max(0, log.stat().st_size - 2097152))
                    fragment = stream.read(2097152).decode(errors="replace")
                production.reads.add(str(log))
                prefix = f"012 ({int(key[0]):03d}.{key[1]:03d}."
                lines = fragment.splitlines()
                holds = [i for i, line in enumerate(lines[:-2]) if line.startswith(prefix)]
                if holds:
                    i = holds[-1]
                    entry.update(hold_reason=lines[i + 1].strip(), hold_reason_source="condor_event_log")
                    fields = lines[i + 2].split()
                    if (len(fields) == 4 and fields[::2] == ["Code", "Subcode"]
                            and fields[1].isdigit() and fields[3].isdigit()):
                        entry.update(hold_reason_code=int(fields[1]), hold_reason_subcode=int(fields[3]))
            except OSError:
                pass
        entry["diagnostic_excerpt"] = [line[:500] for line in stderr.splitlines()
                                       if _fault(ad, line) in {
                                           "ROOT_READ_FAILURE", "XROOTD_TIMEOUT", "WORKER_CRASH", "RUNTIME_ENVIRONMENT"
                                       }][:8]
        attempts[key] = entry

    if parent_job and plan_row.get("cluster_id") is not None:
        add_attempt(_id(plan_row["cluster_id"], parent_job["job_index"]), 0, str(parent_job["job_index"]))

    def split_path(path):
        try:
            _, branches = _output_lineage(path, {root}) if root and path else (None, ())
            return list(branches)
        except ValueError:
            return None

    leaves = []
    for leaf_slot, row in {**accepted.get("jobs", {}), **accepted.get("failures", {})}.items():
        if row["original"] != root:
            continue
        cluster, proc, retry = row["attempt"]
        key = _id(cluster, proc)
        add_attempt(key, retry, leaf_slot)
        partition = row["partition"]
        leaf = {"slot": leaf_slot, "attempt": list(key), "partition": partition,
                "accepted": leaf_slot in accepted.get("jobs", {}), "split_path": split_path(row["outputs"]["meta"]),
                "config_sha256": row.get("config_sha256")}
        returned = logs / f"returned_{cluster}_{proc}_submit_config.yaml"
        if retry and returned.is_file():
            try:
                config, _ = _read_config(returned)
                production.reads.add(str(returned))
                leaf["returned_partition_matches"] = _partition(config) == partition
            except (OSError, ValueError) as exc:
                production.issues.append({"record": str(returned), "reason": str(exc)})
        leaves.append(leaf)

    tracked = []
    for leaf_slot, row in current.items():
        branch = split_path(row.get("meta"))
        if leaf_slot == slot or (root and branch is not None):
            key = _id(row["cluster"], row["proc"])
            if key not in attempts:
                add_attempt(key, row.get("retries", 0), leaf_slot)
            tracked.append({"slot": leaf_slot, "attempt": list(key), "controller_state": row["status"],
                            "split_path": branch, "retry": row.get("retries", 0)})
    # Older replaced scheduler attempts are still discoverable through the
    # controller's retry stderr naming convention. Do not use ProcId as a slot.
    if parent_job:
        parent_slot = str(parent_job["job_index"])
        for key, ad in production.ads.items():
            path = Path(ad.get("Err") or ".")
            name = re.fullmatch(r"resub_(\d+)_retry(\d+)(?:_part[01])?_\d+_\d+\.stderr", path.name)
            if (key not in attempts and path.parent == logs and name and name[1] == parent_slot
                    and int(name[2]) == 1):
                add_attempt(key, int(name[2]), parent_slot)
    complete = bool(leaves and all(row["accepted"] for row in leaves))
    if complete:
        recovery = "RECOVERED_SPLIT" if len(leaves) > 1 else "ACCEPTED"
    elif any(row["controller_state"] == "perm_fail" for row in tracked):
        recovery = "CONTROLLER_PERMANENT_FAILURE"
    elif any(row["retry"] for row in tracked):
        recovery = "REPLACEMENT_OBSERVED"
    else:
        recovery = "REASON_UNKNOWN"
    route = production.schedds.get(run_dir)
    return production.envelope(stage=stage_name, sample=sample, requested_slot=slot,
                               scheduler=route, monitoring_command=monitoring_command(route) if route else None,
                               original_slot=str(parent_job["job_index"]) if parent_job else None,
                               logical_product=root, original_partition=original_partition, recovery=recovery,
                               source_manifest=str(production.path(spec["source_manifest"]))
                               if spec.get("source_manifest") else None,
                               coverage="VERIFIED_EXACT_TILING" if complete else "NOT_VERIFIED",
                               attempts=list(attempts.values()), tracked_slots=tracked, accepted_leaves=leaves)


def source_view(production, *, sample=None, file=None):
    references = production.source
    record = production.json(production.path(references.get("admission")))
    if record is None:
        raise ValueError("No source admission record was found")
    identity = record.get("source_id")
    digest_matches = None
    if references.get("digest_fields"):
        unsigned = {key: record[key] for key in references["digest_fields"]}
        digest_matches = hashlib.sha256(json.dumps(unsigned, separators=(",", ":"),
                                                  sort_keys=True).encode()).hexdigest() == identity
    if digest_matches is False:
        raise ValueError("Source admission receipt does not match its scientific digest")
    availability = production.json(production.path(references.get("availability"))) or {}
    probes = availability.get("files", {})
    catalogue_path = production.path(references.get("catalogue"))
    catalogue = {}
    if catalogue_path and catalogue_path.is_file():
        raw = json.loads(catalogue_path.read_bytes())
        production.reads.add(str(catalogue_path))
        if isinstance(raw, list):
            catalogue = {lfn: entry for row in raw for lfn, entry in row.get("matches", {}).items()}
        else:
            catalogue = raw.get("files", {})
    samples = []
    matches = []
    for name, row in record["samples"].items():
        if sample and sample != name:
            continue
        counts = {key: len(row[key]) for key in ("expected", "accepted", "quarantined", "invalidated")}
        samples.append({"sample": name, "dataset": row.get("dataset"), "group": row.get("group"),
                        "analysis_policy": row.get("status"), **counts,
                        "quarantined_files": row["quarantined"]})
        if file and file in row["expected"]:
            state = next((key for key in ("accepted", "quarantined", "invalidated") if file in row[key]), None)
            matches.append({"sample": name, "catalogue_expected": True, "manifest_membership": state,
                            "admitted": state == "accepted", "accessibility_and_replica_evidence": probes.get(file)})
    totals = {key: sum(row[key] for row in samples) for key in ("expected", "accepted", "quarantined", "invalidated")}
    return production.envelope(source_id=identity, source_digest_matches=digest_matches,
                               worker_manifest_sha256=record.get("worker_manifest_sha256"),
                               samples=samples, totals=totals, file=file, matches=matches,
                               availability_policy=availability.get("policy"),
                               probe_count=len(probes),
                               complete_samples=sum(row["analysis_policy"] == "COMPLETE" for row in samples),
                               invalid_samples=sum(row["analysis_policy"] == "INVALID" for row in samples),
                               with_advertised_replicas=sum(bool(row.get("rucio", {}).get("rses"))
                                                            for row in probes.values()),
                               readable_probed_files=sum(any(a.get("ok", False) for a in row.get("attempts", []))
                                                         for row in probes.values()),
                               catalogue_authority=references.get("catalogue"),
                               catalogue_probed_entries=len(catalogue),
                               catalogue_valid_entries=sum(row.get("is_file_valid") == 1 for row in catalogue.values()),
                               catalogue_entry=catalogue.get(file) if file else None)
