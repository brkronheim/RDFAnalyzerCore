"""Operational observations emitted at the stage that owns each transition."""

import json
from pathlib import Path
import subprocess
import sys
import warnings
from time import time
from uuid import uuid4

from run_bundle import find_bundle, write_json

SCHEMA = "rdf-stage-lifecycle-v1"
CONTROLLER_RECORD = "controller_lifecycle.json"


def event(kind, authority, *, epoch=None, **fields):
    return {"kind": kind, "epoch": time() if epoch is None else epoch, "authority": authority, **fields}


def controller_transition(run_dir, spec_id, kind, **fields):
    """Keep the first observation of each transition under the existing run lock."""
    path = Path(run_dir) / CONTROLLER_RECORD
    try:
        previous = json.loads(path.read_text()) if path.is_file() else {}
        if previous and (previous.get("schema") != SCHEMA or previous.get("spec_id") != spec_id):
            raise ValueError("unrelated lifecycle record")
        events = previous.get("events", [])
        if not any(row["kind"] == kind and all(row.get(k) == v for k, v in fields.items()) for row in events):
            write_json(path, {"schema": SCHEMA, "spec_id": spec_id,
                              "events": [*events, event(kind, "rdf_controller", **fields)]})
    except (OSError, ValueError) as exc:
        # A telemetry write cannot turn a successfully submitted or accepted batch
        # into a failure that the workflow would retry.
        warnings.warn(f"could not record lifecycle transition in {path}: {exc}", RuntimeWarning)


def run_checked_stage(stage, path, command, *, runtime_options, runnable_at=None):
    """Run a future workflow stage in its selected runtime and record its result.

    Successful process exit is separate from acceptance of the scientific
    product; only the existing rule output or receipt can establish the latter.
    """
    from .runtime_observation import runtime_report

    path = Path(path).resolve()
    if find_bundle(path):
        raise ValueError("stage lifecycle record must be outside sealed bundles")
    if not command:
        raise ValueError("stage-run requires a command after --")
    if path.exists():
        previous = json.loads(path.read_bytes())
        if previous.get("schema") != SCHEMA or previous.get("stage") != stage:
            raise ValueError(f"stage-run cannot overwrite an unrelated record: {path}")
    now = time()
    events = []
    if runnable_at is not None:
        if not 0 < runnable_at <= now:
            raise ValueError("runnable timestamp must be a positive, non-future epoch")
        events.append(event("RUNNABLE", "workflow_dispatcher", epoch=runnable_at))
    events.append(event("LAUNCHED", "workflow_rule", epoch=now))
    record = {"schema": SCHEMA, "stage": stage, "invocation_id": uuid4().hex, "events": events}
    write_json(path, record)
    runtime = runtime_report(stage, **runtime_options)
    record["runtime"] = runtime
    if runtime["errors"]:
        events.append(event("RUNTIME_REJECTED", "stage_preflight"))
        write_json(path, record)
        print("; ".join(runtime["errors"]), file=sys.stderr)
        return 1
    events.append(event("STARTED", "stage_launcher"))
    write_json(path, record)
    try:
        exit_code = subprocess.run(command, check=False).returncode
    except OSError as exc:
        events.append(event("LAUNCH_FAILED", "stage_launcher", detail=str(exc)))
        write_json(path, record)
        raise
    events.append(event("EXITED", "stage_launcher", exit_code=exit_code))
    try:
        write_json(path, record)
    except OSError as exc:
        warnings.warn(f"could not record child exit in {path}: {exc}", RuntimeWarning)
    return exit_code if exit_code >= 0 else 128 - exit_code
