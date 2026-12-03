"""Serialize optional queue admission across cooperating controller processes."""

from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import pwd
import subprocess

from .condor_site import condor_run
from time import monotonic, sleep


class AdmissionDeferred(RuntimeError):
    """Current queue capacity cannot accept a nonblocking recovery batch."""


def _outstanding(owner):
    query = condor_run(
        ["condor_q", "-constraint", f"Owner =?= {json.dumps(owner)}", "-json",
         "-attributes", "ClusterId,ProcId,JobStatus"],
        check=True, capture_output=True, text=True, timeout=30,
    )
    ads = json.loads(query.stdout.strip() or "[]")
    if not isinstance(ads, list):
        raise ValueError("Unexpected Condor queue data while checking admission")
    return (sum(row.get("JobStatus") not in {3, 4} for row in ads),
            sum(row.get("JobStatus") == 5 for row in ads))


def configured_limit():
    raw = os.environ.get("RDF_CONDOR_MAX_OUTSTANDING")
    return int(raw) if raw else None


@contextmanager
def submission_admission(jobs, *, owner=None, wait=True):
    """Gate one submit transaction using live schedd state under a shared lock."""
    raw_limit = os.environ.get("RDF_CONDOR_MAX_OUTSTANDING")
    lock_path = os.environ.get("RDF_CONDOR_LAUNCH_LOCK")
    if raw_limit is None and lock_path is None:
        yield
        return
    if not raw_limit or not lock_path or not Path(lock_path).is_absolute():
        raise ValueError("Queue admission requires RDF_CONDOR_MAX_OUTSTANDING and an absolute RDF_CONDOR_LAUNCH_LOCK")
    limit = int(raw_limit)
    max_wait = int(os.environ.get("RDF_CONDOR_ADMISSION_TIMEOUT", "3600"))
    if max_wait < 1 or not 0 < jobs <= limit:
        raise ValueError(f"Condor batch of {jobs} cannot enter queue cap {limit} with timeout {max_wait}s")
    owner = owner or pwd.getpwuid(os.getuid()).pw_name
    started = monotonic()
    until = started + max_wait
    with Path(lock_path).open("a") as lock:
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                try:
                    outstanding, held = _outstanding(owner)
                    if wait and held + jobs > limit:
                        raise RuntimeError(f"Condor admission blocked by {held} held jobs under queue cap {limit}")
                    if outstanding + jobs <= limit:
                        yield {"outstanding_limit": limit, "outstanding_at_launch": outstanding,
                               "wait_seconds": monotonic() - started}
                        return
                finally:
                    fcntl.flock(lock, fcntl.LOCK_UN)
            if not wait:
                raise AdmissionDeferred(f"No current admission for {jobs} jobs under Condor queue cap {limit}")
            remaining = until - monotonic()
            if remaining <= 0:
                raise TimeoutError(f"Timed out waiting for {jobs} slots under Condor queue cap {limit}")
            sleep(min(5, remaining))
