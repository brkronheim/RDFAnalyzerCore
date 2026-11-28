"""Linux process guards for the qualification, with no storage access."""
from contextlib import contextmanager
import os
from pathlib import Path
import signal
import subprocess
import time


def proc_stamp(pid):
    proc = Path(f"/proc/{pid}")
    tail = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    return {"pid": pid, "group": int(tail[2]), "start": int(tail[19]), "uid": proc.stat().st_uid,
            "boot": Path("/proc/sys/kernel/random/boot_id").read_text().strip()}


@contextmanager
def open_pidfd(pid):
    fd = os.pidfd_open(pid)
    try:
        yield fd
    finally:
        os.close(fd)


def exact_timeout_signal(stamp, signum, member=None):
    pid = stamp["pid"]
    try:
        with open_pidfd(pid) as fd:
            if (proc_stamp(pid) != stamp or stamp["group"] != pid or stamp["uid"] != os.getuid()
                    or Path(os.readlink(f"/proc/{pid}/exe")).resolve() != Path("/usr/bin/timeout").resolve()):
                return False
            if member is not None:
                args = set(Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0"))
                if not {os.fsencode(member / name) for name in ("worker.yaml", "output.root")} & args:
                    return False
            signal.pidfd_send_signal(fd, signum)
            return True
    except (FileNotFoundError, ProcessLookupError):
        return False


class Worker:
    def __init__(self, command, cwd, out, env, lock_fd, wall_limit):
        self.out = out
        self.started = time.monotonic()
        self.ended = None
        with (out / "worker.log").open("w") as log:
            # nice and taskset exec into the native worker. GNU timeout must
            # supervise that process directly, with no GNU time in between.
            self.process = subprocess.Popen(["/usr/bin/timeout", "--signal=TERM", "--kill-after=3s",
                                             str(wall_limit), *command],
                                            start_new_session=True, pass_fds=(lock_fd,),
                                            stdout=log, stderr=subprocess.STDOUT, cwd=cwd, env=env)
        self.stamp = proc_stamp(self.process.pid)

    def poll(self):
        proc = self.process
        if proc.returncode is None:
            pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
            if pid:
                self.ended = time.monotonic()
                proc.returncode = os.waitstatus_to_exitcode(status)
                # wait4 observes the timeout supervisor and its reaped native
                # child. Worker wall has at most the observation poll jitter.
                (self.out / "time.txt").write_text(
                    f"wall={self.ended - self.started:.6f} user={usage.ru_utime:.6f} "
                    f"sys={usage.ru_stime:.6f} peak_kib={usage.ru_maxrss}\n")
        return proc.returncode

    def stop(self):
        if self.poll() is None:
            exact_timeout_signal(self.stamp, signal.SIGTERM)


def monitor(workers, deadline, aborted):
    while True:
        codes = [worker.poll() for worker in workers]
        if aborted() or time.monotonic() >= deadline:
            raise RuntimeError("Emergency abort or session deadline")
        failed = next((i for i, code in enumerate(codes) if code not in (None, 0)), None)
        if failed is not None:
            raise RuntimeError(f"Worker {failed + 1} exited {codes[failed]}")
        if all(code == 0 for code in codes):
            return
        time.sleep(.05)


def end_workers(workers):
    for worker in workers:
        worker.stop()
    deadline = time.monotonic() + 5
    survivors = [job for job in workers if job.poll() is None]
    while survivors and time.monotonic() < deadline:
        time.sleep(.05)
        survivors = [job for job in survivors if job.poll() is None]
    for job in survivors:
        # A live, unreaped supervisor owns this group. This is only a local
        # fallback after the timeout supervisor's own TERM/KILL grace.
        try:
            os.killpg(job.stamp["group"], signal.SIGKILL)
        except ProcessLookupError:
            pass
        while job.poll() is None:
            time.sleep(.02)
