"""Launch a sealed local recipe on a read-only CVMFS image with private namespaces."""
import argparse
import json
from pathlib import Path
import subprocess


def launch(stage, work, command):
    stage, work = stage.resolve(strict=True), work.resolve(strict=True)
    if not stage.is_dir() or not work.is_dir() or stage == work or stage in work.parents or work in stage.parents:
        raise ValueError("The read-only campaign and writable output must be disjoint directories")
    runtime = json.loads((stage / "environment/runtime.json").read_text())
    image = Path(runtime["image"])
    if image.parent.parent != Path("/cvmfs/unpacked.cern.ch/.flat") or image != image.resolve():
        raise ValueError("Expected an immutable unpacked CVMFS image object")
    if not image.is_dir():
        raise ValueError(f"Missing immutable unpacked image: {image}")
    args = ["/usr/bin/bwrap", "--unshare-all", "--die-with-parent", "--new-session", "--clearenv",
            "--tmpfs", "/", "--ro-bind", str(image / "usr"), "/usr", "--ro-bind", str(image / "etc"), "/etc",
            "--symlink", "usr/bin", "/bin", "--symlink", "usr/sbin", "/sbin",
            "--symlink", "usr/lib", "/lib", "--symlink", "usr/lib64", "/lib64",
            "--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp", "--dir", "/home/runner",
            "--dir", "/var/tmp", "--dir", "/run", "--ro-bind", str(stage), "/campaign",
            "--bind", str(work), "/work", "--chdir", "/work"]
    for prefix in runtime["prefixes"].values():
        path = Path(prefix)
        if Path("/cvmfs") not in path.parents or len(path.parts) < 6 or ".." in path.parts:
            raise ValueError(f"Expected a versioned software release under CVMFS: {prefix}")
        if not path.is_dir():
            raise ValueError(f"Missing versioned CVMFS package: {prefix}")
        args.extend(["--ro-bind", prefix, prefix])
    for key, value in runtime["environment"].items():
        args.extend(["--setenv", key, value])
    # bwrap's own invocation inherits no mount, shell or library environment.
    return subprocess.run([*args, "--", *command], env={"PATH": "/usr/bin:/bin"}, check=False).returncode


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("stage", type=Path)
    ap.add_argument("work", type=Path)
    ap.add_argument("command", nargs=argparse.REMAINDER)
    a = ap.parse_args()
    command = a.command[1:] if a.command[:1] == ["--"] else a.command
    if not command:
        ap.error("supply an executable and its arguments after --")
    raise SystemExit(launch(a.stage, a.work, command))
