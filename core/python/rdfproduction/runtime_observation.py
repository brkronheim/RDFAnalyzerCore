"""Report the runtime resolved by the interpreter for a specific stage."""

from importlib import import_module, metadata, util
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory


def _command(name, *args, environment=None, timeout=5, cwd=None):
    executable = shutil.which(name)
    if not executable:
        return None
    try:
        result = subprocess.run([executable, *args], capture_output=True, text=True, check=True, timeout=timeout,
                                env=environment, cwd=cwd)
        return {"path": str(Path(executable).resolve()),
                "version": (result.stdout.strip() or result.stderr.strip()).splitlines()[:1]}
    except (OSError, subprocess.SubprocessError) as exc:
        return {"path": executable, "error": str(exc)}


def runtime_report(stage, *, check_root=False, require_root=None, modules=(), revisions=(),
                   require_combine=False, combine_executable=None):
    """Resolve optional modules without loading a fitter. Import PyROOT only on request."""
    errors = []
    root = {"root_config": _command("root-config", "--version")}
    if check_root or require_root:
        try:
            import ROOT
            root.update(pyroot_version=ROOT.gROOT.GetVersion().replace("/", "."), origin=ROOT.__file__)
            if require_root and root["pyroot_version"] != require_root.replace("/", "."):
                errors.append(f"PyROOT {root['pyroot_version']} does not match required {require_root}")
        except Exception as exc:
            errors.append(f"PyROOT could not be loaded: {exc}")
    resolved = {}
    for module in modules:
        try:
            info = util.find_spec(module)
            if info is None:
                raise ModuleNotFoundError(module)
            loaded = import_module(module)
            try:
                version = metadata.version(module)
            except metadata.PackageNotFoundError:
                version = getattr(loaded, "__version__", None)
            resolved[module] = {"origin": info.origin, "version": version}
        except Exception as exc:
            errors.append(f"Required module {module}: {exc}")
    combine = None
    if require_combine or combine_executable:
        from statistical_inference.combine import _combine_runtime_environment, _find_combine
        from statistical_inference.errors import FitError

        try:
            executable = _find_combine(combine_executable)
            environment = _combine_runtime_environment(executable)[0]
            with TemporaryDirectory(prefix="rdf-combine-preflight-") as scratch:
                combine = _command(executable, "--version", environment=environment, timeout=30, cwd=scratch)
                if combine and "error" in combine:
                    help_probe = _command(executable, "--help", environment=environment, timeout=30, cwd=scratch)
                    if help_probe and "error" not in help_probe and help_probe["version"]:
                        combine = {"path": help_probe["path"], "version": None, "probe": "--help",
                                   "usage": help_probe["version"]}
                elif combine:
                    combine["probe"] = "--version"
        except (FitError, OSError, ValueError) as exc:
            errors.append(f"Combine could not be resolved: {exc}")
        else:
            if not combine or "error" in combine or not (combine.get("version") or combine.get("usage")):
                errors.append("Combine could not report a version or usage in the selected runtime")
    return {"stage": stage, "python": {"executable": sys.executable, "resolved_executable": str(Path(sys.executable).resolve()),
            "version": platform.python_version(), "pythonpath": os.environ.get("PYTHONPATH"),
            "core_module": str(Path(__file__).resolve().parent)},
            "root": root, "compiler": _command(os.environ.get("CXX", "c++"), "--version"),
            "platform": platform.platform(), "combine": combine, "modules": resolved,
            "declared_revisions": dict(revisions), "errors": errors}
