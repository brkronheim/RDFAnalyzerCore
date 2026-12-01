"""Site policy at the Condor submission and query boundary."""

from contextlib import contextmanager
from contextvars import ContextVar
import json
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import socket
import subprocess



_ROUTE = ContextVar("condor_route", default=None)
_MODULE = "lxbatch/eossubmit"
_SCHEDD = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.@-]*")


def is_eos(path):
    return Path(path).is_relative_to("/eos") and Path(path) != Path("/eos")


def select_backend(mode, directory, hostname=None):
    if mode not in {"auto", "standard", "eossubmit"}:
        raise ValueError(f"Unknown Condor submission backend {mode!r}")
    host = (hostname or socket.getfqdn()).lower()
    cern = host.startswith(("lxplus", "lxlogin")) and ("." not in host or host.endswith(".cern.ch"))
    eos = is_eos(Path(directory).resolve())
    if mode == "auto":
        mode = "eossubmit" if cern and eos else "standard"
    if mode == "standard" and cern and _MODULE in os.environ.get("LOADEDMODULES", "").split(":"):
        raise ValueError("Standard CERN submission requires a shell without the lxbatch/eossubmit module")
    if mode == "standard" and cern and eos:
        raise ValueError("CERN's standard schedds reject EOS job areas; use submission_backend: eossubmit")
    if mode == "eossubmit" and not eos:
        raise ValueError("CERN EosSubmit requires an EOS production area under /eos")
    return mode


def _module_environment():
    # A login Bash initializes the site's environment-modules command. Keep
    # module changes in a child and do not persist credentials or its environment.
    command = ["bash", "-lc", f"module load {_MODULE} >&2 && printf '\\0' && env -0"]
    try:
        result = subprocess.run(command, capture_output=True, check=True, timeout=30)
        _, separator, encoded = result.stdout.partition(b"\0")
        if not separator:
            raise ValueError("missing child environment")
        environment = dict(os.fsdecode(item).split("=", 1) for item in encoded.split(b"\0") if item)
        return environment
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        raise RuntimeError(f"Cannot activate CERN EosSubmit ({_MODULE}). Use an authenticated CERN login with the site module available.") from exc


def _name(value):
    if not isinstance(value, str) or not _SCHEDD.fullmatch(value):
        raise ValueError(f"Invalid Condor schedd identity: {value!r}")
    return value


def monitoring_command(scheduler, cluster=None):
    return shlex.join(["condor_q", "-name", _name(scheduler["schedd"]), *([str(cluster)] if cluster else [])])


def scheduler_receipt(backend, environment, directory):
    if backend == "standard":
        return None
    try:
        result = subprocess.run(["condor_config_val", "SCHEDD_HOST"], env=environment,
                                check=True, capture_output=True, text=True, timeout=30)
        host = _name(result.stdout.strip())
        status = subprocess.run(["condor_status", "-schedd", "-direct", host, "-json", "-attributes", "Name"],
                                env=environment, check=True, capture_output=True, text=True, timeout=30)
        ads = json.loads(status.stdout or "[]")
        if len(ads) != 1:
            raise ValueError(f"expected one schedd at {host}")
        schedd = _name(ads[0]["Name"])
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        raise RuntimeError(f"Cannot identify the activated CERN EosSubmit schedd: {exc}") from exc
    return {"backend": backend, "schedd": schedd, "production_directory": str(Path(directory).resolve())}


@contextmanager
def scheduler_route(scheduler=None, environment=None):
    if not scheduler:
        yield
        return
    if environment is None:
        environment = _module_environment()
    token = _ROUTE.set((scheduler, environment))
    try:
        yield
    finally:
        _ROUTE.reset(token)


def current_scheduler():
    route = _ROUTE.get()
    return route[0] if route else None


def condor_run(command, **kwargs):
    route = _ROUTE.get()
    if route:
        scheduler, environment = route
        kwargs["env"] = environment
        command = [command[0], "-name", _name(scheduler["schedd"]), *command[1:]]
    return subprocess.run(command, **kwargs)


def validate_eos_submit(text, directory, *, indices=(0,), stock_config=False):
    """Normalize a generated submit description and validate every resolved job path."""
    base = Path(directory).resolve()
    if not is_eos(base):
        raise ValueError(f"EosSubmit initialdir must be on EOS: {base}")
    fields = {}
    for line in text.splitlines():
        name, sep, value = line.partition("=")
        if sep:
            fields[name.strip().lower()] = value.strip()

    def validate_path(value, label, *, inputs=False):
        for index in indices if "$(" in value else (0,):
            expanded = (value.replace("$(RDFJobIndex)", str(index))
                        .replace("$(Process)", str(index)).replace("$(ProcId)", str(index))
                        .replace("$(Cluster)", "999999").replace("$(ClusterId)", "999999"))
            path = (base / expanded).resolve()
            if "$(" in expanded or not is_eos(path):
                raise ValueError(f"EosSubmit {label} must resolve to EOS: {value}")
            if inputs and not path.is_file():
                raise ValueError(f"EosSubmit {label} requires a regular file, not a directory or missing path: {path}")
            if not inputs and not path.parent.is_dir():
                raise ValueError(f"EosSubmit {label} parent directory is missing: {path.parent}")

    if re.search(r"(?i)(?:^|[\s=,;\"'])/afs(?:/|$)", text):
        raise ValueError("EosSubmit submit description references /afs")
    for field in ("executable", "log", "output", "error"):
        if not fields.get(field):
            raise ValueError(f"EosSubmit is missing {field}")
    existing_iwd = fields.get("initialdir", str(base)).strip('"')
    if (base / existing_iwd).resolve() != base:
        raise ValueError(f"EosSubmit initialdir differs from the production directory: {existing_iwd}")
    executable = str((base / fields["executable"].strip('"')).resolve())
    validate_path(executable, "executable", inputs=True)
    if re.search(r"\$\((?:ProcId|Process|RDFJobIndex)\)", fields["log"], re.I):
        raise ValueError("EosSubmit event log must be shared by the entire cluster")
    for field in ("log", "output", "error"):
        validate_path(fields[field].strip('"'), field)
    for field in ("input", "x509userproxy"):
        if fields.get(field):
            validate_path(fields[field].strip('"'), field, inputs=True)
    for value in fields.get("transfer_input_files", "").split(","):
        if value.strip():
            validate_path(value.strip().strip('"'), "transfer_input_files", inputs=True)
    for value in fields.get("transfer_output_files", "").strip('"').split(","):
        if value:
            worker_path = PurePosixPath(value.strip())
            if worker_path.is_absolute() or ".." in worker_path.parts:
                raise ValueError(f"EosSubmit transfer output must be worker-relative: {value}")
    for item in fields.get("transfer_output_remaps", "").strip('"').split(";"):
        if item:
            source, separator, destination = item.partition("=")
            worker_path = PurePosixPath(source)
            if not separator or worker_path.is_absolute() or ".." in worker_path.parts:
                raise ValueError(f"Invalid EosSubmit output remap: {item}")
            validate_path(destination, "transfer_output_remaps")
    if fields.get("output_destination"):
        raise ValueError("EosSubmit generated jobs use local EOS remaps; output_destination is unsupported")
    # Absolute inputs still arrive by basename when relative paths are preserved.
    # The stock wrapper expects its config, payload and helpers at sandbox root.
    raw_inputs = fields.get("transfer_input_files", "")
    inputs = ",".join(str(base / value.strip().strip('"')) for value in raw_inputs.split(",") if value.strip())
    normalized = [f"initialdir = {base}", "preserve_relative_paths = True", f"Executable = {executable}"]
    if inputs:
        normalized.append(f"transfer_input_files = {inputs}")
    replaced = {"initialdir", "preserve_relative_paths", "executable", "transfer_input_files"}
    if stock_config and fields.get("transfer_output_remaps"):
        # Declare the final path directly. A remap from
        # submit_config.yaml produced a different target than the CERN plugin URL.
        source, separator, destination = fields["transfer_output_remaps"].strip('"').partition("=")
        if (not separator or ";" in destination
                or fields.get("transfer_output_files") != source):
            raise ValueError("Stock EosSubmit requires one returned worker configuration")
        relative = (base / destination).relative_to(base).as_posix()
        if not re.fullmatch(r"condor_logs/returned_[A-Za-z0-9_.()\$-]+\.yaml", relative):
            raise ValueError(f"Unexpected stock EosSubmit returned configuration: {relative}")
        env = fields["environment"]
        if not env.startswith('"') or not env.endswith('"'):
            raise ValueError("Invalid stock Condor environment")
        normalized += [f"transfer_output_files = {relative}",
                       f'environment = "{env[1:-1]} RDF_EOSSUBMIT_RETURN={relative}"']
        replaced.update({"transfer_output_files", "transfer_output_remaps", "environment"})
    normalized.extend(line for line in text.splitlines()
                      if line.partition("=")[0].strip().lower() not in replaced)
    return "\n".join(normalized) + "\n"
