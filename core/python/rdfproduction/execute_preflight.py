"""Path and output probes for an execute environment with private scratch."""

import os
from pathlib import Path
import stat
from tempfile import TemporaryDirectory


_PRIVATE = (Path("/tmp"), Path("/var/tmp"))


def _shared_path(path, role, roots):
    given = Path(path)
    try:
        resolved = given.resolve()
    except (OSError, RuntimeError) as error:
        raise ValueError(f"{role} is unavailable in the execute environment: {given}: {error}") from error
    if roots:
        if any(p.is_relative_to(tmp) for tmp in _PRIVATE for p in (given.absolute(), resolved)):
            raise ValueError(f"{role} depends on private scratch: {given}")
        if not given.is_absolute() or not any(resolved.is_relative_to(root) for root in roots):
            raise ValueError(f"{role} lies outside the declared execute-visible roots: {given}")
    return resolved


def shared_roots(values):
    """Resolve explicit shared mount locations, excluding either scratch root."""
    return tuple(visible_path(value, "Shared root", (Path("/"),), directory=True) for value in values)


def visible_path(path, role, roots, *, directory=False, executable=False):
    """Resolve and check a required path from the running environment."""
    resolved = _shared_path(path, role, roots)
    try:
        mode = resolved.stat().st_mode
    except OSError as error:
        raise ValueError(f"{role} is unavailable in the execute environment: {path}: {error}") from error
    required = os.R_OK | (os.X_OK if directory or executable else 0)
    if not (stat.S_ISDIR(mode) if directory else stat.S_ISREG(mode)) or not os.access(resolved, required):
        raise ValueError(f"{role} has the wrong type or permissions in the execute environment: {path}")
    return resolved


def check_destination(destination, roots):
    """Check an unpublished directory and probe sibling staging and rename."""
    target = _shared_path(destination, "Product destination", roots)
    if os.path.lexists(destination) or os.path.lexists(target):
        raise ValueError(f"Product destination already exists: {destination}")
    parent = next(path for path in target.parents if os.path.lexists(path))
    visible_path(parent, "Product staging parent", roots, directory=True)
    try:
        with TemporaryDirectory(prefix=".rdf-preflight.", dir=parent) as path:
            staging = Path(path) / "staging"
            staging.mkdir()
            (staging / "probe").write_text("ready\n")
            staging.rename(Path(path) / "published")
    except OSError as error:
        raise ValueError(f"Product staging/publication is unavailable at {parent}: {error}") from error
    return target
