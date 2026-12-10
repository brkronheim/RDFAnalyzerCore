"""Deterministic packing of opaque units shared by real plans and catalogue studies."""


def bounded_groups(items, *, max_files, ceilings, weight):
    """Pack ordered units; keep an indivisible unit over a limit on its own."""
    pending = []
    totals = dict.fromkeys(ceilings, 0)
    for item in items:
        work = {metric: weight(item, metric) for metric in ceilings}
        if pending and (len(pending) == max_files or
                        any(totals[metric] + work[metric] > limit for metric, limit in ceilings.items())):
            yield pending
            pending = []
            totals = dict.fromkeys(ceilings, 0)
        pending.append(item)
        for metric, value in work.items():
            totals[metric] += value
    if pending:
        yield pending


def preserve_groups(previous, current):
    """Carry existing groups by exact identity first, logical replacement key second.

    Each prior group contains (key, identity) pairs. The current stable-key
    to exact-identity mapping must have unique identities. Return carried
    groups of current keys and untouched keys for packing into new groups.
    """
    by_identity = {identity: key for key, identity in current.items()}
    remaining = set(current)
    groups, unmatched = [], []
    for former in previous:
        group, missing = [], []
        for key, identity in former:
            if identity in by_identity:
                exact = by_identity[identity]
                group.append(exact)
                remaining.remove(exact)
            else:
                missing.append(key)
        groups.append(group)
        unmatched.append(missing)
    for group, missing in zip(groups, unmatched, strict=True):
        for key in missing:
            if key in remaining:
                group.append(key)
                remaining.remove(key)
    return [group for group in groups if group], remaining
