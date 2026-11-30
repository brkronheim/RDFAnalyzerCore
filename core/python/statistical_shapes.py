"""Selective, exact views of weighted one-dimensional ROOT templates."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from numpy import ndarray

SCHEMA = "rdf-statistical-shape-view-v1"
_TH1 = frozenset("TH1" + suffix for suffix in "CSILFD")


@dataclass(frozen=True)
class Shape:
    """One TH1 with signed contents, stored variances and explicit flow bins."""

    key: str
    edges: "ndarray"
    labels: tuple[str, ...] | None
    _values: "ndarray"
    _sumw2: "ndarray"

    def values(self, *, flow=False):
        """Return signed sums, with underflow and overflow included on request."""
        return self._values if flow else self._values[1:-1]

    def variances(self, *, flow=False):
        """Return stored sumw2 in the same order as values()."""
        return self._sumw2 if flow else self._sumw2[1:-1]


class ShapeFile:
    """Context-managed ROOT reader. Retrieve only the requested histograms."""

    def __init__(self, path):
        try:
            import uproot
        except ImportError as error:
            raise ImportError("ShapeFile requires the optional Uproot and NumPy packages") from error

        self._root = uproot.open(path, object_cache=None, array_cache=None)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self._root.close()

    def classnames(self):
        """Return ROOT keys with cycles and class names without decoding shape data."""
        return self._root.classnames(cycle=True)

    def keys(self):
        """Return sorted supported shape keys from ROOT metadata."""
        return tuple(sorted(key for key, cls in self._root.classnames(cycle=False).items()
                            if cls in _TH1))

    def __getitem__(self, key):
        import numpy as np

        obj = self._root[key]
        classname = getattr(obj, "classname", "TDirectory")
        if classname not in _TH1:
            raise ValueError(f"{key}: expected a one-dimensional TH1, found {classname}")

        axis = obj.axis()
        edges = axis.edges()
        labels = axis.member("fLabels", none_if_missing=True)
        values = obj.values(flow=True)
        # The convenience variances() API may synthesize Poisson errors or
        # coerce invalid values. Use the stored ROOT member directly.
        sumw2 = np.asarray(obj.member("fSumw2"))
        if edges.ndim != 1 or len(edges) < 2 or not np.isfinite(edges).all() or not (edges[1:] > edges[:-1]).all():
            raise ValueError(f"{key}: invalid axis edges")
        if values.shape != (len(edges) + 1,) or sumw2.shape != values.shape:
            raise ValueError(f"{key}: absent or malformed stored sumw2 or flow bins")
        if not np.isfinite(values).all() or not np.isfinite(sumw2).all() or (sumw2 < 0).any():
            raise ValueError(f"{key}: invalid bin contents or stored sumw2")
        ordered_labels = None
        if labels is not None:
            ordered_labels = [""] * (len(edges) - 1)
            seen = set()
            for label in labels:
                bin_number = label.member("@fUniqueID")
                if not 1 <= bin_number < len(edges) or bin_number in seen:
                    raise ValueError(f"{key}: invalid axis label bin number")
                ordered_labels[bin_number - 1] = str(label)
                seen.add(bin_number)
        arrays = tuple(a.view() for a in (edges, values, sumw2))
        for a in arrays:
            a.flags.writeable = False
        return Shape(key, arrays[0], tuple(ordered_labels) if ordered_labels is not None else None, *arrays[1:])
