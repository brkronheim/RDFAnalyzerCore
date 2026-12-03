import numpy as np
import pytest
import uproot
from uproot.writing.identify import to_TAxis, to_TH1x

from statistical_shapes import SCHEMA, ShapeFile


def write_templates(path):
    edges = np.array([-2., 0., .1, 1., 3., 5.])
    values = np.array([-2., 1., -3., 1e-14, 0., 0., 4.])
    stored = np.array([4., 1., 13., 2., 8., 0., 16.])
    axis = to_TAxis("xaxis", "", len(edges) - 1, edges[0], edges[-1], edges)
    with uproot.recreate(path) as root:
        root["c/nominal"] = to_TH1x("shape", "", values, 12, 0, 0, 0, 0, stored, axis)
        root["c/shift"] = to_TH1x("shape", "", -values, 12, 0, 0, 0, 0, stored, axis)
        root["unweighted"] = values[1:-1], edges
        invalid = stored.copy()
        invalid[2] = -1
        root["bad"] = to_TH1x("shape", "", values, 12, 0, 0, 0, 0, invalid, axis)
    return edges, values, stored


def test_signed_values_variances_flows_and_views(tmp_path):
    file = tmp_path / "shapes.root"
    edges, values, stored = write_templates(file)
    with ShapeFile(file) as shapes:
        assert SCHEMA == "rdf-statistical-shape-view-v1"
        assert shapes.keys() == ("bad", "c/nominal", "c/shift", "unweighted")
        h = shapes["c/nominal"]
        shift = shapes["c/shift"]
    np.testing.assert_array_equal(h.edges, edges)
    np.testing.assert_array_equal(h.values(flow=True), values)
    np.testing.assert_array_equal(shift.values(flow=True), -values)
    np.testing.assert_array_equal(h.variances(flow=True), stored)
    np.testing.assert_array_equal(shift.variances(flow=True), stored)
    for component in (h.values, h.variances):
        assert np.shares_memory(component(), component(flow=True))
        assert not component().flags.writeable
    assert not h.edges.flags.writeable


def test_missing_or_invalid_variance_is_rejected(tmp_path):
    file = tmp_path / "shapes.root"
    write_templates(file)
    with ShapeFile(file) as shapes:
        with pytest.raises(ValueError, match="absent or malformed stored sumw2"):
            shapes["unweighted"]
        with pytest.raises(ValueError, match="invalid bin contents or stored sumw2"):
            shapes["bad"]
        with pytest.raises(ValueError, match="one-dimensional TH1"):
            shapes["c"]


def test_labeled_axis_uses_root_bin_numbers(tmp_path):
    from uproot.writing.identify import to_THashList, to_TObjString

    file = tmp_path / "labeled.root"
    labels = []
    for number, name in ((3, "third"), (1, "first")):
        label = to_TObjString(name)
        label._bases[0]._members["@fUniqueID"] = number
        labels.append(label)
    axis = to_TAxis("xaxis", "", 3, 0., 3., fLabels=to_THashList(labels))
    with uproot.recreate(file) as root:
        root["indexed"] = to_TH1x("indexed", "", np.zeros(5), 0, 0, 0, 0, 0, np.zeros(5), axis)
    with ShapeFile(file) as shapes:
        assert shapes.classnames() == {"indexed;1": "TH1D"}
        assert shapes["indexed"].labels == ("first", "", "third")
