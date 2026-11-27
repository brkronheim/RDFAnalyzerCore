from pathlib import Path
from unittest.mock import patch

import numpy as np
import pytest
import uproot

import rdf_normalization as norm
from run_bundle import derived_artifact, file_digest, write_json


def leaf(mode="full", **values):
    prov = {"plugin.genWeightManager.weight_mode": mode, "service.counter.weight_branch": "genWeight",
            "task.normalization.stage": "deferred_post_job"}
    prov.update({"service.counter." + k: str(v) for k, v in values.items()})
    return dict(id="job", sample="DY", provenance=prov)


def root_input(tmp_path, signed=True):
    path = tmp_path / "merged.root"
    with uproot.recreate(path) as f:
        for name, value in [("counter_weightSum_DY", 4.), ("score", -2.)]:
            f[name] = np.array([value]), np.array([0., 1.])
        if signed:
            f["counter_weightSignSum_DY"] = np.array([1.]), np.array([0., 1.])
    return path


def resolve(path, leaves, mode="full", allow_partial=False):
    with patch.object(norm, "load_metadata_records", return_value=leaves):
        return norm.counter_normalization(dict(name="DY", year=2022, generator_weight_mode=mode,
                                               xsec=3., filter_efficiency=.5),
                                          dict(lumi_by_year={2022: 4.}), path, file_digest(path),
                                          "campaign", allow_partial=allow_partial)


def test_actual_counter_and_output_binding(tmp_path):
    path = root_input(tmp_path)
    for mode, expected in (("sign", 6000.), ("full", 1500.)):
        leaves = [leaf(mode, inclusive_events=5, inclusive_gen_sum=4., inclusive_sign_sum=1)]
        n = resolve(path, leaves, mode)
        assert n["scale"] == expected
        assert n["inclusive"]["event_count"] == 5
        assert n["inclusive"]["sum_sign_weights"]["value"] == 1
        assert n["factor_sources"]["filter_efficiency"] == "manifest"
        assert n["factor_sources"]["kfac"] == "default"
        assert n["coverage"]["status"] == "unknown"
        bank = tmp_path / "final.npz"
        np.savez(bank, sumw=[-2 * expected])
        rec = tmp_path / "normalization.json"
        norm.publish_receipt(rec, n, [dict(file=bank.name, sha256=file_digest(bank),
                                           source_keys={"score": {"sumw": 1}})])
        plan = {"matched_leaf": {"job": "job", "sample": "DY"}, "context": {}}
        with patch.object(norm, "load_metadata_records", return_value=leaves):
            assert norm.inspect_normalization(plan, path, rec, "score")["scale"] == expected
            with pytest.raises(ValueError, match="No unique"):
                norm.inspect_normalization(plan, path, rec, "counter_weightSum_DY")
            bank.write_bytes(b"replaced output")
            with pytest.raises(ValueError, match="changed"):
                norm.inspect_normalization(plan, path, rec, "score")


def test_missing_sign_counter_convention_double_application(tmp_path):
    p = root_input(tmp_path, signed=False)
    with pytest.raises(ValueError, match="missing required"):
        resolve(p, [leaf("sign")], "sign")
    with pytest.raises(ValueError, match="convention"):
        resolve(p, [leaf("sign")], "full")
    x = leaf(); x["provenance"]["task.normalization.stage"] = "worker_runs_tree"
    with pytest.raises(ValueError, match="refusing post-job"):
        resolve(p, [x])
    p = root_input(tmp_path)
    mismatch = leaf("sign")
    mismatch["provenance"]["plugin.genWeightManager.base_weight_column"] = "different"
    with pytest.raises(ValueError, match="differs from generator weight branch"):
        resolve(p, [leaf("sign"), mismatch], "sign")
    with pytest.raises(ValueError, match="per-leaf"):
        resolve(p, [leaf("sign", inclusive_sign_sum=1), leaf("sign")], "sign")
    with pytest.raises(ValueError, match="disagrees"):
        resolve(p, [leaf("full", inclusive_gen_sum=3)])


def test_partial_requires_explicit_policy_tied_to_real_root(tmp_path):
    p = root_input(tmp_path)
    missing = [{"slot": "2", "partition": {"range": [50, 80], "files": ["dy.root"]}},
               {"slot": "3", "partition": {"range": None, "files": ["lost.root"]}}]
    cfg = dict(dataset="DY",input_coverage=dict(status="partial", successful_partitions=1,
                                                missing_partitions=missing))
    snap = p.with_suffix(".snapshot.json")
    write_json(snap, derived_artifact(kind="verified-merge", parents={"verified_output_index":"index"},
                                      configuration=cfg, files=[p]))
    with pytest.raises(ValueError, match="explicit partial"):
        resolve(p, [leaf()])
    n = resolve(p, [leaf()], allow_partial=True)
    assert n["policy"] == "use_surviving_inclusive_sum"
    assert n["coverage"]["missing_partitions"] == missing
    assert n["denominator"] == 4
    p.write_bytes(b"replacement")
    with pytest.raises(ValueError, match="does not bind"):
        norm.snapshot_coverage(p, "DY", file_digest(p))
