"""Cover planning-only metadata, real packer bounds and inventory churn."""
import importlib.util
from pathlib import Path
import sys

import pytest

MODULE = Path(__file__).resolve().parents[3] / "examples/persisted-boundaries/partition-set/compare_njetpt_shard_policies.py"
SPEC = importlib.util.spec_from_file_location("catalogue_policy_study", MODULE)
STUDY = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = STUDY
SPEC.loader.exec_module(STUDY)


def source(n, entries=20, bytes=300):
    return {"lfn": f"file-{n:03d}", "entries": entries, "bytes": bytes,
            "checksum": {"type": "adler32", "value": f"{n:08x}"}}


def sample(sources):
    return {"sample": "DY2022", "era": "preEE", "category": "DY", "sources": sources, "files": len(sources)}


def profile(**overrides):
    return {"match": {"sample": "DY2022"}, "support": "bounded-measurement",
            "startup_seconds": 5, "capture_ms_per_entry": 1, "retained_bytes_per_entry": 4,
            "admitted_fraction": .2, **overrides}


def test_unknown_profiles_and_partial_metadata_are_not_promoted():
    records = [source(0), source(1, entries=None), source(2, bytes=None)]
    unknown = STUDY.compare_sample(sample(records), [], 65_000, 1024, 1024)
    assert unknown["profile_status"] == "unknown" and unknown["policies"] == {}
    assert unknown["source_metadata"]["entries"]["known"] == 2
    partial = STUDY.compare_sample(sample(records), [profile()], 65_000, 1024, 1024)
    assert partial["policies"]["A_4"]["modeled_files"] == 2
    assert partial["policies"]["A_4"]["model_input_status"] == "partial"
    assert partial["policies"]["C_hybrid"]["modeled_files"] == 1
    assert partial["policies"]["C_hybrid"]["modeled_inventory_key_sha256"] == (
        partial["hybrid_common_cohort"]["A_4"]["modeled_inventory_key_sha256"])


def test_setup_charged_once_and_indivisible_inputs_reported():
    files = [source(i, entries=20_000) for i in range(10)] + [source(10, entries=70_000)]
    output = STUDY.compare_sample(sample(files), [profile()], 65_000, 1024, 1_000_000)
    baseline, hybrid = (output["policies"][key] for key in ("A_4", "C_hybrid"))
    assert baseline["shards"] == 5
    assert baseline["shard_capture_cpu_ms"]["sum"] == 295_000
    assert baseline["over_target"]["capture_ms"] == {"indivisible": 1, "grouped": 0}
    assert baseline["source_change_repair_cpu_ms"]["max"] == 75_000
    assert hybrid["over_target"]["bytes"] == {"indivisible": 0, "grouped": 0}


def test_stable_add_remove_replace_and_metadata_permutation():
    files = [source(i) for i in range(30)]
    a = STUDY.compare_sample(sample(files), [profile()], 65_000, 1024, 1_000_000)
    b = STUDY.compare_sample(sample(list(reversed(files))), [profile()], 65_000, 1024, 1_000_000)
    assert a == b
    changes = a["policies"]["A_4"]["changes"]
    assert changes["add_middle"]["stable"]["retired_shards"] == 0
    assert changes["add_middle"]["cold_repack"]["unnecessary_recapture_source_bytes_known"] > 0
    assert changes["remove_one"]["stable"]["retired_shards"] == 1
    assert changes["replace_one"]["stable"]["new_shards"] == 1
    assert changes["append_up_to_three"]["stable"]["retired_shards"] == 0
    assert changes["reverse_metadata_order"]["cold_repack"]["new_shards"] == 0


def test_profile_status_and_conflict():
    base = profile(match={"category": "DY"}, support="extrapolation")
    exact = profile(match={"sample": "DY2022"})
    assert STUDY.select_profile([base, exact], sample([source(0)])) == exact
    with pytest.raises(ValueError, match="Ambiguous"):
        STUDY.select_profile([exact, exact], sample([source(0)]))


def test_historical_fallback_is_separate_and_has_no_d_projection(tmp_path):
    import gzip

    archived = tmp_path / "history.tsv.gz"
    pool = [{"sample": "DY2022", "era": "preEE", "category": "DY"},
            {"sample": "DYOther2022", "era": "preEE", "category": "DY"},
            {"sample": "TTbar2022", "era": "preEE", "category": "TTbar"}]
    with gzip.open(archived, "wt") as stream:
        print("sample\tera\tcategory\tentries\tcpu_s", file=stream)
        for row in ("DY2022\tpreEE\tDY\t1000\t14",
                    "DY2022\tpreEE\tDY\t1000\t16",
                    "DY2022\tpreEE\tDY\t1000\t2"):
            print(row, file=stream)
    results = STUDY.historical_profiles(archived.read_bytes(), pool, 4, 2)
    assert len(results) == 2
    assert all(p["capture_ms_per_entry"] == 10 for p in results)
    assert all("retained_bytes_per_entry" not in p and p["support"] == "extrapolation" for p in results)
    assert [r["job_rate_support"]["scope"] for r in results] == [
        "same archived sample and era", "same archived category and era"]
