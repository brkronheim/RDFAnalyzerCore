"""Worker provenance, sizing and retry contracts shared by production executors."""

import json
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pytest
import uproot
import yaml

from dataset_manifest import DatasetManifest
from job_sizing import EntryCache
from native_config_io import read_config
from output_schema import CACHE_SIDECAR_SUFFIX, read_cache_sidecar
from rdfproduction.jobs.branches import prepared_partitions
from rdfproduction.jobs.condor_files import _split_skim_partition
from rdfproduction.jobs.job_config import _plan_file_source_jobs
from rdfproduction.jobs.provenance import _build_histfill_manifest
from rdfproduction.jobs.run import ProductionRun


@pytest.fixture
def run(tmp_path):
    manifest = tmp_path / "datasets.yaml"
    manifest.write_text(yaml.safe_dump({"datasets": [
        {"name": "events", "dtype": "data", "files": ["input.root"]}]}))
    config = tmp_path / "submit_config.yaml"
    config.write_text("threads: 1\nenableSkim: true\nsaveTree: Events\nstitchWeights: weights.json\n")
    (tmp_path / "weights.json").write_text('{"scale": 1}\n')
    result = ProductionRun(str(config), "/bin/true", "test", str(manifest), workspace=str(tmp_path))
    result.preparation_path.parent.mkdir()
    return result


def partition_record(run, root):
    return {"dataset_name": "events", "job_dir": str(root), "config_path": run.submit_config,
            "out_dir": str(root)}


def test_invalid_prepared_partition_cannot_be_silently_replanned(run, tmp_path):
    with pytest.raises(FileNotFoundError):
        prepared_partitions(run)
    record = partition_record(run, tmp_path)
    for document, error in [({}, "No prepared"), ([record, None], "partition 1"),
                            ([{**record, "dataset_name": "missing"}], "Unknown dataset")]:
        run.preparation_path.write_text(json.dumps(document))
        with pytest.raises(ValueError, match=error):
            prepared_partitions(run)
    run.preparation_path.write_text(json.dumps([{**record, "config_path": str(tmp_path / "missing")}]))
    with pytest.raises(FileNotFoundError, match="configuration"):
        prepared_partitions(run)


def test_publish_skim_cache_only_after_integrity_and_invalidate_changed_weights(run, tmp_path):
    run.preparation_path.write_text(json.dumps([partition_record(run, tmp_path)]))
    partition = prepared_partitions(run)[0]
    with uproot.recreate(partition.skim_file) as output:
        output.mktree("Events", {"event": np.array([42])})
    sidecar = Path(partition.skim_file + CACHE_SIDECAR_SUFFIX)
    with patch("rdfproduction.jobs.staging._run_prepared_skim_job", return_value="done:fixture"):
        with pytest.raises(RuntimeError, match="metadata output"):
            partition.run_local()
        assert not sidecar.exists() and not partition.marker.exists()
        with uproot.recreate(tmp_path / "meta.root") as output:
            output["record"] = "ok"
        partition.run_local()
    cached = read_cache_sidecar(partition.skim_file).manifest
    assert cached.dataset_manifest_provenance.resolved_entry_names == ["events"]
    assert cached.dataset_manifest_provenance.manifest_hash == DatasetManifest.file_hash(run.dataset_manifest)
    assert cached.intermediate_artifacts[0].output_file == partition.skim_file
    assert partition.complete()
    (tmp_path / "weights.json").write_text('{"scale": 2}\n')
    assert not partition.complete()
    assert not partition.marker.exists()


def test_nested_histograms_and_sample_combinations_survive_refill_manifest(run, tmp_path):
    meta = tmp_path / "meta.root"
    with uproot.recreate(meta) as output:
        output["SR/mass"] = np.array([3., 2.]), np.array([0., 1., 2.])
    (tmp_path / "histograms.yaml").write_text(yaml.safe_dump([{
        "name": "mass", "channelRegions": "Zll,Wln", "controlRegionRegions": "SR,CR",
        "sampleCategoryRegions": "inclusive,wh_301,wh_302"}]))
    (tmp_path / "fit.yaml").write_text(yaml.safe_dump({
        "sample_combinations": {"wh": {"select": {"pattern": "wh_*"}, "method": "sum"}},
        "processes": {"signal": {"samples": ["wh"], "signal": True}}}))
    Path(run.submit_config).write_text("histogramConfig: histograms.yaml\nmanifestMetadataConfig: fit.yaml\n")
    entry = DatasetManifest.load(run.dataset_manifest).datasets[0]
    manifest = _build_histfill_manifest(entry, run.submit_config, run.dataset_manifest, run.submit_config,
                                        meta_file=str(meta))
    assert manifest.histograms.histogram_names == ["SR/mass"]
    assert manifest.histograms.sample_combinations["wh"]["samples"] == ["wh_301", "wh_302"]
    assert manifest.histograms.processes["signal"]["signal"]
    assert "Zll/SR" in {region.name for region in manifest.regions}


def test_monitor_split_is_atomic_and_partitions_preserve_entry_coverage(run, tmp_path):
    config = tmp_path / "job_7" / "submit_config.yaml"
    config.parent.mkdir()
    config.write_text(yaml.safe_dump({"fileList": "a.root,b.root", "firstEntry": 101, "lastEntry": 202,
                                      "entryRangeMode": "source", "saveFile": "save.root", "metaFile": "meta.root"}))
    state = {"status": "submitted", "retries": 0, "cluster": "9", "proc": 7,
             "completion_evidence": {"cluster": "9", "exit_code": 1}}
    dataset = {"submission_dir": str(tmp_path), "jobs": {"7": state}}
    info = {7: {"dir": str(config.parent)}}
    with patch("rdfproduction.jobs.staging._validate_staged_skim_executable"), \
         patch("rdfproduction.jobs.condor_files._submit_single_skim_job", side_effect=["31", None, "41", "42"]), \
         patch("rdfproduction.transport.condor_rm_job") as remove:
        run._try_resubmit("events", 7, dataset, state, "runtime", job_info=info)
        remove.assert_called_once_with("31", 0)
        assert state["cluster"] == "9" and state["retries"] == 0 and set(info) == {7}
        run._try_resubmit("events", 7, dataset, state, "runtime", job_info=info)
    assert [dataset["jobs"][str(i)]["cluster"] for i in (7, 8)] == ["41", "42"]
    assert state["retries"] == 1 and "completion_evidence" not in state
    for index, (first, last) in enumerate([(101, 151), (151, 202)]):
        cfg = read_config(Path(info[7 + index]["dir"]) / "submit_config.yaml")
        assert cfg["fileList"] == "a.root,b.root" and cfg["entryRangeMode"] == "source"
        assert (int(cfg["firstEntry"]), int(cfg["lastEntry"])) == (first, last)
        assert (cfg["saveFile"], cfg["metaFile"]) == (f"save_part{index}.root", f"meta_part{index}.root")


def test_single_file_retry_uses_entry_cache_and_rejects_inverted_range(tmp_path):
    url = "root://pool//store/f.root"
    cfg = tmp_path / "submit_config.yaml"
    cfg.write_text(yaml.safe_dump({"fileList": url}))
    entries = EntryCache(tmp_path / "entries.json")
    entries.put(url, 9)
    entries.save()
    parts = _split_skim_partition(str(tmp_path), str(entries.path))
    assert [(p["first_entry"], p["last_entry"], p["files"]) for p in parts] == [(0, 4, [url]), (4, 9, [url])]
    cfg.write_text(yaml.safe_dump({"fileList": url, "firstEntry": 20, "lastEntry": 10}))
    with pytest.raises(ValueError, match="increasing"):
        _split_skim_partition(str(tmp_path), str(entries.path))


def test_mixed_sizing_profiles_and_explicit_file_policy_use_prepared_inventory(run, tmp_path):
    inventory = tmp_path / "discovery"
    inventory.mkdir()
    sample_files = {name: f"root://pool//store/{name}.root" for name in ("trained", "cold")}
    Path(run.dataset_manifest).write_text(yaml.safe_dump({"datasets": [
        {"name": name, "files": [url]} for name, url in sample_files.items()]}))
    for name, url in sample_files.items():
        (inventory / f"{name}.json").write_text(json.dumps({"sample": name, "files": [url], "groups": [url]}))
    cache = EntryCache(tmp_path / "entries.json")
    cache.put(sample_files["trained"], 25)
    cache.save()
    profile = tmp_path / "profile.json"
    profile.write_text(json.dumps({"schema_version": 1, "datasets": {"trained": {"entries_per_job": 10}}}))
    options = dict(dataset_manifest_path=run.dataset_manifest, file_list_dir=str(inventory), files_per_job=2,
                   entries_per_job=10, jobs_dir=str(tmp_path / "jobs"), outputs_dir=str(tmp_path / "outputs"),
                   partition_profile=str(profile), input_metadata_cache=str(cache.path))
    with patch("rdfproduction.partitioning._query_tree_entries", side_effect=AssertionError("unexpected query")):
        parts = _plan_file_source_jobs(partition="auto", **options)
        with pytest.raises(ValueError, match="partition-profile"):
            _plan_file_source_jobs(partition="file", **options)
        explicit = _plan_file_source_jobs(partition="file", **{**options, "partition_profile": ""})
    assert [(p["first_entry"], p["last_entry"]) for p in parts if p["dataset_name"] == "trained"] == [
        (0, 10), (10, 20), (20, 25)]
    assert len([p for p in parts if p["dataset_name"] == "cold"]) == 1
    assert sorted(p["files"] for p in explicit) == sorted(sample_files.values())


def test_pilots_measure_only_unprofiled_datasets_and_publish_after_all_batches(run, tmp_path, monkeypatch):
    monkeypatch.setenv("RDF_JOB_SIZING_CACHE", str(tmp_path / "sizing-cache"))
    run.file_source = "xrdfs"
    run.sizing_pilot_parallel = 2
    run.sizing_pilot_target_seconds = 900
    run.output_directory = "root://pool//production"
    names = ["known", "a", "b", "c"]
    Path(run.dataset_manifest).write_text(yaml.safe_dump({"datasets": [
        {"name": name, "dtype": "data"} for name in names]}))
    run.partition_profile = str(tmp_path / "profile.json")
    Path(run.partition_profile).write_text(json.dumps({"schema_version": 1,
        "datasets": {"known": {"entries_per_job": 500000}}}))
    directory = Path(run._file_list_dir())
    directory.mkdir()
    for name in names:
        files = [f"root://pool//store/{name}_{suffix}.root" for suffix in ("b", "a")]
        (directory / f"{name}.json").write_text(json.dumps({"sample": name, "files": files, "groups": files}))
    plan = run._prepare_plan()
    assert [batch["datasets"] for batch in plan["batches"]] == [["a", "b"], ["c"]]
    with pytest.raises(RuntimeError, match="Missing successful measurements"):
        run.collect_pilot_results(plan)
    assert not run.pilots_complete() and not run.pilot_result_path.exists()
    measurement = {"prefix": {"events": 10000, "cpu_s": 30, "wall_s": 80},
                   "full": {"events": 100000, "cpu_s": 210, "wall_s": 350}}
    for batch in plan["batches"]:
        child = run.pilot_run(batch)
        assert not child.sizing_pilots and not child.max_retries and child.sizing_pilot_child
        for entry in DatasetManifest.load(child.dataset_manifest).datasets:
            url, = entry.files
            assert url.endswith("_a.root")
            logs = Path(child._run_dir) / "condor_submissions" / entry.name / "condor_logs"
            logs.mkdir(parents=True)
            (logs / "log_100_0.stdout").write_text(
                f"[InputCache] reading statistics reason=end tree=Events file_index=0 file={url} tree_entries=100000\n"
                f"RDF_JOB_SIZING_PILOT={json.dumps(measurement)}\nStage-in time: 2s\nStage-out time: 3s\n")
            (logs / "events.log").write_text(
                "005 (100.000.000) Job terminated.\n(1) Normal termination (return value 0)\n"
                "Usr 0 00:04:00, Sys 0 00:00:00 - Run Remote Usage\n...\n")
    run.collect_pilot_results(plan)
    assert run.pilots_complete()
    result = json.loads(run.pilot_result_path.read_text())
    profile = json.loads(Path(result["profile"]).read_text())["datasets"]
    assert set(profile) == set(names) and profile["known"] == {"entries_per_job": 500000}
    assert profile["a"]["cpu_seconds_per_event"] == pytest.approx(0.003)
    assert profile["a"]["setup_seconds"] == pytest.approx(82.5)
    assert profile["a"]["target_runtime_seconds"] == 900
    assert run.max_runtime == 7200
    Path(result["profile"]).write_text("{}")
    assert not run.pilots_complete()


def test_workload_packing_balances_whole_files_and_pins_preview(run, tmp_path):
    from rdfproduction.jobs.job_config import preview_workload_plan
    from run_bundle import content_digest

    inventory = tmp_path / "discovery"
    inventory.mkdir()
    files = {f"root://pool//store/{label}.root": count for label, count in
             zip("abcdef", [6, 6, 4, 4, 11, 0])}
    cold = "root://pool//store/cold.root"
    Path(run.dataset_manifest).write_text(yaml.safe_dump({"datasets": [
        {"name": "trained", "files": list(files)},
        {"name": "cold", "files": [cold]},
    ]}))
    groups = list(files)
    discovered = inventory / "trained.json"
    discovered.write_text(json.dumps({"sample": "trained", "files": groups,
                                      "groups": [",".join(groups[:4]), ",".join(groups[4:])]}))
    (inventory / "cold.json").write_text(json.dumps({"sample": "cold", "files": [cold]}))
    cache = EntryCache(tmp_path / "entries.json")
    for url, count in files.items():
        cache.put(url, count)
    cache.save()
    profile = tmp_path / "profile.json"
    profile.write_text(json.dumps({"schema_version": 1, "packing": "workload", "min_useful_entries": 2,
                                   "datasets": {"trained": {"entries_per_job": 10}}}))
    inputs = dict(dataset_manifest_path=run.dataset_manifest, file_list_dir=str(inventory),
                  files_per_job=2, partition_profile=str(profile), input_metadata_cache=str(cache.path))
    with patch("rdfproduction.partitioning._query_tree_entries", side_effect=AssertionError("unexpected query")):
        preview = preview_workload_plan(**inputs)
        report = {}
        parts = _plan_file_source_jobs(partition="auto", entries_per_job=10, jobs_dir="", outputs_dir="",
                                       workload_report=report, **inputs)
        discovered.write_text(json.dumps({"sample": "trained", "files": list(reversed(groups)),
                                          "groups": [",".join(reversed(groups[:4])),
                                                     ",".join(reversed(groups[4:]))]}))
        assert preview_workload_plan(**inputs) == preview
        with pytest.raises(ValueError, match="missing cached Runs counts"):
            preview_workload_plan(tree_name="Runs", **inputs)
    assert report == preview
    candidate = [job for job in parts if job["dataset_name"] == "trained"]
    assert [job["planned_entries"] for job in candidate] == [10, 10, 11, 0]
    assert all(not job["first_entry"] and not job["last_entry"] for job in candidate)
    assert sorted(url for job in candidate for url in job["files"].split(",")) == sorted(files)
    assert all(len(job["files"].split(",")) <= 2 for job in candidate)
    trained = report["datasets"]["trained"]
    assert trained["entry_cost_sha256"] == content_digest(files)
    assert trained["jobs_below_min_useful"] == 1
    assert trained["oversized_files"] == [{"file": groups[4], "entries": 11}]
    assert report["datasets"]["cold"]["confidence"] == "no_sizing_evidence"


def test_workload_plan_receipt_changes_execution_identity(run):
    from run_bundle import BundleError, file_digest, record_execution

    bundle = {"bundle_id": "test-bundle"}
    previous = run._bundle_execution_identity(bundle)
    report = {"schema": "rdf-workload-partitions-v1", "tree": "Events", "datasets": {}}
    record_execution(run._workload_plan_path, report)
    current = run._bundle_execution_identity(bundle)
    assert current["partitions"]["workload_plan_sha256"] == file_digest(run._workload_plan_path)
    assert current["execution_id"] != previous["execution_id"]
    record_execution(run._workload_plan_path, report)
    with pytest.raises(BundleError, match="choose a new run name"):
        record_execution(run._workload_plan_path, {**report, "tree": "Runs"})
