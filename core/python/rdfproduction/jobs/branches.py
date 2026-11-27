"""Execute and verify prepared local or Dask partitions."""

from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
from typing import TYPE_CHECKING

from dataset_manifest import DatasetEntry, DatasetManifest
from native_config_io import read_config
from output_schema import ArtifactResolutionStatus, check_cache_validity, write_cache_sidecar

from ..performance import PerformanceRecorder, perf_path_for
from . import output_validation, provenance, staging

if TYPE_CHECKING:
    from .run import ProductionRun


@dataclass
class PreparedPartition:
    run: ProductionRun
    index: int
    dataset: DatasetEntry
    job_dir: str
    config_path: str
    out_dir: str

    @property
    def marker(self):
        suffix = f"_b{self.index}" if self.run.file_source else ""
        return Path(self.run._job_outputs_dir) / f"{self.dataset.name}{suffix}.done"

    @property
    def skim_file(self):
        return os.path.join(self.out_dir, "skim.root")

    def _check_outputs(self):
        config = read_config(self.config_path)
        require_skim = str(config.get("enableSkim", "")).strip().lower() in {"1", "true", "yes", "on"}
        errors = output_validation._skim_job_output_errors(
            dataset_name=self.dataset.name, dtype=self.dataset.dtype, save_path=self.skim_file,
            meta_path=os.path.join(self.out_dir, "meta.root"),
            tree_name=str(config.get("saveTree") or "Events"), require_skim=require_skim)
        return errors, require_skim and not self.run.file_source

    def _provenance_inputs(self):
        return dict(submit_config_path=self.config_path, dataset_manifest_path=self.run.dataset_manifest,
                    extra_input_paths=[self.run.stitch_weights] if self.run.stitch_weights else None)

    def complete(self):
        if not self.marker.is_file():
            return False
        errors, cached = self._check_outputs()
        if cached and not errors:
            current = provenance._build_task_provenance(**self._provenance_inputs())
            status = check_cache_validity(self.skim_file, current_provenance=current, strict=True)
            if status != ArtifactResolutionStatus.COMPATIBLE:
                errors.append(f"skim cache {status.value}")
        if errors:
            self.marker.unlink(missing_ok=True)
            self.run.publish_message(f"[skim] {self.dataset.name}: " + "; ".join(errors))
            return False
        return True

    def execute(self, stream_output=False):
        """Run in the shared-filesystem worker and publish the verified sidecar."""
        if not self.run.file_source and not (self.dataset.files or self.dataset.das):
            raise ValueError(f"Dataset {self.dataset.name!r} has no files or DAS path")
        with PerformanceRecorder(f"skim[{self.dataset.name}/b{self.index}]") as rec:
            result = staging._run_prepared_skim_job(
                shared_dir=self.run._shared_dir, source_job_dir=self.job_dir, exe_relpath=self.run._exe_relpath,
                root_setup=self.run._root_setup_content, container_setup=self.run.container_setup,
                source_config_path=self.config_path, shared_archive_path=self.run._shared_archive_path,
                stream_output=stream_output, worker_number=self.index,
                python_env_name=os.path.basename(self.run._python_env_path() or ""))
        errors, cached = self._check_outputs()
        if errors:
            raise RuntimeError(f"Incomplete outputs for {self.dataset.name!r}: " + "; ".join(errors))
        if cached:
            manifest = provenance._build_skim_manifest(dataset=self.dataset, skim_output_file=self.skim_file,
                                                       **self._provenance_inputs())
            write_cache_sidecar(self.skim_file, manifest)
        self.marker.parent.mkdir(parents=True, exist_ok=True)
        rec.save(perf_path_for(str(self.marker)))
        return result

    def mark_complete(self, result):
        self.marker.write_text(f"status=done\ndataset={self.dataset.name}\nbranch={self.index}\n{result}\n")

    def run_local(self):
        result = self.execute(stream_output=staging._stream_analysis_output())
        self.mark_complete(result)
        self.run.publish_message(f"Skim done for {self.dataset.name!r} branch {self.index}: {result}")


def prepared_partitions(run):
    """Load exactly the partition records published by preparation."""
    path = run.preparation_path
    records = json.loads(path.read_text())
    if not isinstance(records, list) or not records:
        raise ValueError(f"No prepared partitions in {path}")
    datasets = {entry.name: entry for entry in DatasetManifest.load(run.dataset_manifest).datasets}
    partitions = {}
    fields = ("dataset_name", "job_dir", "config_path", "out_dir")
    for index, row in enumerate(records):
        if not isinstance(row, dict) or not all(isinstance(row.get(k), str) and row[k] for k in fields):
            raise ValueError(f"Invalid prepared partition {index} in {path}")
        dataset = datasets.get(row["dataset_name"])
        if dataset is None:
            raise ValueError(f"Unknown dataset in prepared partition {index}: {row['dataset_name']!r}")
        if not Path(row["config_path"]).is_file():
            raise FileNotFoundError(f"Missing prepared configuration for partition {index}: {row['config_path']}")
        partitions[index] = PreparedPartition(run, index, dataset, row["job_dir"], row["config_path"], row["out_dir"])
    return partitions
