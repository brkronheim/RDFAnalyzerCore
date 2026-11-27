"""Render the region plots declared for a merged histogram manifest."""

import json
from pathlib import Path

from native_config_io import load_yaml_document
from output_schema import OutputManifest
from run_bundle import atomic_directory
from .performance import PerformanceRecorder


def load_plot_configs(path):
    configs = load_yaml_document(path, typed=True)
    if isinstance(configs, dict):
        if type(configs.get("schema_version")) is not int or configs["schema_version"] != 1:
            raise ValueError(f"{path}: plot mappings require schema_version: 1")
        configs = configs.get("plots")
    if not isinstance(configs, list) or not configs or not all(isinstance(cfg, dict) for cfg in configs):
        raise ValueError(f"Expected a nonempty list of plot requests in {path}")
    return configs


def _expand_region(value, region):
    if isinstance(value, str):
        return value.replace("{region}", region)
    if isinstance(value, list):
        return [_expand_region(item, region) for item in value]
    if isinstance(value, dict):
        return {key: _expand_region(item, region) for key, item in value.items()}
    return value


def render_manifest_plots(manifest_path, plot_config, output_dir):
    """Publish the images and provenance together after every render succeeds."""
    manifest_path = Path(manifest_path).resolve()
    output_dir = Path(output_dir).resolve()
    manifest = OutputManifest.load_yaml(str(manifest_path))
    meta = manifest.histograms.output_file if manifest.histograms else ""
    if not meta:
        raise ValueError(f"No histogram file declared in {manifest_path}")
    if "://" not in meta:
        meta = str((manifest_path.parent / meta).resolve())
        if not Path(meta).is_file():
            raise FileNotFoundError(meta)
    configs = load_plot_configs(plot_config)
    regions = [region.name for region in manifest.regions if region.name]

    import rdfanalyzer

    with atomic_directory(output_dir) as staging:
        requests = []
        products = set()
        for config in configs:
            for region in regions or [""]:
                request = _expand_region(config, region)
                request.setdefault("metaFile", meta)
                request.setdefault("title", region)
                extra = request.get("additionalOutputs", [])
                if not isinstance(extra, list):
                    raise ValueError("additionalOutputs must be a list of image paths")
                outputs = []
                for name in [request.get("outputFile", "plot.pdf"), *extra]:
                    if not isinstance(name, str) or not name:
                        raise ValueError("Plot outputs must be nonempty paths")
                    relative = Path(region) / name
                    if relative.is_absolute() or ".." in relative.parts or relative in products:
                        raise ValueError(f"Expected a unique output inside {output_dir}: {relative}")
                    products.add(relative)
                    path = staging / relative
                    path.parent.mkdir(parents=True, exist_ok=True)
                    outputs.append(str(path))
                request["outputFile"], request["additionalOutputs"] = outputs[0], outputs[1:]
                requests.append(request)

        with PerformanceRecorder("manifest_plots") as rec:
            native = rdfanalyzer.PlottingUtility.parseRequests(json.dumps(requests))
            results = rdfanalyzer.PlottingUtility().makeStackPlots(native)
        if len(results) != len(requests):
            raise RuntimeError(f"Expected {len(requests)} plot results, received {len(results)}")
        for request, result in zip(requests, results):
            if not result.success:
                raise RuntimeError(f"Rendering {request['outputFile']} failed: {result.message}")
        for product in products:
            path = staging / product
            if not path.is_file() or not path.stat().st_size:
                raise RuntimeError(f"Renderer did not produce {product}")
        rec.save(str(staging / "manifest_plot.perf.json"))
        report = {
            "manifest_path": str(manifest_path),
            "manifest_framework_hash": manifest.framework_hash,
            "manifest_user_repo_hash": manifest.user_repo_hash,
            "regions": regions,
            "n_plot_configs": len(configs),
            "plots_created": [str(output_dir / product) for product in sorted(products)],
            "warnings": [warning for result in results for warning in result.warnings],
        }
        (staging / "provenance.json").write_text(json.dumps(report, indent=2) + "\n")
