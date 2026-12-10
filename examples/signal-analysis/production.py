"""Prepare a local two-sample campaign or execute one staged tutorial job."""
import argparse
from pathlib import Path

import yaml

from analysis import book_histograms
from rdfanalysis import Analysis, AnalysisConfig


def prepare():
    import ROOT
    from run_bundle import compile_config_bundle

    root = Path.cwd()
    parts = root / "parts"
    parts.mkdir()
    datasets = []
    for sample, entries, sumw, xsec in (("signal", 168, 120, 0.06),
                                      ("background", 672, 480, 0.12)):
        frame = ROOT.RDataFrame("Events", str(root / "inputs" / f"{sample}.root"))
        files = []
        for part in range(2):
            path = parts / f"{sample}_{part}.root"
            frame.Range(part * entries // 2, (part + 1) * entries // 2).Snapshot("Events", str(path))
            files.append(str(path))
        datasets.append({"name": sample, "files": files, "dtype": "mc",
                         "xsec": xsec, "sum_weights": sumw})

    for path, data in {
        "datasets.yaml": {"datasets": datasets},
        "worker.yaml": {"enableSkim": False, "threads": 1, "tutorial_luminosity_pb": 1000.,
                        "sampleConfig": "datasets.yaml"},
        "production-spec.yaml": {
            "version": 1, "name": "tutorial", "backend": "local", "state_root": "state",
            "python": {"entrypoint": "production.py", "modules": {"analysis.py": "analysis.py"}},
            "submit_config": "bundle/submit_config.yaml",
            "dataset_manifest": "bundle/dataset_manifest.yaml",
            "options": {"make_test_job": False, "file_source": "manifest",
                        "files_per_job": 1, "partition": "file"},
        },
        "campaign.yaml": {"eras": {"tutorial": "production-spec.yaml"}, "output_root": "results"},
    }.items():
        Path(path).write_text(yaml.safe_dump(data))
    compile_config_bundle("worker.yaml", "bundle", asset_keys=("sampleConfig",))


def run_job(path):
    config = yaml.safe_load(Path(path).read_text())
    sources = config["fileList"]
    if isinstance(sources, str):
        sources = sources.split(",")
    weight = float(config["tutorial_luminosity_pb"]) * float(config["xsec"]) / float(config["sum_weights"])
    analysis = Analysis(AnalysisConfig(
        files=sources, tree="Events", output=config["saveFile"], skim=False,
        persist_histograms=True, systematics=True,
        options={"metaFile": config["metaFile"], "name": config["name"],
                 "enableCounters": "true", "counterWeightBranch": "genWeight"},
    ))
    book_histograms(analysis, "fit", "gen", weight, {"jet_pt": "Jet_pt", "jet_mass": "Jet_mass"})
    analysis.run()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", nargs="?", help="staged worker settings")
    parser.add_argument("--prepare", action="store_true", help="prepare a fresh local campaign")
    args = parser.parse_args()
    if args.prepare == bool(args.config):
        parser.error("provide either --prepare or the staged settings file")
    if args.prepare:
        prepare()
    else:
        run_job(args.config)


if __name__ == "__main__":
    main()
