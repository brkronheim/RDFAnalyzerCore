"""Run the signal tutorial from a fresh, independent working directory."""
import argparse
import math
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory


def run(*command, cwd):
    result = subprocess.run(command, cwd=cwd, text=True, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, timeout=90)
    if result.returncode:
        raise RuntimeError(f"{' '.join(command)} exited {result.returncode}\n{result.stdout}")


def histogram(path, name):
    import ROOT

    with ROOT.TFile.Open(str(path)) as source:
        hist = source.Get(f"python_histograms/{name}")
        if not hist:
            raise ValueError(f"Missing histogram {name} in {path}")
        values = [hist.GetBinContent(i) for i in range(1, hist.GetNbinsX() + 1)]
        variances = [hist.GetBinError(i)**2 for i in range(1, hist.GetNbinsX() + 1)]
        return hist.GetEntries(), values, variances


def check(condition, message):
    if not condition:
        raise ValueError(message)


def validate(renderer, work, cms, templates):
    source = Path(__file__).resolve().parent
    for name in ("analysis.py", "make_input.py"):
        shutil.copy2(source / name, work)
    run(sys.executable, "make_input.py", cwd=work)
    run(sys.executable, "analysis.py", "inputs/signal.root", cwd=work)
    run(renderer, "--config", "signal/plots.yaml", "--report", "signal/plots/report.yaml", cwd=work)
    for name, magic in (("n_jet.png", b"\x89PNG"), ("n_jet.pdf", b"%PDF"),
                        ("n_jet_log.png", b"\x89PNG"), ("n_jet_log.pdf", b"%PDF")):
        check((work / "signal" / "plots" / name).read_bytes().startswith(magic), f"Invalid {name}")
    entries, values, variances = histogram(work / "signal/events.metadata.root", "n_jet")
    check(entries == 168 and sum(values) == values[2] == 168, "Unexpected raw jet multiplicity")
    check(math.isclose(sum(variances), 168), "Unexpected raw histogram variance")

    run(sys.executable, "analysis.py", "inputs/signal.root", "--stage", "fit",
        "--weight", "gen", "--normalization", "0.5", "--output", "fit-signal", cwd=work)
    path = work / "fit-signal/events.metadata.root"
    entries, values, variances = histogram(path, "fit_pt_sr")
    check(entries == 98 and values == [20, 10, 5], "Unexpected SR nominal entries or yields")
    check(all(math.isclose(a, b) for a, b in zip(variances, [14, 7, 3.5], strict=True)),
          "Unexpected SR weighted variances")
    check(histogram(path, "fit_pt_sr_jetScaleUp")[0] == 112, "Up variation lost migrated events")
    check(histogram(path, "fit_pt_sr_jetScaleDown")[0] == 84, "Down variation lost migrated events")
    varied_entries, varied_values, varied_variances = histogram(path, "fit_pt_sr_efficiencyUp")
    check(varied_entries == entries and math.isclose(sum(varied_values), sum(values)*1.03),
          "Weight-only variation changed acceptance or has the wrong yield")
    check(math.isclose(sum(varied_variances), sum(variances)*1.03**2),
          "Weight variation did not preserve the squared-weight convention")
    check(histogram(path, "dijet_mass")[0] == 168, "Dijet selection lost fixture entries")

    if templates:
        import json

        for name in ("prepare_fit.py", "model.yaml"):
            shutil.copy2(source / name, work)
        run(sys.executable, "analysis.py", "inputs/background.root", "--stage", "fit",
            "--weight", "gen", "--normalization", "0.25", "--output", "fit-background", cwd=work)
        run(sys.executable, "prepare_fit.py", "model.yaml", cwd=work)
        summary = json.loads((work / "cards/template_summary.json").read_text())
        sr = summary["sr"]
        check(sr["edges"] == [100, 150, 200, 250] and sr["expected_at_r1"] == [40, 20, 15],
              "Prepared template binning or Asimov expectation changed")
        check(sr["processes"]["signal"]["variances"] == [14, 7, 3.5],
              "Preparation changed the input weighted variances")
        check({effect["name"] for effect in sr["effects"]} == {"jetScale", "efficiency", "background_norm"},
              "Preparation lost nuisance coverage")

    if cms:
        import yaml

        run(sys.executable, "analysis.py", "inputs/signal.root", "--stage", "objects",
            "--weight", "gen", "--cms-era", "22pre", "--met", "--output", "corrected", cwd=work)
        run(renderer, "--config", "corrected/plots.yaml", cwd=work)
        path = work / "corrected/events.metadata.root"
        requests = yaml.safe_load((work / "corrected/plots.yaml").read_text())["plots"]
        for key, raw in (("leading_jet_pt", "raw_leading_jet_pt"), ("met", "raw_met")):
            plot = next(p for p in requests if Path(p["outputFile"]).stem == key)
            plotted = {process["histogramName"] for process in plot["processes"]}
            check({key, raw, *(f"{key}_{label}" for label in ("totalUp", "totalDown", "jerUp", "jerDown"))} == plotted,
                  f"Missing raw, nominal or variation curves for {key}")
            nominal = histogram(path, key)[1]
            check(nominal != histogram(path, raw)[1], f"No observable change after correcting {key}")
            for variation in ("totalUp", "totalDown", "jerUp", "jerDown"):
                check(histogram(path, f"{key}_{variation}")[0] == 168, f"Incomplete {key} {variation}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--renderer", default=shutil.which("rdf-plot"))
    parser.add_argument("--cms", action="store_true", help="also use the CVMFS Summer22 correction payload")
    parser.add_argument("--templates", action="store_true", help="also prepare and validate the statistical templates")
    args = parser.parse_args()
    if not args.renderer:
        parser.error("put rdf-plot on PATH or pass --renderer")
    with TemporaryDirectory(prefix="rdf-signal-tutorial-") as directory:
        validate(str(Path(args.renderer).resolve()), Path(directory), args.cms, args.templates)
    print("Signal tutorial verified through rendering and systematic histograms.")


if __name__ == "__main__":
    main()
