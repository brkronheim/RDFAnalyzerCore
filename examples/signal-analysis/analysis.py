"""Book signal histograms and write an rdf-plot request. All event code runs in C++."""
import argparse
from itertools import cycle
import json
from pathlib import Path

import yaml

from rdfanalysis import Analysis, AnalysisConfig


def book_objects(analysis, pt, mass):
    analysis.define("jet_mask", f"{pt} > 30.f && abs(Jet_eta) < 2.4f", [pt, "Jet_eta"])
    analysis.define("selected_pt", f"{pt}[jet_mask]", [pt, "jet_mask"])
    analysis.define("selected_eta", "Jet_eta[jet_mask]", ["Jet_eta", "jet_mask"])
    analysis.define("selected_phi", "Jet_phi[jet_mask]", ["Jet_phi", "jet_mask"])
    analysis.define("selected_mass", f"{mass}[jet_mask]", [mass, "jet_mask"])
    analysis.define("jet_order", "Reverse(Argsort(selected_pt))", ["selected_pt"])
    analysis.define("leading_pt", "selected_pt.empty() ? -1.f : selected_pt[jet_order[0]]",
                    ["selected_pt", "jet_order"])
    analysis.define("dijet_mass", """[&]() {
        if (jet_order.size() < 2) return -1.;
        auto p4 = [&](auto i) {
            return ROOT::Math::PtEtaPhiMVector(selected_pt[i], selected_eta[i],
                                               selected_phi[i], selected_mass[i]);
        };
        return (p4(jet_order[0]) + p4(jet_order[1])).M();
        }()""", ["jet_order", "selected_pt", "selected_eta", "selected_phi", "selected_mass"])
    analysis.define("two_jets", "jet_order.size() >= 2", ["jet_order"])
    analysis.define("pass_signal", "two_jets && leading_pt >= 100.f", ["two_jets", "leading_pt"])
    analysis.define("pass_control", "two_jets && leading_pt < 100.f", ["two_jets", "leading_pt"])
    analysis.region("inclusive", "two_jets")
    analysis.region("sr", "pass_signal")
    analysis.region("cr", "pass_control")


def book_histograms(analysis, stage, weight_mode, normalization, columns, *,
                    corrected=False, met=False):
    """Share the event graph between the interactive example and production."""
    analysis.count("input")
    components = {}
    variations = {}
    if weight_mode == "gen":
        components["generator"] = "genWeight"
    if stage == "fit":
        # Teaching-only shifts. Keep the input row when its varied jets cross a cut.
        if not corrected:
            analysis.define("Jet_pt_scale_up", "Jet_pt * 1.05f", ["Jet_pt"])
            analysis.define("Jet_pt_scale_down", "Jet_pt * 0.95f", ["Jet_pt"])
            analysis.register_variation_pair("Jet_pt", "jetScale", "Jet_pt_scale_up", "Jet_pt_scale_down")
        analysis.define("efficiency", "1.")
        analysis.define("efficiency_up", "1.03")
        analysis.define("efficiency_down", "0.97")
        components["efficiency"] = "efficiency"
        variations["efficiency"] = ("efficiency", "efficiency_up", "efficiency_down")
    weight = ""
    if components:
        weight = analysis.weights(components, variations=variations,
                                  normalizations={"sample": normalization})["Nominal"]

    axes = {"n_jet": "Jet multiplicity"}
    analysis.histogram("n_jet", "nJet", 12, 0, 12, weight=weight)
    if stage != "branch":
        book_objects(analysis, columns["jet_pt"], columns["jet_mass"])
        axes.update(leading_jet_pt="Leading selected jet p_{T} [GeV]", dijet_mass="Dijet mass [GeV]")
        analysis.histogram("dijet_mass", "dijet_mass", 24, 0, 480, region="inclusive", weight=weight)
        for label in analysis.variation_labels:
            suffix = "" if label == "Nominal" else "_" + label
            analysis.histogram("leading_jet_pt" + suffix, "leading_pt", 25, 0, 250,
                               weight=weight, region="inclusive", variation=label)
            if stage == "fit":
                for region, bins, low, high in (("sr", 3, 100, 250), ("cr", 3, 25, 100)):
                    analysis.histogram(f"fit_pt_{region}{suffix}", "leading_pt", bins, low, high,
                                       weight=weight, region=region, variation=label)
        if corrected:
            # Build the same jet selection and multiplicity requirement on raw input.
            analysis.define("raw_selected_pt", "Jet_pt[Jet_pt > 30.f && abs(Jet_eta) < 2.4f]",
                            ["Jet_pt", "Jet_eta"])
            analysis.define("raw_two_jets", "raw_selected_pt.size() >= 2", ["raw_selected_pt"])
            analysis.define("raw_leading_pt", "raw_selected_pt.empty() ? -1.f : Max(raw_selected_pt)",
                            ["raw_selected_pt"])
            analysis.histogram("raw_leading_jet_pt", "raw_leading_pt", 25, 0, 250,
                               weight=weight, selection="raw_two_jets")
        if met:
            analysis.define("input_met", "PuppiMET_pt", ["PuppiMET_pt"])
            axes.update(met="Type-1 PUPPI missing p_{T} [GeV]", raw_met="Input PUPPI missing p_{T} [GeV]")
            for label in analysis.variation_labels:
                suffix = "" if label == "Nominal" else "_" + label
                analysis.histogram("met" + suffix, columns["met_pt"], 100, 0, 250,
                                   weight=weight, variation=label)
            analysis.histogram("raw_met", "input_met", 100, 0, 250, weight=weight)

    return axes


def write_plots(analysis, output, sample, axes, shape):
    histograms = analysis.histograms
    plots = []
    for name, axis in axes.items():
        series = [(name, sample)]
        reference = {"leading_jet_pt": "raw_leading_jet_pt", "met": "raw_met"}.get(name)
        if reference in histograms:
            series[0] = (name, sample + " (corrected)")
            series.append((reference, "NanoAOD input"))
            series.extend((f"{name}_{label}", label) for label in analysis.variation_labels
                          if label not in {"Nominal", "efficiencyUp", "efficiencyDown"})
        processes = []
        colors = cycle(("#275E9B", "#545454", "#B9393E", "#298057", "#8E54A3", "#C47720"))
        for (key, label), color in zip(series, colors):
            process = {"directory": "python_histograms", "histogramName": key,
                       "legendLabel": label, "color": color, "overlay": key != name}
            if shape:
                integral = sum(histograms[key]["sumw"][1:-1])
                if integral <= 0:
                    raise ValueError(f"Shape normalization needs a positive in-range sumw for {key}")
                process["scale"] = 1 / integral
            processes.append(process)
        for log in (False, True):
            stem = output / "plots" / (name + ("_log" if log else ""))
            plots.append({
                "metaFile": analysis.config.native_config()["metaFile"],
                "outputFile": str(stem.with_suffix(".png")),
                "additionalOutputs": [str(stem.with_suffix(".pdf"))],
                "experiment": "custom", "experimentLabel": "",
                "xAxisTitle": axis, "yAxisTitle": "Fraction / bin" if shape else "Events / bin",
                "kind": "overlay" if len(processes) > 1 else "stack", "drawRatio": False,
                "logY": log, "processes": processes,
            })
    (output / "plots.yaml").write_text(yaml.safe_dump({"schema_version": 1, "plots": plots}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="+", help="local ROOT files or root:// URLs")
    parser.add_argument("--tree", default="Events")
    parser.add_argument("--output", type=Path, default=Path("signal"))
    parser.add_argument("--sample", default="Tutorial signal", help="plot legend label")
    parser.add_argument("--stage", choices=("branch", "objects", "fit"), default="branch")
    parser.add_argument("--weight", choices=("unit", "gen"), default="unit")
    parser.add_argument("--normalization", type=float, default=1.,
                        help="explicit luminosity [pb^-1] times cross section [pb] / generated sumw")
    parser.add_argument("--shape", action="store_true", help="normalize plots to unit in-range integral")
    parser.add_argument("--cms-era", help="enable AK4 JEC and MC JER in this explicit era")
    parser.add_argument("--cms-registry", help="era/payload registry YAML")
    parser.add_argument("--cms-overrides", type=Path, help="JSON with explicit CMS payload overrides")
    parser.add_argument("--jes", choices=("total", "none"), default="total")
    parser.add_argument("--met", action="store_true", help="apply Type-1 PUPPI MET with CMS corrections")
    parser.add_argument("--inspect", action="store_true", help="print input columns and exit")
    args = parser.parse_args()
    if (args.met or args.cms_registry or args.cms_overrides) and not args.cms_era:
        parser.error("specify --cms-era with CMS recipe options")
    if args.cms_era and args.stage == "branch":
        parser.error("CMS corrections require --stage objects or fit")
    if args.stage == "fit" and args.weight != "gen":
        parser.error("the synthetic fit uses signed generator weights. Set --weight gen.")
    if args.weight == "unit" and args.normalization != 1:
        parser.error("use --weight gen when applying a sample normalization")

    output = args.output.resolve()
    analysis = Analysis(AnalysisConfig(
        files=args.inputs, tree=args.tree, output=str(output / "events.root"),
        skim=False, persist_histograms=True, systematics=args.stage == "fit" or bool(args.cms_era),
        options={"calibrationFailurePolicy": "error"} if args.cms_era else {},
    ))
    if args.inspect:
        for name in sorted(analysis.columns):
            print(name)
        return

    required = {"nJet"}
    if args.stage != "branch":
        required |= {"Jet_pt", "Jet_eta", "Jet_phi", "Jet_mass"}
    if args.weight == "gen":
        required.add("genWeight")
    missing = required.difference(analysis.columns)
    if missing:
        parser.error(f"missing columns in {args.tree}: {', '.join(sorted(missing))}. Use --inspect.")
    output.mkdir(parents=True, exist_ok=True)
    (output / "plots").mkdir(exist_ok=True)
    if Path(analysis.config.native_config()["metaFile"]).exists():
        parser.error("metadata already exists. Choose a fresh --output directory.")

    columns = {"jet_pt": "Jet_pt", "jet_mass": "Jet_mass"}
    if args.cms_era:
        from rdfanalyzer_cms import CmsCorrections
        recipe = CmsCorrections(
            era=args.cms_era, jes=args.jes, registry=args.cms_registry, met_type1=args.met,
            overrides=json.loads(args.cms_overrides.read_text()) if args.cms_overrides else {},
        )
        recipe.validate("assets").raise_if_invalid()
        columns = recipe.apply(analysis)
        print("CMS recipe:", recipe.as_mapping())
        print("Corrected columns:", columns)

    axes = book_histograms(analysis, args.stage, args.weight, args.normalization,
                           columns, corrected=bool(args.cms_era), met=args.met)
    print("Variations:", ", ".join(analysis.variation_labels))
    analysis.run()
    print("Counts:", analysis.counts)
    print("Metadata:", analysis.config.native_config()["metaFile"])
    write_plots(analysis, output, args.sample, axes, args.shape)
    print("Render with rdf-plot --config", output / "plots.yaml")


if __name__ == "__main__":
    main()
