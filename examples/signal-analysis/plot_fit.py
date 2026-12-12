"""Write rdf-plot requests for two-channel Combine or Rabbit predictions."""
import argparse
import json
from pathlib import Path

import numpy as np
import yaml


def plot_processes(output, channel, observed, records):
    """Use the backend's total prediction variance, including correlations."""
    from array import array

    import ROOT

    ROOT.gROOT.SetBatch(True)
    ROOT.gStyle.SetOptStat(0)
    edges = np.array(observed["edges"])
    widths = np.diff(edges)
    data = np.array(observed["observation"])
    data_error = np.sqrt(data)
    canvas = ROOT.TCanvas(f"fit_{channel}", "", 1100, 500)
    canvas.Divide(2)
    drawn = []

    def hist(name, values):
        result = ROOT.TH1D(f"{channel}_{name}", "", len(widths), array("d", edges))
        result.SetDirectory(0)
        for index, value in enumerate(values, start=1):
            result.SetBinContent(index, value)
        return result

    for panel, stage in enumerate(("prefit", "postfit"), start=1):
        canvas.cd(panel).SetTicks(1, 1)
        total = np.array(records[stage])
        variance = np.array(records[stage + "_variance"])
        if np.any(~np.isfinite(variance) | (variance < 0.)):
            raise ValueError(f"Invalid total prediction variance for {channel} {stage}")
        error = np.sqrt(variance)
        stack = ROOT.THStack(f"{channel}_{stage}_stack",
                             f"{channel.upper()} {stage};Leading jet p_{{T}} [GeV];Events / bin")
        contributions = records[stage + "_processes"]
        background = hist(stage + "_background", contributions["background"])
        signal = hist(stage + "_signal", contributions["signal"])
        if not np.allclose(np.array(contributions["background"]) + contributions["signal"],
                           total, rtol=2e-5, atol=1e-7):
            raise ValueError(f"Process stack differs from backend total in {channel} {stage}")
        for process, color in ((background, "#6592b8"), (signal, "#e09863")):
            process.SetFillColor(ROOT.TColor.GetColor(color))
            stack.Add(process)
        stack.SetMinimum(0)
        stack.SetMaximum(1.45 * max(np.max(total + error), np.max(data + data_error)))
        stack.Draw("HIST")

        centers = array("d", edges[:-1] + widths / 2)
        band = ROOT.TGraphErrors(len(widths), centers, array("d", total),
                                 array("d", widths / 2), array("d", error))
        band.SetFillColorAlpha(ROOT.kGray + 3, .35)
        band.Draw("2 SAME")
        observation = ROOT.TGraphErrors(len(widths), centers, array("d", data),
                                        array("d", np.zeros_like(data)), array("d", data_error))
        observation.SetMarkerStyle(20)
        observation.Draw("P SAME")
        legend = ROOT.TLegend(.48, .67, .88, .89)
        legend.SetBorderSize(0)
        legend.SetFillStyle(0)
        legend.AddEntry(observation, "Synthetic observation", "p")
        legend.AddEntry(band, "Total prediction #pm1#sigma", "f")
        legend.AddEntry(signal, "Signal", "f")
        legend.AddEntry(background, "Background", "f")
        legend.Draw()
        drawn.extend((stack, background, signal, band, observation, legend))
    for extension in ("png", "pdf"):
        canvas.SaveAs(str(output / f"{channel}-processes.{extension}"))
    canvas.Close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("injection", type=Path, help="injection.json from inject_signal.py")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--combine", type=Path, help="FitDiagnostics ROOT file")
    source.add_argument("--rabbit", type=Path, help="Rabbit histograms.json")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--process-stacks", action="store_true",
                        help="also plot process stacks with the backend's total uncertainty band")
    args = parser.parse_args()
    reference = json.loads(args.injection.read_text())
    args.output.mkdir(parents=True, exist_ok=True)
    plots = []
    predictions = {}
    if args.rabbit:
        result = json.loads(args.rabbit.read_text())
        if args.process_stacks and not result.get("parameter_uncertainties_computed"):
            raise ValueError("Process stacks require the Rabbit total uncertainty from a fit with histogram errors.")
        predictions = result["channels"]
        if args.process_stacks and any(
            f"{stage}_processes" not in record
            for record in predictions.values() for stage in ("prefit", "postfit")
        ):
            raise ValueError("This Rabbit output has no per-process predictions. Run the fit with the current worker.")
    else:
        import uproot
        with uproot.open(args.combine) as result:
            for channel in reference["channels"]:
                predictions[channel] = {}
                for stage, location in (("prefit", "shapes_prefit"), ("postfit", "shapes_fit_s")):
                    histogram = result[f"{location}/{channel}/total"]
                    edges = np.asarray(reference["channels"][channel]["edges"])
                    fit_edges = histogram.axis().edges()
                    if len(fit_edges) != len(edges) or not (
                        np.allclose(fit_edges, edges) or np.array_equal(fit_edges, np.arange(len(edges)))
                    ):
                        raise ValueError(f"Unexpected {stage} binning for {channel}")
                    predictions[channel][stage] = histogram.values().tolist()
                    predictions[channel][stage + "_variance"] = histogram.variances().tolist()
                    if args.process_stacks:
                        predictions[channel][stage + "_processes"] = {
                            process: result[f"{location}/{channel}/{process}"].values().tolist()
                            for process in ("signal", "background")
                        }

    for channel, observed in reference["channels"].items():
        records = predictions[channel]
        if args.process_stacks:
            plot_processes(args.output, channel, observed, records)
        processes = []
        for key, color in (("prefit", "#777777"), ("postfit", "#245E9B")):
            values = records[key]
            variances = records[key + "_variance"]
            if len(values) != len(observed["observation"]):
                raise ValueError(f"Bin count differs for {channel} {key}")
            if not np.all(np.isfinite(values)):
                raise ValueError(f"Nonfinite prediction for {channel} {key}")
            processes.append({"legendLabel": key.capitalize(), "color": color, "overlay": True,
                              "values": values, "variances": variances})
        data = observed["observation"]
        processes.append({"legendLabel": "Fixed synthetic observations", "isData": True,
                          "values": data, "variances": data})
        output = args.output / channel
        plots.append({"kind": "overlay", "drawRatio": False, "experiment": "custom",
                      "experimentLabel": "", "title": f"{channel.upper()}  |  Fixed synthetic observations",
                      "xAxisTitle": "Leading jet p_{T} [GeV]", "yAxisTitle": "Events / bin",
                      "outputFile": str(output.with_suffix(".png")),
                      "additionalOutputs": [str(output.with_suffix(".pdf"))],
                      "binEdges": observed["edges"], "processes": processes})
    (args.output / "plots.yaml").write_text(yaml.safe_dump({"schema_version": 1, "plots": plots}))
    (args.output / "predictions.json").write_text(json.dumps(predictions, indent=2) + "\n")


if __name__ == "__main__":
    main()
