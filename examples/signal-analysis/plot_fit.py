"""Write rdf-plot requests for two-channel Combine or Rabbit predictions."""
import argparse
import json
from pathlib import Path

import numpy as np
import yaml


def plot_processes(output, channel, observed, records):
    """Use the backend's total prediction variance, including correlations."""
    import matplotlib.pyplot as plt

    edges = np.array(observed["edges"])
    widths = np.diff(edges)
    figure, axes = plt.subplots(1, 2, sharey=True, figsize=(10, 4.5), layout="constrained")
    for axis, stage in zip(axes, ("prefit", "postfit")):
        total = np.array(records[stage])
        variance = np.array(records[stage + "_variance"])
        if np.any(~np.isfinite(variance) | (variance < 0.)):
            raise ValueError(f"Invalid total prediction variance for {channel} {stage}")
        error = np.sqrt(variance)
        base = np.zeros_like(total)
        for process, color in (("background", "#6592b8"), ("signal", "#e09863")):
            values = np.array(records[stage + "_processes"][process])
            axis.bar(edges[:-1], values, widths, bottom=base, align="edge", color=color,
                     label=process.capitalize())
            base += values
        if not np.allclose(base, total, rtol=2e-5, atol=1e-7):
            raise ValueError(f"Process stack differs from Combine total in {channel} {stage}")
        axis.stairs(total + error, edges, baseline=total - error, fill=True,
                    alpha=.25, color="black", label="Total prediction ±1σ")
        data = np.array(observed["observation"])
        axis.errorbar(edges[:-1] + widths / 2, data, yerr=np.sqrt(data), color="black",
                      linestyle="none", marker="o", label="Synthetic observation")
        axis.set(title=f"{channel.upper()} {stage}", xlabel="Leading jet pT [GeV]")
    axes[0].set_ylabel("Events / bin")
    axes[1].legend(fontsize="small")
    for extension in ("png", "pdf"):
        figure.savefig(output / f"{channel}-processes.{extension}")
    plt.close(figure)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("injection", type=Path, help="injection.json from inject_signal.py")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--combine", type=Path, help="FitDiagnostics ROOT file")
    source.add_argument("--rabbit", type=Path, help="Rabbit histograms.json")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--combine-processes", action="store_true",
                        help="also plot Combine process stacks with the total covariance band")
    args = parser.parse_args()
    if args.combine_processes and not args.combine:
        parser.error("--combine-processes requires --combine")
    reference = json.loads(args.injection.read_text())
    args.output.mkdir(parents=True, exist_ok=True)
    plots = []
    predictions = {}
    if args.rabbit:
        predictions = json.loads(args.rabbit.read_text())["channels"]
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
                    if args.combine_processes:
                        predictions[channel][stage + "_processes"] = {
                            process: result[f"{location}/{channel}/{process}"].values().tolist()
                            for process in ("signal", "background")
                        }

    for channel, observed in reference["channels"].items():
        records = predictions[channel]
        if args.combine_processes:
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
