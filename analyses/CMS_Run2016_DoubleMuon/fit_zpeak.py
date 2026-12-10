#!/usr/bin/env python3
"""Build analytic workspaces, datacards and RooFit overlays for the Run2016G dimuon example."""
from __future__ import annotations

import argparse
import math
import os
import sys
from pathlib import Path

import yaml

_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
_REPO_ROOT = os.path.abspath(os.path.join(_SCRIPT_DIR, "..", ".."))
_CORE_PYTHON = os.path.join(_REPO_ROOT, "core", "python")
if _CORE_PYTHON not in sys.path:
    sys.path.insert(0, _CORE_PYTHON)

from analytic_datacards import configured_rates, write_rate_card

from statistical_inference.manifest_fits import (
    _build_analytic_workspace as build_workspace,
    _write_analytic_datacard as write_datacard,
    _write_analytic_combined_datacard as write_combined_datacard,
)

import ROOT  # type: ignore

ROOT.gROOT.SetBatch(True)
ROOT.RooMsgService.instance().setGlobalKillBelow(ROOT.RooFit.WARNING)

# Default paths (relative to repo root)
# ---------------------------------------------------------------------------
DEFAULT_WS_CFG = os.path.join(_SCRIPT_DIR, "zpeak_workspace.yaml")
DEFAULT_INPUT  = os.path.join(_SCRIPT_DIR, "output", "dimuon_zpeak_fit.root")
DEFAULT_OUTDIR = os.path.join(_SCRIPT_DIR, "zpeak_fit")


def find_histogram(root_file: ROOT.TFile, hist_name: str) -> tuple[ROOT.TH1 | None, str | None]:
    """Return a histogram and its path from common or nested output layouts."""
    candidate_paths = [
        f"histograms/{hist_name}",
        f"Default_Default/Default/{hist_name}",
        hist_name,
    ]
    for hist_path in candidate_paths:
        hist = root_file.Get(hist_path)
        if hist and hist.InheritsFrom("TH1"):
            return hist, hist_path

    def _walk(directory: ROOT.TDirectory, prefix: str = "") -> tuple[ROOT.TH1 | None, str | None]:
        for key in directory.GetListOfKeys():
            name = key.GetName()
            obj = key.ReadObj()
            obj_path = f"{prefix}/{name}" if prefix else name
            if obj.InheritsFrom("TH1") and name == hist_name:
                return obj, obj_path
            if obj.InheritsFrom("TDirectory"):
                found_hist, found_path = _walk(obj, obj_path)
                if found_hist:
                    return found_hist, found_path
        return None, None

    return _walk(root_file)


# ---------------------------------------------------------------------------
# Workspace building (delegates to combine_tasks helpers when available)
# ---------------------------------------------------------------------------

def save_fit_plot(ws: ROOT.RooWorkspace, channel: str, out_dir: Path) -> tuple[str, int]:
    """Fit the analytic model to the channel data and save a PNG overlay."""
    obs = ws.var("mass")
    data = ws.data(f"data_obs_{channel}")
    model = ws.pdf(f"model_{channel}")
    sig_pdf = ws.pdf(f"sig_{channel}")
    bkg_pdf = ws.pdf(f"bkg_{channel}")

    if not obs or not data or not model or not sig_pdf or not bkg_pdf:
        raise RuntimeError(f"Workspace for channel '{channel}' is missing required RooFit objects")

    fit_result = model.fitTo(
        data,
        ROOT.RooFit.Save(True),
        ROOT.RooFit.PrintLevel(-1),
        ROOT.RooFit.PrintEvalErrors(-1),
        ROOT.RooFit.Warnings(False),
        ROOT.RooFit.Verbose(False),
    )

    frame = obs.frame(ROOT.RooFit.Title(f"Z peak fit: {channel}"))
    data.plotOn(frame, ROOT.RooFit.Name("data"))
    model.plotOn(frame, ROOT.RooFit.Name("model"), ROOT.RooFit.LineColor(ROOT.kBlue + 1))
    model.plotOn(
        frame,
        ROOT.RooFit.Name("background"),
        ROOT.RooFit.Components(f"bkg_{channel}"),
        ROOT.RooFit.LineColor(ROOT.kRed + 1),
        ROOT.RooFit.LineStyle(ROOT.kDashed),
    )
    model.plotOn(
        frame,
        ROOT.RooFit.Name("signal"),
        ROOT.RooFit.Components(f"sig_{channel}"),
        ROOT.RooFit.LineColor(ROOT.kGreen + 2),
        ROOT.RooFit.LineStyle(ROOT.kDotted),
    )

    canvas = ROOT.TCanvas(f"c_{channel}", f"fit_{channel}", 900, 700)
    canvas.cd()
    frame.GetXaxis().SetTitle("m_{#mu#mu} [GeV]")
    frame.GetYaxis().SetTitle("Events / bin")
    frame.Draw()

    legend = ROOT.TLegend(0.58, 0.68, 0.88, 0.88)
    legend.SetBorderSize(0)
    legend.SetFillStyle(0)
    legend.AddEntry(frame.findObject("data"), "Data", "pe")
    legend.AddEntry(frame.findObject("model"), "Total fit", "l")
    legend.AddEntry(frame.findObject("signal"), "Signal", "l")
    legend.AddEntry(frame.findObject("background"), "Background", "l")
    legend.Draw()

    fit_label = ROOT.TLatex()
    fit_label.SetNDC(True)
    fit_label.SetTextSize(0.03)
    fit_label.DrawLatex(0.16, 0.88, f"fit status = {fit_result.status()}, covQual = {fit_result.covQual()}")
    fit_label.DrawLatex(0.16, 0.84, f"#chi^{{2}}/ndf = {frame.chiSquare():.3f}")

    plot_path = out_dir / f"fit_{channel}.png"
    canvas.SaveAs(str(plot_path))
    canvas.Close()
    status = fit_result.status()
    print(f"  RooFit status = {status}, covQual = {fit_result.covQual()}")
    return str(plot_path), status


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--workspace-config", default=DEFAULT_WS_CFG,
        help=(
            "Path to workspace config YAML "
            f"(default: {os.path.basename(DEFAULT_WS_CFG)})"
        ),
    )
    parser.add_argument(
        "--input", default=DEFAULT_INPUT,
        help=f"Input ROOT file with analysis histograms (default: {DEFAULT_INPUT})",
    )
    parser.add_argument(
        "--outdir", default=DEFAULT_OUTDIR,
        help=f"Output directory for workspaces and datacards (default: {DEFAULT_OUTDIR})",
    )
    parser.add_argument(
        "--strict", action="store_true",
        help="Require a 1D histogram with at least 10 in-range events and RooFit status 0 for every configured channel.",
    )
    args = parser.parse_args()

    # ---- Load workspace config -------------------------------------------
    ws_cfg_path = os.path.abspath(args.workspace_config)
    if not os.path.exists(ws_cfg_path):
        sys.exit(f"ERROR: workspace config not found: {ws_cfg_path}")
    with open(ws_cfg_path) as fh:
        ws_cfg = yaml.safe_load(fh)
    rates = configured_rates(ws_cfg)

    out = Path(args.outdir).resolve()
    out.mkdir(parents=True, exist_ok=True)

    # ---- Open analysis ROOT file ----------------------------------------
    root_file = ROOT.TFile.Open(os.path.abspath(args.input), "READ")
    if not root_file or root_file.IsZombie():
        sys.exit(f"ERROR: cannot open {args.input}")

    active_channels: list[str] = []

    for ch_cfg in ws_cfg.get("channels", []):
        channel  = ch_cfg["name"]
        hist_key = ch_cfg["histogram"]
        label    = ch_cfg.get("label", channel)

        print(f"\n{'─' * 60}")
        print(f" Channel: {channel}  ({label})")
        print(f"{'─' * 60}")

        hist, hist_path = find_histogram(root_file, hist_key)
        if not hist or hist.IsZombie() or hist.GetDimension() != 1:
            message = f"Missing 1D histogram '{hist_key}' for channel '{channel}'. Use the nominal TH1 projection."
            if args.strict or rates is not None:
                sys.exit(message)
            print(f"  WARNING: {message} Skipping.")
            continue

        hist.SetDirectory(0)
        print(f"  Histogram : {hist_path}")
        n_obs = hist.Integral()
        print(f"  Events in fit range: {n_obs:.0f}")

        if not math.isfinite(n_obs) or n_obs < 10:
            if args.strict or rates is not None:
                sys.exit(f"Channel '{channel}' requires at least 10 in-range events, found {n_obs}.")
            print(f"  WARNING: too few events ({n_obs:.0f}) — skipping channel.")
            continue

        ws      = build_workspace(ws_cfg, hist, channel)
        ws_path = str(out / f"ws_{channel}.root")
        ws_file = ROOT.TFile(ws_path, "RECREATE")
        ws.Write()
        ws_file.Close()
        print(f"  Workspace : {ws_path}")

        if rates is None:
            card_path = write_datacard(channel, n_obs, ws_path, str(out))
        else:
            card_path = write_rate_card([channel], rates, out, tag=channel)
        print(f"  Datacard  : {card_path}")

        plot_path, status = save_fit_plot(ws, channel, out)
        if args.strict and status != 0:
            sys.exit(f"Channel '{channel}' returned RooFit status {status}.")
        print(f"  Plot      : {plot_path}")
        active_channels.append(channel)

    root_file.Close()

    if not active_channels:
        sys.exit("ERROR: no channels with sufficient statistics.")

    if rates is None:
        combined_card = write_combined_datacard(active_channels, str(out))
    else:
        combined_card = write_rate_card(active_channels, rates, out, tag="combined")
    print(f"\nCombined datacard : {combined_card}")


if __name__ == "__main__":
    main()
