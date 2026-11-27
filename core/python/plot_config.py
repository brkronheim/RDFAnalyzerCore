"""Build native plotting requests for Python callers."""
from __future__ import annotations

import json


def build_plot_request(
    meta_file: str,
    output_file: str,
    title: str,
    x_axis_title: str,
    y_axis_title: str,
    log_y: bool,
    draw_ratio: bool,
    processes_cfg: list,
    rdfanalyzer,
):
    """Build a :class:`rdfanalyzer.PlotRequest` from plain Python objects."""

    req = rdfanalyzer.PlotRequest()
    req.metaFile = meta_file
    req.outputFile = output_file
    req.title = title
    req.xAxisTitle = x_axis_title
    req.yAxisTitle = y_axis_title
    req.logY = log_y
    req.drawRatio = draw_ratio

    procs = []
    for cfg in processes_cfg:
        proc = rdfanalyzer.PlotProcessConfig()
        proc.directory = cfg.get("directory", "")
        proc.histogramName = cfg.get("histogramName", "")
        proc.legendLabel = cfg.get("legendLabel", "")
        proc.color = int(cfg.get("color", 1))
        proc.scale = float(cfg.get("scale", 1.0))
        proc.normalizationHistogram = cfg.get("normalizationHistogram", "")
        proc.isData = bool(cfg.get("isData", False))
        procs.append(proc)

    req.processes = procs
    return req


def apply_plot_options(request, config, rdfanalyzer):
    """Copy optional settings through the shared, versioned C++ parser.

    Legacy callers can still build basic requests without the extended API.
    The parser handles enums, styles, nuisances, and input arrays identically
    for the compiled CLI, Python, and LAW tasks.
    """
    if not hasattr(rdfanalyzer.PlottingUtility, "parseRequests"):
        return request
    base = {
        "metaFile": request.metaFile,
        "outputFile": request.outputFile,
        "title": request.title,
        "xAxisTitle": request.xAxisTitle,
        "yAxisTitle": request.yAxisTitle,
        "logY": request.logY,
        "drawRatio": request.drawRatio,
    }
    base.update(config)
    # The output path and region-expanded title were resolved by the workflow.
    base["outputFile"] = request.outputFile
    base["title"] = request.title
    return rdfanalyzer.PlottingUtility.parseRequests(json.dumps([base]))[0]
