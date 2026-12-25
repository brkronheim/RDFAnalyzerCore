# Systematic graph and SDK development notes

This record describes an unpublished development candidate. See the [cumulative v1.2.0 release notes](../v1.2.0/RELEASE_NOTES.md).

This development snapshot introduced stricter systematic graph checks and expanded the standalone SDK examples.

- Set `strictSystematics: true` in native settings or `strict_systematics=True`
  in Python to catch duplicate producers, missing shifted inputs, and late
  remapping of consumed quantities during booking. Register source shifts
  before derived observables, weights, selections, model scores and histograms.
  Booked systematic axes keep their label order. Vector corrections can reuse
  an identically bound output, including the common JES Up/Down factor.
  Scalar correction batches share one input pack across their outputs.
- The native signal project uses `rdf::BookHistogramVariations` for weighted
  TH1 templates. Each slice uses that label's observable, weight, selection and
  cumulative event mask. The ONNX example illustrates a compact region and
  systematic histogram with an independent bin and variance check.
- The install guide links the standalone C++ SDK, Python first plot, EL9
  Apptainer procedure, and a public CMS capability inventory. The coordinated
  CMS release remains RDFAnalyzerCMS 1.1.0, selected by the extension lock.
  Exact locked CMS revision qualification is pending. The local CMS data
  lepton identity recipes require legacy mode. See the qualification
  record for the tested CMS revision and scope.
- The source compatibility policy documents which APIs, settings, and output
  schemas users can depend on. Rebuild compiled workers, bindings and extensions
  for the new version.

Previously valid v1.1.0 graphs can keep their outputs. If enabling strict mode
finds a collision or stale binding, fix the graph, then regenerate the affected
worker products and their merged templates, plots and fits. Compare nominal and
varied bin contents and sumw2 before replacing a production result.

[Migration](MIGRATION.md) · [Installation](../../GETTING_STARTED.md) ·
[CMS coverage](CMS_CAPABILITIES.md) · [Qualification](QUALIFICATION.md)
