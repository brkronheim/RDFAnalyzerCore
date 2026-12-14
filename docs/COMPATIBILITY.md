# Compatibility and maintenance

Pin a Core release, the extension revision in `extensions/cms.lock.json`, and
the ROOT, compiler, and Python environment when preparing an analysis release.
Save the worker configuration, sample manifest, and provenance alongside
outputs so the analysis can be reproduced after a software upgrade.

| Surface | What to rely on |
| --- | --- |
| C++ source | Use the documented `Analyzer`, `rdf` authoring helpers, and manager and extension contracts. Patch releases aim to preserve valid source usage. Documented correctness checks may reject inconsistent graphs. Headers in `detail/` and `experimental/`, private managers, and generated ROOT transport columns can change. |
| Python | Use documented `rdfanalysis` and production entry points. Install the Python frontend and `rdfanalyzer` module from the same build. Native bindings, generated symbols, and implementation modules can change. |
| Binary compatibility | Rebuild workers, plugins, extensions, and bindings for each release using the same ROOT and toolchain. The installed CMake package describes source-level compatibility. Precompiled binaries are outside that contract. |
| Extensions | The manifest's `core_api_version` gates the source integration API. Use the release's exact extension lock for the coordinated configuration. A passing API check on another revision permits configuration and still requires its own tests. |
| Configuration and manifests | Depend on documented fields and explicit schema versions. Use the documented migration or converter where supplied. Record effective defaults and payload identities for reproducibility. |
| Histograms and production products | Consume documented ROOT schemas and versioned receipts through the plotter, extraction tools, and controller. Retain old readers when reproducing an old job. Keep products from separate source, configuration, or calibration revisions in distinct campaigns. |

Release notes describe physics-affecting changes, the inputs affected, and
whether to regenerate templates. After a fix to an affected graph, rebuild and
reproduce the affected worker outputs and downstream plots, templates and fits.
Keep the previous products for comparison. Check nominal and varied yields,
shapes, statistical variances and selection migrations before adopting them.

When practical, an interface marked for removal receives a documented
replacement and remains available for at least one published release before
removal. A correctness fix may need an earlier behavior change when retaining
the old behavior would produce incorrect results. In that case the migration
will describe how to recover the intended computation. See the
[tested authoring environments](AUTHORING_COMPATIBILITY.md) and the
[v1.2.0 release notes](releases/v1.2.0/RELEASE_NOTES.md) and [qualification matrix](releases/v1.2.0/COMPATIBILITY.md).
