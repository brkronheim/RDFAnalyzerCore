# Migrate from v1.1.0

This record describes an unpublished development candidate. See the [cumulative v1.2.0 release notes](../v1.2.0/RELEASE_NOTES.md).

1. Rebuild your workers, extensions, and Python bindings against Core development baseline.
   The strict graph hooks extend the systematic manager's C++ virtual interface.
   Rebuild an injected manager even when the analysis uses legacy behavior.
   The four added virtual hooks have default implementations. Managers using
   the v1.1.0 interface can rebuild with their existing source for legacy mode.
   Opting an injected manager into strict mode requires implementing the strict
   hooks and enforcing mapping and axis checks. The default setter rejects that
   opt-in. The CMS source lock and manifest API stay at the v1.1.0 pairing.
2. Run your existing configuration against a small reference dataset. Compare
   selections and per-label signed sums, bin contents, and sumw2. The configured
   histogram and production output schema versions carry forward.
3. Enable `strictSystematics: true` in native YAML or set
   `AnalysisConfig(..., strict_systematics=True)` in Python. Update each producer
   with an accidental collision to use a fresh name. For intentional reuse,
   pass the existing name as a dependency or register its physical column
   explicitly. Keep deliberate nominal-only computations in `DefineNominal`.
4. Construct source columns and install their mappings before booking consumers.
   A repeated registration with the same binding is valid. A replacement before
   the binding is consumed is valid. To change a consumed binding, rebuild the
   graph with the corrected registration order. Use a new physical name instead
   of `Analyzer::Redefine` in a strict graph.

Legacy jobs retain their v1.1.0 definition behavior with strict mode disabled.
The [safe authoring guide](../../SYSTEMATIC_AUTHORING.md) describes graph
boundaries, supported paths, and explicit calibration patterns. See the
[compatibility policy](../../COMPATIBILITY.md) for versioning and regeneration.
