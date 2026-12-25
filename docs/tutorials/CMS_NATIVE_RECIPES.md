# Apply CMS corrections in native C++

RDFAnalyzerCMS maintains the correction recipes. The extension guide requires
CMS repository access. [Read the guide for the paired CMS release](https://gitlab.cern.ch/bkronhei/RDFAnalyzerCMS/-/blob/rdfanalyzer-v1.1.0/docs/CMS_NATIVE_RECIPES.md).

For new Core v1.2.0 analyses, keep `strictSystematics: true` in the
[native settings](NATIVE_CPP.md) and apply the CMS recipes before booking
the dependent selections, weights, model inputs and histograms. Start with
one file from each campaign and inspect the nominal and varied templates.
See the [CMS qualification gate](../releases/development-baseline/QUALIFICATION.md#cms-release-gate)
for the exact extension revision and tested scope.

The historically tested CMS 1.1.0 preparation source needs `strictSystematics: false`
for recipes that publish identity lepton shifts through ordinary `Define`,
including the tested Summer22 electron and muon data paths. Strict mode
rejects their source registration because it follows a managed definition
that consumes the nominal lepton column. An extension update can book the
fixed shift columns with `DefineNominal` and register them before downstream
analysis definitions. Keep strict enabled for the jet, MET and pileup tutorials.
