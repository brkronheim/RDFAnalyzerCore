# Apply CMS corrections in native C++

RDFAnalyzerCMS maintains the correction recipes. The extension guide requires
CMS repository access. [Read the guide for the paired CMS release](https://gitlab.cern.ch/bkronhei/RDFAnalyzerCMS/-/blob/rdfanalyzer-v1.1.0/docs/CMS_NATIVE_RECIPES.md).

For new Core v1.1.1 analyses, keep `strictSystematics: true` in the
[native settings](NATIVE_CPP.md) and apply the CMS recipes before booking
the dependent selections, weights, model inputs and histograms. Start with
one file from each campaign and inspect the nominal and varied templates.
See the [CMS qualification gate](../releases/v1.1.1/QUALIFICATION.md#cms-release-gate)
for the exact extension revision and tested scope.
