#ifndef RDF_HISTOGRAM_VARIATIONS_H
#define RDF_HISTOGRAM_VARIATIONS_H

#include <analyzer.h>
#include <ROOT/RDF/HistoModels.hxx>
#include <TH1D.h>

namespace rdf {

/// Book one weighted TH1D per systematic label on the current Analyzer node.
/// The nominal keeps the model name, and each shift appends _<label>.
/// The optional boolean selection and the Analyzer's cumulative mask are both
/// resolved for each label. Results remain lazy and are owned by the caller.
template <typename Value = float, typename Weight = double>
std::vector<ROOT::RDF::RResultPtr<TH1D>> BookHistogramVariations(
    Analyzer &analysis, const ROOT::RDF::TH1DModel &model,
    const std::string &value, const std::string &weight,
    const std::string &selection = {}) {
  auto &systematics = analysis.getSystematicManager();
  auto node = analysis.getDataFrameProvider().getDataFrame();
  const auto labels = systematics.getVariationLabels();
  const std::string name = model.fName.Data();
  const std::string consumer = "histogram '" + name + "'";
  std::vector<std::string> inputs{value, weight};
  if (!selection.empty()) inputs.push_back(selection);
  std::vector<ROOT::RDF::RResultPtr<TH1D>> histograms;
  histograms.reserve(labels.size());
  const auto pass = [](bool selected) { return selected; };
  for (const auto &label : labels) {
    std::vector<std::string> columns;
    for (const auto &input : inputs) {
      const auto resolved = label == "Nominal" ? input : systematics.getVariationColumnName(input, label);
      detail::requireVariationColumn(node, input, resolved, label, consumer);
      columns.push_back(resolved);
    }
    auto selected = node;
    const auto mask = systematics.getSelectionMaskColumn(label);
    if (!mask.empty()) selected = selected.Filter(pass, {mask});
    if (!selection.empty() && columns.back() != mask)
      selected = selected.Filter(pass, {columns.back()});
    auto varied = model;
    if (label != "Nominal") varied.fName = (name + "_" + label).c_str();
    histograms.push_back(selected.Histo1D<Value, Weight>(varied, columns[0], columns[1]));
  }
  if (systematics.strictDefinitions()) {
    systematics.recordVariationInputs(inputs, consumer);
    systematics.recordVariationAxis(consumer);
  }
  return histograms;
}

} // namespace rdf
#endif
