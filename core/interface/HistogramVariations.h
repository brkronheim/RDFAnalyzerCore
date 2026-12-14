#ifndef RDF_HISTOGRAM_VARIATIONS_H
#define RDF_HISTOGRAM_VARIATIONS_H

#include <analyzer.h>
#include <ROOT/RDF/HistoModels.hxx>
#include <TH1D.h>

namespace rdf {

struct HistogramVariationRequest {
  ROOT::RDF::TH1DModel model;
  std::string value;
  std::string weight;
  std::string selection;
};

struct HistogramVariationBank {
  std::vector<std::string> labels;
  // Request order, then label order.
  std::vector<std::vector<ROOT::RDF::RResultPtr<TH1D>>> histograms;
};

namespace detail {
template <typename Value, typename Weight>
std::vector<ROOT::RDF::RResultPtr<TH1D>> bookHistogramVariationRequest(
    IDataFrameProvider &provider, ISystematicManager &systematics,
    ROOT::RDF::RNode &node, const std::vector<std::string> &labels,
    const ROOT::RDF::TH1DModel &model, const std::string &value,
    const std::string &weight, const std::string &selection, SelectionNodes &booking) {
  const std::string name = model.fName.Data();
  const std::string consumer = "histogram '" + name + "'";
  std::vector<std::string> inputs{value, weight};
  if (!selection.empty()) inputs.push_back(selection);
  std::vector<ROOT::RDF::RResultPtr<TH1D>> histograms;
  histograms.reserve(labels.size());
  for (const auto &label : labels) {
    const auto resolve = [&](const std::string &input) {
      auto physical = label == "Nominal" ? input : systematics.getVariationColumnName(input, label);
      requireVariationColumn(node, input, physical, label, consumer);
      return physical;
    };
    const auto physicalValue = resolve(value);
    const auto physicalWeight = resolve(weight);
    const auto physicalSelection = selection.empty() ? std::string{} : resolve(selection);
    const auto mask = systematics.getSelectionMaskColumn(label);
    ROOT::RDF::RNode selected = selectHistogramRows(provider, node, mask, physicalSelection, booking);
    auto varied = model;
    if (label != "Nominal") varied.fName = (name + "_" + label).c_str();
    histograms.push_back(selected.Histo1D<Value, Weight>(varied, physicalValue, physicalWeight));
  }
  if (systematics.strictDefinitions()) {
    systematics.recordVariationInputs(inputs, consumer);
    systematics.recordVariationAxis(consumer);
  }
  return histograms;
}
} // namespace detail

/// Book one weighted TH1D per systematic label on the current Analyzer node.
/// The nominal keeps the model name, and each shift appends _<label>.
/// Results remain lazy and are owned by the caller.
template <typename Value = float, typename Weight = double>
std::vector<ROOT::RDF::RResultPtr<TH1D>> BookHistogramVariations(
    Analyzer &analysis, const ROOT::RDF::TH1DModel &model,
    const std::string &value, const std::string &weight,
    const std::string &selection = {}) {
  auto &provider = analysis.getDataFrameProvider();
  auto &systematics = analysis.getSystematicManager();
  auto node = provider.getDataFrame();
  detail::SelectionNodes booking;
  return detail::bookHistogramVariationRequest<Value, Weight>(
      provider, systematics, node, systematics.getVariationLabels(),
      model, value, weight, selection, booking);
}

/// Resolve and book a bank on one completed frame and systematic axis.
/// Define the requested observables before calling this function.
template <typename Value = float, typename Weight = double>
HistogramVariationBank BookHistogramVariationBank(
    Analyzer &analysis, const std::vector<HistogramVariationRequest> &requests) {
  auto &provider = analysis.getDataFrameProvider();
  auto &systematics = analysis.getSystematicManager();
  auto node = provider.getDataFrame();
  HistogramVariationBank bank{systematics.getVariationLabels(), {}};
  bank.histograms.reserve(requests.size());
  detail::SelectionNodes booking;
  for (const auto &request : requests)
    bank.histograms.push_back(detail::bookHistogramVariationRequest<Value, Weight>(
        provider, systematics, node, bank.labels, request.model, request.value,
        request.weight, request.selection, booking));
  return bank;
}

} // namespace rdf
#endif
