#ifndef RDF_DETAIL_DEFINE_VARIATIONS_H
#define RDF_DETAIL_DEFINE_VARIATIONS_H

#include <api/ISystematicManager.h>
#include <ObservationPlan.h>
#include <ROOT/RDataFrame.hxx>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace rdf::detail {

struct VariationRequest {
  std::vector<std::string> inputs;
  std::string label;
};

// Internal adapter shared by typed C++ callables and Python JIT expressions.
// The callback defines one column on the supplied node. Keep public Analyzer
// signatures independent of the expression language used by a frontend.
struct NoVariationPreparation {};

struct CheckedVariationDefinition {
  const std::string &role;
};

inline std::string describeVariationInputs(const std::vector<std::string> &columns) {
  std::ostringstream text;
  for (std::size_t i = 0; i < columns.size(); ++i) {
    if (i) text << ", ";
    text << columns[i];
  }
  return text.str();
}

inline std::string checkedDefinitionContext(const std::string &name, const std::string &role) {
  return "DefineChecked '" + name + "'" + (role.empty() ? "" : " (role '" + role + "')");
}

inline void requireVariationColumn(ROOT::RDF::RNode &node, const std::string &logical,
                                   const std::string &physical, const std::string &label,
                                   const std::string &consumer) {
  if (!node.HasColumn(physical))
    throw std::invalid_argument(consumer + ": input '" + logical + "' variation '" + label +
        "' resolves to unavailable physical column '" + physical + "'");
}

inline void requireVariationOutputMapping(const ISystematicManager &systematics,
                                          const std::string &logical, const std::string &physical,
                                          const std::string &label, const std::string &producer) {
  const auto mapped = systematics.getVariationColumnName(logical, label);
  if (mapped != physical && (mapped != logical || systematics.isVariableAffectedBySystematic(logical, label)))
    throw std::invalid_argument(producer + ": variation '" + label + "' cannot book physical column '" +
        physical + "' with existing mapping '" + mapped + "'");
}

// Called immediately after a successful physical booking. A measured builder
// returns its counter with the booked node so its observation can own both.
inline ROOT::RDF::RNode finishDefinition(ROOT::RDF::RNode node, const IDataFrameProvider *observer,
                                        const std::string &output, const std::vector<std::string> &inputs,
                                        const std::string &logical, const std::string &label) {
  if (observer) observeBooking(*observer, "define", output, inputs, logical, label);
  return node;
}

template <typename DefineColumn, typename Prepare = NoVariationPreparation>
ROOT::RDF::RNode defineWithVariations(
    ROOT::RDF::RNode df, const std::string &name,
    const std::vector<std::string> &columns, ISystematicManager &systematics,
    DefineColumn defineColumn, Prepare prepare = {},
    const IDataFrameProvider *observer = nullptr) {
  const auto attach = [&](ROOT::RDF::RNode node, const std::string &output,
                          const std::vector<std::string> &inputs, const std::string &label) {
    return finishDefinition(defineColumn(node, output, inputs), observer, output, inputs, name, label);
  };
  constexpr bool checked = std::is_same_v<Prepare, CheckedVariationDefinition>;
  const bool strict = systematics.strictDefinitions();
  const auto context = [&]() {
    if constexpr (checked) return checkedDefinitionContext(name, prepare.role);
    else return "Define '" + name + "'";
  };
  if (df.HasColumn(name)) {
    if (checked || strict)
      throw std::invalid_argument(context() +
          ": nominal column '" + name + "' already exists; requested inputs [" +
          describeVariationInputs(columns) + "]");
    if (observer) observeBooking(*observer, "reuse", name, columns, name, "Nominal", {}, "existing column; producer ownership unknown");
    return df;
  }
  if (strict)
    for (const auto &column : columns)
      requireVariationColumn(df, column, column, "Nominal", context());
  if constexpr (std::is_same_v<Prepare, NoVariationPreparation> || checked) {
    if (columns.empty()) return attach(df, name, columns, "Nominal");
  }

  const auto resolve = [&](const std::string &label) {
    std::vector<std::string> inputs;
    inputs.reserve(columns.size());
    for (const auto &column : columns)
      inputs.push_back(systematics.getVariationColumnName(column, label));
    return inputs;
  };
  // Snapshot registrations before registering derived outputs.
  const auto paired = systematics.getSystematics();
  const auto explicitLabels = systematics.getExplicitVariationLabels();
  // Validate this expansion before attaching nodes or registering its outputs.
  // An existing external column retains the legacy first-definition behavior;
  // its producer cannot be inferred from an input tuple here. New requests in
  // this call, however, must not silently share a physical name when their
  // resolved inputs differ (including paired/explicit-label collisions).
  std::map<std::string, VariationRequest> requests;
  std::vector<std::string> affectedFamilies;
  std::vector<std::pair<std::string, std::string>> explicitOutputs;
  const auto check = [&](const std::string &output,
                         const std::vector<std::string> &inputs,
                         const std::string &label) {
    if (df.HasColumn(output)) {
      if (checked || strict)
        throw std::invalid_argument(context() +
            ": physical column '" + output + "' already exists; variation '" +
            label + "' requested inputs [" + describeVariationInputs(inputs) + "]");
      return;
    }
    const auto result = requests.emplace(output, VariationRequest{inputs, label});
    if (result.second) return;
    const auto &previous = result.first->second;
    if (previous.inputs == inputs && (!checked || previous.label == label)) return;
    throw std::invalid_argument(
        context() + ": variation output '" + output +
        "' has conflicting requests: '" + previous.label + "' inputs [" +
        describeVariationInputs(previous.inputs) + "] and '" + label + "' inputs [" +
        describeVariationInputs(inputs) + "]; use distinct physical variation columns");
  };
  const auto checkOutput = [&](const std::string &output,
                               const std::vector<std::string> &inputs,
                               const std::string &label) {
    if (strict) {
      requireVariationOutputMapping(systematics, name, output, label, context());
      for (std::size_t i = 0; i < columns.size(); ++i)
        requireVariationColumn(df, columns[i], inputs[i], label, context());
    }
    check(output, inputs, label);
  };
  for (const auto &family : paired) {
    const auto up = resolve(family + "Up");
    const auto down = resolve(family + "Down");
    if (up == columns && down == columns) continue;
    checkOutput(name + "_" + family + "Up", up, family + "Up");
    checkOutput(name + "_" + family + "Down", down, family + "Down");
    affectedFamilies.push_back(family);
  }
  for (const auto &label : explicitLabels) {
    const auto inputs = resolve(label);
    if (inputs == columns) continue;
    const auto mapped = systematics.getVariationColumnName(name, label);
    const auto output = mapped == name || strict ? name + "_" + label : mapped;
    checkOutput(output, inputs, label);
    explicitOutputs.emplace_back(label, output);
  }
  if constexpr (!std::is_same_v<Prepare, NoVariationPreparation> && !checked)
    df = prepare(std::move(df), requests);

  // Materialize the validated input tuples in the original registration order.
  // Distinct names may denote stateful callables even with identical inputs.
  const auto book = [&](const std::string &output) {
    const auto request = requests.find(output);
    if (request != requests.end() && !df.HasColumn(output))
      df = attach(df, output, request->second.inputs, request->second.label);
  };
  for (const auto &family : affectedFamilies) {
    book(name + "_" + family + "Up");
    book(name + "_" + family + "Down");
  }
  for (const auto &[label, output] : explicitOutputs) book(output);
  df = attach(df, name, columns, "Nominal");
  for (const auto &family : affectedFamilies)
    systematics.registerSystematic(family, {name});
  for (const auto &[label, output] : explicitOutputs) {
    systematics.registerVariationColumn(name, label, output);
  }
  if (strict) systematics.recordVariationInputs(columns, context());
  return df;
}

} // namespace rdf::detail
#endif
