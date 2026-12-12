#ifndef RDF_DETAIL_INFERENCE_BATCH_H
#define RDF_DETAIL_INFERENCE_BATCH_H

#include <ROOT/RVec.hxx>
#include <cstddef>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace rdf::detail {

// Each enabled variation maps to one inferred row. Byte equality preserves
// distinctions such as signed zeros and does not merge different NaN payloads.
struct InferenceBatchRows {
  static constexpr std::size_t disabled = static_cast<std::size_t>(-1);
  std::vector<std::size_t> representatives;
  std::vector<std::size_t> rowForVariation;
};

inline InferenceBatchRows inferenceBatchRows(
    const ROOT::VecOps::RVec<float> &inputs, std::size_t rowWidth,
    const ROOT::VecOps::RVec<bool> &enabled, bool reuseRows = true) {
  InferenceBatchRows rows;
  rows.rowForVariation.resize(enabled.size(), InferenceBatchRows::disabled);
  rows.representatives.reserve(enabled.size());
  std::unordered_map<std::string_view, std::size_t> seen;
  if (reuseRows) seen.reserve(enabled.size());
  for (std::size_t i = 0; i < enabled.size(); ++i) {
    if (!enabled[i]) continue;
    const auto row = rows.representatives.size();
    if (reuseRows) {
      const auto *bytes = reinterpret_cast<const char *>(inputs.data() + i * rowWidth);
      const auto [entry, inserted] =
          seen.emplace(std::string_view(bytes, rowWidth * sizeof(float)), row);
      rows.rowForVariation[i] = entry->second;
      if (!inserted) continue;
    }
    rows.rowForVariation[i] = row;
    rows.representatives.push_back(i);
  }
  return rows;
}

} // namespace rdf::detail

#endif
