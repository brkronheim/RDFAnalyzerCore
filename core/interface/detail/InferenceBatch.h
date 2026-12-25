#ifndef RDF_DETAIL_INFERENCE_BATCH_H
#define RDF_DETAIL_INFERENCE_BATCH_H

#include <ROOT/RVec.hxx>
#include <algorithm>
#include <cstddef>
#include <functional>
#include <string_view>
#include <vector>

namespace rdf::detail {

// Each enabled variation maps to one inferred row. Byte equality preserves
// distinctions such as signed zeros and does not merge different NaN payloads.
struct InferenceBatchRows {
  static constexpr std::size_t disabled = static_cast<std::size_t>(-1);
  std::vector<std::size_t> representatives;
  std::vector<std::size_t> rowForVariation;

  void assign(const ROOT::VecOps::RVec<float> &inputs, std::size_t rowWidth,
              const ROOT::VecOps::RVec<bool> &enabled, bool reuseRows = true) {
    rowForVariation.assign(enabled.size(), disabled);
    representatives.clear();
    representatives.reserve(enabled.size());
    if (reuseRows) {
      // Keep the table below 50% occupancy. Retain capacity across events.
      std::size_t size = 1;
      while (size / 2 < enabled.size()) size *= 2;
      table.assign(size, Bucket{});
    }
    const auto bytes = [&](std::size_t i) {
      if (rowWidth == 0) return std::string_view{};
      return std::string_view(reinterpret_cast<const char *>(inputs.data() + i * rowWidth),
                              rowWidth * sizeof(float));
    };
    for (std::size_t i = 0; i < enabled.size(); ++i) {
      if (!enabled[i]) continue;
      const auto row = representatives.size();
      if (reuseRows) {
        const auto value = bytes(i);
        const auto hash = std::hash<std::string_view>{}(value);
        const auto mask = table.size() - 1;
        auto position = hash & mask;
        while (table[position].row != disabled &&
               (table[position].hash != hash ||
                bytes(representatives[table[position].row]) != value))
          position = (position + 1) & mask;
        auto &entry = table[position];
        if (entry.row != disabled) {
          rowForVariation[i] = entry.row;
          continue;
        }
        entry = {hash, row};
      }
      rowForVariation[i] = row;
      representatives.push_back(i);
    }
  }

private:
  struct Bucket {
    std::size_t hash = 0;
    std::size_t row = disabled;
  };
  // Store no views into the RDF entry's input storage between calls.
  std::vector<Bucket> table;
};

inline InferenceBatchRows inferenceBatchRows(
    const ROOT::VecOps::RVec<float> &inputs, std::size_t rowWidth,
    const ROOT::VecOps::RVec<bool> &enabled, bool reuseRows = true) {
  InferenceBatchRows rows;
  rows.assign(inputs, rowWidth, enabled, reuseRows);
  return rows;
}

} // namespace rdf::detail

#endif
