// Benchmark-only bridge. Both prediction paths receive the same float32 rows.
#include <fastforest.h>

#include <cmath>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

extern "C" {

void *agc_load_forest(const char *path) noexcept {
  try {
    std::vector<std::string> names;
    for (unsigned i = 0; i < 20; ++i) names.push_back("f" + std::to_string(i));
    return new fastforest::FastForest(fastforest::load_txt(path, names));
  } catch (...) {
    return nullptr;
  }
}

void agc_free_forest(void *forest) noexcept {
  delete static_cast<fastforest::FastForest *>(forest);
}

void agc_evaluate_forest(const void *forest, const float *features,
                         std::size_t rows, float *margins) noexcept {
  const auto &model = *static_cast<const fastforest::FastForest *>(forest);
  for (std::size_t row = 0; row < rows; ++row)
    margins[row] = model(features + row * 20);
}

bool agc_compare_margins(const float *reference, const float *observed,
                         std::size_t rows, const std::int64_t *sizes,
                         std::size_t events, std::uint64_t *result) noexcept {
  std::size_t offset = 0;
  for (std::size_t event = 0; event < events; ++event) {
    if (sizes[event] <= 0 || static_cast<std::size_t>(sizes[event]) > rows - offset)
      return false;
    const auto stop = offset + static_cast<std::size_t>(sizes[event]);
    auto left = offset;
    auto right = offset;
    for (auto row = offset; row < stop; ++row) {
      if (!std::isfinite(reference[row]) || !std::isfinite(observed[row])) return false;
      result[0] += std::memcmp(reference + row, observed + row, sizeof(float)) != 0;
      if (reference[row] > reference[left]) left = row;
      if (observed[row] > observed[right]) right = row;
    }
    result[1] += left != right;
    offset = stop;
  }
  return offset == rows;
}

}
