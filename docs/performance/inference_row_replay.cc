// Replay the host-side row plan, outside the backend scoring call.
// Build against either header and define RDF_ROW_SCRATCH for the reusable path.
#include <detail/InferenceBatch.h>

#include <algorithm>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <iostream>
#include <new>
#include <stdexcept>

namespace {
bool counting = false;
std::size_t allocations = 0, allocatedBytes = 0;
}

void *operator new(std::size_t size) {
  void *ptr = std::malloc(size ? size : 1);
  if (!ptr) throw std::bad_alloc();
  if (counting) {
    ++allocations;
    allocatedBytes += size;
  }
  return ptr;
}
void operator delete(void *ptr) noexcept { std::free(ptr); }
void operator delete(void *ptr, std::size_t) noexcept { std::free(ptr); }

int main(int argc, char **argv) {
  constexpr std::size_t width = 20;
  if (argc != 2) return 2;
  std::ifstream file(argv[1], std::ios::binary | std::ios::ate);
  const auto bytes = static_cast<std::streamoff>(file.tellg());
  if (bytes < 128 * width * sizeof(float) || bytes % (width * sizeof(float))) return 2;
  std::vector<float> features(bytes / sizeof(float));
  file.seekg(0);
  if (!file.read(reinterpret_cast<char *>(features.data()), bytes)) return 2;

  for (const std::size_t states : {1, 4, 8, 16, 32, 64}) {
    for (bool repeatNominal : {false, true}) {
      ROOT::VecOps::RVec<float> input(states * width);
      ROOT::VecOps::RVec<bool> enabled(states);
      for (std::size_t i = 0; i < states; ++i) {
        const auto from = repeatNominal && i % 4 ? 0 : i;
        std::copy_n(features.begin() + from * width, width, input.begin() + i * width);
        enabled[i] = i % 5 != 3;
      }
      rdf::detail::InferenceBatchRows scratch;
      const auto plan = [&]() -> std::size_t {
#ifdef RDF_ROW_SCRATCH
        scratch.assign(input, width, enabled);
        const auto &rows = scratch;
#else
        const auto rows = rdf::detail::inferenceBatchRows(input, width, enabled);
#endif
        return rows.representatives.size();
      };
      const auto expected = plan();
      for (int trial = 0; trial < 3; ++trial) {
        std::size_t rows = 0;
        allocations = allocatedBytes = 0;
        const auto start = std::clock();
        counting = true;
        for (int i = 0; i < 100000; ++i) rows += plan();
        counting = false;
        const double cpu = double(std::clock() - start) / CLOCKS_PER_SEC;
        if (rows != 100000 * expected) throw std::logic_error("row inventory changed");
        std::cout << states << ' ' << repeatNominal << ' ' << trial << ' '
                  << rows << ' ' << cpu << ' ' << allocations << ' ' << allocatedBytes << '\n';
      }
    }
  }
}
