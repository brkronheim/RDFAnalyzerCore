#ifndef RDF_XRD_READ_PIPELINE_H
#define RDF_XRD_READ_PIPELINE_H
#include <algorithm>
#include <atomic>
#include <exception>
#include <future>
#include <vector>

namespace rdf::xrd::detail {
// Drain every submitted task before returning or throwing: tasks may still
// write the caller's buffers. Depth is independent of payload reservations.
template <class Windows, class Read>
bool runReadWindows(const Windows &windows, unsigned depth, Read read) {
  if (depth <= 1 || windows.size() <= 1) {
    for (std::size_t i = 0; i < windows.size(); ++i)
      if (!read(windows[i], i)) return false;
    return true;
  }
  const auto workers = std::min<std::size_t>(depth, windows.size());
  std::atomic<std::size_t> next{workers};
  std::atomic<bool> failed{false};
  const auto consume = [&](std::size_t i) {
    // Refill a slot as soon as its own read completes. An older, slow read
    // should not leave another worker idle. The first wave is always joined,
    // including when one of its windows immediately reports an error.
    do {
      try {
        if (!read(windows[i], i)) {
          failed = true;
          return;
        }
      } catch (...) {
        failed = true;
        throw;
      }
      i = next.fetch_add(1);
    } while (i < windows.size() && !failed.load());
  };

  std::vector<std::future<void>> pending;
  pending.reserve(workers - 1);
  for (std::size_t i = 1; i < workers; ++i)
    pending.push_back(std::async(std::launch::async, consume, i));
  std::exception_ptr error;
  try { consume(0); }
  catch (...) { error = std::current_exception(); }
  for (auto &worker : pending) {
    try { worker.get(); }
    catch (...) { if (!error) error = std::current_exception(); }
  }
  if (error) std::rethrow_exception(error);
  return !failed.load();
}
}
#endif
