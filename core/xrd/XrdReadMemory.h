#ifndef RDFANALYZER_XRD_READ_MEMORY_H
#define RDFANALYZER_XRD_READ_MEMORY_H

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>

namespace rdf::xrd::detail {

// Shared by all managers, including callbacks that outlive their reader.
class ReadMemoryBudget {
public:
  static constexpr std::size_t kLimit = 64ULL * 1024 * 1024;
  static constexpr std::size_t kWindow = 8ULL * 1024 * 1024;

  class Reservation {
  public:
    ~Reservation() {
      bool idle;
      {
        std::lock_guard<std::mutex> lock(budget_.mutex_);
        budget_.used_ -= bytes_;
        idle = budget_.used_ == 0;
      }
      if (idle) budget_.idle_.notify_all();
    }
    Reservation(const Reservation &) = delete;
    Reservation &operator=(const Reservation &) = delete;

  private:
    friend class ReadMemoryBudget;
    Reservation(ReadMemoryBudget &budget, std::size_t bytes)
        : budget_(budget), bytes_(bytes) {}
    ReadMemoryBudget &budget_;
    std::size_t bytes_;
  };

  std::unique_ptr<Reservation> tryReserve(std::size_t bytes, bool background = false) {
    std::lock_guard<std::mutex> lock(mutex_);
    // Leave two windows available for active readers, even while warmup and
    // late duplicate callbacks occupy the background share.
    const auto limit = background ? kLimit - 2 * kWindow : kLimit;
    if (used_ > limit || bytes > limit - used_) return {};
    auto reservation = std::unique_ptr<Reservation>(new Reservation(*this, bytes));
    used_ += bytes;
    return reservation;
  }

  bool waitUntilIdle(std::chrono::steady_clock::time_point deadline) {
    std::unique_lock<std::mutex> lock(mutex_);
    return idle_.wait_until(lock, deadline, [this] { return used_ == 0; });
  }

  std::size_t reservedBytes() {
    std::lock_guard<std::mutex> lock(mutex_);
    return used_;
  }

private:
  std::mutex mutex_;
  std::condition_variable idle_;
  std::size_t used_ = 0;
};

} // namespace rdf::xrd::detail
#endif
