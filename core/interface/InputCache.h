#ifndef RDF_INPUT_CACHE_H
#define RDF_INPUT_CACHE_H

#include <TChain.h>
#include <api/IConfigurationProvider.h>
#include <memory>
#include <chrono>
#include <future>
#include <string>
#include <vector>

class TFile;
class TFilePrefetch;

/** Single-threaded RDF input policy. ROOT's TTreeReader supplies the physical
 * branch dependencies, after JIT and before the first event is evaluated.
 * Never infer dependencies by parsing C++ expressions or subtracting names.
 */
class InputCacheChain : public TChain {
public:
  /// Reporting-only chain, for friends whose cache policy must remain ROOT's.
  explicit InputCacheChain(const std::string &name);
  InputCacheChain(const std::string &name, const IConfigurationProvider &config,
                  bool optimize = true);
  InputCacheChain(const std::string &name, const IConfigurationProvider &config,
                  bool optimize, bool asyncOpenNextFile);
  ~InputCacheChain() override;
  Long64_t LoadTree(Long64_t entry) override;
  Int_t AddBranchToCache(const char *name, bool subbranches = false) override;
  Int_t AddBranchToCache(TBranch *branch, bool subbranches = false) override;
  Int_t StopCacheLearningPhase() override;

  /// Call before running a custom action that reads undeclared tree branches.
  /// Ordinary RDF actions (including raw RNodes) need no such notification.
  void markDependenciesIncomplete(const std::string &reason);
  void reportCache(const char *reason = "snapshot") const;
  bool statisticsEnabled() const { return statistics_; }

private:
  friend std::unique_ptr<TChain> makeInputCacheChain(
      const std::string &, const IConfigurationProvider &, bool);
  InputCacheChain(const std::string &name, const IConfigurationProvider &config,
                  bool optimize, bool asyncOpenNextFile, bool prefetchNextFile);
  void configureCurrentTree();
  void scheduleNextFileOpen();
  void scheduleNextFilePrefetch();
  void scheduleAheadFileOpens();
  void releaseWarmFileFor(const std::string &url);
  bool asyncPrefetch_ = true;
  bool asyncOpenNextFile_ = false;
  bool prefetchNextFile_ = false;
  bool explicitBranches_ = true;
  bool statistics_ = true;
  bool optimize_ = true;
  bool dependenciesResolved_ = false;
  unsigned openAheadFiles_ = 2;
  int verbosity_ = 0;
  Long64_t first_ = 0;
  Long64_t last_ = -1;
  Long64_t warmCacheLimitBytes_ = 32LL * 1024 * 1024;
  int configuredTree_ = -1;
  int pendingAsyncOpenTree_ = -1;
  std::string fallbackReason_;
  struct WarmTask {
    std::string url;
    std::future<std::shared_ptr<TFile>> file;
    std::chrono::steady_clock::time_point scheduledAt;
    bool consumed = false;
  };
  std::vector<WarmTask> warmTasks_;
  struct OpenTask {
    std::string url;
    int tree;
    std::future<std::shared_ptr<void>> transport;
  };
  std::vector<OpenTask> openTasks_;
  std::chrono::steady_clock::time_point fileStarted_ = std::chrono::steady_clock::now();
  mutable std::string lastReport_;
  mutable const TFilePrefetch *lastPrefetcher_ = nullptr;
  mutable double lastPrefetchWaitSeconds_ = 0.;
};

/// Statistics are enabled by default independently of optimization. Returns
/// an ordinary TChain only when neither statistics nor optimization is needed.
/// allowOptimization=false is used for friends. Never enables ROOT implicit MT.
std::unique_ptr<TChain> makeInputCacheChain(
    const std::string &name, const IConfigurationProvider &config,
    bool allowOptimization = true);

#endif
