/*
 * @file util.cc
 * @brief Utility functions for configuration, file handling, and ROOT data
 * structures.
 *
 * This file provides helper functions for reading configuration files, scanning
 * directories, splitting strings, and setting up ROOT data structures such as
 * TChain and RDataFrame.
 */
#include <cstdlib>
#include <algorithm>
#include <cctype>
#include <cmath>
#include <dlfcn.h>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <ROOT/RDFHelpers.hxx>
#include <ROOT/RDataFrame.hxx>
#include <TChain.h>
#include <TEnv.h>
#include <TROOT.h>
#include <TTreeCache.h>
#include <InputCache.h>
#ifdef RDF_HAS_XRD_ADAPTOR
#include <XrdSourceManager.h>
#endif

#include <dirent.h>

#include "ConfigDocument.h"

#include <util.h>

namespace rdf_config_detail {
FriendTreeSpec makeDefaultFriendTreeSpec();
}

/**
 * @brief Validate ROOT runtime environment consistency
 *
 * Ensures the loaded ROOT libraries are consistent with ROOTSYS when ROOTSYS
 * is set, avoiding mixed ROOT installations at runtime.
 */
static void validateRootEnvironment() {
  Dl_info info;
  if (dladdr(reinterpret_cast<void*>(&TROOT::Class), &info) != 0 && info.dli_fname) {
    const std::string libCorePath(info.dli_fname);
    const char *rootSysEnv = std::getenv("ROOTSYS");
    if (rootSysEnv == nullptr || std::string(rootSysEnv).empty()) {
      return;
    }
    const std::string rootSysStr(rootSysEnv);
    if (libCorePath.rfind(rootSysStr, 0) != 0) {
      throw std::runtime_error(
          "Detected ROOT library from '" + libCorePath + "' but ROOTSYS='" + rootSysStr +
          "'. This indicates mixed ROOT installations. Source env.sh and rebuild from a clean build directory.");
    }
  }
}

// Keep directory discovery in readdir order. Include patterns match the basename;
// exclusions match the full path, including its parent directories.
static void collectRootFiles(std::vector<std::string> &files,
                             const std::string &directory,
                             const std::vector<std::string> &globs,
                             const std::vector<std::string> &antiglobs) {
  std::unique_ptr<DIR, int (*)(DIR *)> handle(opendir(directory.c_str()), closedir);
  if (!handle) return;

  while (const auto *entry = readdir(handle.get())) {
    const std::string name(entry->d_name);
    const std::string path = directory + "/" + name;
    if (name.find(".root") != std::string::npos) {
      const auto includes = [&](const std::string &pattern) {
        return name.find(pattern) != std::string::npos;
      };
      const auto excludes = [&](const std::string &pattern) {
        return path.find(pattern) != std::string::npos;
      };
      if (name.front() != '.' && std::any_of(globs.begin(), globs.end(), includes) &&
          std::none_of(antiglobs.begin(), antiglobs.end(), excludes)) {
        files.push_back(path);
      }
    } else if (!name.empty() && name.find('.') == std::string::npos) {
      collectRootFiles(files, path + "/", globs, antiglobs);
    }
  }
}

static std::vector<std::string>
discoverRootFiles(const std::string &directory,
                  const std::vector<std::string> &globs,
                  const std::vector<std::string> &antiglobs,
                  bool warnIfEmpty) {
  std::cout << "Checking " << directory << std::endl;
  std::vector<std::string> files;
  collectRootFiles(files, directory, globs, antiglobs);
  if (files.empty() && warnIfEmpty) {
    std::cout << "Warning: No files found for TChain in directory " << directory << std::endl;
  }
  return files;
}

/**
 * @brief Setup ROOT thread configuration based on config map
 * @param configProvider Configuration provider containing thread settings
 *
 * ROOT's implicit-MT setting is process-global. If threads > 1, enables that
 * many threads. If threads = 1, disables the process-wide pool.
 * If threads < 1 or not specified, enables maximum number of threads.
 */
static void setupROOTThreads(const IConfigurationProvider &configProvider) {
  int threads = -1;
  const auto &configMap = configProvider.getConfigMap();
  auto it = configMap.find("threads");
  if (it != configMap.end() && !it->second.empty()) {
    const std::string value = it->second;
    const auto first = value.find_first_not_of(" \t\n\r\f\v");
    const auto last = value.find_last_not_of(" \t\n\r\f\v");
    const std::string trimmed = first == std::string::npos
                                    ? std::string{}
                                    : value.substr(first, last - first + 1);

    std::string normalized = trimmed;
    std::transform(normalized.begin(), normalized.end(), normalized.begin(),
                   [](unsigned char character) {
                     return static_cast<char>(std::tolower(character));
                   });

    if (normalized == "auto" || normalized == "max") {
      threads = 0;
    } else if (!trimmed.empty()) {
      try {
        size_t consumed = 0;
        threads = std::stoi(trimmed, &consumed);
        if (consumed != trimmed.size()) {
          throw std::invalid_argument("trailing characters");
        }
      } catch (const std::exception &) {
        throw std::runtime_error(
            "Invalid 'threads' value '" + trimmed +
            "' (expected an integer, 'auto', or 'max').");
      }
    }
  }

  if (threads > 1) {
    ROOT::EnableImplicitMT(threads);
    std::cout << "Running with " << threads << " threads" << std::endl;
  } else if (threads == 1) {
    ROOT::DisableImplicitMT();
    std::cout << "Running with 1 thread" << std::endl;
  } else {
    ROOT::EnableImplicitMT();
    std::cout << "Running with maximum number of threads" << std::endl;
  }
}

// ROOT_TTREECACHE_SIZE is a multiplier of ROOT's estimated cluster size, not
// a byte count. Keep an explicit size separate so its units remain clear.
static std::optional<Long64_t>
setupROOTInputCache(const IConfigurationProvider &configProvider) {
  const auto &config = configProvider.getConfigMap();
  auto setting = [&config](const char *key) -> std::string {
    auto it = config.find(key);
    if (it == config.end()) return {};
    const auto first = it->second.find_first_not_of(" \t\n\r");
    if (first == std::string::npos) return {};
    const auto last = it->second.find_last_not_of(" \t\n\r");
    return it->second.substr(first, last - first + 1);
  };
  auto integer = [](const std::string &value, const char *key, long long max) {
    try {
      size_t end = 0;
      const auto result = std::stoll(value, &end);
      if (end == value.size() && result >= 0 && result <= max) return result;
    } catch (const std::exception &) {}
    throw std::runtime_error("Invalid '" + std::string(key) + "' value '" +
                             value + "' (expected an integer from 0 to " +
                             std::to_string(max) + ").");
  };

  const auto fixedMB = setting("treeCacheSizeMB");
  const auto namedFactor = setting("rootTTreeCacheSize");
  const auto envFactor = setting("ROOT_TTREECACHE_SIZE");
  if (!namedFactor.empty() && !envFactor.empty()) {
    throw std::runtime_error("Set only one of rootTTreeCacheSize and "
                             "ROOT_TTREECACHE_SIZE.");
  }
  const auto factor = namedFactor.empty() ? envFactor : namedFactor;
  if (!fixedMB.empty() && !factor.empty()) {
    throw std::runtime_error("Set either treeCacheSizeMB or the "
                             "ROOT_TTREECACHE_SIZE factor, not both.");
  }

  std::optional<Long64_t> fixedBytes;
  if (!fixedMB.empty()) {
    fixedBytes = integer(fixedMB, "treeCacheSizeMB", 512) * 1024 * 1024;
    std::cout << "ROOT tree cache size: " << fixedMB << " MiB" << std::endl;
  }
  if (!factor.empty()) {
    try {
      size_t end = 0;
      const auto value = std::stod(factor, &end);
      if (end != factor.size() || !std::isfinite(value) || value <= 0 ||
          value > 16) throw std::invalid_argument("out of range");
    } catch (const std::exception &) {
      throw std::runtime_error("Invalid ROOT_TTREECACHE_SIZE factor '" + factor +
                               "' (expected a factor greater than 0 and at most 16).");
    }
    if (setenv("ROOT_TTREECACHE_SIZE", factor.c_str(), 1) != 0)
      throw std::runtime_error("Could not set ROOT_TTREECACHE_SIZE.");
    std::cout << "ROOT tree cache size factor: " << factor << std::endl;
  }

  const auto learnEntries = setting("treeCacheLearnEntries");
  if (!learnEntries.empty()) {
    const auto count = integer(learnEntries, "treeCacheLearnEntries", 100000);
    if (count == 0)
      throw std::runtime_error("treeCacheLearnEntries must be at least 1.");
    TTreeCache::SetLearnEntries(static_cast<Int_t>(count));
    std::cout << "ROOT tree cache learning entries: " << count << std::endl;
  }

  const auto prefill = setting("treeCachePrefill");
  if (!prefill.empty()) {
    integer(prefill, "treeCachePrefill", 1);
    if (setenv("ROOT_TTREECACHE_PREFILL", prefill.c_str(), 1) != 0)
      throw std::runtime_error("Could not set ROOT_TTREECACHE_PREFILL.");
    std::cout << "ROOT tree cache prefill: " << prefill << std::endl;
  }

  const auto async = setting("treeCacheAsyncPrefetch");
  if (!async.empty()) {
    integer(async, "treeCacheAsyncPrefetch", 1);
    gEnv->SetValue("TFile.AsyncReading", async.c_str());
    std::cout << "ROOT tree cache asynchronous prefetch: " << async
              << std::endl;
  }
  return fixedBytes;
}

static void setupROOTInputBackend(const IConfigurationProvider &configProvider) {
  const auto &config = configProvider.getConfigMap();
  auto setting = [&config](const char *key) -> std::string {
    const auto it = config.find(key);
    if (it == config.end()) return {};
    const auto first = it->second.find_first_not_of(" \t\n\r");
    if (first == std::string::npos) return {};
    const auto last = it->second.find_last_not_of(" \t\n\r");
    return it->second.substr(first, last - first + 1);
  };
  auto backend = setting("rootInputBackend");
#ifdef RDF_HAS_XRD_ADAPTOR
  if (backend.empty()) backend = "xrd-adaptor";
#else
  if (backend.empty()) backend = "root";
#endif
  const auto nextFilePrefetch = setting("treeCachePrefetchNextFile");
  const bool wantsNextFilePrefetch =
      nextFilePrefetch == "1" || nextFilePrefetch == "true" ||
      nextFilePrefetch == "True";
  if (backend == "root") {
    if (wantsNextFilePrefetch)
      throw std::runtime_error(
          "treeCachePrefetchNextFile requires rootInputBackend=xrd-adaptor.");
    return;
  }
  if (backend != "xrd-adaptor")
    throw std::runtime_error("Unknown rootInputBackend '" + backend +
                             "' (expected 'root' or 'xrd-adaptor').");
#ifndef RDF_HAS_XRD_ADAPTOR
  throw std::runtime_error(
      "rootInputBackend=xrd-adaptor requires a build configured with "
      "-DRDF_ENABLE_XRD_ADAPTOR=ON and the XrdCl development package.");
#else
  auto integer = [&setting](const char *key, unsigned fallback,
                            unsigned maximum) {
    const auto value = setting(key);
    if (value.empty()) return fallback;
    try {
      std::size_t end = 0;
      const auto parsed = std::stoul(value, &end);
      if (end == value.size() && parsed <= maximum)
        return static_cast<unsigned>(parsed);
    } catch (const std::exception &) {
    }
    throw std::runtime_error("Invalid '" + std::string(key) + "' value '" +
                             value + "'.");
  };
  const auto probeSeconds = integer("xrdSourceProbeIntervalSeconds", 5, 300);
  const auto cacheMB = integer("xrdPrefetchCacheMB", 32, 131072);
  const auto preferredSiteBand = integer("xrdPreferredSiteBandPercent", 20, 100);
  const auto readPolicy = setting("xrdReadPolicy");
  if (!readPolicy.empty() && readPolicy != "adaptive" && readPolicy != "legacy")
    throw std::runtime_error("Invalid xrdReadPolicy '" + readPolicy + "' (expected adaptive or legacy).");
  const bool adaptive = readPolicy != "legacy";
  const auto configuredExploration = integer("xrdExplorationSharePercent", 10, 50);
  const auto explorationShare = adaptive ? 0U : configuredExploration;
  const auto maxReadSources = integer("xrdMaxReadSources", 2, 2);
  if (maxReadSources == 0)
    throw std::runtime_error(
        "Invalid 'xrdMaxReadSources' value '0' (expected 1 or 2).");
  const auto readTimeoutSeconds = integer("xrdReadTimeoutSeconds", 120, 300);
  if (readTimeoutSeconds == 0)
    throw std::runtime_error(
        "Invalid 'xrdReadTimeoutSeconds' value '0' (expected 1 to 300).");
  const auto openTimeoutSeconds = integer("xrdOpenTimeoutSeconds", 30, 300);
  if (openTimeoutSeconds == 0)
    throw std::runtime_error(
        "Invalid 'xrdOpenTimeoutSeconds' value '0' (expected 1 to 300).");
  rdf::xrd::configureXrdSiteRanking(setting("xrdSiteRankingFile"), setting("xrdSiteOrigin"),
                                   integer("xrdSiteRankingMaxAgeDays", 30, 365));
  rdf::xrd::configureXrdAdaptor(
      probeSeconds, static_cast<std::size_t>(cacheMB) * 1024 * 1024,
      preferredSiteBand, explorationShare, maxReadSources,
      readTimeoutSeconds, openTimeoutSeconds);
  const auto readsPerSite = integer("xrdReadSiteConcurrency", 2, 8);
  if (readsPerSite < 2) throw std::runtime_error("xrdReadSiteConcurrency must be 2 to 8");
  rdf::xrd::configureXrdReadSiteConcurrency(readsPerSite);
  const auto depth = integer("xrdReadPipelineDepth", 2, 4);
  if (!depth) throw std::runtime_error("xrdReadPipelineDepth must be 1 to 4");
  const auto hedgeMs = integer("xrdReadHedgeDelayMs", 50, 1000);
  const auto diagnostics = integer("xrdReadDiagnostics", 0, 1);
  const auto locateSeconds = integer("xrdInitialLocateSeconds", 3, 10);
  rdf::xrd::configureXrdInitialLocate(locateSeconds);
  rdf::xrd::configureXrdReadScheduling(depth, hedgeMs, diagnostics != 0,
      adaptive ? rdf::xrd::XrdReadPolicy::Adaptive : rdf::xrd::XrdReadPolicy::Legacy);
  rdf::xrd::registerXrdAdaptor();
  std::cout << "ROOT input backend: XrdAdaptor (read policy=" << (adaptive ? "adaptive" : "legacy")
            << ", source probe interval="
            << probeSeconds << " s, handoff cache=" << cacheMB
            << " MiB, preferred-site band=" << preferredSiteBand
            << "% with 10% hysteresis, exploration sample budget="
            << explorationShare << "% max 2 MiB/read, max full-read sites="
            << maxReadSources << ", read/request timeout="
            << readTimeoutSeconds << " s, initial-open timeout="
            << openTimeoutSeconds << " s, exploration site enabled="
            << (explorationShare > 0 ? "yes" : "no")
            << ", simultaneous full reads per site=" << readsPerSite
            << ", pipeline depth=" << depth << ", hedge delay=" << hedgeMs
            << " ms, configured initial locate deadline=" << locateSeconds << " s)\n";
  if (ROOT::IsImplicitMTEnabled())
    std::cout << "[XrdAdaptor] IMT: ROOT owns each slot's basket buffers; "
                 "transport read-ahead from ROOT's cache is disabled.\n";
#endif
}

int scan(TChain &chain, const std::string &directory,
         const std::vector<std::string> &globs,
         const std::vector<std::string> &antiglobs, bool warnIfEmpty) {
  const auto files = discoverRootFiles(directory, globs, antiglobs, warnIfEmpty);
  for (const auto &file : files) chain.Add(file.c_str());
  return static_cast<int>(files.size());
}

/**
 * @brief Create TChain objects from configuration
 *
 * Creates and configures TChain objects based on the configuration map.
 * Handles both file list and directory-based input methods.
 *
 * @param configProvider Configuration provider containing input settings
 * @return Vector of unique_ptr to configured TChain objects
 */
std::vector<std::unique_ptr<TChain>>
makeTChain(const IConfigurationProvider &configProvider) {

  validateRootEnvironment();

  // setup ROOT threads now before any dataframes are created
  setupROOTThreads(configProvider);

  // Register an optional TFile backend before TChain::Add opens URLs.
  setupROOTInputBackend(configProvider);

  // Apply I/O controls before TChain::Add opens remote files. An explicit
  // cache size is stored by TChain and carried to each file it opens.
  const auto fixedCacheBytes = setupROOTInputCache(configProvider);

  // Permanently suppress non-fatal ROOT warnings (e.g. "no dictionary for
  // class ..." when opening NanoAOD files with residual CMSSW objects).
  // These warnings are emitted during TChain::Add(), RDataFrame construction,
  // and lazy evaluation, so the suppression must outlive the makeTChain scope.
  gErrorIgnoreLevel = kError;

  std::vector<std::unique_ptr<TChain>> tchainVector;
  for (const auto &tree : configProvider.getList("treeList", {"Events"})) {
    // Only the primary sequential input uses the optimized policy. Friends
    // may use indexed/non-sequential entry access and keep ROOT's defaults.
    tchainVector.emplace_back(
        makeInputCacheChain(tree, configProvider, tchainVector.empty()));
    if (fixedCacheBytes && tchainVector.back()->SetCacheSize(*fixedCacheBytes) != 0)
      throw std::runtime_error("Could not set TChain cache size.");
  }

  auto files = configProvider.getList("fileList");
  const bool explicitFiles = !files.empty();
  if (!explicitFiles) {
    const auto &config = configProvider.getConfigMap();
    const auto directory = config.find("directory");
    if (directory == config.end() || directory->second.empty()) {
      throw std::runtime_error(
          "Error: No input directory provided. Please include one in the "
          "config file, for example with fileList=pathToFile.root");
    }
    files = discoverRootFiles(directory->second, configProvider.getList("globs", {".root"}),
                              configProvider.getList("antiglobs", {"FAIL"}), true);
  }

  for (const auto &file : files) {
    if (explicitFiles) std::cout << "Adding file " << file << std::endl;
    for (const auto &chain : tchainVector) chain->Add(file.c_str());
  }
  for (std::size_t i = 1; i < tchainVector.size(); ++i) {
    tchainVector.front()->AddFriend(tchainVector[i].get());
  }
  std::cout << files.size() << " files found" << std::endl;
  return tchainVector;
}

/**
 * @brief Parse a friend-tree YAML configuration file into a list of specs.
 *
 * Expected YAML structure:
 * @code{.yaml}
 * friends:
 *   - alias: calib
 *     treeName: Events          # optional, defaults to "Events"
 *     fileList:                 # explicit file list (local or XRootD)
 *       - /path/to/calib.root
 *       - root://server//path/to/remote.root
 *     indexBranches:            # optional; enables index-based event matching
 *       - run
 *       - luminosityBlock
 *   - alias: taggers
 *     treeName: BTagging
 *     directory: /path/to/dir  # scan a directory instead of explicit files
 *     globs: [.root]
 *     antiglobs: [output.root]
 * @endcode
 *
 * @param configFile Path to the YAML configuration file.
 * @return Vector of parsed FriendTreeSpec objects.
 * @throws std::runtime_error on YAML parse errors.
 */
std::vector<FriendTreeSpec>
parseFriendTreeConfig(const std::string &configFile) {
  const auto root = rdf_config_detail::loadDocument(configFile);
  if (!root.IsMap()) throw std::runtime_error(configFile + ": expected a mapping with a 'friends' sequence");
  YAML::Node friends(YAML::NodeType::Undefined);
  for (const auto &kv : root) {
    if (!kv.first.IsScalar()) throw std::runtime_error(configFile + ": expected a scalar field name");
    const auto key = kv.first.Scalar();
    if (key != "friends" && key != "friend_trees") continue;
    if (friends.IsDefined()) throw std::runtime_error(configFile + ": duplicate 'friends' sequence");
    friends = kv.second;
  }
  if (!friends.IsDefined() || !friends.IsSequence())
    throw std::runtime_error(configFile + ": 'friends' must be a sequence (use [] for no friends)");

  std::vector<FriendTreeSpec> specs;
  std::unordered_set<std::string> aliases;
  for (const auto &entry : friends) {
    const auto context = configFile + ": friends[" + std::to_string(specs.size()) + "]";
    if (!entry.IsMap()) throw std::runtime_error(context + ": expected a mapping");
    auto spec = rdf_config_detail::makeDefaultFriendTreeSpec();
    std::unordered_set<std::string> keys;
    for (const auto &kv : entry) {
      if (!kv.first.IsScalar()) throw std::runtime_error(context + ": expected a scalar field name");
      auto key = kv.first.Scalar();
      if (key == "files") key = "fileList";
      if (key == "tree_name") key = "treeName";
      if (key == "index_branches") key = "indexBranches";
      const auto field = context + "." + key;
      if (!keys.insert(key).second) throw std::runtime_error(field + ": duplicate field");

      const auto &value = kv.second;
      if (key == "directory" && value.IsNull()) continue; // Optional in serialized dataset manifests
      const auto scalar = [&](const YAML::Node &node) {
        if (!node.IsScalar() || node.Scalar().find_first_not_of(" \t\n\r") == std::string::npos)
          throw std::runtime_error(field + ": expected a nonempty string");
        return node.Scalar();
      };
      if (key == "alias") spec.alias = scalar(value);
      else if (key == "treeName") spec.treeName = scalar(value);
      else if (key == "directory") spec.directory = scalar(value);
      else {
        std::vector<std::string> *items = nullptr;
        if (key == "fileList") items = &spec.files;
        else if (key == "globs") items = &spec.globs;
        else if (key == "antiglobs") items = &spec.antiglobs;
        else if (key == "indexBranches") items = &spec.indexBranches;
        else throw std::runtime_error(field + ": unknown friend field");
        if (!value.IsSequence()) throw std::runtime_error(field + ": expected a sequence of strings");
        items->clear();
        for (const auto &item : value) items->push_back(scalar(item));
      }
    }

    if (spec.alias.empty()) throw std::runtime_error(context + ": missing required alias");
    if (!aliases.insert(spec.alias).second)
      throw std::runtime_error(context + ": duplicate alias '" + spec.alias + "'");
    if (spec.files.empty() && spec.directory.empty())
      throw std::runtime_error(context + ": provide a nonempty fileList or directory");
    if (spec.indexBranches.size() > 2)
      throw std::runtime_error(context + ".indexBranches: expected up to two branches for ROOT BuildIndex");
    specs.push_back(std::move(spec));
  }
  return specs;
}
