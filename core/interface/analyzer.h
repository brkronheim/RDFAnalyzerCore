/**
 * @file analyzer.h
 * @brief Declaration of the Analyzer class for event analysis.
 *
 The Analyzer class provides an interface for configuring, processing, and
 analyzing event data
 * using ROOT's RDataFrame. It supports defining variables, applying filters,
 handling systematics,
 * and managing histograms and corrections.
 */
#ifndef ANALYZER_H_INCLUDED
#define ANALYZER_H_INCLUDED

#include <ROOT/RResultPtr.hxx>
#include <RtypesCore.h>
#include <algorithm>
#include <cstddef>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <ROOT/RDFHelpers.hxx>
#include <ROOT/RDataFrame.hxx>
#include <detail/SelectionFilters.h>


#include <api/IConfigurationProvider.h>
#include <api/IDataFrameProvider.h>
#include <TChain.h>
#include <functions.h>
#include <api/IPluggableManager.h>
#include <api/ILogger.h>
#include <api/IOutputSink.h>
#include <api/IAnalysisService.h>
#include <api/ManagerContext.h> // needed for wiring plugins and services

class ProvenanceService; // forward declare to avoid header pollution


/**
 * @class Analyzer
 * @brief Main analysis class for event processing using ROOT's RDataFrame with dependency injection support.
 *
 * The Analyzer class manages configuration, data loading, event selection,
 * histogramming, application of corrections, BDTs, and systematics. It provides
 * a high-level interface for defining variables, applying filters, and managing
 * the analysis workflow. Supports dependency injection for improved testability and flexibility.
 */
class Analyzer {
public:
  /**
   * @brief Construct a new Analyzer object with dependency injection
   *
   * @param configProvider Unique pointer to the configuration provider
   * @param dataFrameProvider Unique pointer to the dataframe provider
   * @param plugins Rvalue reference to a map of plugin role names to pluggable manager instances
   * @param systematicManager Unique pointer to the systematic manager interface
   */
  Analyzer(std::unique_ptr<IConfigurationProvider> configProvider,
           std::unique_ptr<IDataFrameProvider> dataFrameProvider,
           std::unordered_map<std::string, std::shared_ptr<IPluggableManager>>&& plugins,
           std::unique_ptr<ISystematicManager> systematicManager,
           std::unique_ptr<ILogger> logger,
           std::unique_ptr<IOutputSink> skimSink,
           std::unique_ptr<IOutputSink> metaSink);

  /**
   * @brief Construct a new Analyzer object with a config file and optional plugins.
   *
   * This constructor creates default configuration, data, systematic, logger, and output sinks.
   * Plugins can be optionally provided as a map; if omitted, no plugins are set.
   *
   * @param configFile Path to the configuration file.
   * @param plugins Map of plugin role names to pluggable manager instances (default: empty).
   */
  Analyzer(std::string configFile,
           std::unordered_map<std::string, std::shared_ptr<IPluggableManager>>&& plugins = {});

  // ManagerContext and injected plugin/service contexts are bound to this
  // object's address, so moving an initialized Analyzer would leave dangling
  // context pointers. Keep ownership stable for its full lifetime.
  Analyzer(const Analyzer&) = delete;
  Analyzer& operator=(const Analyzer&) = delete;
  Analyzer(Analyzer&&) = delete;
  Analyzer& operator=(Analyzer&&) = delete;

  /**
   * @brief Define a new variable in the dataframe. Systematics are handled automatically.
   * @tparam F Callable type for the variable definition
   * @param name Name of the variable
   * @param f Callable to compute the variable
   * @param columns Input columns
   * @return Pointer to this Analyzer (for chaining)
   */
  template <typename F>
  Analyzer *Define(std::string name, F f,
                  const std::vector<std::string> &columns = {}) {
    dataFrameProvider_m->Define(name, f, columns, getSystematicManager());
    return this;
  }

  /**
   * @brief Define exactly one column using the supplied input columns.
   * No systematic expansion or registration occurs. Use for terminal,
   * explicitly varied weights; ordinary Define retains automatic propagation.
   */
  template <typename F>
  Analyzer *DefineNominal(std::string name, F f,
                         const std::vector<std::string> &columns = {}) {
    if (systematicManager_m->strictDefinitions() && HasColumn(name))
      throw std::invalid_argument("DefineNominal '" + name +
          "': physical column already exists (variation 'Nominal')");
    dataFrameProvider_m->DefineNominal(std::move(name), std::move(f), columns);
    return this;
  }

  /**
   * @brief Redefine an existing variable in the dataframe.
   * @tparam F Callable type for the variable redefinition
   * @param name Name of the variable to redefine
   * @param f Callable to compute the new variable value
   * @param columns Input columns
   * @return Pointer to this Analyzer (for chaining)
   */
  template <typename F>
  Analyzer *Redefine(std::string name, F f,
                    const std::vector<std::string> &columns = {}) {
    if (systematicManager_m->strictDefinitions())
      throw std::invalid_argument("Redefine '" + name +
          "': strictSystematics requires a new physical column; existing consumers retain their original binding");
    dataFrameProvider_m->Redefine(name, f, columns);
    return this;
  }

  /**
   * @brief Define a filter (selection) in the dataframe.
   *
   * The predicate is evaluated for nominal and every registered variation.
   * A cumulative boolean mask is retained for each variation, and an event is
   * removed only when every variation fails its cumulative selection. The
   * masks are also made available to histogram actions so failed variations
   * do not receive histogram contributions from retained events.
   * @tparam F Callable type for the filter
   * @param name Name of the filter
   * @param f Callable to compute the filter
   * @param columns Input columns for the callable
   * @return Pointer to this Analyzer (for chaining)
   */
  template <typename F>
  Analyzer *Filter(std::string name, F f,
                  const std::vector<std::string> &columns = {}) try {
    bookPreFilterActions();

    const std::string filterLabel = name;

    auto &systematics = getSystematicManager();
    // File-backed analyses often register branch systematics lazily when
    // histogramming starts. Discover conventional input pairs here as well,
    // before defining the filter predicate, so migrated events are not lost.
    if (!systematics.strictDefinitions()) {
      auto inputDataFrame = dataFrameProvider_m->getDataFrame();
      systematics.autoRegisterSystematics(inputDataFrame.GetColumnNames());
    }

    name = "pass_" + name;
    const bool reusePredicate = !systematics.strictDefinitions() && HasColumn(name);
    Define(name, f, columns);

    // Legacy Filter allows an existing nominal predicate and still fills
    // independently shifted explicit predicates from the supplied callable.
    if (reusePredicate) {
      auto df = dataFrameProvider_m->getDataFrame();
      bool definedExplicitVariation = false;
      for (const auto &label : systematics.getExplicitVariationLabels()) {
        std::vector<std::string> variedColumns;
        variedColumns.reserve(columns.size());
        bool affected = false;
        for (const auto &column : columns) {
          const auto varied = systematics.getVariationColumnName(column, label);
          affected = affected || varied != column;
          variedColumns.push_back(varied);
        }
        if (!affected) {
          continue;
        }

        auto availableColumns = df.GetColumnNames();
        const auto mappedName = systematics.getVariationColumnName(name, label);
        const std::string variedName = mappedName == name
                                           ? name + "_" + label
                                           : mappedName;
        if (std::find(availableColumns.begin(), availableColumns.end(),
                      variedName) == availableColumns.end()) {
          df = df.Define(variedName, f, variedColumns);
          rdf::detail::observeBooking(*dataFrameProvider_m, "define", variedName, variedColumns,
                                      name, label);
        }
        systematics.registerVariationColumn(name, label, variedName);
        definedExplicitVariation = true;
      }
      if (definedExplicitVariation) {
        rdf::detail::commitObservedFrame(*dataFrameProvider_m, df);
      }
    }

    auto variationLabels = systematics.getVariationLabels();
    if (variationLabels.empty()) {
      variationLabels.push_back("Nominal");
    }
    std::vector<std::string> previousMasks;
    previousMasks.reserve(variationLabels.size());
    for (const auto &label : variationLabels) {
      // Resolve all prior masks before registering this filter's masks. A new
      // label falls back to the previous nominal mask.
      previousMasks.push_back(systematics.getSelectionMaskColumn(label));
    }

    auto df = dataFrameProvider_m->getDataFrame();
    const auto availableColumns = df.GetColumnNames();
    std::vector<std::string> cumulativeMasks;
    cumulativeMasks.reserve(variationLabels.size());
    std::unordered_map<std::string, std::string> maskByInputs;
    for (std::size_t index = 0; index < variationLabels.size(); ++index) {
      const auto &label = variationLabels[index];
      std::string passColumn = label == "Nominal"
                                   ? name
                                   : systematics.getVariationColumnName(name, label);
      if (systematics.strictDefinitions())
        rdf::detail::requireVariationColumn(df, name, passColumn, label, "Filter '" + filterLabel + "'");
      else if (std::find(availableColumns.begin(), availableColumns.end(), passColumn) ==
          availableColumns.end()) {
        passColumn = name;
      }

      const auto &previous = previousMasks[index];
      const std::string key = std::to_string(previous.size()) + ":" +
                              previous + passColumn;
      const auto cachedMask = maskByInputs.find(key);
      const bool sharedMask = cachedMask != maskByInputs.end();
      std::string cumulative;
      if (sharedMask) {
        cumulative = cachedMask->second;
      } else {
        cumulative = "__rdf_filter_mask_" + std::to_string(filterCount_m) +
                     "_" + std::to_string(maskByInputs.size());
        if (previous.empty()) {
          df = df.Define(cumulative, [](bool passed) { return passed; },
                         {passColumn});
        } else {
          df = df.Define(
              cumulative,
              [](bool passedBefore, bool passedNow) {
                return passedBefore && passedNow;
              },
              {previous, passColumn});
        }
        maskByInputs.emplace(key, cumulative);
      }
      cumulativeMasks.push_back(cumulative);
      if (rdf::observationPlanEnabled(*dataFrameProvider_m)) {
        std::vector<std::string> maskInputs;
        if (!previous.empty()) maskInputs.push_back(previous);
        maskInputs.push_back(passColumn);
        // Several labels can share one physical cumulative mask. Only an
        // actual Define is a producer; later labels refer to that booking.
        rdf::detail::observeBooking(*dataFrameProvider_m, sharedMask ? "mask_mapping" : "mask",
                                    cumulative, maskInputs, filterLabel, label);
      }
    }

    // Reuse masks without per-event packing. Common small unions use compiled
    // callables so a native analysis does not need Cling for a boolean OR.
    std::vector<std::string> uniqueMasks;
    std::unordered_set<std::string> includedMasks;
    for (const auto &mask : cumulativeMasks) {
      if (!includedMasks.insert(mask).second) {
        continue;
      }
      uniqueMasks.push_back(mask);
    }
    df = rdf::detail::filterAnyMask(df, uniqueMasks, filterLabel);
    for (std::size_t index = 0; index < variationLabels.size(); ++index) {
      const auto &label = variationLabels[index];
      const auto &mask = cumulativeMasks[index];
      systematics.registerSelectionMaskColumn(label, mask);
      if (systematics.getSelectionMaskColumn(label) != mask)
        throw std::logic_error("Analyzer::Filter requires the systematic manager to store per-variation selection mask columns");
    }
    rdf::detail::observeBooking(*dataFrameProvider_m, "filter", filterLabel, uniqueMasks,
                                filterLabel, {}, {}, "any cumulative mask");
    rdf::detail::commitObservedFrame(*dataFrameProvider_m, df);
    if (systematics.strictDefinitions())
      systematics.recordVariationInputs({name}, "filter '" + filterLabel + "'");
    ++filterCount_m;
    return this;
  } catch (...) {
    rdf::detail::observeRawAssignment(*dataFrameProvider_m);
    throw;
  }

  /**
   * @brief Define a variable per sample (e.g., for storing constants).
   * @tparam F Callable type for the variable definition
   * @param name Name of the variable
   * @param f Callable to compute the variable
   * @return Pointer to this Analyzer (for chaining)
   */
  template <typename F> Analyzer *DefinePerSample(std::string name, F f) {
    dataFrameProvider_m->DefinePerSample(name, f);
    return (this);
  }

  /**
   * @brief Save a constant variable per sample.
   * @tparam T Type of the variable
   * @param var Value to store
   * @param name Name of the variable
   * @return Pointer to this Analyzer (for chaining)
   */
  template <typename T> Analyzer *SaveVar(T var, std::string name) {
    auto storeVar = [var](unsigned int, const ROOT::RDF::RSampleInfo) -> T {
      return (var);
    };
    //std::cout << "Defining variable " << name << " to be " << var << std::endl;
    dataFrameProvider_m->DefinePerSample(name, storeVar);
    return (this);
  }

  /**
   * @brief Define a vector variable in the dataframe, including registered paired variations.
   * @param name Name of the variable
   * @param columns Input columns
   * @param type Data type (default: Float_t)
   * @return Pointer to this Analyzer (for chaining)
   */
  Analyzer *DefineVector(std::string name,
                        const std::vector<std::string> &columns = {},
                        std::string type = "Float_t");

  /**
   * @brief Book histograms defined in config file
   * 
   * This method should be called after all Define and Filter operations
   * are complete, but before run(). It triggers the NDHistogramManager
   * to book all histograms that were loaded from the config file.
   * @return Pointer to this Analyzer (for chaining)
   */
  Analyzer *bookConfigHistograms();

  /**
   * @brief Book an integer-branch counter histogram on the CounterService.
   *
   * Call this after the integer branch (e.g. a stitching code) has been defined
   * via Define(), and before the event loop runs (before run()). The histogram
   * range must be known in advance. This forwards to CounterService and keeps
   * all result pointers alive so the event loop executes only once.
   *
   * @param branch Column name of the integer branch (e.g. "stitchBinNLO").
   * @param nBins  Number of histogram bins.
   * @param low    Lower edge of the histogram x-axis.
   * @param high   Upper edge of the histogram x-axis.
   * @return Pointer to this Analyzer (for chaining).
   */
  Analyzer *bookCounterIntHistogram(const std::string& branch, int nBins,
                                    double low, double high);

  /**
   * @brief Get the column names currently known to the dataframe.
   *
   * This is a safe alternative to getDataFrameUnsafe().GetColumnNames().
   * It queries the dataframe's column metadata without triggering the
   * event loop.
   *
   * @return A vector of column name strings.
   */
  std::vector<std::string> GetColumnNames();

  /**
   * @brief Check whether a column exists in the dataframe.
   *
   * Safe alternative to calling getDataFrameUnsafe() and then manually
   * searching GetColumnNames().
   *
   * @param name The column name to look up.
   * @return true if the column is known to the dataframe.
   */
  bool HasColumn(const std::string& name);

  /**
   * @brief Get the type string of a column.
   *
   * Safe alternative to getDataFrameUnsafe().GetColumnType(name).
   *
   * @param name The column name.
   * @return The type string (e.g. "Float_t", "Int_t", "ROOT::VecOps::RVec<float>").
   */
  std::string GetColumnType(const std::string& name);

  /**
   * @brief Return the first column from @p candidates that exists in the dataframe.
   *
   * Iterates the candidate list in order and returns the first name that
   * HasColumn(name) is true for.  If none match, returns an empty string.
   *
   * @param candidates Ordered list of candidate column names.
   * @return The first matching column name, or an empty string.
   */
  std::string FirstAvailableColumn(const std::vector<std::string>& candidates);

  /**
   * @brief Unified run/save entry point.
   *
   * Runs each booked lazy action through the configured dataframe graph.
   * If no action has been booked, the call is a successful no-op and does not
   * trigger ROOT's event loop. In either case, a successful call consumes the
   * Analyzer's one-shot run lifecycle. A failed run is terminal for that
   * Analyzer; cleanup and retry are not supported. This method:
   *  - Writes a skim only when @c enableSkim=1 (or @c true/@c True) is present in the config.
   *    If @c skimFilter is present, it is applied as an RDataFrame filter to
   *    the skim output only; histogram actions remain inclusive.
   *    Skim systematic columns are omitted by default and are included only
   *    when @c skimSystematics is enabled.
   *  - Systematic propagation is enabled by default and can be disabled for
   *    the entire framework with @c enableSystematics=false.
   *  - Saves all histograms booked on the NDHistogramManager (if one is registered).
   *  - Finalizes all analysis services (e.g. CounterService).
   *
   * This is the single entry point for triggering computation.
   * There is no separate save() — use run() for all cases.
   *
   * @return Pointer to this Analyzer (for chaining)
   */
  Analyzer *run();

  /**
   * @brief Get the underlying RDataFrame node.
   *
   * @warning This returns a raw RNode and bypasses the Analyzer API.
   *          Only use this if you need direct access to the dataframe for
   *          advanced operations not supported by the Analyzer interface.
   *          For standard use cases, prefer Define(), Filter(),
   *          bookConfigHistograms(), and run() — they preserve systematic
   *          expansion, provenance tracking, and consistent lifecycle.
   *
   * @return The current RNode
   */
  ROOT::RDF::RNode getDataFrameUnsafe();

  /**
   * @brief Get a configuration value by key.
   * @param key Configuration key
   * @return Configuration value
   */
  std::string configMap(std::string key);

  /**
   * @brief Get the systematic manager interface
   * @return Reference to the systematic manager interface
   */
  ISystematicManager &getSystematicManager() const { return *systematicManager_m; }

  /**
   * @brief Get a plugin by role name and cast to the desired interface.
   * @tparam T Interface type to cast to
   * @param key Role name of the plugin
   * @return Pointer to the plugin as T
   * @throws std::out_of_range if no plugin with that key is registered,
   *         or std::bad_cast if the registered plugin cannot be cast to T.
   */
  template<typename T>
  std::shared_ptr<T> getPlugin(const std::string& key) const {
    auto it = plugins.find(key);
    if (it == plugins.end()) {
      throw std::out_of_range("Plugin '" + key + "' not found. "
          "Make sure the plugin is registered with addPlugin(\"" + key + "\", ...) "
          "before calling getPlugin.");
    }
    auto cast = std::dynamic_pointer_cast<T>(it->second);
    if (!cast) {
      throw std::bad_cast();
    }
    return cast;
  }

  /**
   * @brief Find a plugin by role name without throwing.
   * @tparam T Interface type to cast to
   * @param key Role name of the plugin
   * @return Pointer to the plugin as T, or nullptr if not found or wrong type
   *
   * Use this when the plugin is optional.
   */
  template<typename T>
  std::shared_ptr<T> findPlugin(const std::string& key) const noexcept {
    auto it = plugins.find(key);
    if (it != plugins.end()) {
      return std::dynamic_pointer_cast<T>(it->second);
    }
    return nullptr;
  }

  /**
   * @brief Get the dataframe provider interface
   * @return Reference to the dataframe provider interface
   */
  IDataFrameProvider &getDataFrameProvider() const { return *dataFrameProvider_m; }

  /**
   * @brief Register a pluggable manager after construction and immediately wire it.
   * This will set the manager context and call setupFromConfigFile() for the plugin.
   * @param role Role name for the plugin (e.g. "histogramManager")
   * @param plugin Unique pointer to the plugin manager to register
   * @return Pointer to this Analyzer (for chaining)
   */
  Analyzer *addPlugin(const std::string &role, std::shared_ptr<IPluggableManager> plugin);
  Analyzer *addPlugins(std::unordered_map<std::string, std::shared_ptr<IPluggableManager>>&& newPlugins);

  /**
   * @brief Expose the configuration provider used by this Analyzer.
   * Useful for constructing plugins that require IConfigurationProvider at construction.
   * @return Reference to the configuration provider
   */
  IConfigurationProvider &getConfigurationProvider() const { return *configProvider_m; }

  /// Book inclusive service actions once, after their input columns exist.
  /// For raw RNode filtering, call this before replacing the active dataframe.
  void bookPreFilterActions();

  /**
   * @brief Inject task-level provenance metadata.
   *
   * Stores a key-value pair that is contributed to the ProvenanceService at
   * finalize time under the namespace "task.<key>".  This allows workflow
   * orchestration layers (e.g. Snakemake rules) to attach task-specific information
   * (job ID, dataset query hash, submission timestamp, etc.) to the provenance
   * record without bypassing the provenance interface.
   *
   * May be called at any time before run().
   *
   * @param key   Metadata key (will be stored as "task.<key>").
   * @param value Metadata value.
   * @return Pointer to this Analyzer (for chaining).
   */
  Analyzer *setTaskMetadata(const std::string& key, const std::string& value);

private:
  // Grant the Python binding wrappers access to the no-warning getDF().
  friend class AnalyzerPythonWrapper;

  /**
   * @brief Unique pointer to the configuration provider.
   */
  std::unique_ptr<IConfigurationProvider> configProvider_m;
  /**
   * @brief Unique pointer to the dataframe provider.
   */
  std::unique_ptr<IDataFrameProvider> dataFrameProvider_m;
  /**
   * @brief Unique pointer to the systematic manager interface.
   */
  std::unique_ptr<ISystematicManager> systematicManager_m;
  /**
   * @brief Unique pointer to the logger.
   */
  std::unique_ptr<ILogger> logger_m;
  /**
   * @brief Unique pointer to the skim output sink.
   */
  std::unique_ptr<IOutputSink> skimSink_m;
  /**
   * @brief Unique pointer to the metadata/hist output sink.
   */
  std::unique_ptr<IOutputSink> metaSink_m;
  /**
   * @brief Persisted ManagerContext for wiring plugins/services. Stored here so
   * services can keep a pointer/reference to a context that outlives stack
   * temporaries.
   */
  ManagerContext managerContext_m;

  /**
   * @brief Map of plugin role names to pluggable manager instances.
   */
  std::unordered_map<std::string, std::shared_ptr<IPluggableManager>> plugins;
  /**
   * @brief Stable dependency-respecting plugin order used for lifecycle hooks.
   */
  std::vector<std::string> pluginOrder_m;
  /**
   * @brief Optional analysis services (internal only for now).
   */
  std::vector<std::unique_ptr<IAnalysisService>> services_m;
  /**
   * @brief Shared ownership of the ProvenanceService.
   * Stored as shared_ptr (not in services_m) so that the pointer remains
   * valid regardless of services_m mutations.
   */
  std::shared_ptr<ProvenanceService> provenanceService_m;
  /**
   * @brief Task-level provenance metadata contributed via setTaskMetadata().
   * Entries are stored here until finalize time, then forwarded to the
   * ProvenanceService under the "task.<key>" namespace.
   */
  std::unordered_map<std::string, std::string> taskMetadata_m;
  bool preFilterNotified_m = false;
  bool eventLoopTriggered_m = false;
  std::size_t filterCount_m = 0;
  void initialize();
  /**
   * @brief Wire up plugin manager pointers to core managers
   */
  void wirePluginManagers();
  void initializeServices(ManagerContext& ctx);
  void reorderPlugins();
  // No-warning accessor for internal use. External callers should use
  // getDataFrameUnsafe() which prints a cautionary message.
  ROOT::RDF::RNode getDF();
  /**
   * @brief Collect structured provenance contributions from all plugins and
   * services, inject task metadata, then finalize the ProvenanceService.
   *
   * Called at the end of run() to ensure all plugin/service
   * provenance contributions are captured before the provenance record is
   * written to disk.
   */
  void collectAndRegisterProvenance(ROOT::RDF::RNode& df);
};

#endif // ANALYZER_H_INCLUDED
