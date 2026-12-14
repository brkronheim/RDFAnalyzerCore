#ifndef BDTMANAGER_H_INCLUDED
#define BDTMANAGER_H_INCLUDED

#include <api/IConfigurationProvider.h>
#include <api/IDataFrameProvider.h>
#include <NamedObjectManager.h>
#include <ROOT/RVec.hxx>
#include <RtypesCore.h>
#include <fastforest.h>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

class Analyzer;

// Model and observed source identity share an immutable lifetime. ROOT slot
// callables hold this object even if the source is moved after loading.
struct LoadedBDT final : fastforest::FastForest {
  LoadedBDT(fastforest::FastForest model, std::string path, std::string sha256, size_t byteCount);
  LoadedBDT(fastforest::FastForest model, std::string path, std::string sha256, size_t byteCount,
            bool packNodes);

  float margin(const float *features) const;
  bool usesPackedNodes() const { return !nodes_.empty(); }

  std::string path;
  std::string sha256;
  size_t byteCount;

private:
  struct Node {
    fastforest::FeatureType cut;
    fastforest::CutIndexType feature;
    int left;
    int right;
  };
  std::vector<Node> nodes_;
};

/**
 * @class BDTManager
 * @brief Handles loading, storing, and applying BDTs.
 *
 * This manager encapsulates the logic for managing Boosted Decision Trees (BDTs),
 * including loading from configuration, storing, and applying them to data.
 * It is registered through the pluggable-manager API used by Analyzer.
 */
class BDTManager
    : public NamedObjectManager<std::shared_ptr<const LoadedBDT>> {
public:

  // -------------------------------------------------------------------------
  // Factory: create, register with an Analyzer, and return as shared_ptr.
  // -------------------------------------------------------------------------
  static std::shared_ptr<BDTManager> create(
      Analyzer& an, const std::string& role = "bdtManager");

  /**
   * @brief Construct a new BDTManager object
   * @param configProvider Reference to the configuration provider
   */
  BDTManager(const IConfigurationProvider &configProvider);

  /**
   * @brief Apply a BDT to the dataframe provider
   * @param bdtName Name of the BDT
   */
  void applyBDT(const std::string &bdtName);

  /// Book raw FastForest scores alongside the existing probability output.
  /// Disabled scores have margin -infinity. Rank enabled candidates by their
  /// first maximum in canonical row order.
  void applyBDTWithMargin(const std::string &bdtName, const std::string &marginColumn);

  /// Score a shared flat row matrix with the enabled member of a fold pair.
  /// The configured run columns must be mutually exclusive for each event
  /// and variation. If neither is enabled, every score is -1.
  void applyFoldedBDT(const std::string &output, const std::string &input,
                      const std::string &first, const std::string &second);

  /**
   * @brief Apply all BDTs to the dataframe provider
   */
  void applyAllBDTs();

  /**
   * @brief Get a BDT object by key
   * @param key BDT key
   * @return Shared pointer to the FastForest object
   */
  std::shared_ptr<const fastforest::FastForest> getBDT(const std::string &key) const;

  /**
   * @brief Get the features for a BDT by key
   * @param key BDT key
   * @return Reference to the vector of feature names
   */
  const std::vector<std::string> &getBDTFeatures(const std::string &key) const;

  /**
   * @brief Get the run variable for a BDT
   * @param bdtName Name of the BDT
   * @return Reference to the run variable string
   */
  const std::string &getRunVar(const std::string &bdtName) const;

  /**
   * @brief Get all BDT names
   * @return Vector of all BDT names
   */
  std::vector<std::string> getAllBDTNames() const;

  /**
   * @brief Return the type of the manager
   */
  std::string type() const override { return "BDTManager"; }

  void setupFromConfigFile() override;

  /**
   * @brief Post-wiring initialization: logs loaded BDT names.
   */
  void initialize() override;

  /**
   * @brief Metadata hook: reports the list of loaded BDTs to the logger.
   */
  void reportMetadata() override;

private:
  void applyBDTImpl(const std::string &bdtName, const std::string &marginColumn);
  /**
   * @brief Register BDTs from the configuration
   * @param configProvider Reference to the configuration provider
   */
  void registerBDTs(const IConfigurationProvider &configProvider);
  /**
   * @brief Map from BDT name to run variable name.
   */
  std::unordered_map<std::string, std::string> bdt_runVars_m;
};



#endif // BDTMANAGER_H_INCLUDED
