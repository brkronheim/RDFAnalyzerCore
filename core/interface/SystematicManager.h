#ifndef SYSTEMATICMANAGER_H_INCLUDED
#define SYSTEMATICMANAGER_H_INCLUDED

#include <set>
#include <string>
#include <unordered_map>
#include <vector>
#include <api/IDataFrameProvider.h>
#include <api/ISystematicManager.h>

/**
 * @brief SystematicManager: Handles tracking and applying systematic
 * variations. Implements ISystematicManager.
 *
 * This manager registers systematics, tracks affected variables, and provides
 * interfaces for systematic-aware operations. It is intended to be injected and owned at a high level (e.g., Analyzer), not by DataManager.
 */
class SystematicManager : public ISystematicManager {
public:
  /**
   * @brief Enable or disable all systematic registration and propagation.
   *
   * Disabling also clears registrations made before the toggle so the manager
   * cannot expose a partially systematic graph.
   */
  void setEnabled(bool enabled) override;
  bool isEnabled() const override;
  void setStrictDefinitions(bool enabled) override;
  bool strictDefinitions() const override;
  void recordVariationInputs(const std::vector<std::string> &inputs,
                             const std::string &consumer) override;
  void recordVariationAxis(const std::string &consumer) override;

  /**
   * @brief Register a systematic and its affected variables
   * @param syst Name of the systematic
   * @param affectedVariables Set of affected variable names
   */
  void registerSystematic(const std::string &syst,
                          const std::set<std::string> &affectedVariables) override;

  void registerVariationColumns(const std::string &variable,
                                const std::string &systematicName,
                                const std::string &upColumn,
                                const std::string &downColumn) override;

    void registerVariationColumn(const std::string &variable,
                                                             const std::string &variationLabel,
                                                             const std::string &column) override;

  /**
   * @brief Get the set of all registered systematics
   * @return Reference to the set of systematic names
   */
  const std::set<std::string> &getSystematics() const override;

  std::vector<std::string> getExplicitVariationLabels() const override;
  std::vector<std::string> getExplicitVariationLabelsForVariable(
      const std::string &variable) const override;
  std::vector<std::string> getVariationLabels() const override;
  void registerSelectionMaskColumn(const std::string &variationLabel,
                                   const std::string &column) override;
  std::string getSelectionMaskColumn(
      const std::string &variationLabel) const override;
  bool hasSelectionMasks() const override;

  /**
   * @brief Get the set of variables affected by a given systematic
   * @param syst Name of the systematic
   * @return Set of variable names
   */
  std::set<std::string>
  getVariablesForSystematic(const std::string &syst) const override;
  bool isVariableAffectedBySystematic(const std::string &variable,
                                      const std::string &syst) const override;

  /**
   * @brief Get the set of systematics affecting a given variable
   * @param var Name of the variable
   * @return Set of systematic names
   */
  std::set<std::string>
  getSystematicsForVariable(const std::string &var) const override;

  /**
   * @brief Register existing systematics from configuration
   * @param systConfig Vector of systematic names
   * @param columnList Vector of column names
   */
  void registerExistingSystematics(const std::vector<std::string> &systConfig,
                                   const std::vector<std::string> &columnList) override;

  /**
   * @brief Automatically discover and register systematic variations from column names.
   *
   * See ISystematicManager::autoRegisterSystematics for full semantics.
   */
  SystematicValidationResult autoRegisterSystematics(
      const std::vector<std::string> &columnNames) override;

  /**
   * @brief Make a list of systematic variations for a branch
   *
   * See ISystematicManager::makeSystList for full semantics.
   * The canonical branchName is ISystematicManager::CANONICAL_SYST_BRANCH_NAME.
   */
  std::vector<std::string> makeSystList(const std::string &branchName, IDataFrameProvider &dataManager) override;

  /**
   * @brief Check whether counter columns have already been materialized for branchName
   * @param branchName The branch namespace to check
   * @return True if makeSystList has already been called for this branchName
   */
  bool isBranchNameMaterialized(const std::string &branchName) const override;

  std::string getVariationColumnName(const std::string &variable,
                                     const std::string &syst) const override;

private:
  void addFamily(const std::string &family, const std::set<std::string> &variables);
  void checkRegistration(const std::string &variable, const std::string &label,
                         const std::string &column) const;
  void checkAxisLabel(const std::string &label) const;
  void checkAxisFamily(const std::string &family) const;
  bool enabled_m = true;
  bool strictDefinitions_m = false;
  std::unordered_map<std::string, std::string> variationConsumers_m;
  std::string axisConsumer_m;
  std::set<std::string> systematics_m;
  std::unordered_map<std::string, std::set<std::string>>
      systematicToVariableMap_m;
  std::unordered_map<std::string, std::set<std::string>>
      variableToSystematicMap_m;
  std::unordered_map<std::string, std::unordered_map<std::string, std::string>>
      variationColumnMap_m;
  std::set<std::string> explicitVariationLabels_m;
  std::unordered_map<std::string, std::set<std::string>>
      explicitVariationToVariableMap_m;
  std::unordered_map<std::string, std::set<std::string>>
      variableToExplicitVariationMap_m;
  /// Per-branchName cache: maps each materialized branchName to its systList.
  /// Enables multiple callers to safely share or isolate counter namespaces.
  std::unordered_map<std::string, std::vector<std::string>>
      materializedSystLists_m;
  /// Cumulative Analyzer::Filter decision columns keyed by exact axis label.
  std::unordered_map<std::string, std::string> selectionMaskColumns_m;
};

#endif // SYSTEMATICMANAGER_H_INCLUDED
