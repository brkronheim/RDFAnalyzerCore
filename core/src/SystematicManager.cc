#include <SystematicManager.h>
#include "ObservationPlanService.h"
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <api/IDataFrameProvider.h>

namespace {

bool endsWith(const std::string &value, const std::string &suffix) {
  return value.size() >= suffix.size() &&
         value.compare(value.size() - suffix.size(), suffix.size(), suffix) == 0;
}

std::string normalizeSystematicName(const std::string &syst) {
  if (endsWith(syst, "Up")) {
    return syst.substr(0, syst.size() - 2);
  }
  if (endsWith(syst, "Down")) {
    return syst.substr(0, syst.size() - 4);
  }
  return syst;
}

} // namespace

/**
 * @brief Register a systematic and its affected variables
 * @param syst Name of the systematic
 * @param affectedVariables Set of affected variable names
 */
void SystematicManager::registerSystematic(
    const std::string &syst, const std::set<std::string> &affectedVariables) {
  if (!enabled_m) {
    return;
  }
  const std::string normalizedSyst = normalizeSystematicName(syst);
  if (strictDefinitions_m) {
    if (normalizedSyst.empty())
      throw std::invalid_argument("Systematics: expected a nonempty variation family");
    checkAxisFamily(normalizedSyst);
    for (const std::string &label : {normalizedSyst + "Up", normalizedSyst + "Down"}) {
      for (const auto &variable : affectedVariables) {
        const auto mappings = variationColumnMap_m.find(variable);
        // A conventional registration preserves an existing explicit mapping.
        if (mappings == variationColumnMap_m.end() || !mappings->second.count(label))
          checkRegistration(variable, label, variable + "_" + label);
      }
    }
  }
  addFamily(normalizedSyst, affectedVariables);
}

void SystematicManager::addFamily(const std::string &normalizedSyst,
                                  const std::set<std::string> &affectedVariables) {
  for (const auto &var : affectedVariables) {
    systematicToVariableMap_m[normalizedSyst].insert(var);
    variableToSystematicMap_m[var].insert(normalizedSyst);
  }
  systematics_m.insert(normalizedSyst);
}

void SystematicManager::setEnabled(bool enabled) {
  if (enabled_m == enabled) {
    return;
  }

  if (strictDefinitions_m && (!variationConsumers_m.empty() || !axisConsumer_m.empty()))
    throw std::logic_error("Systematics: configure enableSystematics before booking the graph");

  enabled_m = enabled;
  if (!enabled_m) {
    // Do not leave a partially systematic graph visible after disabling the
    // manager.  The config-driven toggle is applied before analysis setup,
    // while clearing here also makes the public API safe to use directly.
    systematics_m.clear();
    systematicToVariableMap_m.clear();
    variableToSystematicMap_m.clear();
    variationColumnMap_m.clear();
    explicitVariationLabels_m.clear();
    explicitVariationToVariableMap_m.clear();
    variableToExplicitVariationMap_m.clear();
    materializedSystLists_m.clear();
    selectionMaskColumns_m.clear();
  }
}

bool SystematicManager::isEnabled() const { return enabled_m; }

void SystematicManager::setStrictDefinitions(bool enabled) {
  if (strictDefinitions_m && !enabled)
    throw std::logic_error("Systematics: strictSystematics cannot be turned off on an active manager");
  strictDefinitions_m = enabled;
}

bool SystematicManager::strictDefinitions() const { return strictDefinitions_m; }

void SystematicManager::recordVariationInputs(const std::vector<std::string> &inputs,
                                              const std::string &consumer) {
  if (!strictDefinitions_m) return;
  for (const auto &input : inputs) variationConsumers_m.try_emplace(input, consumer);
}

void SystematicManager::recordVariationAxis(const std::string &consumer) {
  if (strictDefinitions_m && axisConsumer_m.empty()) axisConsumer_m = consumer;
}

void SystematicManager::checkAxisLabel(const std::string &label) const {
  if (axisConsumer_m.empty() || explicitVariationLabels_m.count(label)) return;
  const auto family = normalizeSystematicName(label);
  if (family != label && systematics_m.count(family)) return;
  throw std::invalid_argument("Systematics: cannot add variation '" + label +
      "' after booking " + axisConsumer_m + "; register source variations before booking actions");
}

void SystematicManager::checkAxisFamily(const std::string &family) const {
  if (axisConsumer_m.empty() || systematics_m.count(family)) return;
  checkAxisLabel(family + "Up");
  checkAxisLabel(family + "Down");
  // Moving two existing explicit labels into a paired family changes their
  // positions relative to the axis already materialized by a consumer.
  throw std::invalid_argument("Systematics: cannot register paired family '" + family +
      "' after booking " + axisConsumer_m + "; register paired families before booking actions");
}

void SystematicManager::checkRegistration(const std::string &variable,
                                          const std::string &label,
                                          const std::string &column) const {
  if (variable.empty() || label.empty() || column.empty() || label == "Nominal")
    throw std::invalid_argument("Systematics: invalid mapping for '" + variable +
        "', variation '" + label + "', physical column '" + column + "'");
  checkAxisLabel(label);
  const auto consumer = variationConsumers_m.find(variable);
  if (consumer == variationConsumers_m.end()) return;
  const auto current = getVariationColumnName(variable, label);
  if (current != column)
    throw std::invalid_argument("Systematics: cannot map '" + variable + "' variation '" + label +
        "' from '" + current + "' to '" + column + "' after booking " + consumer->second +
        "; register source variations before their consumers");
}

void SystematicManager::registerVariationColumns(
    const std::string &variable, const std::string &systematicName,
    const std::string &upColumn, const std::string &downColumn) {
  if (!enabled_m) {
    return;
  }
  const auto normalizedSyst = normalizeSystematicName(systematicName);
  const auto up = normalizedSyst + "Up";
  const auto down = normalizedSyst + "Down";
  if (strictDefinitions_m) {
    if (normalizedSyst.empty())
      throw std::invalid_argument("Systematics: expected a nonempty variation family for '" + variable + "'");
    checkAxisFamily(normalizedSyst);
    checkRegistration(variable, up, upColumn);
    checkRegistration(variable, down, downColumn);
  }
  if (variable.empty() || systematicName.empty() || upColumn.empty() ||
      downColumn.empty()) {
    return;
  }

  addFamily(normalizedSyst, {variable});
  variationColumnMap_m[variable][up] = upColumn;
  variationColumnMap_m[variable][down] = downColumn;
  rdf::detail::observeVariationMapping(*this, variable, up, upColumn);
  rdf::detail::observeVariationMapping(*this, variable, down, downColumn);
}

void SystematicManager::registerVariationColumn(
    const std::string &variable, const std::string &variationLabel,
    const std::string &column) {
  if (!enabled_m) {
    return;
  }
  if (strictDefinitions_m) checkRegistration(variable, variationLabel, column);
  if (variable.empty() || variationLabel.empty() || column.empty()) {
    return;
  }

  explicitVariationLabels_m.insert(variationLabel);
  explicitVariationToVariableMap_m[variationLabel].insert(variable);
  variableToExplicitVariationMap_m[variable].insert(variationLabel);
  variationColumnMap_m[variable][variationLabel] = column;
  rdf::detail::observeVariationMapping(*this, variable, variationLabel, column);
}

/**
 * @brief Get the set of all registered systematics
 * @return Reference to the set of systematic names
 */
const std::set<std::string> &SystematicManager::getSystematics() const {
  return systematics_m;
}

std::vector<std::string> SystematicManager::getExplicitVariationLabels() const {
  if (!enabled_m) {
    return {};
  }
  return {explicitVariationLabels_m.begin(), explicitVariationLabels_m.end()};
}

std::vector<std::string> SystematicManager::getExplicitVariationLabelsForVariable(
    const std::string &variable) const {
  if (!enabled_m) {
    return {};
  }
  const auto it = variableToExplicitVariationMap_m.find(variable);
  if (it == variableToExplicitVariationMap_m.end()) {
    return {};
  }
  return {it->second.begin(), it->second.end()};
}

std::vector<std::string> SystematicManager::getVariationLabels() const {
  std::vector<std::string> labels{"Nominal"};
  if (!enabled_m) {
    return labels;
  }
  labels.reserve(1 + systematics_m.size() * 2 + explicitVariationLabels_m.size());
  for (const auto &systematic : systematics_m) {
    labels.push_back(systematic + "Up");
    labels.push_back(systematic + "Down");
  }
  std::set<std::string> seen(labels.begin(), labels.end());
  for (const auto &label : explicitVariationLabels_m)
    if (seen.insert(label).second) labels.push_back(label);
  return labels;
}

void SystematicManager::registerSelectionMaskColumn(
    const std::string &variationLabel, const std::string &column) {
  // The nominal mask is part of ordinary filtering, not a systematic
  // variation, so it remains available in nominal-only mode.
  if (!enabled_m && variationLabel != "Nominal") {
    return;
  }
  if (variationLabel.empty() || column.empty()) {
    return;
  }
  selectionMaskColumns_m[variationLabel] = column;
}

std::string SystematicManager::getSelectionMaskColumn(
    const std::string &variationLabel) const {
  const auto exact = selectionMaskColumns_m.find(variationLabel);
  if (exact != selectionMaskColumns_m.end()) {
    return exact->second;
  }
  const auto nominal = selectionMaskColumns_m.find("Nominal");
  return nominal == selectionMaskColumns_m.end() ? std::string()
                                                  : nominal->second;
}

bool SystematicManager::hasSelectionMasks() const {
  return selectionMaskColumns_m.find("Nominal") != selectionMaskColumns_m.end();
}

/**
 * @brief Get the set of variables affected by a given systematic
 * @param syst Name of the systematic
 * @return Set of variable names
 */
std::set<std::string>
SystematicManager::getVariablesForSystematic(const std::string &syst) const {
  const auto familyName = normalizeSystematicName(syst);
  const auto family = systematicToVariableMap_m.find(familyName);
  // Bare family queries are used to expand skim branches to Up and Down.
  if (family != systematicToVariableMap_m.end() && familyName == syst)
    return family->second;
  const auto exact = explicitVariationToVariableMap_m.find(syst);
  if (family == systematicToVariableMap_m.end())
    return exact == explicitVariationToVariableMap_m.end()
        ? std::set<std::string>{} : exact->second;
  auto variables = family->second;
  if (exact != explicitVariationToVariableMap_m.end())
    variables.insert(exact->second.begin(), exact->second.end());
  return variables;
}

bool SystematicManager::isVariableAffectedBySystematic(
    const std::string &variable, const std::string &syst) const {
  const auto familyName = normalizeSystematicName(syst);
  const auto family = systematicToVariableMap_m.find(familyName);
  if (family != systematicToVariableMap_m.end()) {
    if (family->second.count(variable)) return true;
    if (familyName == syst) return false;
  }
  const auto label = explicitVariationToVariableMap_m.find(syst);
  return label != explicitVariationToVariableMap_m.end() && label->second.count(variable) != 0;
}

/**
 * @brief Get the set of systematics affecting a given variable
 * @param var Name of the variable
 * @return Set of systematic names
 */
std::set<std::string>
SystematicManager::getSystematicsForVariable(const std::string &var) const {
  auto it = variableToSystematicMap_m.find(var);
  if (it != variableToSystematicMap_m.end()) {
    auto result = it->second;
    auto explicitIt = variableToExplicitVariationMap_m.find(var);
    if (explicitIt != variableToExplicitVariationMap_m.end()) {
      result.insert(explicitIt->second.begin(), explicitIt->second.end());
    }
    return result;
  }
  auto explicitIt = variableToExplicitVariationMap_m.find(var);
  if (explicitIt != variableToExplicitVariationMap_m.end()) {
    return explicitIt->second;
  }
  return {};
}

std::string SystematicManager::getVariationColumnName(
    const std::string &variable, const std::string &syst) const {
  auto varIt = variationColumnMap_m.find(variable);
  if (varIt != variationColumnMap_m.end()) {
    auto explicitIt = varIt->second.find(syst);
    if (explicitIt != varIt->second.end()) {
      return explicitIt->second;
    }
  }

  // A bare family name is also a legal independent axis label. Once that
  // label exists, only its exact registrations above affect its axis entry.
  // The paired shifts still resolve independently as familyUp/familyDown.
  const auto families = variableToSystematicMap_m.find(variable);
  if (families == variableToSystematicMap_m.end()) return variable;
  if (explicitVariationLabels_m.count(syst) && systematics_m.count(syst))
    return variable;
  if (families->second.count(normalizeSystematicName(syst))) {
    return variable + "_" + syst;
  }
  return variable;
}

/**
 * @brief Register existing systematics from configuration and column list
 * @param systConfig Vector of systematic names from configuration
 * @param columnList Vector of column names
 */
void SystematicManager::registerExistingSystematics(
    const std::vector<std::string> &systConfig,
    const std::vector<std::string> &columnList) {
  for (const auto &syst : systConfig) {
    const std::string upSyst = syst + "Up";
    if (syst.size() > 0) {
      std::set<std::string> systVariableSet;
      for (const auto &existingVars : columnList) {
        const size_t index = existingVars.find(upSyst);
        if (index != std::string::npos &&
            index + upSyst.size() == existingVars.size() && index != 0) {
          const std::string systVar = existingVars.substr(0, index - 1);
          registerSystematic(syst, {systVar});
          systVariableSet.insert(systVar);
        }
      }
    }
  }
}

/**
 * @brief Automatically discover and register systematic variations from column names.
 *
 * Scans @p columnNames for pairs of columns following the naming convention
 * `baseVariable_systematicNameUp` / `baseVariable_systematicNameDown`.  For
 * every complete pair found, registers the systematic as affecting the base
 * variable.  Incomplete pairs are reported in the returned result.
 */
SystematicValidationResult SystematicManager::autoRegisterSystematics(
    const std::vector<std::string> &columnNames) {

  SystematicValidationResult result;
  if (!enabled_m) {
    return result;
  }
  const std::unordered_set<std::string> colSet(columnNames.begin(), columnNames.end());

  // A nuisance may itself contain underscores (e.g. Absolute_2024).
  // Prefer the longest explicitly registered suffix, then the longest
  // existing base column. Only use the legacy last-underscore split when
  // neither source can disambiguate the name.
  const auto splitVariation = [&](const std::string &prefix) {
    std::size_t split = std::string::npos;
    std::size_t longestSuffix = 0;
    for (const auto &syst : systematics_m) {
      const std::string suffix = "_" + syst;
      if (suffix.size() < prefix.size() && endsWith(prefix, suffix) &&
          suffix.size() > longestSuffix) {
        split = prefix.size() - suffix.size();
        longestSuffix = suffix.size();
      }
    }
    if (split == std::string::npos) {
      for (auto pos = prefix.rfind('_'); pos != std::string::npos;
           pos = pos == 0 ? std::string::npos : prefix.rfind('_', pos - 1)) {
        if (colSet.count(prefix.substr(0, pos))) {
          split = pos;
          break;
        }
      }
    }
    return split == std::string::npos ? prefix.rfind('_') : split;
  };

  // Track (baseVar, systName) keys we have already processed to avoid
  // reporting or registering the same pair twice.
  std::unordered_set<std::string> processedPairs;

  // --- Pass 1: scan for columns ending with "Up" ---
  for (const auto &col : columnNames) {
    static constexpr std::size_t kUpLen = 2; // "Up"
    if (col.size() <= kUpLen) {
      continue;
    }
    if (col.compare(col.size() - kUpLen, kUpLen, "Up") != 0) {
      continue;
    }

    // prefix = "baseVar_systName"
    const std::string prefix = col.substr(0, col.size() - kUpLen);
    const std::size_t lastUnderscore = splitVariation(prefix);
    if (lastUnderscore == std::string::npos || lastUnderscore == 0) {
      continue;
    }

    const std::string baseVar  = prefix.substr(0, lastUnderscore);
    const std::string systName = prefix.substr(lastUnderscore + 1);
    if (baseVar.empty() || systName.empty() || !colSet.count(baseVar)) {
      continue;
    }

    const std::string pairKey = baseVar + "_" + systName;
    if (processedPairs.count(pairKey)) {
      continue;
    }
    processedPairs.insert(pairKey);

    const std::string downCol = prefix + "Down";
    if (colSet.count(downCol)) {
      registerSystematic(systName, {baseVar});
      result.registered.emplace_back(baseVar, systName);
    } else {
      result.missingDown.push_back(col);
    }
  }

  // --- Pass 2: scan for orphaned "Down" columns (no matching "Up") ---
  for (const auto &col : columnNames) {
    static constexpr std::size_t kDownLen = 4; // "Down"
    if (col.size() <= kDownLen) {
      continue;
    }
    if (col.compare(col.size() - kDownLen, kDownLen, "Down") != 0) {
      continue;
    }

    const std::string prefix = col.substr(0, col.size() - kDownLen);
    const std::size_t lastUnderscore = splitVariation(prefix);
    if (lastUnderscore == std::string::npos || lastUnderscore == 0) {
      continue;
    }

    const std::string baseVar  = prefix.substr(0, lastUnderscore);
    const std::string systName = prefix.substr(lastUnderscore + 1);
    if (baseVar.empty() || systName.empty() || !colSet.count(baseVar)) {
      continue;
    }

    const std::string pairKey = baseVar + "_" + systName;
    if (processedPairs.count(pairKey)) {
      continue; // already handled (complete pair) in Pass 1
    }

    // Up column does not exist and we haven't processed this key yet.
    result.missingUp.push_back(col);
    processedPairs.insert(pairKey); // avoid duplicate missingUp entries
  }

  return result;
}


/**
 * @brief Make a list of systematic variations and define counter columns for branchName
 *
 * On the first call for a given branchName, builds the variation list from
 * the currently registered systematics, defines the corresponding counter
 * columns in @p dataManager, and caches the result.  Subsequent calls with
 * the same branchName are no-ops for column definition and return the cached
 * list, making the method safe to call from multiple plugins or services.
 */
 std::vector<std::string>
 SystematicManager::makeSystList(const std::string &branchName, IDataFrameProvider &dataManager) {

   // Return the cached list if this branchName has already been materialized.
   auto it = materializedSystLists_m.find(branchName);
   if (it != materializedSystLists_m.end()) {
     if (strictDefinitions_m) {
       auto node = dataManager.getDataFrame();
       for (const auto &label : it->second) {
         const auto column = label == "Nominal" ? branchName : branchName + "_" + label;
         rdf::detail::requireVariationColumn(node, branchName, column, label, "systematic axis");
       }
     }
     return it->second;
   }

   // Build the variation list from the currently registered systematics.
   std::vector<std::string> systList = getVariationLabels();

   // Define integer counter columns for this branchName namespace.
   // Columns that already exist in the dataframe are silently skipped.
   auto df = dataManager.getDataFrame();
   const auto existingColumns = df.GetColumnNames();
   std::unordered_set<std::string> columnSet(existingColumns.begin(), existingColumns.end());
   if (strictDefinitions_m) {
     for (const auto &label : systList) {
       const auto column = label == "Nominal" ? branchName : branchName + "_" + label;
       if (columnSet.count(column))
         throw std::invalid_argument("Systematic axis '" + branchName + "': physical column '" +
             column + "' already exists for variation '" + label + "'");
     }
   }
   auto ensureColumn = [&](const std::string &name, int index) {
     if (columnSet.find(name) != columnSet.end()) {
       return;
     }
     dataManager.Define(
         name,
         [index]() -> float {
           return index;
         },
         {},
         *this);
     columnSet.insert(name);
   };

   for (std::size_t i = 0; i < systList.size(); ++i)
     ensureColumn(i == 0 ? branchName : branchName + "_" + systList[i],
                  static_cast<int>(i));

   // Cache the list for this branchName so future calls are no-ops.
   materializedSystLists_m[branchName] = systList;
   recordVariationAxis("systematic axis '" + branchName + "'");
   return systList;
 }

/**
 * @brief Check whether counter columns have already been materialized for branchName
 * @param branchName The branch namespace to check
 * @return True if makeSystList has already been called for this branchName
 */
bool SystematicManager::isBranchNameMaterialized(const std::string &branchName) const {
  return materializedSystLists_m.count(branchName) != 0;
}
