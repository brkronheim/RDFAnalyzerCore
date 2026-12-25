#ifndef ISYSTEMATICMANAGER_H_INCLUDED
#define ISYSTEMATICMANAGER_H_INCLUDED

#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
class IDataFrameProvider;

/**
 * @brief Result returned by autoRegisterSystematics().
 *
 * Summarises which systematic variations were successfully registered from the
 * available dataframe columns, and which are incomplete (missing Up or Down
 * counterpart).
 */
struct SystematicValidationResult {
  /// Pairs of (baseVariable, systematicName) that were successfully registered
  /// (both Up and Down columns were found in the dataframe).
  std::vector<std::pair<std::string, std::string>> registered;

  /// Column names that end with "Up" for which no corresponding "Down" column
  /// was found.  Each entry has the form "baseVar_systUp".
  std::vector<std::string> missingDown;

  /// Column names that end with "Down" for which no corresponding "Up" column
  /// was found.  Each entry has the form "baseVar_systDown".
  std::vector<std::string> missingUp;
};

/**
 * @brief Interface for systematic managers to enable dependency injection
 *
 * This interface abstracts systematic operations, allowing for better testing
 * and more flexible dependency injection patterns.
 */
class ISystematicManager {
public:
    virtual ~ISystematicManager() = default;

    /**
     * @brief Enable or disable systematic propagation.
     *
     * The framework-wide configuration key `enableSystematics` controls this
     * for the built-in manager.  Disabled managers remain nominal-only: new
     * registrations are ignored and no variation columns or selection masks
     * are materialized.
     *
     * The default implementation is a no-op so existing third-party
     * ISystematicManager implementations remain source compatible.
     */
    virtual void setEnabled(bool enabled) { (void)enabled; }

    /** @brief Return whether systematic propagation is enabled. */
    virtual bool isEnabled() const { return true; }

    /// Strict graph construction is opt-in. Injected managers must explicitly
    /// implement it before an analysis can enable it.
    virtual void setStrictDefinitions(bool enabled) {
        if (enabled)
            throw std::invalid_argument("strictSystematics requires a systematic manager with strict graph support");
    }
    virtual bool strictDefinitions() const { return false; }

    /// Record logical inputs whose variation bindings have been consumed.
    virtual void recordVariationInputs(const std::vector<std::string> &,
                                       const std::string &) {}
    virtual void recordVariationAxis(const std::string &) {}

    /**
     * @brief Canonical branch name used for systematic counter columns.
     *
     * All callers that need a systematic counter branch should pass this
     * constant to makeSystList() unless they specifically require an
     * isolated namespace.  Using a shared canonical name means the counter
     * columns (e.g. "SystematicCounter", "SystematicCounter_jesUp", …) are
     * defined exactly once in the dataframe regardless of how many plugins or
     * services call makeSystList().
     */
    static constexpr const char* CANONICAL_SYST_BRANCH_NAME = "SystematicCounter";

    /**
     * @brief Register a systematic and its affected variables
     * @param syst Name of the systematic
     * @param affectedVariables Set of affected variable names
     */
    virtual void registerSystematic(const std::string &syst,
                                    const std::set<std::string> &affectedVariables) = 0;

    /**
     * @brief Register explicit up/down column names for a variable under a systematic family.
     *
     * This is used when the actual variation columns do not follow the default
     * `variable_variationLabel` naming pattern.
     *
     * @param variable        Nominal/base variable name.
     * @param systematicName  Base systematic family name without Up/Down.
     * @param upColumn        Column name to use for the Up variation.
     * @param downColumn      Column name to use for the Down variation.
     */
    virtual void registerVariationColumns(const std::string &variable,
                                          const std::string &systematicName,
                                          const std::string &upColumn,
                                          const std::string &downColumn) = 0;

    /**
     * @brief Register an explicit variation label and column for a variable.
     *
     * This supports non-paired variations such as PDF replicas or individual
     * LHE scale points that should appear directly on the histogram systematic
     * axis instead of being expanded into Up/Down pairs.
     *
     * @param variable        Nominal/base variable name.
     * @param variationLabel  Exact label to use on the systematic axis.
     * @param column          Column name to use for this variation.
     */
    virtual void registerVariationColumn(const std::string &variable,
                                         const std::string &variationLabel,
                                         const std::string &column) = 0;

    /**
     * @brief Get the set of all registered systematics
     * @return Reference to the set of systematic names
     */
    virtual const std::set<std::string> &getSystematics() const = 0;

    /**
     * @brief Get explicitly registered, non-paired variation labels.
     *
     * These labels are used for variations such as PDF replicas.  The default
     * keeps existing third-party implementations source compatible.
     */
    virtual std::vector<std::string> getExplicitVariationLabels() const {
        return {};
    }

    /**
     * @brief Return explicit, non-paired labels registered for one variable.
     *
     * The default implementation filters the global labels through
     * getSystematicsForVariable(). Managers that allow a paired family and an
     * explicit label with the same name on different variables should
     * override this method to preserve that distinction.
     */
    virtual std::vector<std::string> getExplicitVariationLabelsForVariable(
        const std::string &variable) const {
        const auto labels = getExplicitVariationLabels();
        const auto registered = getSystematicsForVariable(variable);
        std::vector<std::string> result;
        for (const auto &label : labels) {
            if (registered.count(label) != 0) {
                result.push_back(label);
            }
        }
        return result;
    }

    /**
     * @brief Get the set of variables affected by a given systematic
     * @param syst Name of the systematic
     * @return Reference to the set of variable names
     */
    virtual std::set<std::string> getVariablesForSystematic(const std::string &syst) const = 0;

    /**
     * @brief Get the set of systematics affecting a given variable
     * @param var Name of the variable
     * @return Set of systematic names
     */
    virtual std::set<std::string> getSystematicsForVariable(const std::string &var) const = 0;

    /**
     * @brief Register existing systematics from configuration
     * @param systConfig Vector of systematic names
     * @param columnList Vector of column names
     */
    virtual void registerExistingSystematics(const std::vector<std::string> &systConfig,
                                             const std::vector<std::string> &columnList) = 0;

    /**
     * @brief Automatically discover and register systematic variations from column names.
     *
     * Scans @p columnNames for pairs of columns that follow the naming convention
     * `baseVariable_systematicNameUp` / `baseVariable_systematicNameDown`.  For
     * every complete pair found, the systematic @p systematicName is registered as
     * affecting @p baseVariable via registerSystematic().  Incomplete pairs (column
     * exists for one direction but not the other) are reported in the returned
     * result so callers can emit warnings.
     *
     * This method is idempotent: calling it multiple times with overlapping column
     * lists will not create duplicate registrations (registerSystematic() unions
     * affected-variable sets).  It is a no-op when @p columnNames is empty.
     *
     * @param columnNames  All column names available in the current dataframe.
     * @return A SystematicValidationResult containing registered pairs and any
     *         incomplete (missing Up or Down) column names.
     */
    virtual SystematicValidationResult autoRegisterSystematics(
        const std::vector<std::string> &columnNames) = 0;

    /**
     * @brief Make a list of systematic variations for a branch
     *
     * Defines integer counter columns under @p branchName in @p dataManager
     * (e.g. @p branchName = 0, @p branchName + "_syst1Up" = 1, …) and
     * returns the corresponding ordered variation labels.
     *
     * The column-definition step is performed only the **first** time this
     * method is called for a given @p branchName; subsequent calls with the
     * same name are no-ops for column definition and return the cached list.
     *
     * **Canonical usage**: pass ISystematicManager::CANONICAL_SYST_BRANCH_NAME
     * ("SystematicCounter") unless you need a separate counter namespace.
     * All callers sharing the same @p branchName will receive an identical
     * systList that is consistent with the counter columns already in the
     * dataframe.
     *
     * @param branchName Base name for the counter columns (e.g. "SystematicCounter")
     * @param dataManager Reference to the dataframe provider
     * @return Ordered vector of variation labels: {"Nominal", "syst1Up", "syst1Down", …}
     */
    virtual std::vector<std::string> makeSystList(const std::string &branchName, IDataFrameProvider &dataManager) = 0;

    /**
     * @brief Check whether counter columns have already been materialized for branchName
     *
     * Returns true once makeSystList() has completed for @p branchName at
     * least once, indicating that the corresponding counter columns exist in
     * the dataframe and the associated systList is cached.
     *
     * @param branchName The branch namespace to check
     * @return True if makeSystList has already been called for this branchName
     */
    virtual bool isBranchNameMaterialized(const std::string &branchName) const = 0;

    /**
     * @brief Check whether a given systematic variation is registered for a variable
     * @param variable Name of the variable
     * @param syst Name of the systematic
     * @return True if the variable is affected by the systematic, false otherwise
     */
    virtual bool isVariableAffectedBySystematic(const std::string &variable,
                                                const std::string &syst) const {
        return getVariablesForSystematic(syst).count(variable) != 0;
    }

    /**
     * @brief Get the column name for a variable under a given systematic variation
     *
     * Returns @p variable + "_" + @p syst when the variable is affected by the
     * systematic, and @p variable unchanged otherwise.  This consolidates the
     * repeated conditional column-name computation that would otherwise appear
     * at every call site.
     *
     * @param variable Name of the base variable
     * @param syst Name of the systematic
     * @return Column name to use for this variable/systematic combination
     */
    virtual std::string getVariationColumnName(const std::string &variable,
                                               const std::string &syst) const {
        if (isVariableAffectedBySystematic(variable, syst)) {
            return variable + "_" + syst;
        }
        return variable;
    }

    /**
     * @brief Return the ordered labels represented by the systematic axis.
     *
     * Nominal is first, followed by paired Up/Down labels and explicit labels.
     * Exact labels shared by paired and explicit registrations appear once.
     * This default supports managers that only implement paired systematics.
     */
    virtual std::vector<std::string> getVariationLabels() const {
        std::vector<std::string> labels{"Nominal"};
        for (const auto &systematic : getSystematics()) {
            labels.push_back(systematic + "Up");
            labels.push_back(systematic + "Down");
        }
        const auto explicitLabels = getExplicitVariationLabels();
        std::set<std::string> seen(labels.begin(), labels.end());
        for (const auto &label : explicitLabels)
            if (seen.insert(label).second) labels.push_back(label);
        return labels;
    }

    /**
     * @brief Register the cumulative event-selection mask for a variation.
     *
     * The default methods are no-ops for source compatibility. Custom
     * systematic managers used with Analyzer::Filter must override this
     * storage API; Analyzer checks that each mask registration succeeded.
     */
    virtual void registerSelectionMaskColumn(const std::string &variationLabel,
                                             const std::string &column) {
        (void)variationLabel;
        (void)column;
    }

    /**
     * @brief Get the mask column for a variation, falling back to nominal.
     */
    virtual std::string getSelectionMaskColumn(
        const std::string &variationLabel) const {
        (void)variationLabel;
        return {};
    }

    /** @brief Whether any cumulative selection mask has been registered. */
    virtual bool hasSelectionMasks() const { return false; }
};

#endif // ISYSTEMATICMANAGER_H_INCLUDED
