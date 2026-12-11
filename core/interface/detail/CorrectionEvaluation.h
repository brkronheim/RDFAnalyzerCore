#pragma once

#include <correction.h>
#include <cmath>
#include <iomanip>
#include <iostream>
#include <limits>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace rdf::detail {
using CorrectionValue = correction::Variable::Type;
struct CorrectionScratch {
  std::vector<CorrectionValue> values;
  correction::CompoundCorrection::Workspace compound;
};

inline double evaluateWithScratch(const correction::Correction::Ref &correction, CorrectionScratch &scratch) {
  return correction->evaluate(scratch.values);
}

inline double evaluateWithScratch(const correction::CompoundCorrection::Ref &correction, CorrectionScratch &scratch) {
  return correction->evaluate_with_workspace(scratch.values, scratch.compound);
}

/// Evaluate using the payload's own flow and category defaults. In compatibility
/// mode recognized lookup failures are logged and use the supplied fallback.
/// Strict failures and other evaluation errors include the input values.
template <typename Output = float, typename CorrectionRef>
Output safeEvaluate(const CorrectionRef &correction,
                     CorrectionScratch &scratch,
                     Output fallback = Output(1), bool strictCategories = false,
                     bool strictFailures = false) {
  const auto &values = scratch.values;
  const auto report = [&](const char *reason, const std::exception &error, bool fatal) {
    std::ostringstream warning;
    warning << std::setprecision(17)
            << "CorrectionManager: " << reason << " evaluating correction '"
            << correction->name() << "': " << error.what()
            << " for inputs [";
    for (std::size_t i = 0; i < values.size(); ++i) {
      if (i) warning << ", ";
      std::visit([&warning](const auto &value) { warning << value; }, values[i]);
    }
    warning << "] (";
    for (std::size_t i = 0; i < correction->inputs().size(); ++i) {
      if (i) warning << ", ";
      warning << correction->inputs()[i].name();
    }
    warning << ")";
    if (fatal)
      throw std::runtime_error(warning.str());
    warning << "; using fallback " << fallback << '\n';
    // Emit complete records even when RDF evaluates corrections on many slots.
    static std::mutex warningMutex;
    const std::lock_guard<std::mutex> lock(warningMutex);
    std::cerr << "Warning: " << warning.str();
  };
  try {
    const auto result = evaluateWithScratch(correction, scratch);
    if (!std::isfinite(result) || std::abs(result) > std::numeric_limits<Output>::max())
      throw std::runtime_error("non-finite or unrepresentable correction result");
    return result;
  } catch (const std::out_of_range &e) {
    const bool missingCategory =
        std::string_view(e.what()).rfind("Index not available in Category", 0) == 0;
    if (strictCategories && missingCategory)
      report("missing category", e, true);
    report("std::out_of_range", e, strictFailures);
    return fallback;
  } catch (const std::runtime_error &e) {
    const std::string_view message(e.what());
    const bool rangeFailure = message.rfind("Index below bounds in ", 0) == 0 ||
                              message.rfind("Index above bounds in ", 0) == 0;
    report(rangeFailure ? "range error" : "error", e, strictFailures || !rangeFailure);
    return fallback;
  } catch (const std::exception &e) {
    report("error", e, true);
    throw;
  }
}

} // namespace rdf::detail
