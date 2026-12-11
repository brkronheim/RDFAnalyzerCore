#pragma once

#include <api/IConfigurationProvider.h>
#include <stdexcept>
#include <string_view>

namespace rdf::detail {
/// Resolve and validate the effective policy during setup, before any fills.
inline std::string_view calibrationFailurePolicy(const IConfigurationProvider &config) {
  const auto &settings = config.getConfigMap();
  const auto policy = settings.find("calibrationFailurePolicy");
  if (policy == settings.end())
    return "error";
  if (policy->second == "error" || policy->second == "warn-unity")
    return policy->second;
  throw std::invalid_argument("calibrationFailurePolicy must be error or warn-unity (got '" +
                              policy->second + "')");
}

inline bool strictCalibrationFailures(const IConfigurationProvider &config) {
  return calibrationFailurePolicy(config) == "error";
}
} // namespace rdf::detail
