#pragma once

#include <api/IConfigurationProvider.h>
#include <stdexcept>

namespace rdf::detail {
/// Read once while booking calibration columns. Keep legacy behavior by default.
inline bool strictCalibrationFailures(const IConfigurationProvider &config) {
  const auto &settings = config.getConfigMap();
  const auto policy = settings.find("calibrationFailurePolicy");
  if (policy == settings.end() || policy->second == "warn-unity")
    return false;
  if (policy->second == "error")
    return true;
  throw std::invalid_argument("calibrationFailurePolicy must be error or warn-unity");
}
} // namespace rdf::detail
