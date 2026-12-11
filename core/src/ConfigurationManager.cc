#include <detail/CalibrationFailurePolicy.h>
#include <ConfigurationManager.h>
#include "ConfigDocument.h"
#include <TextConfigAdapter.h>
#include <YamlConfigAdapter.h>
#include <stdexcept>
#include <filesystem>
#include <iostream>

namespace {
  // Helper function for C++17 compatibility (ends_with is C++20)
  bool endsWith(const std::string& str, const std::string& suffix) {
    if (suffix.size() > str.size()) return false;
    return str.compare(str.size() - suffix.size(), suffix.size(), suffix) == 0;
  }

  // Returns true when the file path has a YAML extension (.yaml or .yml)
  bool isYamlFile(const std::string& filePath) {
    return endsWith(filePath, ".yaml") || endsWith(filePath, ".yml");
  }
}

/**
 * @brief Construct a new ConfigurationManager object
 * @param configFile Path to the configuration file
 */
ConfigurationManager::ConfigurationManager(const std::string &configFile)
    : ConfigurationManager(configFile, nullptr) {}

ConfigurationManager::ConfigurationManager(const std::string &configFile,
                                           std::shared_ptr<IConfigAdapter> adapter)
    : adapter_m(std::move(adapter)) {
  if (!adapter_m) {
    if (isYamlFile(configFile)) adapter_m = std::make_shared<YamlConfigAdapter>();
    else adapter_m = std::make_shared<TextConfigAdapter>();
  }
  processTopLevelConfig(configFile);
  rdf::detail::calibrationFailurePolicy(*this);
}

/**
 * @brief Get the configuration map
 * @return Reference to the configuration map
 */
const std::unordered_map<std::string, std::string> &
ConfigurationManager::getConfigMap() const {
  return configMap_m;
}

/**
 * @brief Get a configuration value by key
 * @param key Configuration key
 * @return Configuration value
 */
std::string ConfigurationManager::get(const std::string &key) const {
  auto it = configMap_m.find(key);
  if (it != configMap_m.end()) {
    return it->second;
  }
  std::cerr << "Warning: Configuration key '" << key
            << "' from config file '" << configFile_m << "' not found. Returning empty string." << std::endl;
  return "";
}

/**
 * @brief Set a configuration value by key
 * @param key Configuration key
 * @param value Value to set
 */
void ConfigurationManager::set(const std::string &key,
                               const std::string &value) {
  if (configMap_m.find(key) != configMap_m.end()) {
    throw std::runtime_error(
        "Error: Key " + key +
        " already exists. Do not use set to overwrite existing keys.");
  } else {
    configMap_m[key] = value;
  }
}

/**
 * @brief Strip leading and trailing whitespace.
 * @param s Input view
 * @return A view of the trimmed text, or an empty view for whitespace-only input
 */
std::string_view ConfigurationManager::trim(std::string_view s) const {
  size_t first = s.find_first_not_of(" \t\n\r");
  size_t last = s.find_last_not_of(" \t\n\r");
  if (first == std::string_view::npos || last == std::string_view::npos) {
    return {};
  }
  return s.substr(first, last - first + 1);
}

/**
 * @brief Split a string_view by a delimiter
 * @param input Input string_view
 * @param delimiter Delimiter string_view
 * @return Vector of split strings
 */
std::vector<std::string>
ConfigurationManager::splitString(std::string_view input,
                                  std::string_view delimiter) const {
  if (delimiter.empty()) {
    throw std::invalid_argument("ConfigurationManager::splitString: delimiter must not be empty");
  }
  std::vector<std::string> splitStringVector;
  size_t pos = 0, prev = 0;
  while ((pos = input.find(delimiter, prev)) != std::string_view::npos) {
    auto token = trim(input.substr(prev, pos - prev));
    if (!token.empty()) {
      splitStringVector.emplace_back(token);
    }
    prev = pos + delimiter.size();
  }
  auto token = trim(input.substr(prev));
  if (!token.empty()) {
    splitStringVector.emplace_back(token);
  }
  return splitStringVector;
}

/**
 * @brief Process the top-level configuration file
 * @param configFile Path to the configuration file
 */
void ConfigurationManager::processTopLevelConfig(
    const std::string &configFile) {
  // Store the directory of the config file for resolving relative paths
  // Convert to absolute path first to handle relative config file paths correctly
  try {
    std::filesystem::path configPath = std::filesystem::absolute(configFile);
    if (configPath.has_parent_path()) {
      configBasePath_m = configPath.parent_path().string();
    } else {
      configBasePath_m = ".";
    }
  } catch (const std::filesystem::filesystem_error& e) {
    // If absolute path resolution fails, fall back to using the path as-is
    std::filesystem::path configPath(configFile);
    if (configPath.has_parent_path()) {
      configBasePath_m = configPath.parent_path().string();
    } else {
      configBasePath_m = ".";
    }
  }
  
  configMap_m = adapter_m->parsePairBasedConfig(configFile);
  configFile_m = configFile; // Store the original config file path for reference
}

/**
 * @brief Resolve a config file path relative to the base config directory
 * @param path Path from config file (may be relative or absolute)
 * @return Resolved absolute path
 */
std::string ConfigurationManager::resolveConfigPath(const std::string &path) const {
  if (path.empty()) {
    return path;
  }

  std::filesystem::path filePath(path);

  // If it's already absolute, return as-is
  if (filePath.is_absolute()) {
    return path;
  }

  // 1) Prefer the path as given (i.e. resolve relative to current working directory)
  try {
    if (std::filesystem::exists(filePath)) {
      return std::filesystem::weakly_canonical(filePath).string();
    }
  } catch (const std::filesystem::filesystem_error&) {
    // ignore and continue to try config-base resolution
  }

  // 2) Fall back to resolving relative to the config base path
  std::filesystem::path resolvedPath = std::filesystem::path(configBasePath_m) / filePath;

  // Normalize the path to handle '..' and '.' segments; use weakly_canonical when possible
  try {
    resolvedPath = std::filesystem::weakly_canonical(resolvedPath);
  } catch (const std::filesystem::filesystem_error&) {
    resolvedPath = resolvedPath.lexically_normal();
  }

  return resolvedPath.string();
}

/**
 * @brief Parse a pair-based configuration file
 *
 * The format (YAML vs text) is determined by the extension of the referenced
 * file, not the extension of the top-level config. This allows a text-format
 * main config to reference YAML sub-configs and vice-versa.
 *
 * @param configFile Path to the configuration file
 * @return Map of configuration keys and values
 */
std::unordered_map<std::string, std::string>
ConfigurationManager::parsePairBasedConfig(
    const std::string &configFile) const {
  const std::string resolvedPath = resolveConfigPath(configFile);
  if (isYamlFile(resolvedPath)) {
    YamlConfigAdapter yamlAdapter;
    return yamlAdapter.parsePairBasedConfig(resolvedPath);
  }
  if (dynamic_cast<YamlConfigAdapter *>(adapter_m.get())) {
    TextConfigAdapter textAdapter;
    return textAdapter.parsePairBasedConfig(resolvedPath);
  }
  return adapter_m->parsePairBasedConfig(resolvedPath);
}

/**
 * @brief Parse a multi-key configuration from a file
 *
 * The format (YAML vs text) is determined by the extension of the referenced
 * file, not the extension of the top-level config. This allows a text-format
 * main config to reference a YAML histogram config file and vice-versa.
 *
 * @param configFile Path to the configuration file to parse
 * @param requiredEntryKeys Vector of required entry keys
 * @return Vector of maps of entry keys and values
 */
std::vector<std::unordered_map<std::string, std::string>>
ConfigurationManager::parseMultiKeyConfig(
    const std::string &configFile,
    const std::vector<std::string> &requiredEntryKeys) const {
  const std::string resolvedPath = resolveConfigPath(configFile);
  if (isYamlFile(resolvedPath)) {
    YamlConfigAdapter yamlAdapter;
    return yamlAdapter.parseMultiKeyConfig(resolvedPath, requiredEntryKeys);
  }
  if (dynamic_cast<YamlConfigAdapter *>(adapter_m.get())) {
    TextConfigAdapter textAdapter;
    return textAdapter.parseMultiKeyConfig(resolvedPath, requiredEntryKeys);
  }
  return adapter_m->parseMultiKeyConfig(resolvedPath, requiredEntryKeys);
}

/**
 * @brief Parse a vector-based configuration file
 *
 * The format (YAML vs text) is determined by the extension of the referenced
 * file, not the extension of the top-level config.
 *
 * @param configFile Path to the configuration file
 * @return Vector of configuration lines
 */
std::vector<std::string>
ConfigurationManager::parseVectorConfig(const std::string &configFile) const {
  const std::string resolvedPath = resolveConfigPath(configFile);
  if (isYamlFile(resolvedPath)) {
    YamlConfigAdapter yamlAdapter;
    return yamlAdapter.parseVectorConfig(resolvedPath);
  }
  if (dynamic_cast<YamlConfigAdapter *>(adapter_m.get())) {
    TextConfigAdapter textAdapter;
    return textAdapter.parseVectorConfig(resolvedPath);
  }
  return adapter_m->parseVectorConfig(resolvedPath);
}

/**
 * @brief Get a list from the configuration map, split by delimiter
 * @param key Key to look up
 * @param defaultValue Default value if key not found
 * @param delimiter Delimiter string
 * @return Vector of split strings
 */
std::vector<std::string>
ConfigurationManager::getList(const std::string &key,
                              const std::vector<std::string> &defaultValue,
                              const std::string &delimiter) const {
  auto found = configMap_m.find(key);
  if (found != configMap_m.end()) {
    const auto &value = found->second;
    if (!rdf_config_detail::isSourceList(key) && isYamlFile(configFile_m) &&
        value.size() >= 2 && value.front() == '[' && value.back() == ']') {
      try {
        return rdf_config_detail::strings(YAML::Load(value), configFile_m + ": " + key);
      } catch (const YAML::Exception &error) {
        throw std::runtime_error(configFile_m + ": " + key + ": " + error.what());
      }
    }
    return splitString(value, delimiter);
  }
  return defaultValue;
}
