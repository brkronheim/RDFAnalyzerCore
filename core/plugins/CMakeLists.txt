set(core_plugin_targets
    BDTManager
    CorrectionManager
    CutflowManager
    ObjectEnergyManagerBase
    GenWeightManager
    TaggerWorkingPointManager
    KinematicFitManager
    NDHistogramManager
    RegionManager
    TriggerManager
    OnnxManager
    SofieManager
    StxsManager
    WeightManager
)

set(PLUGIN_SOURCE_DIRECTORIES ${core_plugin_targets} NamedObjectManager)
list(TRANSFORM PLUGIN_SOURCE_DIRECTORIES PREPEND "${CMAKE_CURRENT_SOURCE_DIR}/")
list(APPEND PLUGIN_SOURCE_DIRECTORIES
    "${CMAKE_CURRENT_SOURCE_DIR}/../extern/correctionlib/include"
    "${CMAKE_CURRENT_SOURCE_DIR}/../extern/XGBoost-FastForest/include"
)

foreach(plugin IN LISTS core_plugin_targets)
    add_subdirectory(${plugin})
endforeach()

# Directly linking OBJECT libraries includes their objects in the static
# archive and propagates their usage requirements to consumers.
add_library(corePlugins STATIC)
target_link_libraries(corePlugins PUBLIC
    ${core_plugin_targets}
    fastforest
    correctionlib
    OnnxRuntime::OnnxRuntime
)
