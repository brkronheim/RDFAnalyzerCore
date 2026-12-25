include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../../extern/gtest/googletest/include ${CMAKE_CURRENT_SOURCE_DIR})

add_executable(testTagAndProbe testTagAndProbe.cc)
target_include_directories(testTagAndProbe PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../../interface)
target_link_libraries(testTagAndProbe PRIVATE gtest gtest_main)
add_test(NAME TagAndProbeTest COMMAND testTagAndProbe)

# Define the test source directory for all test executables
add_compile_definitions(TEST_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}")
add_compile_definitions(TEST_BINARY_DIR="${CMAKE_BINARY_DIR}")

# Setup-only C++17 contracts; this target has no ROOT or framework link dependency.
include("${CMAKE_CURRENT_SOURCE_DIR}/../native_authoring/Targets.cmake")

add_executable(testRootOutputSink testRootOutputSink.cc)
target_link_libraries(testRootOutputSink core gtest gtest_main)
add_test(NAME RootOutputSinkTest COMMAND testRootOutputSink)

add_executable(testProvenanceService testProvenanceService.cc)
target_link_libraries(testProvenanceService core gtest gtest_main)
add_test(NAME ProvenanceServiceTest COMMAND testProvenanceService)

# Probe both historical Itanium ABI entry points from an independent consumer.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID MATCHES "^(GNU|Clang)$")
    add_executable(testFriendTreeSpecAbi testFriendTreeSpecAbi.cc)
    target_link_libraries(testFriendTreeSpecAbi PRIVATE core)
    add_test(NAME FriendTreeSpecAbiTest COMMAND testFriendTreeSpecAbi)
endif()

# Basic functionality tests
add_executable(testRootRegistryOptimization testRootRegistryOptimization.cc)
target_link_libraries(testRootRegistryOptimization PRIVATE core gtest gtest_main)
target_compile_definitions(testRootRegistryOptimization PRIVATE
    RDF_EXPECT_ROOT_REGISTRY=$<BOOL:${RDF_ROOT_REGISTRY_AVAILABLE}>
    RDF_EXPECT_PACKED_READERS=$<BOOL:${RDF_ROOT_LOCALITY_AVAILABLE}>
    RDF_EXPECT_MIMALLOC=$<BOOL:${RDF_USE_MIMALLOC}>)
if(RDF_ROOT_LOCALITY_AVAILABLE)
    target_include_directories(testRootRegistryOptimization BEFORE PRIVATE "${RDF_ROOT_INLINE_INCLUDE}")
endif()
if(RDF_USE_MIMALLOC)
    target_include_directories(testRootRegistryOptimization PRIVATE "${PROJECT_SOURCE_DIR}/core/extern/mimalloc/include")
endif()
add_test(NAME RootRegistryOptimizationTest COMMAND testRootRegistryOptimization)
add_test(NAME RootRegistryOptimizationDisabledTest COMMAND testRootRegistryOptimization)
set_tests_properties(RootRegistryOptimizationDisabledTest PROPERTIES
    ENVIRONMENT "RDF_ROOT_REGISTRY_OPTIMIZATION=0")

if(TARGET RDFXrdAdaptor)
    add_executable(testXrdOpenRetry testXrdOpenRetry.cc)
    target_include_directories(testXrdOpenRetry PRIVATE
        "${CMAKE_SOURCE_DIR}/core/xrd" "${XRDCL_INCLUDE_DIR}")
    target_link_libraries(testXrdOpenRetry PRIVATE RDFXrdAdaptor gtest gtest_main)
    target_compile_features(testXrdOpenRetry PRIVATE cxx_std_17)
    add_test(NAME XrdOpenRetryTest COMMAND testXrdOpenRetry)

    add_executable(testXrdSiteRanking testXrdSiteRanking.cc)
    target_link_libraries(testXrdSiteRanking PRIVATE core RDFXrdAdaptor gtest gtest_main)
    target_compile_features(testXrdSiteRanking PRIVATE cxx_std_17)
    add_test(NAME XrdSiteRankingTest COMMAND testXrdSiteRanking)

    add_executable(testXrdReadMemory testXrdReadMemory.cc)
    target_include_directories(testXrdReadMemory PRIVATE
        "${CMAKE_SOURCE_DIR}/core/xrd" "${XRDCL_INCLUDE_DIR}")
    target_link_libraries(testXrdReadMemory PRIVATE "${XRDCL_LIBRARY}" gtest gtest_main)
    target_compile_features(testXrdReadMemory PRIVATE cxx_std_17)
    add_test(NAME XrdReadMemoryTest COMMAND testXrdReadMemory)

    add_executable(testXrdSharedFile testXrdSharedFile.cc)
    target_link_libraries(testXrdSharedFile PRIVATE RDFXrdAdaptor gtest gtest_main)
    target_compile_features(testXrdSharedFile PRIVATE cxx_std_17)
    add_test(NAME XrdSharedFileTest COMMAND testXrdSharedFile)
endif()

add_executable(testConfigurationManager testConfigurationManager.cc)
target_link_libraries(testConfigurationManager core gtest gtest_main)
add_test(NAME ConfigurationManagerTest COMMAND testConfigurationManager)

add_executable(testConfigurationManager_Basic testConfigurationManager_Basic.cc)
target_link_libraries(testConfigurationManager_Basic core gtest gtest_main)
add_test(NAME ConfigurationManagerBasicTest COMMAND testConfigurationManager_Basic)

add_executable(testConfigurationManager_StringParsing testConfigurationManager_StringParsing.cc)
target_link_libraries(testConfigurationManager_StringParsing core gtest gtest_main)
add_test(NAME ConfigurationManagerStringParsingTest COMMAND testConfigurationManager_StringParsing)

add_executable(testConfigurationManager_ConfigParsing testConfigurationManager_ConfigParsing.cc)
target_link_libraries(testConfigurationManager_ConfigParsing core gtest gtest_main)
add_test(NAME ConfigurationManagerConfigParsingTest COMMAND testConfigurationManager_ConfigParsing)

add_executable(testConfigurationManager_ErrorHandling testConfigurationManager_ErrorHandling.cc)
target_link_libraries(testConfigurationManager_ErrorHandling core gtest gtest_main)
add_test(NAME ConfigurationManagerErrorHandlingTest COMMAND testConfigurationManager_ErrorHandling)

add_executable(testConfigurationManager_Immutability testConfigurationManager_Immutability.cc)
target_link_libraries(testConfigurationManager_Immutability core gtest gtest_main)
add_test(NAME ConfigurationManagerImmutabilityTest COMMAND testConfigurationManager_Immutability)

add_executable(testConfigurationManager_MemoryAndSemantics testConfigurationManager_MemoryAndSemantics.cc)
target_link_libraries(testConfigurationManager_MemoryAndSemantics core gtest gtest_main)
add_test(NAME ConfigurationManagerMemoryAndSemanticsTest COMMAND testConfigurationManager_MemoryAndSemantics)

add_executable(testConfigurationManager_YamlParsing testConfigurationManager_YamlParsing.cc)
target_link_libraries(testConfigurationManager_YamlParsing core gtest gtest_main)
add_test(NAME ConfigurationManagerYamlParsingTest COMMAND testConfigurationManager_YamlParsing)

add_executable(testSystematicManager testSystematicManager.cc)
target_link_libraries(testSystematicManager core gtest gtest_main)
add_test(NAME SystematicManagerTest COMMAND testSystematicManager)

add_executable(testCounterService testCounterService.cc)
target_link_libraries(testCounterService core gtest gtest_main)
add_test(NAME CounterServiceTest COMMAND testCounterService)

add_executable(testCartesianBinning testCartesianBinning.cc)
target_link_libraries(testCartesianBinning core gtest gtest_main)
add_test(NAME CartesianBinningTest COMMAND testCartesianBinning)

add_executable(testCounterService_Dedup testCounterService_Dedup.cc)
target_link_libraries(testCounterService_Dedup coreAll gtest gtest_main)
add_test(NAME CounterServiceDedupTest COMMAND testCounterService_Dedup)

add_executable(testDataManager testDataManager.cc)
target_link_libraries(testDataManager coreAll gtest gtest_main)
add_test(NAME DataManagerTest COMMAND testDataManager)

add_executable(testInputCache testInputCache.cc)
target_link_libraries(testInputCache coreAll gtest gtest_main)
target_compile_definitions(testInputCache PRIVATE RDF_TEST_HAS_XRD_ADAPTOR=$<BOOL:${RDF_ENABLE_XRD_ADAPTOR}>)
add_test(NAME InputCacheTest COMMAND testInputCache)

# Deterministic framework clock-call instrumentation uses a GNU libstdc++
# symbol. Other compilers/platforms retain the ordinary semantic suite above.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    add_executable(testInputCacheClock testInputCache.cc)
    target_link_libraries(testInputCacheClock PRIVATE coreAll gtest gtest_main)
    target_compile_definitions(testInputCacheClock PRIVATE RDF_INPUT_CACHE_CLOCK_TEST=1
        RDF_TEST_HAS_XRD_ADAPTOR=$<BOOL:${RDF_ENABLE_XRD_ADAPTOR}>)
    target_link_options(testInputCacheClock PRIVATE
        "-Wl,--wrap=_ZNSt6chrono3_V212steady_clock3nowEv")
    add_test(NAME InputCacheClockTest COMMAND testInputCacheClock)
endif()

add_executable(benchmarkInputCache EXCLUDE_FROM_ALL benchmarkInputCache.cc)
target_link_libraries(benchmarkInputCache coreAll)
add_executable(benchmarkNanoSkim EXCLUDE_FROM_ALL benchmarkNanoSkim.cc)
target_link_libraries(benchmarkNanoSkim PRIVATE coreAll)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  add_library(benchmarkWorkerPhases MODULE EXCLUDE_FROM_ALL benchmarkWorkerPhases.cc)
  target_link_libraries(benchmarkWorkerPhases PRIVATE ROOT::ROOTDataFrame)
endif()

add_executable(testSystematicBundle testSystematicBundle.cc)
target_link_libraries(testSystematicBundle coreAll gtest gtest_main)
add_test(NAME SystematicBundleTest COMMAND testSystematicBundle)

add_executable(testColumnProjection testColumnProjection.cc)
target_link_libraries(testColumnProjection coreAll gtest gtest_main)
add_test(NAME ColumnProjectionTest COMMAND testColumnProjection)

add_executable(testWorkingPointRecipe testWorkingPointRecipe.cc)
target_link_libraries(testWorkingPointRecipe coreAll gtest gtest_main)
add_test(NAME WorkingPointRecipeTest COMMAND testWorkingPointRecipe)

# Plugin tests

add_executable(testPluginLifecycle testPluginLifecycle.cc)
target_link_libraries(testPluginLifecycle coreAll gtest gtest_main)
add_test(NAME PluginLifecycleTest COMMAND testPluginLifecycle)

add_executable(testNamedObjectManager testNamedObjectManager.cc)
target_link_libraries(testNamedObjectManager core gtest gtest_main)
add_test(NAME NamedObjectManagerTest COMMAND testNamedObjectManager)

add_executable(testPhysicsObjectCollection testPhysicsObjectCollection.cc)
target_link_libraries(testPhysicsObjectCollection core gtest gtest_main)
add_test(NAME PhysicsObjectCollectionTest COMMAND testPhysicsObjectCollection)

add_executable(testCorrectionManager testCorrectionManager.cc)
target_link_libraries(testCorrectionManager coreAll gtest gtest_main)
add_test(NAME CorrectionManagerTest COMMAND testCorrectionManager)

add_executable(testBDTManager testBDTManager.cc)
target_link_libraries(testBDTManager coreAll gtest gtest_main)
add_test(NAME BDTManagerTest COMMAND testBDTManager)

add_executable(testOnnxManager testOnnxManager.cc)
target_link_libraries(testOnnxManager coreAll gtest gtest_main)
add_test(NAME OnnxManagerTest COMMAND testOnnxManager)

add_executable(testSofieManager testSofieManager.cc)
target_link_libraries(testSofieManager coreAll gtest gtest_main)
if(RDF_SOFIE_BLAS_LIBRARY OR RDF_SOFIE_OPENBLAS_LIBRARY)
    target_compile_definitions(testSofieManager PRIVATE RDF_TEST_SOFIE_BLAS)
endif()
add_test(NAME SofieManagerTest COMMAND testSofieManager)

add_executable(testNDHistogramManager testNDHistogramManager.cc)
target_link_libraries(testNDHistogramManager coreAll gtest gtest_main)
add_test(NAME NDHistogramManagerTest COMMAND testNDHistogramManager)

add_executable(testNDHistogramManagerConfig testNDHistogramManagerConfig.cc)
target_link_libraries(testNDHistogramManagerConfig coreAll gtest gtest_main)
add_test(NAME NDHistogramManagerConfigTest COMMAND testNDHistogramManagerConfig)

add_executable(testTriggerManager testTriggerManager.cc)
target_link_libraries(testTriggerManager coreAll gtest gtest_main)
add_test(NAME TriggerManagerTest COMMAND testTriggerManager)

add_executable(testKinematicFitManager testKinematicFitManager.cc)
target_link_libraries(testKinematicFitManager coreAll gtest gtest_main)
add_test(NAME KinematicFitManagerTest COMMAND testKinematicFitManager)

if(USE_CUDA)
add_executable(testKinematicFitManagerGpu testKinematicFitManagerGpu.cc)
target_link_libraries(testKinematicFitManagerGpu coreAll gtest gtest_main)
add_test(NAME KinematicFitManagerGpuIntegrationTest COMMAND testKinematicFitManagerGpu)
endif()

add_executable(testCutflowManager testCutflowManager.cc)
target_link_libraries(testCutflowManager coreAll gtest gtest_main)
add_test(NAME CutflowManagerTest COMMAND testCutflowManager)


add_executable(testTaggerWorkingPointManager testTaggerWorkingPointManager.cc)
target_link_libraries(testTaggerWorkingPointManager coreAll gtest gtest_main)
add_test(NAME TaggerWorkingPointManagerTest COMMAND testTaggerWorkingPointManager)





add_executable(testRegionManager testRegionManager.cc)
target_link_libraries(testRegionManager coreAll gtest gtest_main)
add_test(NAME RegionManagerTest COMMAND testRegionManager)

add_executable(testWeightManager testWeightManager.cc)
target_link_libraries(testWeightManager coreAll gtest gtest_main)
add_test(NAME WeightManagerTest COMMAND testWeightManager)

add_executable(testGenWeightManager testGenWeightManager.cc)
target_link_libraries(testGenWeightManager coreAll gtest gtest_main)
add_test(NAME GenWeightManagerTest COMMAND testGenWeightManager)



add_executable(testAnalyzer_TriggerLogic testAnalyzer_TriggerLogic.cc)
target_link_libraries(testAnalyzer_TriggerLogic coreAll gtest gtest_main)
add_test(NAME AnalyzerTriggerLogicTest COMMAND testAnalyzer_TriggerLogic)

add_executable(testAnalyzer_PluginWiring testAnalyzer_PluginWiring.cc)
target_link_libraries(testAnalyzer_PluginWiring coreAll gtest gtest_main)
add_test(NAME AnalyzerPluginWiringTest COMMAND testAnalyzer_PluginWiring)

add_executable(testAnalyzer_ManagerContextPersistence testAnalyzer_ManagerContextPersistence.cc)
target_link_libraries(testAnalyzer_ManagerContextPersistence coreAll gtest gtest_main)
add_test(NAME AnalyzerManagerContextPersistenceTest COMMAND testAnalyzer_ManagerContextPersistence)

add_executable(testRootEnvironmentGuard testRootEnvironmentGuard.cc)
target_link_libraries(testRootEnvironmentGuard core gtest gtest_main)
add_test(NAME RootEnvironmentGuardTest COMMAND testRootEnvironmentGuard)

add_executable(testPlottingUtility testPlottingUtility.cc testPlottingSession.cc)
target_link_libraries(testPlottingUtility core gtest gtest_main)
add_test(NAME PlottingUtilityTest COMMAND testPlottingUtility)

add_executable(testManagerFactory testManagerFactory.cc)
target_link_libraries(testManagerFactory core gtest gtest_main)
add_test(NAME ManagerFactoryTest COMMAND testManagerFactory)

if(ONNXRUNTIME_USE_CUDA)
add_executable(testOnnxManagerGpu testOnnxManagerGpu.cc)
target_link_libraries(testOnnxManagerGpu coreAll gtest gtest_main)
add_test(NAME OnnxManagerGpuIntegrationTest COMMAND testOnnxManagerGpu)
endif()

if(TARGET rdfanalyzer AND Python_EXECUTABLE)
add_test(NAME SignalOnboardingTest
         COMMAND ${Python_EXECUTABLE} ${CMAKE_SOURCE_DIR}/examples/signal-analysis/verify.py
                 --renderer $<TARGET_FILE:rdf-plot> --templates)
set_tests_properties(SignalOnboardingTest PROPERTIES
    ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:${CMAKE_SOURCE_DIR}/core/python:$ENV{PYTHONPATH}"
    TIMEOUT 120)
add_test(NAME ExtensionBuildIntegrationTest COMMAND ${Python_EXECUTABLE}
         ${CMAKE_CURRENT_SOURCE_DIR}/test_extension_build.py
         ${CMAKE_BINARY_DIR}/python "${RDF_ENABLED_EXTENSIONS}")
set_tests_properties(ExtensionBuildIntegrationTest PROPERTIES
                     ENVIRONMENT "PYTHONPATH=$ENV{PYTHONPATH}"
                     TIMEOUT 60)
add_test(NAME PythonPlottingBindingsTest
         COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_plotting_bindings.py)
set_tests_properties(PythonPlottingBindingsTest PROPERTIES
                    ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:$ENV{PYTHONPATH};RDFANALYZER_PYTHON_MODULE_DIR=${CMAKE_BINARY_DIR}/python;RDF_PLOT_EXECUTABLE=$<TARGET_FILE:rdf-plot>")
add_test(NAME PythonBindingsIntegrationTest
         COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_python_bindings.py)
add_test(NAME PythonAuthoringTest
         COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_python_authoring.py)
add_test(NAME PythonBoolColumnFilterTest
         COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_python_filter_column.py)
add_test(NAME PythonInputSchemaTest
         COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_python_input_schema.py)
set_tests_properties(PythonInputSchemaTest PROPERTIES
    ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:$ENV{PYTHONPATH}"
    TIMEOUT 120)
add_test(NAME PythonHistogramBatchTest
         COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_python_histogram_batch.py)
set_tests_properties(PythonHistogramBatchTest PROPERTIES
    ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:$ENV{PYTHONPATH}"
    TIMEOUT 120)
add_test(NAME PythonVariableHistogramTest
         COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_python_variable_histograms.py)
set_tests_properties(PythonVariableHistogramTest PROPERTIES
    ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:$ENV{PYTHONPATH};RDF_VARIABLE_AXES_MODULE_DIR=${CMAKE_BINARY_DIR}/python"
    TIMEOUT 120)
add_test(NAME PythonCorrectionBatchTest
         COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_python_correction_batch.py)
set_tests_properties(PythonCorrectionBatchTest PROPERTIES
    ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:$ENV{PYTHONPATH}"
    TIMEOUT 120)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    foreach(_first IN ITEMS rdfanalyzer correctionlib)
        add_test(NAME PythonCorrectionCoexistence_${_first}
            COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_correction_coexistence.py ${_first})
        set_tests_properties(PythonCorrectionCoexistence_${_first} PROPERTIES
            ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:$ENV{PYTHONPATH}"
            SKIP_RETURN_CODE 77 TIMEOUT 120)
    endforeach()
endif()
add_test(NAME PythonNDHistogramTest
         COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_python_nd_histograms.py)
set_tests_properties(PythonNDHistogramTest PROPERTIES
    ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:$ENV{PYTHONPATH};RDF_ND_MODULE_DIR=${CMAKE_BINARY_DIR}/python"
    TIMEOUT 120)
set_tests_properties(PythonBoolColumnFilterTest PROPERTIES
    ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:$ENV{PYTHONPATH};RDFANALYZER_PYTHON_MODULE_DIR=${CMAKE_BINARY_DIR}/python"
    TIMEOUT 120)
set_tests_properties(PythonAuthoringTest PROPERTIES
    ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:$ENV{PYTHONPATH};RDFANALYZER_PYTHON_MODULE_DIR=${CMAKE_BINARY_DIR}/python"
    TIMEOUT 120)
add_test(NAME PythonDeclarationsTest
         COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_python_declarations.py)
set_tests_properties(PythonDeclarationsTest PROPERTIES
    ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:$ENV{PYTHONPATH};RDFANALYZER_PYTHON_MODULE_DIR=${CMAKE_BINARY_DIR}/python"
    TIMEOUT 120)
add_test(NAME PythonModulesTest
         COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test_python_modules.py)
set_tests_properties(PythonModulesTest PROPERTIES
    ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:$ENV{PYTHONPATH};RDFANALYZER_PYTHON_MODULE_DIR=${CMAKE_BINARY_DIR}/python"
    TIMEOUT 120)
# Prepend our build/python to PYTHONPATH but preserve the user's PYTHONPATH
# so imports provided by the user's environment (e.g. ROOT from an LCG view)
# remain available when running under CTest.
set_tests_properties(PythonBindingsIntegrationTest PROPERTIES
                    ENVIRONMENT "PYTHONPATH=${CMAKE_BINARY_DIR}/python:$ENV{PYTHONPATH};RDFANALYZER_PYTHON_MODULE_DIR=${CMAKE_BINARY_DIR}/python"
                    SKIP_RETURN_CODE 77)
endif()




# Integration tests

add_executable(testSystematicPropagation testSystematicPropagation.cc)
target_link_libraries(testSystematicPropagation coreAll gtest gtest_main)
add_test(NAME SystematicPropagationTest COMMAND testSystematicPropagation)

if(BUILD_COMBINE)
add_test(
    NAME CombineConfigurationTest
    COMMAND ${CMAKE_COMMAND}
        -DCOMBINE_PREFIX=${COMBINE_PREFIX}
        -DCOMBINE_EXECUTABLE=${COMBINE_EXECUTABLE}
        -DCOMBINE_BIN_DIR=${COMBINE_BIN_DIR}
        -DCOMBINE_LIBRARY_DIR=${COMBINE_LIBRARY_DIR}
        -DCOMBINE_PYTHON_DIR=${COMBINE_PYTHON_DIR}
        -P ${CMAKE_CURRENT_SOURCE_DIR}/VerifyCombineConfig.cmake)
endif()

if(BUILD_COMBINE_HARVESTER)
add_test(
    NAME CombineHarvesterConfigurationTest
    COMMAND ${CMAKE_COMMAND}
        -DCOMBINEHARVESTER_ROOT_DIR=${COMBINEHARVESTER_ROOT_DIR}
        -DCOMBINEHARVESTER_TOOLS_DIR=${COMBINEHARVESTER_TOOLS_DIR}
        -DCOMBINEHARVESTER_PYTHON_DIR=${COMBINEHARVESTER_PYTHON_DIR}
        -DCOMBINEHARVESTER_PDFS_DIR=${COMBINEHARVESTER_PDFS_DIR}
        -DCOMBINEHARVESTER_LIBRARY_DIR=${COMBINEHARVESTER_LIBRARY_DIR}
        -P ${CMAKE_CURRENT_SOURCE_DIR}/VerifyCombineHarvesterConfig.cmake)
endif()

add_executable(testStxsManager testStxsManager.cc)
target_link_libraries(testStxsManager PRIVATE coreAll gtest gtest_main)
add_test(NAME StxsManagerTest COMMAND testStxsManager)

# Exercise the public header operations used by the compiled onboarding project.
add_executable(testNativeSignalPhysics
    "${CMAKE_SOURCE_DIR}/examples/native-signal/test_physics.cc")
target_include_directories(testNativeSignalPhysics PRIVATE "${CMAKE_SOURCE_DIR}/core/interface")
target_link_libraries(testNativeSignalPhysics PRIVATE ROOT::ROOTVecOps ROOT::MathCore GTest::gtest_main)
add_test(NAME NativeSignalPhysicsTest COMMAND testNativeSignalPhysics)

if(Python_EXECUTABLE)
    add_executable(testNativeInference "${CMAKE_SOURCE_DIR}/examples/native-signal/inference.cc")
    target_link_libraries(testNativeInference PRIVATE coreAll)
    foreach(_threads IN ITEMS 1 2)
        add_test(NAME NativeInferenceTutorial_${_threads}Thread
            COMMAND "${Python_EXECUTABLE}"
                "${CMAKE_SOURCE_DIR}/examples/native-signal/inference/check_workflow.py"
                $<TARGET_FILE:testNativeInference> $<TARGET_FILE:rdf-plot>
                --threads ${_threads})
        set_tests_properties(NativeInferenceTutorial_${_threads}Thread
            PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 180)
    endforeach()
endif()
