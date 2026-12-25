# Test configuration for C++ and Python framework tests

add_subdirectory(cpp)

set(_PYTHON_EXECUTABLE "")

if(DEFINED ENV{VIRTUAL_ENV})
    set(_PYTHON_EXECUTABLE "$ENV{VIRTUAL_ENV}/bin/python")
    if(NOT EXISTS "${_PYTHON_EXECUTABLE}")
        unset(_PYTHON_EXECUTABLE)
    else()
        message(STATUS "Using Python3 interpreter from virtual environment: ${_PYTHON_EXECUTABLE}")
    endif()
endif()

if("${_PYTHON_EXECUTABLE}" STREQUAL "" AND DEFINED Python3_EXECUTABLE)
    set(_PYTHON_EXECUTABLE "${Python3_EXECUTABLE}")
endif()

if("${_PYTHON_EXECUTABLE}" STREQUAL "" AND DEFINED Python_EXECUTABLE)
    # pybind11's FindPython module may already have selected the interpreter
    # even when CMake's separate FindPython3 module has not.
    set(_PYTHON_EXECUTABLE "${Python_EXECUTABLE}")
endif()

if("${_PYTHON_EXECUTABLE}" STREQUAL "")
    find_package(Python3 COMPONENTS Interpreter QUIET)
    if(Python3_FOUND)
        set(_PYTHON_EXECUTABLE "${Python3_EXECUTABLE}")
    endif()
endif()

if("${_PYTHON_EXECUTABLE}" STREQUAL "")
    message(STATUS "Python3 not found; skipping Python test registration.")
    return()
endif()

# A user-supplied Python3_EXECUTABLE can be relative (for example
# .venv/bin/python). CTest runs from the build directory, so make it absolute.
get_filename_component(_PYTHON_EXECUTABLE "${_PYTHON_EXECUTABLE}" ABSOLUTE
    BASE_DIR "${CMAKE_SOURCE_DIR}")
if(NOT EXISTS "${_PYTHON_EXECUTABLE}")
    message(STATUS "Python interpreter '${_PYTHON_EXECUTABLE}' does not exist; skipping Python test registration.")
    return()
endif()

add_test(NAME PagesSourceTest
    COMMAND "${_PYTHON_EXECUTABLE}" "${CMAKE_SOURCE_DIR}/scripts/test_pages.py" --source-only)
set_tests_properties(PagesSourceTest PROPERTIES LABELS pages)

if(RDF_TEST_PAGES)
    add_test(NAME PagesBuildTest
        COMMAND "${_PYTHON_EXECUTABLE}" "${CMAKE_SOURCE_DIR}/scripts/test_pages.py")
    set_tests_properties(PagesBuildTest PROPERTIES LABELS pages TIMEOUT 600)
endif()

set(_CORE_PY  "${CMAKE_SOURCE_DIR}/core/python")
set(_TEST_DIR "${CMAKE_SOURCE_DIR}/core/tests")

add_test(NAME NativeValidationReportInteropTest
    COMMAND "${_PYTHON_EXECUTABLE}" "${_TEST_DIR}/native_authoring/test_interop.py" -v)
set_tests_properties(NativeValidationReportInteropTest PROPERTIES
    ENVIRONMENT "RDF_COMMON_SETTINGS_FIXTURE=$<TARGET_FILE:testCommonSettings>;RDF_NATIVE_PREFLIGHT_FIXTURE=$<TARGET_FILE:testNativePreflight>")

add_test(NAME NativeRunResultInteropTest
    COMMAND "${_PYTHON_EXECUTABLE}" "${_TEST_DIR}/native_authoring/test_run_result_interop.py" -v)
set_tests_properties(NativeRunResultInteropTest PROPERTIES
    ENVIRONMENT "RDF_RUN_RESULT_FIXTURE=$<TARGET_FILE:testRunResult>")

# Add the repository source root so imports like `core.python.submission_backend`
# can resolve when CTest runs from the build directory.
set(_PYTHONPATH "${CMAKE_SOURCE_DIR}:${_CORE_PY}:$ENV{PYTHONPATH}")

# Tests that execute temporary scripts or compiled fixtures need an
# executable filesystem. Use the build tree when the system /tmp is noexec.
file(MAKE_DIRECTORY "${CMAKE_BINARY_DIR}/tmp")
set(_EXEC_TMPDIR "TMPDIR=${CMAKE_BINARY_DIR}/tmp")

# Python framework tests (from core/python, now in core/tests/python).
# Run through pytest so assertion-style tests are actually collected.
macro(add_python_unittest _test_name _file_stem)
    add_test(
        NAME    ${_test_name}
        COMMAND ${_PYTHON_EXECUTABLE} -m pytest -q -p no:cacheprovider ${_TEST_DIR}/python/${_file_stem}.py
    )
    set_tests_properties(${_test_name} PROPERTIES
        ENVIRONMENT "PYTHONPATH=${_PYTHONPATH};${RDF_EXTENSION_TEST_ENVIRONMENT}"
    )
endmacro()

add_python_unittest(PythonCondorEventLogTest test_condor_event_log)
add_python_unittest(PythonMonitorValidationTest test_monitor_validation)
add_python_unittest(PythonPartitioningTest test_partitioning)
add_python_unittest(PythonProductionPartitionsTest test_production_partitions)
add_python_unittest(PythonRedirectorPrecedenceTest test_redirector_precedence)
add_python_unittest(PythonRetryTest test_retry)
add_python_unittest(PythonTransportTest test_transport)
add_python_unittest(PythonWorkerPerformanceTest test_worker_performance)
add_python_unittest(PythonManifestFitsTest test_manifest_fits)
add_python_unittest(PythonStitchingDerivationTest test_stitching_derivation)
add_python_unittest(PythonRunBundleStagingTest test_run_bundle_staging)
add_python_unittest(PythonSkimPublicationTest test_skim_publication)
add_python_unittest(PythonAnalysisConfigValidationTest test_analysis_config_validation)
add_python_unittest(PythonBenchmarkWorkerTest         test_benchmark_worker)
add_python_unittest(PythonCppWrapperTest               test_cpp_wrapper)
add_python_unittest(PythonDatacardGeneratorTest        test_datacard_generator)
add_python_unittest(PythonDatasetManifestTest          test_dataset_manifest)
add_python_unittest(PythonFilelistManifestBuilderTest  test_filelist_manifest_builder)
add_python_unittest(PythonNuisanceGroupsTest           test_nuisance_groups)
add_python_unittest(PythonOutputSchemaTest             test_output_schema)
add_python_unittest(PythonMetadataIOTest               test_metadata_io)
set_tests_properties(PythonMetadataIOTest PROPERTIES SKIP_RETURN_CODE 5)
add_python_unittest(PythonOptionalExtensionsTest       test_optional_extensions)
add_python_unittest(PythonRegionSchemaTest             test_region_schema)
add_python_unittest(PythonReproducibilityReportTest    test_reproducibility_report)
add_python_unittest(PythonSubmissionBackendTest        test_submission_backend)
add_python_unittest(PythonXRootDSiteSelectorTest       test_xrootd_site_selector)
add_python_unittest(PythonRefreshXRootDRuntimeTest      test_refresh_xrootd_runtime)
add_python_unittest(PythonStitchingPlottingTest        test_stitching_plotting)
add_python_unittest(PythonUprootDatacardTest           test_uproot_datacard)
add_python_unittest(PythonValidateConfigTest           test_validate_config)
add_python_unittest(PythonValidationReportTest         test_validation_report)
add_python_unittest(PythonVariationOrchestratorTest    test_variation_orchestrator)
add_python_unittest(PythonVersionInfoTest             test_version_info)
add_python_unittest(PythonOpenDataDiscoveryTest        test_opendata_discovery)
add_python_unittest(PythonConvertConfigTest            test_convert_config)
add_python_unittest(PythonValidateDatacardGeneratorTest test_validate_datacard_generator)
add_python_unittest(PythonSampleManifestConversionTest test_sample_manifest_conversion)
add_python_unittest(PythonAnalysisPreflightTest test_analysis_preflight)
add_python_unittest(PythonYamlConfigTest               test_yaml_config)

# These suites use unittest and do not need pytest or ROOT Python bindings.
foreach(_suite IN ITEMS run_bundle analysis_inputs condor_submission rdf_production verified_outputs
        production_build production_python production_campaign production_downstream production_discovery)
    add_test(NAME Shared_${_suite} COMMAND ${_PYTHON_EXECUTABLE} -m unittest
        discover -s ${_TEST_DIR}/python -p test_${_suite}.py -q)
    set_tests_properties(Shared_${_suite} PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
endforeach()
set_property(TEST PythonManifestFitsTest PythonRunBundleStagingTest PythonWorkerPerformanceTest PythonBenchmarkWorkerTest PythonOptionalExtensionsTest PythonSubmissionBackendTest
    PythonYamlConfigTest Shared_rdf_production Shared_production_build Shared_production_python
    APPEND PROPERTY ENVIRONMENT "${_EXEC_TMPDIR}")
add_test(NAME PythonCompiledWorkflowTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_rdfworkflow.py -v)
set_tests_properties(PythonCompiledWorkflowTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH};${_EXEC_TMPDIR}")
add_test(NAME PythonBuildIdentityTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_rdfbuildidentity.py -v)
set_tests_properties(PythonBuildIdentityTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH};${_EXEC_TMPDIR}")
add_test(NAME PythonTypedSettingsTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_rdfsettings.py -v)
set_tests_properties(PythonTypedSettingsTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonDeclarationConfigTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_rdfdeclarations.py -v)
set_tests_properties(PythonDeclarationConfigTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonVariableAxisConfigTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_variable_axes.py -v)
set_tests_properties(PythonVariableAxisConfigTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonColumnReferencesTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_rdfcolumns.py)
set_tests_properties(PythonColumnReferencesTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonModuleContractsTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_rdfmodules.py -v)
set_tests_properties(PythonModuleContractsTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonProviderValidationTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_rdfvalidation.py -v)
set_tests_properties(PythonProviderValidationTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonInputSchemaContractsTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_rdfschema.py -v)
set_tests_properties(PythonInputSchemaContractsTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonRunResultsTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_rdfresults.py -v)
set_tests_properties(PythonRunResultsTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonCliResultsTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_cli_results.py -v)
set_tests_properties(PythonCliResultsTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonRecordedCommandResultsTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_recorded_command_results.py -v)
set_tests_properties(PythonRecordedCommandResultsTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonRuntimeCapabilitiesTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_runtime_capabilities.py -v)
set_tests_properties(PythonRuntimeCapabilitiesTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonControllerInstallTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_controller_install.py -v)
set_tests_properties(PythonControllerInstallTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonAuthoringTypingTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_authoring_typing.py -v)
set_tests_properties(PythonAuthoringTypingTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonProviderTypingTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_provider_typing.py -v)
set_tests_properties(PythonProviderTypingTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
add_test(NAME PythonCommandProgressTest COMMAND ${_PYTHON_EXECUTABLE} -m unittest
    discover -s ${_TEST_DIR}/python -p test_command_progress.py -v)
set_tests_properties(PythonCommandProgressTest PROPERTIES ENVIRONMENT "PYTHONPATH=${_PYTHONPATH}")
