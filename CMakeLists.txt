include(CMakePrintHelpers)

cmake_minimum_required(VERSION 3.19.0)

# Use optimized code for normal builds unless the caller selected a build type.
# This applies to both the framework and analysis targets, while still allowing
# explicit Debug/RelWithDebInfo builds and multi-configuration generators.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE "Release" CACHE STRING "Build type" FORCE)
    set_property(CACHE CMAKE_BUILD_TYPE PROPERTY STRINGS "Debug" "Release" "RelWithDebInfo" "MinSizeRel")
endif()

set_property(GLOBAL PROPERTY USE_FOLDERS ON)
# Ensure static libraries are built position-independent so they can be linked
# into shared objects (Python extension modules) without linker errors.
# This prevents "recompile with -fPIC" errors in CI where CMake may not set PIC.
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Ensure our custom modules directory is always on the search path.  
# Use list(APPEND) so the value isn't accidentally cached/overwritten by previous
# configurations (a common source of "cannot find requested file" errors).
# We use CMAKE_SOURCE_DIR rather than CURRENT_SOURCE_DIR because the former
# always refers to the top-level project root even when this file is included
# from a subdirectory (e.g. via add_subdirectory).
list(APPEND CMAKE_MODULE_PATH "${CMAKE_SOURCE_DIR}/cmake")

# Print the module path during configuration to aid debugging if modules are
# mysteriously not found.
message(STATUS "CMAKE_MODULE_PATH = ${CMAKE_MODULE_PATH}")

project(RDFAnalyzer VERSION 1.2.0)
include("${PROJECT_SOURCE_DIR}/cmake/InstallNativeAuthoring.cmake")
rdf_install_native_authoring(COMPONENT NativeAuthoring)
include("${PROJECT_SOURCE_DIR}/cmake/SetupSofieBLAS.cmake")
include("${PROJECT_SOURCE_DIR}/cmake/SetupExtensions.cmake")
rdf_discover_extensions()
rdf_generate_extension_config()

# ---------------------------------------------------------------------------
# Capture git provenance information at configure time and write GitVersion.h
# ---------------------------------------------------------------------------
find_package(Git QUIET)
if(GIT_FOUND)
    execute_process(
        COMMAND ${GIT_EXECUTABLE} -C "${CMAKE_SOURCE_DIR}" rev-parse HEAD
        OUTPUT_VARIABLE RDFANALYZER_GIT_HASH
        OUTPUT_STRIP_TRAILING_WHITESPACE
        ERROR_QUIET
        RESULT_VARIABLE _git_hash_result
    )
    if(NOT _git_hash_result EQUAL 0)
        set(RDFANALYZER_GIT_HASH "unknown")
    endif()

    execute_process(
        COMMAND ${GIT_EXECUTABLE} -C "${CMAKE_SOURCE_DIR}" status --porcelain
        OUTPUT_VARIABLE _git_dirty_output
        OUTPUT_STRIP_TRAILING_WHITESPACE
        ERROR_QUIET
    )
    if(_git_dirty_output)
        set(RDFANALYZER_GIT_DIRTY true)
    else()
        set(RDFANALYZER_GIT_DIRTY false)
    endif()
else()
    set(RDFANALYZER_GIT_HASH "unknown")
    set(RDFANALYZER_GIT_DIRTY false)
endif()

string(TIMESTAMP RDFANALYZER_BUILD_TIMESTAMP "%Y-%m-%dT%H:%M:%SZ" UTC)
set(RDFANALYZER_COMPILER "${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}")

configure_file(
    "${CMAKE_SOURCE_DIR}/cmake/GitVersion.h.in"
    "${CMAKE_BINARY_DIR}/include/GitVersion.h"
    @ONLY
)

message(STATUS "Framework git hash:       ${RDFANALYZER_GIT_HASH}")
message(STATUS "Framework git dirty:      ${RDFANALYZER_GIT_DIRTY}")
message(STATUS "Framework build compiler: ${RDFANALYZER_COMPILER}")

# Build options
option(BUILD_TESTS "Build analysis tests" ON)
option(RDF_TEST_PAGES "Include the full GitHub Pages render in CTest" OFF)
option(BUILD_COMBINE "Build CMS Combine package for statistical analysis" OFF)
option(BUILD_COMBINE_HARVESTER "Build CombineHarvester tools (requires BUILD_COMBINE)" OFF)
option(USE_CUDA "Enable CUDA GPU support for kinematic fits" OFF)
option(RDF_ENABLE_XRD_ADAPTOR "Build the default standalone XrdCl input backend" ON)

if(USE_CUDA)
    enable_language(CUDA)
    find_package(CUDAToolkit REQUIRED)
endif()

enable_testing()

set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads)
find_package(ZLIB)

set_property(GLOBAL PROPERTY USE_FOLDERS ON)

find_package(ROOT REQUIRED)
# Cling and the compiled RDF callbacks share types across a library boundary.
# Use the dialect exported by ROOT and catch a conflicting cache/toolchain
# setting before generating any worker compile commands.
if(DEFINED CMAKE_CXX_STANDARD AND NOT CMAKE_CXX_STANDARD STREQUAL ROOT_CXX_STANDARD)
    message(FATAL_ERROR
        "Requested C++${CMAKE_CXX_STANDARD}, but ROOT ${ROOT_VERSION} uses "
        "C++${ROOT_CXX_STANDARD}. Select a matching ROOT installation or omit CMAKE_CXX_STANDARD.")
endif()
if(NOT ROOT_CXX_STANDARD MATCHES "^(17|20|23|26)$")
    message(FATAL_ERROR "ROOT ${ROOT_VERSION} must export a supported C++ standard (got '${ROOT_CXX_STANDARD}')")
endif()
set(CMAKE_CXX_STANDARD "${ROOT_CXX_STANDARD}")
set(CMAKE_CXX_STANDARD_REQUIRED ON)
message(STATUS "RDF worker C++ standard: ${CMAKE_CXX_STANDARD} (ROOT ${ROOT_VERSION})")
find_package(Boost REQUIRED CONFIG)
include("${CMAKE_SOURCE_DIR}/cmake/SetupMimalloc.cmake")
include("${CMAKE_SOURCE_DIR}/cmake/SetupRootRegistry.cmake")

# Setup yaml-cpp
# include(SetupYamlCpp)

# Setup ONNX Runtime
# include() looks in CMAKE_MODULE_PATH; use an explicit absolute path to
# avoid problems with stale cached module paths in existing build directories.
include("${CMAKE_SOURCE_DIR}/cmake/SetupOnnxRuntime.cmake")

# Setup CMS Combine (optional)
if(BUILD_COMBINE OR BUILD_COMBINE_HARVESTER)
    if(NOT EXISTS "${CMAKE_SOURCE_DIR}/cmake/SetupCombine.cmake")
        message(FATAL_ERROR "Requested BUILD_COMBINE or BUILD_COMBINE_HARVESTER,\n"
                            "but could not find cmake/SetupCombine.cmake in the source tree")
    endif()
    include("${CMAKE_SOURCE_DIR}/cmake/SetupCombine.cmake")
endif()

set(PYBIND11_FINDPYTHON ON)

# Extra transitive dependencies that some ROOT builds require at link/runtime
# (e.g. libImt -> libtbb, libTMVA -> libgslcblas/openblas).
set(RDF_ROOT_TRANSITIVE_LIBS "")
set(RDF_ROOT_TRANSITIVE_RPATH_DIRS "")

# Ensure runtime uses the same ROOT installation found at configure time.
get_target_property(ROOT_CORE_LOCATION ROOT::Core IMPORTED_LOCATION)
if(NOT ROOT_CORE_LOCATION)
	get_target_property(ROOT_CORE_LOCATION ROOT::Core IMPORTED_LOCATION_RELEASE)
endif()
if(NOT ROOT_CORE_LOCATION)
	get_target_property(ROOT_CORE_LOCATION ROOT::Core IMPORTED_LOCATION_RELWITHDEBINFO)
endif()
if(NOT ROOT_CORE_LOCATION)
	get_target_property(ROOT_CORE_LOCATION ROOT::Core IMPORTED_LOCATION_MINSIZEREL)
endif()
if(NOT ROOT_CORE_LOCATION)
	get_target_property(ROOT_CORE_LOCATION ROOT::Core IMPORTED_LOCATION_DEBUG)
endif()

if(ROOT_CORE_LOCATION)
	get_filename_component(ROOT_LIB_DIR "${ROOT_CORE_LOCATION}" DIRECTORY)
	# Cache so subdirectory CMakeLists (including the framework tests) can use it for
	# setting PYTHONPATH to include ROOT Python bindings.
	set(ROOT_LIB_DIR "${ROOT_LIB_DIR}" CACHE INTERNAL "ROOT library directory")
	set(CMAKE_BUILD_RPATH "${ROOT_LIB_DIR}")
	set(CMAKE_INSTALL_RPATH "${ROOT_LIB_DIR}")
	set(CMAKE_INSTALL_RPATH_USE_LINK_PATH TRUE)

	# xxhash is a transitive dep of ROOT that is not bundled in ROOT's lib dir
	# and not a system package in el9. Find it and bake its path into RPATH
	# so binaries work on batch nodes without needing LD_LIBRARY_PATH to be set.
	find_library(XXHASH_LIB NAMES xxhash)
	if(XXHASH_LIB)
		get_filename_component(XXHASH_LIB_DIR "${XXHASH_LIB}" DIRECTORY)
		list(APPEND CMAKE_BUILD_RPATH "${XXHASH_LIB_DIR}")
		list(APPEND CMAKE_INSTALL_RPATH "${XXHASH_LIB_DIR}")
		message(STATUS "Found xxhash: ${XXHASH_LIB}")
	else()
		message(WARNING "xxhash library not found — runtime loading of ROOT may fail. Add libxxhash.so.0 to LD_LIBRARY_PATH or CMAKE_PREFIX_PATH.")
	endif()

	# Some ROOT binaries depend on libtbb/libgslcblas that may not be in system paths
	# on cmssw-el9 worker nodes. Resolve them at configure time and propagate both link
	# libraries and RPATH entries.
	set(RDF_ENV_LIBRARY_DIRS "")
	if(DEFINED ENV{LD_LIBRARY_PATH})
		string(REPLACE ":" ";" RDF_ENV_LIBRARY_DIRS "$ENV{LD_LIBRARY_PATH}")
	endif()

	find_library(RDF_TBB_LIB NAMES tbb HINTS ${RDF_ENV_LIBRARY_DIRS})
	if(RDF_TBB_LIB)
		get_filename_component(RDF_TBB_LIB_DIR "${RDF_TBB_LIB}" DIRECTORY)
		list(APPEND RDF_ROOT_TRANSITIVE_LIBS "${RDF_TBB_LIB}")
		list(APPEND RDF_ROOT_TRANSITIVE_RPATH_DIRS "${RDF_TBB_LIB_DIR}")
		message(STATUS "Found ROOT transitive dep tbb: ${RDF_TBB_LIB}")
	else()
		message(WARNING "Could not find libtbb for ROOT::Imt. Link failures may occur if libImt.so is used.")
	endif()

	find_library(RDF_CBLAS_LIB NAMES gslcblas openblas cblas blas HINTS ${RDF_ENV_LIBRARY_DIRS})
	if(RDF_CBLAS_LIB)
		get_filename_component(RDF_CBLAS_LIB_DIR "${RDF_CBLAS_LIB}" DIRECTORY)
		list(APPEND RDF_ROOT_TRANSITIVE_LIBS "${RDF_CBLAS_LIB}")
		list(APPEND RDF_ROOT_TRANSITIVE_RPATH_DIRS "${RDF_CBLAS_LIB_DIR}")
		message(STATUS "Found ROOT transitive dep CBLAS: ${RDF_CBLAS_LIB}")
	else()
		message(WARNING "Could not find libgslcblas/openblas for ROOT::TMVA. Link failures may occur if libTMVA.so is used.")
	endif()

	find_library(RDF_GSL_LIB NAMES gsl HINTS ${RDF_ENV_LIBRARY_DIRS})
	if(RDF_GSL_LIB)
		get_filename_component(RDF_GSL_LIB_DIR "${RDF_GSL_LIB}" DIRECTORY)
		list(APPEND RDF_ROOT_TRANSITIVE_LIBS "${RDF_GSL_LIB}")
		list(APPEND RDF_ROOT_TRANSITIVE_RPATH_DIRS "${RDF_GSL_LIB_DIR}")
		message(STATUS "Found ROOT transitive dep GSL: ${RDF_GSL_LIB}")
	else()
		message(WARNING "Could not find libgsl for ROOT::MathMore. Link failures may occur if libMathMore.so is used.")
	endif()

	if(RDF_ROOT_TRANSITIVE_RPATH_DIRS)
		list(APPEND CMAKE_BUILD_RPATH ${RDF_ROOT_TRANSITIVE_RPATH_DIRS})
		list(APPEND CMAKE_INSTALL_RPATH ${RDF_ROOT_TRANSITIVE_RPATH_DIRS})
	endif()

	if(CMAKE_BUILD_RPATH)
		list(REMOVE_DUPLICATES CMAKE_BUILD_RPATH)
	endif()
	if(CMAKE_INSTALL_RPATH)
		list(REMOVE_DUPLICATES CMAKE_INSTALL_RPATH)
	endif()

	if(DEFINED ENV{ROOTSYS})
		file(TO_CMAKE_PATH "$ENV{ROOTSYS}" ROOTSYS_PATH)
		string(FIND "${ROOT_LIB_DIR}" "${ROOTSYS_PATH}" ROOTSYS_POS)
		if(NOT ROOTSYS_POS EQUAL 0)
			message(FATAL_ERROR "ROOTSYS='${ROOTSYS_PATH}' does not match ROOT libraries at '${ROOT_LIB_DIR}'. Source env.sh and reconfigure from a clean build directory.")
		endif()
	endif()
endif()

# Optional custom ROOT dictionary support
set(RDF_CUSTOM_DICT_HEADERS "" CACHE STRING "Semicolon-separated list of headers for custom ROOT dictionary generation")
set(RDF_CUSTOM_DICT_LINKDEF "" CACHE FILEPATH "Path to LinkDef.h for custom ROOT dictionary generation")
set(RDF_CUSTOM_DICT_INCLUDE_DIRS "" CACHE STRING "Semicolon-separated list of include dirs for custom ROOT dictionary")
set(RDF_CUSTOM_DICT_SOURCES "" CACHE STRING "Semicolon-separated list of sources for custom ROOT dictionary library")
set(RDF_CUSTOM_DICT_TARGET "RDFCustomDict" CACHE STRING "Target name for the custom ROOT dictionary library")

add_subdirectory(core)

# Optional installed delivery of the existing core-only Analyzer contract.
option(RDF_BUILD_ANALYZER_SDK "Prepare the optional core-only AnalyzerSDK install component" OFF)
if(RDF_BUILD_ANALYZER_SDK)
    include("${PROJECT_SOURCE_DIR}/cmake/InstallAnalyzerSDK.cmake")
    rdf_install_analyzer_sdk()
endif()

add_subdirectory(analyses)
