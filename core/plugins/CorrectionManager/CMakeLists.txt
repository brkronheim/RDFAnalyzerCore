find_package(OpenSSL REQUIRED COMPONENTS Crypto)
find_package(ZLIB REQUIRED)
add_library(CorrectionManager OBJECT CorrectionManager.cc)
target_include_directories(CorrectionManager PUBLIC 
${PLUGIN_SOURCE_DIRECTORIES} 
${CMAKE_CURRENT_SOURCE_DIR}/../../interface 
${CMAKE_CURRENT_SOURCE_DIR}/../../extern/correctionlib/include
) 
# Ensure ROOT headers are available when compiling this plugin
target_include_directories(CorrectionManager PRIVATE
    "${CMAKE_CURRENT_SOURCE_DIR}/../../extern/correctionlib/rapidjson/include"
)
target_link_libraries(CorrectionManager PUBLIC
    ROOT::ROOTDataFrame
    ROOT::ROOTVecOps
    ROOT::Core
    OpenSSL::Crypto
    ZLIB::ZLIB
) 