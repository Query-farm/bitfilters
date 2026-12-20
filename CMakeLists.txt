cmake_minimum_required(VERSION 3.5)

# Set extension name here
set(TARGET_NAME bitfilters)

# DuckDB's extension distribution supports vcpkg. As such, dependencies can be added in ./vcpkg.json and then
# used in cmake with find_package. Feel free to remove or replace with other dependencies.
# Note that it should also be removed from vcpkg.json to prevent needlessly installing it..
set(CMAKE_CXX_STANDARD 17)
set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

project(${TARGET_NAME})
include_directories(src/include)

set(EXTENSION_SOURCES
src/bitfilters_extension.cpp
src/bitfilters_quotient_filter.cpp
src/bitfilters_xor_filter.cpp
src/bitfilters_binary_fuse_filter.cpp
src/bitfilters_duckdb_bloom_filter.cpp
src/bitfilters_memory.cpp
src/bitfilters_format.cpp
src/bitfilters_bloom_filter.cpp
src/bitfilters_diva.cpp
src/bitfilters_diva_filter.cpp
src/bitfilters_inspect.cpp
src/vendor/quotient-filter/quotient_filter.cpp
src/query_farm_telemetry.cpp)

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
build_loadable_extension(${TARGET_NAME} " " ${EXTENSION_SOURCES})

# Link OpenSSL in both the static library as the loadable extension
target_link_libraries(${EXTENSION_NAME})
target_link_libraries(${LOADABLE_EXTENSION_NAME})

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
