cmake_minimum_required(VERSION 3.25)
project(Main VERSION 1.0.0 LANGUAGES CXX C)

# ============================================================================
# Toolchain: Linux + Clang + C++23
# ============================================================================
if(NOT LINUX)
    message(FATAL_ERROR "只支持 Linux (vendored Arrow 只有 .so, 链接走 lld). Current system: ${CMAKE_SYSTEM_NAME}")
endif()
if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "This project requires Clang compiler. Current compiler: ${CMAKE_CXX_COMPILER_ID}")
endif()

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)

get_filename_component(CPP_ROOT ${CMAKE_CURRENT_SOURCE_DIR}/../.. ABSOLUTE)
set(SRC_ROOT ${CPP_ROOT}/src)
set(PKG_ROOT ${CPP_ROOT}/package)
set(FONT_ROOT ${CPP_ROOT}/fonts)

include(cmake/Options.cmake)
include(cmake/Sources.cmake)
include(cmake/Math.cmake)
include(cmake/Features.cmake)
include(cmake/Vendor.cmake)
include(cmake/Targets.cmake)
