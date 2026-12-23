# ============================================================================
# Vendor: 源码内置三方库, 一律 模式参数 (目录级继承) + PRECISE 数学档; 各库 CMakeLists 不写死优化 / 数学参数
# ============================================================================
# Threading support for zstd
set(CMAKE_THREAD_LIBS_INIT "-lpthread" CACHE STRING "pthread library")
set(CMAKE_HAVE_THREADS_LIBRARY 1)
set(Threads_FOUND TRUE CACHE BOOL "Threads found" FORCE)

foreach(glfw_opt GLFW_BUILD_EXAMPLES GLFW_BUILD_TESTS GLFW_BUILD_DOCS GLFW_INSTALL)
    set(${glfw_opt} OFF CACHE BOOL "" FORCE)
endforeach()

# 有 CMakeLists 的: package/<目录> → build/vendor/<目录>, 一律 EXCLUDE_FROM_ALL (只随链接者构建) + SYSTEM (头目录对链接者按系统头, 三方头的警告不进本仓); 单文件的: 直接 OBJECT
set(VENDOR_DIRS zlib-1.3.1 zstd-1.5.7 tinyxml2 microtex glfw imgui implot)
foreach(vendor_dir ${VENDOR_DIRS})
    add_subdirectory(${PKG_ROOT}/${vendor_dir} ${CMAKE_BINARY_DIR}/vendor/${vendor_dir} EXCLUDE_FROM_ALL SYSTEM)
endforeach()

add_library(tracy OBJECT ${PKG_ROOT}/tracy/public/TracyClient.cpp)
target_include_directories(tracy SYSTEM PUBLIC ${PKG_ROOT}/tracy/public/tracy)

set(VENDOR_TARGETS z libzstd_static tinyxml2 microtex glfw imgui implot tracy)
math_options(vendor_math PRECISE)
foreach(vendor ${VENDOR_TARGETS})
    target_compile_options(${vendor} PRIVATE ${vendor_math})
endforeach()

# Vendored Arrow C++ Flight + Parquet (基本面数据 sync: data/api + data/api + data/api; Flight 走明文 gRPC, 无 TLS 依赖)
#   headers + 预编译 .so 由 vendor_from_pyarrow.sh 从 pyarrow manylinux wheel 提取
#   Arrow 头文件用 std::aligned_storage, 在 C++23 下被 deprecated; IMPORTED 目标的头目录按 SYSTEM 处理, 抑制第三方头警告.
set(ARROW_ROOT ${PKG_ROOT}/arrow)
if(NOT EXISTS ${ARROW_ROOT}/include/arrow/flight/client.h)
    message(FATAL_ERROR
        "Vendored Arrow headers missing: ${ARROW_ROOT}/include/arrow/flight/client.h\n"
        "Run: ${ARROW_ROOT}/vendor_from_pyarrow.sh")
endif()
#   直接链带版本号的真实 .so: exFAT 等无 symlink 的盘上, git 把 lib*.so 符号链接检出为纯文本, lld 会当链接脚本解析失败
foreach(arrow_lib arrow_flight parquet arrow)
    file(GLOB arrow_so CONFIGURE_DEPENDS ${ARROW_ROOT}/lib/lib${arrow_lib}.so.[0-9]*)
    list(LENGTH arrow_so arrow_so_n)
    if(NOT arrow_so_n EQUAL 1)
        message(FATAL_ERROR
            "Expected exactly one ${ARROW_ROOT}/lib/lib${arrow_lib}.so.<ver>, found ${arrow_so_n}: ${arrow_so}\n"
            "Run: ${ARROW_ROOT}/vendor_from_pyarrow.sh")
    endif()
    add_library(arrow::${arrow_lib} SHARED IMPORTED)
    set_target_properties(arrow::${arrow_lib} PROPERTIES
        IMPORTED_LOCATION ${arrow_so}
        INTERFACE_INCLUDE_DIRECTORIES ${ARROW_ROOT}/include)
endforeach()
