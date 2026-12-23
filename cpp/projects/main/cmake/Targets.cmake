# ============================================================================
# Targets
#   factor_gpu  因子 GPU 后端 (GpuRun.hpp 的唯一实现): 一份 object, 各可执行文件共用, 只编一次
#   op_check    因子算子三方对拍 (stream 实盘流式 / cpu 挖掘向量 / gpu 挖掘 CUDA; OpTable.hpp 展开)
#               只依赖因子库, 无 GUI / Arrow / Python; 退化判据 (disp_ok / den_ok) 与 guard 依赖受控浮点 → PRECISE
#   app         SRC_APP 的 object (含 GUI 后端), app_main 与 shim 共用, 只编一次
#   app_main    GUI 主程序: Factors→Operators 页经同一 GpuRun.hpp 调 GPU
#   shim        通达信客户端的独立调试程序 (live/engine/client/tdx/shim/Main.cpp 文件头): 直接用适配代码, 不起 GUI
# ============================================================================
add_library(factor_gpu OBJECT ${SRC_ROOT}/${GPU_BACKEND_SRC})
target_link_libraries(factor_gpu PUBLIC ${GPU_BACKEND_LINK})

list(TRANSFORM SRC_FACTOR_CORE PREPEND ${SRC_ROOT}/)
add_library(factor_core STATIC ${SRC_FACTOR_CORE})

add_executable(op_check ${SRC_ROOT}/${SRC_OP_CHECK})
target_link_libraries(op_check PRIVATE factor_gpu factor_core)

# OpenSSL: lib/base/net/Http 的 HTTPS (asio ssl::stream; data/engine/api/Kdl / agent/engine/mind/Mind)
#   须链在 arrow 前: vendored libparquet 静态打包了一份 libcrypto 并导出无版本符号 (X509_* / EVP_* / ERR_* …),
#   排在前面会抢占全局符号查找, asio / libssl 调到它 → 结构体不对位崩溃. NEEDED 序 = 链接序
find_package(OpenSSL REQUIRED)

# object 库的 object 只并进直接链它的目标 (不经 app 传递): factor_gpu / tracy 与 app 一样逐个可执行文件直链
set(APP_LINK
    factor_gpu
    factor_core
    libzstd_static
    z
    implot
    microtex
    tracy
    OpenSSL::SSL
    OpenSSL::Crypto
    arrow::arrow_flight
    arrow::parquet
    arrow::arrow
    dl
)
list(TRANSFORM SRC_APP PREPEND ${SRC_ROOT}/)
add_library(app OBJECT ${SRC_APP} ${SRC_ROOT}/${GUI_BACKEND_SRC})
target_link_libraries(app PRIVATE ${APP_LINK})

add_executable(app_main ${SRC_ROOT}/${SRC_MAIN})
list(TRANSFORM SRC_SHIM PREPEND ${SRC_ROOT}/)
add_executable(shim ${SRC_SHIM})
foreach(exe app_main shim)
    target_link_libraries(${exe} PRIVATE app ${APP_LINK})
    # 运行时让 ld.so 找到 vendored libarrow*.so
    set_target_properties(${exe} PROPERTIES
        BUILD_RPATH "${ARROW_ROOT}/lib"
        INSTALL_RPATH "${ARROW_ROOT}/lib"
    )
endforeach()

# ============================================================================
# Install and Post-Build
# ============================================================================

install(TARGETS app_main RUNTIME DESTINATION bin)

# Custom target for running
add_custom_target(run_main
    COMMAND app_main
    DEPENDS app_main
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running app_main"
)

# 运行时资源: build/<名> ← RES_<名> (字体 / MicroTeX 资源)
set(RES_fonts ${FONT_ROOT})
set(RES_res ${MICROTEX_RES_DIR})
foreach(res fonts res)
    add_custom_command(TARGET app_main POST_BUILD
        COMMAND ${CMAKE_COMMAND} -E copy_directory ${RES_${res}} ${CMAKE_BINARY_DIR}/${res}
        COMMENT "Copying ${res} to build directory")
endforeach()
