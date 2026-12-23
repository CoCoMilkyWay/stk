# ============================================================================
# 选择轴: 一轴 = cache 名 + 取值集 (首项为默认) + 每取值一行表 <轴>_<取值>_<列>
#   axis(<轴> <取值>...)        声明 + 断言取值合法 (py/run/build.py 传 -D<轴>=<取值>)
#   axis_pick(<轴> <列>...)     <轴>_<列> = <轴>_<当前取值>_<列>
#   三轴两两正交; 轴内互斥由"一个 cache 变量只有一个值"自然保证
# ============================================================================
function(axis name)
    set(${name} ${ARGV1} CACHE STRING "${ARGN}")
    set_property(CACHE ${name} PROPERTY STRINGS ${ARGN})
    if(NOT ${name} IN_LIST ARGN)
        message(FATAL_ERROR "${name} = ${${name}}, 须为 ${ARGN} 之一")
    endif()
    set(${name}_VALUES ${ARGN} PARENT_SCOPE)
endfunction()

function(axis_pick name)
    foreach(col ${ARGN})
        set(${name}_${col} "${${name}_${${name}}_${col}}" PARENT_SCOPE)
    endforeach()
    message(STATUS "${name}: ${${name}}")
endfunction()

axis(BUILD_MODE PRODUCTION TSAN DEBUG PROFILE ASSERT)
axis(GUI_BACKEND OpenGL Vulkan)
axis(GPU_BACKEND Stub CUDA)
set(CUDA_ARCH "native" CACHE STRING "GPU 架构算力号, native = 探测本机 GPU")

# 模式表: 五模式同形, 四列
#   OPT  优化级        C / C++ / CUDA
#   CC   调试 / 插桩   C / C++ (nvcc 的 -forward-unknown-to-host-compiler 会把 clang 专属 flag 转给 gcc 宿主)
#   LD   链接
#   DEF  宏            C / C++ / CUDA (NDEBUG 只在 PRODUCTION: 其余模式 .cu 的断言同样生效)
set(BUILD_MODE_TSAN_OPT -O1)
set(BUILD_MODE_TSAN_CC -g -fsanitize=thread -fno-omit-frame-pointer)
set(BUILD_MODE_TSAN_LD -fsanitize=thread)
set(BUILD_MODE_TSAN_DEF TSAN_MODE)

set(BUILD_MODE_DEBUG_OPT -O0)
set(BUILD_MODE_DEBUG_CC -g)
set(BUILD_MODE_DEBUG_LD "")
set(BUILD_MODE_DEBUG_DEF DEBUG_MODE)

set(BUILD_MODE_PROFILE_OPT -O2)
set(BUILD_MODE_PROFILE_CC -g)
set(BUILD_MODE_PROFILE_LD "")
set(BUILD_MODE_PROFILE_DEF PROFILE_MODE TRACY_ENABLE TRACY_NO_SYSTEM_TRACING TRACY_NO_SAMPLING)

set(BUILD_MODE_ASSERT_OPT -O2)
set(BUILD_MODE_ASSERT_CC "")
set(BUILD_MODE_ASSERT_LD "")
set(BUILD_MODE_ASSERT_DEF ASSERT_MODE)

set(BUILD_MODE_PRODUCTION_OPT -O2)
set(BUILD_MODE_PRODUCTION_CC "")
set(BUILD_MODE_PRODUCTION_LD "")
set(BUILD_MODE_PRODUCTION_DEF NDEBUG)

# GUI 后端表: SRC 渲染后端 (shell/gui/backend/Backend.hpp 的实现) / IMPL imgui 后端 (package/imgui/backends/imgui_impl_<IMPL>.cpp) / LINK 图形库; find_package(<取值>)
set(GUI_BACKEND_OpenGL_SRC shell/gui/backend/OpenGL.cpp)
set(GUI_BACKEND_OpenGL_IMPL opengl3)
set(GUI_BACKEND_OpenGL_LINK OpenGL::GL)

set(GUI_BACKEND_Vulkan_SRC shell/gui/backend/Vulkan.cpp)
set(GUI_BACKEND_Vulkan_IMPL vulkan)
set(GUI_BACKEND_Vulkan_LINK Vulkan::Vulkan)

# GPU 后端表: SRC GpuRun.hpp 的实现 / LINK 运行时
set(GPU_BACKEND_Stub_SRC lib/factor/eval/GpuRunStub.cpp)
set(GPU_BACKEND_Stub_LINK "")

set(GPU_BACKEND_CUDA_SRC lib/factor/eval/GpuRun.cu)
set(GPU_BACKEND_CUDA_LINK CUDA::cudart)

# ============================================================================
# CUDA (GPU_BACKEND=CUDA): 先于一切编译参数启用, 模式表对 C / C++ / CUDA 一视同仁
# ============================================================================
# native 须本机有可见 NVIDIA GPU (驱动已装); 探不到 → 本次配置退回 Stub (缓存里的 CUDA 不动, 插卡后重配即恢复).
# 显式给算力号 = 交叉编译, 不探测
if(GPU_BACKEND STREQUAL "CUDA" AND CUDA_ARCH STREQUAL "native")
    execute_process(COMMAND nvidia-smi -L RESULT_VARIABLE CUDA_SMI_RC OUTPUT_VARIABLE CUDA_SMI_OUT ERROR_QUIET)
    if(NOT CUDA_SMI_RC EQUAL 0 OR NOT CUDA_SMI_OUT MATCHES "GPU [0-9]+:")
        message(WARNING "factor: 本机无可见 NVIDIA GPU (nvidia-smi -L 失败), GPU 后端回退 Stub")
        set(GPU_BACKEND Stub)
    endif()
endif()

if(GPU_BACKEND STREQUAL "CUDA")
    # 必须走 nvcc: clang 21 最高只认到 CUDA 12.8, 本机是 13.x (13 删掉了 clang 依赖的
    # texture_fetch_functions.h 等旧头), -x cuda 直接编不过.
    # 宿主侧仍是 clang++ -std=c++23, CUDA 侧是 nvcc+g++ -std=c++20;
    # 两边只通过 GpuRun.hpp 的 POD 接口相见, libstdc++ ABI 相同, 可直接链接.
    # apt 的 cuda-toolkit-* 装到 /usr/local/cuda-<ver>/ 并挂 /usr/local/cuda 软链, 但不进 PATH;
    # 这里显式给上, 省掉每个终端的 export. 先探再 enable: enable_language(CUDA) 只认 PATH,
    # 且找不到 nvcc 时只抛 CMake 内部错.
    find_program(CMAKE_CUDA_COMPILER nvcc PATHS /usr/local/cuda/bin)
    if(NOT CMAKE_CUDA_COMPILER)
        message(FATAL_ERROR "找不到 nvcc: sudo apt install cuda-toolkit-13-0 (NVIDIA apt 源)\n")
    endif()
    set(CMAKE_CUDA_ARCHITECTURES ${CUDA_ARCH})
    enable_language(CUDA)
    set(CMAKE_CUDA_STANDARD 20)
    set(CMAKE_CUDA_STANDARD_REQUIRED ON)
    find_package(CUDAToolkit REQUIRED)
    # CUB 头 (TS/CS Gpu.cuh 的 #include <cub/cub.cuh>): CUDA 13 起从 include/cub/ 挪到
    # include/cccl/cub/, nvcc 自动把 include/cccl 加进搜索路径, 故源码里写法不变.
    # 两种布局都认; 都找不到 = toolkit 装残了 (pip 的 nvidia-* 运行时包不含 CUB), 配置期就炸.
    find_path(CUDA_CUB_DIR cub/cub.cuh
        PATHS ${CUDAToolkit_INCLUDE_DIRS} ${CUDAToolkit_TARGET_DIR}/include
        PATH_SUFFIXES cccl
        NO_DEFAULT_PATH)
    if(NOT CUDA_CUB_DIR)
        message(FATAL_ERROR "缺 cub/cub.cuh: sudo apt install cuda-toolkit-13-0 (NVIDIA apt 源)\n")
    endif()
    message(STATUS "factor: GPU 后端 CUDA (arch=${CUDA_ARCH}, CUDA ${CUDAToolkit_VERSION}, CUB ${CUDA_CUB_DIR}) → op_check + app_main")
else()
    message(STATUS "factor: GPU 后端 Stub (op_check 两方对拍; GUI Operators 页 GPU 列 n/a)")
endif()

axis_pick(BUILD_MODE OPT CC LD DEF)
axis_pick(GUI_BACKEND SRC IMPL LINK)
axis_pick(GPU_BACKEND SRC LINK)
find_package(${GUI_BACKEND} REQUIRED)

# ============================================================================
# 全局编译参数: 只出自模式表 + 下方数学档 / 警告档, 构建类型自带的 flag 一律清空 (含 CUDA 的 -O3 -DNDEBUG)
# ============================================================================
get_property(BUILD_LANGS GLOBAL PROPERTY ENABLED_LANGUAGES)
foreach(lang ${BUILD_LANGS})
    foreach(config RELEASE DEBUG RELWITHDEBINFO MINSIZEREL)
        set(CMAKE_${lang}_FLAGS_${config} "")
    endforeach()
endforeach()

# genex 必须整体加引号, 否则里面的 ; 会先被当成 add_compile_options 的参数分隔符
set(CC_FLAGS ${BUILD_MODE_CC} -march=native -fcolor-diagnostics -fansi-escape-codes -Wno-overriding-option)
add_compile_options(${BUILD_MODE_OPT} "$<$<COMPILE_LANGUAGE:C,CXX>:${CC_FLAGS}>")
add_compile_definitions(${BUILD_MODE_DEF})
# 链接加速: lld (LLVM 自带, 并行) — 增量迭代每轮都要重链, 默认 GNU ld 是常数项瓶颈
add_link_options(${BUILD_MODE_LD} -fuse-ld=lld)

# 第三方头 (zstd / zlib / microtex / tracy / arrow) 随各自目标的 usage requirements 走, 不进全局
include_directories(${SRC_ROOT} ${PKG_ROOT} ${CMAKE_CURRENT_BINARY_DIR}/generated)
# Boost 头在 C++23 下会触发 -Wdeprecated-declarations 等, 用 SYSTEM 抑制第三方头警告.
include_directories(SYSTEM ${PKG_ROOT}/boost)
