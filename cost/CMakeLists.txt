cmake_minimum_required(VERSION 3.25)
project(cost LANGUAGES CXX)

# 成本模型实验: 盘口采样器 cost_sample (sample/), 订单簿还原与逐笔帧解码取自 cpp/ (仓库同名文件的独立拷贝)
#   cmake -S cost -B cost/build -G Ninja -DCMAKE_CXX_COMPILER=clang++ && cmake --build cost/build
#   断言常开 (不定义 NDEBUG); 不开 fast-math (样本里 NaN = 缺)
set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
foreach(config RELEASE DEBUG RELWITHDEBINFO MINSIZEREL)
    set(CMAKE_CXX_FLAGS_${config} "")
endforeach()
add_compile_options(-O2 -g -march=native)

find_path(ZSTD_INCLUDE zstd.h REQUIRED)
find_library(ZSTD_LIB zstd REQUIRED)
find_package(Threads REQUIRED)

add_executable(cost_sample sample/main.cpp cpp/orders/OrderFrame.cpp)
target_include_directories(cost_sample PRIVATE cpp sample ${ZSTD_INCLUDE})
target_link_libraries(cost_sample PRIVATE ${ZSTD_LIB} Threads::Threads)
set_target_properties(cost_sample PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR})
