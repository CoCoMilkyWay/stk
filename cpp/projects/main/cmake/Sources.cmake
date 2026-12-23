# 断言 ARGN 各表两两不交, 且并集 = ${all}; 成员判定走标志变量 (O(1)): in_all_<文件> / in_part_<文件> = 所在表
function(assert_partition what all)
    foreach(file ${${all}})
        set(in_all_${file} TRUE)
    endforeach()
    foreach(part ${ARGN})
        foreach(file ${${part}})
            if(NOT DEFINED in_all_${file})
                message(FATAL_ERROR "${what}: ${part} 里的 ${file} 不存在")
            endif()
            if(DEFINED in_part_${file})
                message(FATAL_ERROR "${what}: ${file} 重复归类 (${in_part_${file}} / ${part})")
            endif()
            set(in_part_${file} ${part})
        endforeach()
    endforeach()
    foreach(file ${${all}})
        if(NOT DEFINED in_part_${file})
            message(FATAL_ERROR "${what}: ${file} 未归类, 须归入 ${ARGN} 之一")
        endif()
    endforeach()
endfunction()

# ============================================================================
# 源表: src/ 全量按目标分区 (配置期断言不重不漏)
#   SRC_OP_CHECK            因子算子对拍 CLI
#   SRC_FACTOR_CORE         并行执行与因子表达式 (op_check / app 共用)
#   SRC_MAIN                GUI 主程序入口
#   SRC_SHIM                shim 独立程序 (live/engine/client/tdx/shim/: 通达信客户端的命令转发 / 探内存 / 录制 / 虚表追踪 / 在线用例)
#   <轴>_<取值>_SRC          GUI_BACKEND / GPU_BACKEND 每个取值一份, 当前取值入链
#   SRC_APP                 其余全部 → app (OBJECT, app_main 与 shim 共用, 只编一次)
# 任一层 win32/ 目录 = 注入目标进程的 Windows 源 (客户端适配运行时交叉编译), 不入本机构建
# ============================================================================
file(GLOB_RECURSE SRC_ALL CONFIGURE_DEPENDS RELATIVE ${SRC_ROOT}
    ${SRC_ROOT}/*.cpp
    ${SRC_ROOT}/*.c
    ${SRC_ROOT}/*.cu)
list(FILTER SRC_ALL EXCLUDE REGEX "(^|/)win32/")

set(SRC_OP_CHECK lib/factor/check/Main.cpp)
set(SRC_FACTOR_CORE
    lib/base/text/Str.cpp
    lib/base/thread/Exec.cpp
    lib/rule/Amount.cpp
    lib/rule/Label.cpp
    lib/factor/contract/Scalar.cpp
    lib/factor/expr/Dag.cpp
    lib/factor/expr/Expr.cpp
    lib/factor/expr/Format.cpp
    lib/factor/expr/Parse.cpp
    lib/factor/stat/model/Lines.cpp
    lib/factor/stat/model/Mode.cpp
    lib/factor/stat/reduce/Fold.cpp
    lib/factor/stat/score/Summary.cpp
)
set(SRC_MAIN Main.cpp)
set(SRC_SHIM ${SRC_ALL})
list(FILTER SRC_SHIM INCLUDE REGEX "^live/engine/client/tdx/shim/")
set(SRC_APP ${SRC_ALL})
set(SRC_PARTS SRC_APP SRC_FACTOR_CORE SRC_OP_CHECK SRC_MAIN SRC_SHIM)
list(REMOVE_ITEM SRC_APP ${SRC_FACTOR_CORE} ${SRC_OP_CHECK} ${SRC_MAIN} ${SRC_SHIM})
foreach(axis GUI_BACKEND GPU_BACKEND)
    foreach(value ${${axis}_VALUES})
        list(REMOVE_ITEM SRC_APP ${${axis}_${value}_SRC})
        list(APPEND SRC_PARTS ${axis}_${value}_SRC)
    endforeach()
endforeach()
assert_partition(源表 SRC_ALL ${SRC_PARTS})
