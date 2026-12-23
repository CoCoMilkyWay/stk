# ============================================================================
# 特征档 (tier) = 数据源, 一档一套节点表 / 字段表 / 特征库 (C++ 侧档注册见 features/engine/schema/Wiring.hpp TIER_LEVELS):
#   Lob  lob/node/{ts,cs}/<分类>/   Level-2 逐笔 → 订单簿还原 (池轴; features/<pool>/)
#   Bar  bar/node/{ts,cs}/<分类>/   分钟 K (bar1m, 非订单簿还原) + 基本面 (全轴; features/all/)
#   两档共用的节点类放 node/<分类>/ (只许 class, 不许 NODE_ / FIELDS_), 各档节点文件 include 它再各写各的 NODE_ / FIELDS_.
#
# 每档生成物 (build 目录 generated/features/<tier>/), 切开"字段表消费者"与"节点代码消费者"的编译依赖:
#   FieldsGenerated.inc  宏片段 (只有 #define, 文本包含, 无 #pragma once), 不 #include 任何节点头 —— NODE_/FIELDS_/helper 宏
#                        原样抽自节点文件 (逐 token 一致) + <Tier>_NODES(N) + <Tier>_L*_FIELDS(X).
#                        消费者 = features/engine/schema/Tier.hpp (写端布局/指纹, 经 ALL_TIERS / TIER_LEVELS 拼名展开).
#                        只改节点实现体 → 本文件内容不变 (configure_file 不重写) → 消费者不重编.
#   MetaGenerated.hpp    C++ 常量表: 分类表 kFeatureCategoryL1s / L2s + 节点上游依赖 <tier>::node_deps —— 消费者 = features/engine/schema/Meta.cpp (GUI 元数据) / 本档 NodesGenerated.inc (TIER_DAG 节点名表).
#   NodesGenerated.inc   宏片段: 本档全部节点 #include + <Tier>_NODE_PREV_* 声明链 —— 只给本档构图端用 (经本档 Graph.hpp).
#                        一个 TU 只许 include 一档的 NodesGenerated (两档节点文件的 NODE_ 宏同名).
#   两档 FieldsGenerated 同处一个 TU (features/engine/schema/Tier.hpp), 而节点 / 字段 owner 可同名
#   (Fund / Kline / Meta) 且内容不同 —— 所以内联的 NODE_ / FIELDS_ 宏改名加档前缀 (<Tier>_NODE_x / <Tier>_FIELDS_L_1min_x);
#   helper 宏原名内联, 两档同名必须逐字一致 (否则 FATAL_ERROR).
#   节点实例和落盘列直接写在节点文件里 (ts/ 时序节点, cs/ 截面列; 方法在 features/engine/method/):
#     #define NODE_<Name>(N)         N(<Name>, (NodeType), (ctor inputs), compute_trigger, flush_trigger)
#     #define FIELDS_<LVL>_<Owner>(X, CAT1) X(code, CAT1, ...)   LVL ∈ DAG_LEVELS; Owner = 节点名, 或非节点列 (CS/LB/META) 的任意名字
#   依赖 = ctor inputs 里出现的 "<Up>." (Up.out() / Depth.bid_qty ...), 不需要任何 include.
#   此处: glob → 正则抽 NODE_/FIELDS_ → 分层拓扑排序 (同层按发现序 = 路径序) → 套 templates/<文件>.in 生成
#     <Tier>_NODES(N) / <Tier>_NODE_PREV_<Name> (声明链, 让顺序错误变成编译错误) /
#     <Tier>_<LVL>_FIELDS(X) 和 #include 清单.
#   CMAKE_CONFIGURE_DEPENDS 盯住每个文件内容: 改动后下次 build 自动重新 configure.
# ============================================================================
set(DAG_SCAN_ROOT ${SRC_ROOT}/features/engine)
set(DAG_TEMPLATE_ROOT ${CMAKE_CURRENT_SOURCE_DIR}/templates)
# 落盘层名 (与 Levels.hpp 的 FeatureLevel 和 Wiring.hpp 的 TIER_LEVELS 一致)
set(DAG_LEVELS L_sec L_1min L_5min L_15min L_30min L_60min L_1day)
string(REPLACE ";" "|" DAG_LEVEL_RE "${DAG_LEVELS}")

# src 的全部 #define/#undef 行 → out_text (#define 加 #ifndef 守卫: 节点头先 include 时跳过; 整段冠 "// ---- rel ----", 无宏为空)
#                                 + out_names (原名, 发现序; NodesGenerated 先 #undef 再 include 节点头, 免重复定义诊断).
# 分号先换占位符 (CMake 列表分隔符), 逐行还原.
# tier 非空: NODE_ / FIELDS_ 改名加档前缀 (见段首); helper 原名, 跨档同名须逐字一致 (GLOBAL 属性记首见定义)
function(dag_inline_macros src rel tier out_text out_names)
    string(REPLACE ";" "@SEMICOLON@" src_nosemi "${src}")
    string(REGEX MATCHALL "(^|\n)[ \t]*#[ \t]*(define|undef)[ \t][^\n]*" macro_lines "${src_nosemi}")
    set(text "")
    set(names "")
    foreach(macro_line ${macro_lines})
        string(REGEX REPLACE "^\n" "" macro_line "${macro_line}")
        string(REPLACE "@SEMICOLON@" ";" macro_line "${macro_line}")
        if(NOT macro_line MATCHES "#[ \t]*define[ \t]+([A-Za-z0-9_]+)")
            string(APPEND text "${macro_line}\n")
            continue()
        endif()
        set(macro_name ${CMAKE_MATCH_1})
        list(APPEND names ${macro_name})
        if(tier AND macro_name MATCHES "^(NODE|FIELDS)_")
            string(REGEX REPLACE "#([ \t]*)define([ \t]+)(NODE|FIELDS)_" "#\\1define\\2${tier}_\\3_" macro_line "${macro_line}")
            set(macro_name ${tier}_${macro_name})
        elseif(tier)
            get_property(helper_seen GLOBAL PROPERTY DAG_HELPER_${macro_name} SET)
            if(NOT helper_seen)
                set_property(GLOBAL PROPERTY DAG_HELPER_${macro_name} "${macro_line}")
            endif()
            get_property(helper_text GLOBAL PROPERTY DAG_HELPER_${macro_name})
            if(NOT helper_text STREQUAL macro_line)
                message(FATAL_ERROR "helper 宏 ${macro_name} 在两档定义不一致 (${rel}); 两档 FieldsGenerated 同处一个 TU, 同名须逐字一致或改名")
            endif()
        endif()
        string(APPEND text "#ifndef ${macro_name}\n${macro_line}\n#endif\n")
    endforeach()
    if(NOT text STREQUAL "")
        set(text "// ---- ${rel} ----\n${text}\n")
    endif()
    set(${out_text} "${text}" PARENT_SCOPE)
    set(${out_names} "${names}" PARENT_SCOPE)
endfunction()

# 逐项套 prefix / suffix, 以 sep 拼接 (生成文件里的表行 / 初始化列表)
function(dag_join out sep prefix suffix)
    set(items "")
    foreach(item ${ARGN})
        list(APPEND items "${prefix}${item}${suffix}")
    endforeach()
    list(JOIN items "${sep}" joined)
    set(${out} "${joined}" PARENT_SCOPE)
endfunction()

# 读节点头 → 续行拼成一行; 读即登记 CMAKE_CONFIGURE_DEPENDS (内容一改, 下次 build 自动重新 configure)
function(dag_read file out)
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS ${file})
    file(READ ${file} src)
    string(REGEX REPLACE "\\\\\n" " " src "${src}")
    set(${out} "${src}" PARENT_SCOPE)
endfunction()

# node/ 只放两档共用 class: 有 NODE_ / FIELDS_ 宏即配置期报错 (实例必须落在某一档).
# 其 #define/#undef 行 (两档共用的 helper 宏, 如 LABEL_GROUPS) 先内联进每档 FieldsGenerated: 字段表宏可引用它们, 而 FieldsGenerated 不 include 节点头.
# fund/Row.hpp 同此 (三表项真相表 FUND_BS / FUND_PL / FUND_CF: Row 的口与落盘列同一张表展开).
# 不进 NodesGenerated 的 #undef 清单: 共用节点头 #pragma once, 若已被 include 过, 撤掉就再也定义不回来;
# 两处定义同出一源逐字一致, 重复定义合法.
file(GLOB_RECURSE DAG_COMMON_FILES CONFIGURE_DEPENDS ${DAG_SCAN_ROOT}/node/*.hpp)
list(SORT DAG_COMMON_FILES)
list(PREPEND DAG_COMMON_FILES ${DAG_SCAN_ROOT}/fund/Row.hpp)
set(DAG_COMMON_MACROS "")
foreach(common_file ${DAG_COMMON_FILES})
    file(RELATIVE_PATH common_rel ${SRC_ROOT} ${common_file})
    dag_read(${common_file} common_src)
    if(common_src MATCHES "#define (NODE|FIELDS)_")
        message(FATAL_ERROR "node/ 只放两档共用的 class, NODE_ / FIELDS_ 写到 <tier>/node/ 下: ${common_file}")
    endif()
    dag_inline_macros("${common_src}" ${common_rel} "" common_text common_names)
    string(APPEND DAG_COMMON_MACROS "${common_text}")
endforeach()

# 一档三段 (宏, 共享 dag_generate 的函数作用域):
#   dag_scan  节点文件 → 节点 / 依赖 / 字段 / 分类 / 宏
#   dag_sort  节点 → 拓扑序
#   dag_emit  → 三个生成文件 (模板 = templates/<文件>.in)
# 成员判定走标志变量 (O(1)): DAG_DEPS_<名> 已定义 ⇔ <名> 是本档节点; DAG_DONE_<名> 已定义 ⇔ <名> 已排入拓扑序
macro(dag_scan)
    file(GLOB_RECURSE DAG_SCAN_FILES CONFIGURE_DEPENDS
        ${DAG_TIER_ROOT}/ts/*.hpp
        ${DAG_TIER_ROOT}/cs/*.hpp)
    list(SORT DAG_SCAN_FILES)

    set(DAG_NODES "") # 全部节点名 (发现序)
    set(DAG_FIELD_OWNERS "") # 有任一 FIELDS_ 宏的名字 (节点或非节点列; 发现序)
    set(DAG_CATEGORIES "") # ts/<分类> 或 cs/<分类> 的目录名
    set(DAG_CAT2S "") # 字段表中实际出现过的二级分类 token
    set(DAG_INCLUDES "") # 有 NODE_ / FIELDS_ 的节点文件 (src/ 下相对)
    set(DAG_GEN_MACROS "${DAG_COMMON_MACROS}") # 抽取的 #define/#undef 行 (FieldsGenerated 内联)
    set(DAG_MACRO_NAMES "") # 抽取宏名 (NodesGenerated 先 #undef; 不含共用节点头)
    foreach(scan_file ${DAG_SCAN_FILES})
        file(RELATIVE_PATH scan_rel ${SRC_ROOT} ${scan_file})
        file(RELATIVE_PATH scan_op_rel ${DAG_TIER_ROOT} ${scan_file})
        string(REPLACE "/" ";" scan_parts "${scan_op_rel}")
        list(LENGTH scan_parts scan_parts_len)
        if(scan_parts_len LESS 3)
            message(FATAL_ERROR "节点文件必须放在 ${DAG_NS}/node/ts/<分类>/ 或 ${DAG_NS}/node/cs/<分类>/ 下: ${scan_rel}")
        endif()
        list(GET scan_parts 1 scan_cat)
        list(APPEND DAG_CATEGORIES ${scan_cat})
        dag_read(${scan_file} scan_src)
        set(scan_defs "${scan_src}")
        string(REGEX REPLACE "(^|\n) *//[^\n]*" "\n" scan_defs "${scan_defs}")
        string(REGEX MATCHALL "(^|\n) *#define NODE_[A-Za-z0-9_]+\\(" node_defs "${scan_defs}")
        string(REGEX MATCHALL "(^|\n) *#define FIELDS_(${DAG_LEVEL_RE})_[A-Za-z0-9_]+\\(" field_defs "${scan_defs}")
        string(REGEX MATCHALL "X\\([^,\n]+, *CAT1, *[A-Za-z0-9_]+," cat2_uses "${scan_defs}")
        foreach(cat2_use ${cat2_uses})
            string(REGEX REPLACE ".*CAT1, *([A-Za-z0-9_]+),.*" "\\1" cat2 "${cat2_use}")
            list(APPEND DAG_CAT2S ${cat2})
        endforeach()
        if(NOT node_defs AND NOT field_defs)
            continue()
        endif()
        list(APPEND DAG_INCLUDES ${scan_rel})
        dag_inline_macros("${scan_src}" ${scan_rel} ${DAG_TIER} scan_text scan_names)
        string(APPEND DAG_GEN_MACROS "${scan_text}")
        list(APPEND DAG_MACRO_NAMES ${scan_names})
        foreach(node_def ${node_defs})
            string(REGEX REPLACE ".*#define NODE_([A-Za-z0-9_]+)\\(" "\\1" node_name "${node_def}")
            if(DEFINED DAG_DEPS_${node_name})
                message(FATAL_ERROR "NODE_${node_name} 重复定义 (${scan_rel})")
            endif()
            list(APPEND DAG_NODES ${node_name})
            set(DAG_NODEFILE_${node_name} "${scan_rel}")
            # 依赖 = 该行里所有 "<Ident>." (先全收, 排序时只认节点名)
            # 单口引用 Up.out(Up.port) / Up.y[Up.port] 另记成 "Up.port" (GUI 依赖解析按口过滤, 不把上游整节点的字段都算进来);
            # 其余形态 (Up.out() / Up.y / Up.member) = 整节点
            string(REGEX MATCH "(^|\n) *#define NODE_${node_name}\\([^\n]*" node_line "${scan_defs}")
            set(port_ref_re "[A-Za-z_][A-Za-z0-9_]*\\.(out\\( *[A-Za-z_][A-Za-z0-9_]*\\.[A-Za-z0-9_]+ *\\)|y\\[ *[A-Za-z_][A-Za-z0-9_]*\\.[A-Za-z0-9_]+ *\\])")
            string(REGEX MATCHALL "${port_ref_re}" port_refs "${node_line}")
            string(REGEX REPLACE "${port_ref_re}" " " node_rest "${node_line}")
            string(REGEX MATCHALL "[A-Za-z_][A-Za-z0-9_]*\\." node_refs "${node_rest}")
            set(DAG_DEPS_${node_name} "") # 节点名 (拓扑排序用)
            set(DAG_DEPREFS_${node_name} "") # "Up" / "Up.port" (node_deps::kTable 用)
            foreach(ref ${node_refs})
                string(REGEX REPLACE "\\.$" "" ref "${ref}")
                list(APPEND DAG_DEPS_${node_name} ${ref})
                list(APPEND DAG_DEPREFS_${node_name} ${ref})
            endforeach()
            foreach(ref ${port_refs})
                string(REGEX REPLACE "^([A-Za-z_][A-Za-z0-9_]*)\\.(out\\(|y\\[) *[A-Za-z_][A-Za-z0-9_]*\\.([A-Za-z0-9_]+) *.$" "\\1;\\3" up_port "${ref}")
                list(GET up_port 0 up)
                list(GET up_port 1 port)
                list(APPEND DAG_DEPS_${node_name} ${up})
                list(APPEND DAG_DEPREFS_${node_name} "${up}.${port}")
            endforeach()
        endforeach()
        # 每 (层, owner) 记 CAT1 二元组两项: 一级分类 + 节点文件路径 (合成 ("cat","file") 传入, 见 dag_emit)
        foreach(field_def ${field_defs})
            string(REGEX REPLACE ".*#define FIELDS_(${DAG_LEVEL_RE})_([A-Za-z0-9_]+)\\(" "\\1;\\2" lvl_owner "${field_def}")
            list(GET lvl_owner 0 lvl)
            list(GET lvl_owner 1 owner)
            if(DEFINED DAG_FIELDS_${lvl}_${owner})
                message(FATAL_ERROR "FIELDS_${lvl}_${owner} 重复定义 (${scan_rel})")
            endif()
            set(DAG_FIELDS_${lvl}_${owner} "${scan_cat}")
            set(DAG_FILES_${lvl}_${owner} "${scan_rel}")
            list(APPEND DAG_FIELD_OWNERS ${owner})
        endforeach()
    endforeach()
    # 去重保首见序
    foreach(dag_list CATEGORIES CAT2S FIELD_OWNERS MACRO_NAMES)
        list(REMOVE_DUPLICATES DAG_${dag_list})
    endforeach()
endmacro()

# 分层拓扑排序: 每轮按发现序扫一遍剩余节点, 依赖已就位即排入 (同轮后者看得见前者), 一轮无进展即成环.
macro(dag_sort)
    set(DAG_ORDER "")
    set(dag_remaining ${DAG_NODES})
    while(dag_remaining)
        set(dag_pending "")
        foreach(node_name ${dag_remaining})
            set(ready TRUE)
            foreach(dep ${DAG_DEPS_${node_name}})
                if(DEFINED DAG_DEPS_${dep} AND NOT DEFINED DAG_DONE_${dep})
                    set(ready FALSE)
                    break()
                endif()
            endforeach()
            if(ready)
                list(APPEND DAG_ORDER ${node_name})
                set(DAG_DONE_${node_name} TRUE)
            else()
                list(APPEND dag_pending ${node_name})
            endif()
        endforeach()
        if(dag_pending STREQUAL dag_remaining)
            message(FATAL_ERROR "节点依赖成环: ${dag_remaining}")
        endif()
        set(dag_remaining ${dag_pending})
    endwhile()
endmacro()

macro(dag_emit)
    # NodesGenerated 在 include 节点头前先 #undef 全部抽取宏 (FieldsGenerated 可能已定义同名守卫宏),
    # 让节点头内的定义成为现行定义, 两种 include 顺序都无重复定义诊断.
    dag_join(DAG_GEN_UNDEFS "" "#undef " "\n" ${DAG_MACRO_NAMES})
    dag_join(DAG_GEN_INCLUDES "" "#include \"" "\"\n" ${DAG_INCLUDES})
    dag_join(DAG_GEN_NODES "" " \\\n  ${DAG_TIER}_NODE_" "(N)" ${DAG_ORDER})

    set(DAG_GEN_PREV "")
    set(dag_prev DAG_Root)
    foreach(node_name ${DAG_ORDER})
        string(APPEND DAG_GEN_PREV "#define ${DAG_TIER}_NODE_PREV_${node_name} ${dag_prev}\n")
        set(dag_prev DAG_${node_name})
    endforeach()
    set(DAG_LAST ${dag_prev})

    # 节点上游依赖 (仅保留指向真实节点的引用, 过滤掉 tick_data 等源; 去重)
    # 生成 <tier>::node_deps::kTable: {node, deps[], count, file}, 项 = "Up" (整节点) 或 "Up.port" (单口), 供 GUI 特征依赖解析使用;
    # file = 节点所在文件 (src/ 下相对; 节点用时按文件归并). 行序 = 拓扑序 = DAG 节点下标
    set(DAG_GEN_DEP_ARRAYS "")
    set(DAG_GEN_DEP_TABLE "")
    set(dep_idx 0)
    foreach(node_name ${DAG_ORDER})
        set(dep_list "")
        foreach(dep ${DAG_DEPREFS_${node_name}})
            string(REGEX REPLACE "\\..*$" "" dep_node "${dep}")
            if(DEFINED DAG_DEPS_${dep_node})
                list(APPEND dep_list ${dep})
            endif()
        endforeach()
        list(REMOVE_DUPLICATES dep_list)
        list(LENGTH dep_list dep_count)
        dag_join(dep_items ", " "\"" "\"" ${dep_list})
        string(APPEND DAG_GEN_DEP_ARRAYS "  inline constexpr const char* const deps_${dep_idx}[] = {${dep_items}};\n")
        string(APPEND DAG_GEN_DEP_TABLE "  {\"${node_name}\", deps_${dep_idx}, ${dep_count}, \"${DAG_NODEFILE_${node_name}}\"},\n")
        math(EXPR dep_idx "${dep_idx} + 1")
    endforeach()

    # 字段: 先按节点拓扑序, 再非节点列 (按发现序)
    set(dag_field_order ${DAG_ORDER})
    foreach(owner ${DAG_FIELD_OWNERS})
        if(NOT DEFINED DAG_DEPS_${owner})
            list(APPEND dag_field_order ${owner})
        endif()
    endforeach()
    # 层名与 features/engine/schema/Wiring.hpp TIER_LEVELS 一致; 每层一张表 (档没有的层为空表, C++ 侧断言):
    #   <Tier>_<LVL>_FIELDS(X)  CAT1 = ("一级分类", "节点文件") 二元组 (消费者拆 CAT_CAT / CAT_FILE, 见 Wiring.hpp)
    set(DAG_GEN_FIELDS "")
    foreach(lvl ${DAG_LEVELS})
        string(APPEND DAG_GEN_FIELDS "#define ${DAG_TIER}_${lvl}_FIELDS(X)")
        foreach(owner ${dag_field_order})
            if(DEFINED DAG_FIELDS_${lvl}_${owner})
                string(APPEND DAG_GEN_FIELDS " \\\n  ${DAG_TIER}_FIELDS_${lvl}_${owner}(X, (\"${DAG_FIELDS_${lvl}_${owner}}\", \"${DAG_FILES_${lvl}_${owner}}\"))")
            endif()
        endforeach()
        string(APPEND DAG_GEN_FIELDS "\n\n")
    endforeach()

    list(LENGTH DAG_ORDER DAG_N)
    foreach(cats CATEGORIES CAT2S)
        list(SORT DAG_${cats})
        list(LENGTH DAG_${cats} DAG_${cats}_N)
        dag_join(DAG_GEN_${cats} "" "  \"" "\",\n" ${DAG_${cats}})
    endforeach()

    # 内容不变不重写 (消费者不重编)
    foreach(gen FieldsGenerated.inc MetaGenerated.hpp NodesGenerated.inc)
        configure_file(${DAG_TEMPLATE_ROOT}/${gen}.in ${DAG_GEN_DIR}/${gen} @ONLY NEWLINE_STYLE UNIX)
    endforeach()
endmacro()

function(dag_generate DAG_TIER DAG_NS)
    set(DAG_TIER_ROOT ${DAG_SCAN_ROOT}/tier/${DAG_NS}/node)
    set(DAG_GEN_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated/features/${DAG_NS})
    dag_scan()
    dag_sort()
    dag_emit()
endfunction()

dag_generate(Lob lob)
dag_generate(Bar bar)
