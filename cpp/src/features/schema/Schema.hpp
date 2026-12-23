#pragma once

#include "data/orders/Order.hpp"
#include "features/schema/TimeIndex.hpp" // kBinLens / kBinLevels (分钟箱层)
#include <array>
#include <cstdint>

namespace features {

// ============================================================================
// FORMULA NOTATION CONVENTION (公式符号规范)
// ============================================================================
//
// 【索引 (Index)】一个字母只表示一种时间/空间轴, 全表通用:
//   τ = 逐笔事件 (tick, 含成交/委托/撤单)   c = Δ 秒网格格 (Realized)
//   j = 盘口更新 (Book 事件型)              i = 盘口价位 (1..N)
//   t = 分钟                                k = 分钟箱 (L_5min / L_15min / L_30min / L_60min)
//   D = 交易日
//
// 【价格 (Price)】统一大写 P, 语境用上/下标区分, 不用 O/H/L/C 单字母 (O 已归订单流):
//   P_τ / P_c                     逐笔成交价 / 网格格收盘价 (元)
//   P^{open/high/low/close}_t     分钟 OHLC
//   P_{mid} / P^{micro}           中间价 / 量加权中间价
//   P^{up/dn/pre}_D               日频涨停 / 跌停 / 前收
//   VWAP^{s}(A)                   吃 s ∈ {B, A} 侧 A 元的成交均价 (冲击成本 / 标签共用)
//   ε                             价格比较容差 (= kPriceEps, 涨跌停判定共用)
//
// 【深度 (订单簿 Depth)】
//   符号结构:  {P, V}_{i,t}^{M,s}
//   下标:
//     i = 价位 (1,2,...,N)
//     t = 时刻
//   上标:
//     M = 固定 (Maker, 与订单流符号一致)
//     s ∈ {B, A}  (B=Bid 买盘, A=Ask 卖盘)
//   例:  P_{1,t}^{M,B} = t 时刻买一价,  V_{5,t}^{M,A} = t 时刻卖五量
//
// 【订单流 (Order Flow)】
//   符号结构:  O_{时间}^{e,s(,c)[\mathrm{cond}]}
//   下标 (时间聚合, 选一):
//     t            = 时刻 (单个 tick)
//     Δt           = 时间分箱 (bin)
//     W            = 滚动窗口
//     ∑_{τ=t₀}^{t} = 开盘累计
//   上标 (按顺序):
//     e ∈ {T, M, C}         事件类型: T=Taker(主动成交), M=Maker(挂单), C=Cancel(撤单)
//     s ∈ {B, A}            侧向: B=Bid 买盘, A=Ask 卖盘
//     c ∈ {XL, L, Mid, S}   大小单分类
//     [\mathrm{cond}]       条件筛选 (如 CA=连续竞价, fleet=闪单)
//   运算符:
//     |O|  = 取量 (volume)
//     #O   = 取笔数 (count)
//   风格: 分钟内逐笔求和一律 ∑_{τ∈Δt} f(O_τ) (τ 显式); 纯笔数计数用 #O_{Δt} (时间挂 O 下标);
//         条件筛选用 1[·] 乘子, 价格容差写 ε.
//   例:
//     |O_τ^{T,B}|                    = τ 时刻主动买成交量
//     ∑_{τ∈Δt} P_τ|O_τ^{T,B}|        = Δt 内主动买成交额
//     #O_{\Delta t}^{M,A}            = Δt 内卖方挂单笔数
//     |O_τ^{T,B,XL}|                 = τ 时刻特大单主动买成交量
//     ∑_{τ=t₀}^{t}|O_τ^{T,B}|        = 开盘到 t 的累计主动买成交量
//

// ============================================================================
// 特征定义: 节点文件自带节点实例 + 落盘列 (<tier>/node/{ts,cs}/**/*.hpp 末尾), 没有中心表
// ============================================================================
// 时序节点文件 (<tier>/node/ts/<分类>/<Name>.hpp) = 节点类 (class, 纯数学) + 文件末尾两种宏 (CMake 扫描汇总, C++ 里不直接展开):
//   两档都要的节点类: class 放 node/<分类>/<Name>.hpp, 各档文件 include 它后只写本档的 NODE_ / FIELDS_.
//
//   #define NODE_<Name>(N)  N(<Name>, (NodeType), (inputs...), trigger[, flush_trigger])
//     Name     节点名 (DAG 成员名); 同一节点类可有多个实例 (不同模板参数), 目前每个节点类一个节点, 同族列在节点内用口区分
//     NodeType 节点类, 必须加括号 (模板参数里有逗号)
//     inputs   构造参数 (不含输出口), 引用 DAG 成员: tick_data / minute_data / min{5,15,30,60}_data / day_data / fund_panel / global_id_ / date_ /
//              上游节点: 单口 Up.out(), 多口 Up.out(Up.port), 源层数组 Depth.bid_qty 等;
//              盘前即需的日频值直接引 y 槽 Up.y[Up.port] (Fund 的输出口首个分钟 flush 才有值, 见 Fund.hpp).
//              必须字面写在这一行 (CMake 按 "Up." 抽依赖; Up.out(Up.port) / Up.y[Up.port] 记单口, 其余记整节点), 不要藏进 helper 宏
//     触发域   Trigger:: 下的名字. 采样型只写一个 (compute 与 flush 同域);
//              降频型写两个: compute=onTick, flush=onMinute;
//              分钟箱型: on5Min / on15Min / on30Min / on60Min (读 min<n>_data n 分钟 K, 箱末结算); 日型: onClose (读 day_data 整日 K, 收盘结算);
//              盘后型: onSettle (onClose 之后; 日频 PIT 推进到次日盘前, 如 Fund).
//              日型 / 盘后型 = 日频节点: 输出口跨天保留, 盘中下游读到的 = 前一交易日 L_1day 行的值 (当日盘中全程可 act on)
//     依赖     就是 inputs 里出现的 "Up." — 不需要写别的, 也不需要 #include 上游节点
//
// 截面列文件 (<tier>/node/cs/<分类>/<源节点>.hpp) = 只有 FIELDS_ 宏 (方法在 method/Cs.hpp, 契约见 features/schema/Input.hpp); 无 NODE_.
//
//   #define FIELDS_<LVL>_<Name>(X, CAT1)  X(code, CAT1, cat_l2, name_en, name_cn, description, formula, SRC) ...
//     LVL ∈ {L_sec, L_1min, L_5min, L_15min, L_30min, L_60min, L_1day}: 落盘层 (见 FeatureLevel). 可无 (纯中间节点), 可多层. 一行 = 一个落盘列.
//     CAT1 由 CMake 以 ("分类","文件") 二元组传入, 字段行原样转写, 消费者拆 CAT_CAT / CAT_FILE.
//     cat_l2 缺省写 AUTO (dummy): GUI 按预览值域自动探测 (price/flag/rank/ratio_pos/ratio_neg/ratio/raw, 见 TabTable detect_cat2);
//       写别的 token = 人类强行赋值, 覆盖探测 (表格绿字). 不参与落盘指纹, 改了不用重算.
//     同族列 (Flow 的 {amt,vol,n}_{taker,maker,cancel}_{bid,ask}, Book 的 qty_{bid,ask}_{1,5,10,all} …) 在文件内用 helper 宏生成行, ## 拼进名字, 字面串拼进 EN/CN/公式.
//     SRC 这一列的值从哪来 (基建按它生成写回 / 截面展开); 数据类型 / 有效性标志 / 归一化 (GUI 列 TS Tf) 全部由它推出:
//       TS(node, port, Tf)            节点输出口. TS; 任意层可引任意 flush 域的节点 (本层节拍取输出口最新值, 见 FeatureLevel);
//                                     有效性: L_1min / 分钟箱层 / L_1day → ALL (稠密), L_sec: onDepth → DEPTH, 其余 → DATA;
//                                     port 是节点 enum Out 的成员名; Tf 是 ts:: 下的名字 (method/Ts.hpp): 落盘值 = ts::Tf::apply(节点输出口)
//       CS(ns, level, src, Tf, Method)  截面: 源档 ns 源层 level (FeatureLevel 名, 任意层) 的字段 src → cs::Tf::apply → cs::Method::apply.
//                                     源行 = level_asof(源列, 本列, t) (粗层 / 盘后列读已收的上一行, 日内读 L_1day = 前一交易日行; 跨日只许 TS / 元列,
//                                     区间首日无前日 → NaN). CS; 有效性随源层 (L_sec DATA / 其余 ALL); ns = 本档, 或 TIER_SIDES 登记的旁读档
//       LB(port)                      标签回填 (core::Ts 手工写; 只 Bar 档). LB; ALL (全行写; 收益无 NaN, 建仓可成交码 lb_entry_ok, 见 LabelHold).
//                                     port = 标签类 enum Out 成员名 = 列 code
//       META(port)                    基建列 (ts_valid / cs_valid). META; ALL. ts_valid 随各层行写 (core::Ts), cs_valid 盘前整层写满 (core::Cs)
//     一行 = 一个标量列 (列下标 = 落盘存储列).
//     非节点列的 <Name> 是任意名字, 放在写它的地方旁边: META → <tier>/node/ts/meta/Meta.hpp,
//     LB → <tier>/node/ts/Label/*.hpp, CS → <tier>/node/cs/<分类>/<源节点>.hpp (owner 名 Cs<源节点>, 与 TS 节点名区分).
//
// CMake (projects/main/cmake/Features.cmake) 逐档扫描 features/<tier>/node/{ts,cs}/<分类>/**/*.hpp, 按 inputs 引用
// 分层拓扑排序, 生成 build/generated/features/<tier>/ 的宏片段 NodesGenerated.inc / FieldsGenerated.inc: 本档全部 #include + <Tier>_NODES(N) +
// <Tier>_FIELDS_<LVL>_<Owner>(X, CAT1) (每文件每落盘层一张) + <Tier>_<LVL>_FIELDS(X) (各层拼接表). 基建 ({lob,bar}/{Core,Graph}.hpp / core/* /
// store::Store / Feature.hpp GUI 元数据) 全部由这几张表展开, 不需要手改. 改动后下次 build 自动重新 configure.
//
// 加特征 = 改 (或新建) 一个节点文件. 删特征 = 删几行 / 删文件. 其他地方不动.
// 顺序保证: DAG 按拓扑序声明成一条链, 节点只看得到排在自己前面的节点 → 引用了排后面的节点 = 编译错误.
// 各触发域执行顺序: 盘前 = 日内节点 reset / 日频节点 carry (按行序); 一个 tick 内 onTaker|onMaker|onCancel → onTick → onDepth; 分钟边界 → onMinute;
// 分钟箱末分钟 (onMinute 之后) → on5Min → on15Min → on30Min → on60Min → (末分钟) onClose → onSettle (细层先结算, 粗层节点可读细层节点当行值).
// 字段表改动会改变落盘布局: 文件头带表指纹, 读旧文件即断言失败, 需重算.
// 标签 (Bar LabelBar 收益) 回填别的时间行, 不走节点表, 在 bar/core/Graph.hpp 手工声明 (TIER_DAG); Lob 档不落标签 (lob/core/Graph.hpp: core::NoLabel).
//
// CAT1 二元组拆解 (字段行第二参 ("分类","文件"), 所有消费者共用):
#define CAT_CAT(cat, file) cat
#define CAT_FILE(cat, file) file

// ============================================================================
// 字段元数据枚举 (X-macro: 一处定义 → enum + to_str(en/cn) + 全值表)
// ============================================================================
// 值 = 落盘/GUI 稳定编号, 不要改已有值; 加新项追加即可.

struct EnumStr {
  const char *en;
  const char *cn;
};

#define ENUM_ENTRY(name, value, cn) name = value,
#define ENUM_CASE(name, value, cn) \
  case decltype(t)::name:          \
    return {#name, cn};
#define ENUM_VALUE(name, value, cn) E_t::name,
#define DEFINE_ENUM(E, LIST)                   \
  enum class E : uint8_t { LIST(ENUM_ENTRY) }; \
  inline constexpr EnumStr to_str(E t) {       \
    switch (t) { LIST(ENUM_CASE) }             \
    return {"?", "未知"};                      \
  }                                            \
  inline constexpr auto k##E##s = [] {         \
    using E_t = E;                             \
    return std::array{LIST(ENUM_VALUE)};       \
  }();

// 数据类型 (由字段表 SRC 列推出, 见下 SRC_KIND_*)
#define FEATURE_DATA_TYPES(X) \
  X(TS, 0, "时序")            \
  X(CS, 1, "截面")            \
  X(LB, 2, "标签")            \
  X(META, 3, "元数据")

DEFINE_ENUM(FeatureDataType, FEATURE_DATA_TYPES)

#undef DEFINE_ENUM
#undef ENUM_VALUE
#undef ENUM_CASE
#undef ENUM_ENTRY

// data::orders::ValidType 定义在 data/orders/Order.hpp, 只补 to_str
inline constexpr EnumStr to_str(data::orders::ValidType t) {
  switch (t) {
  case data::orders::kValidAll:
    return {"ALL", "全部"};
  case data::orders::kValidData:
    return {"DATA", "数据"};
  case data::orders::kValidDepth:
    return {"DEPTH", "深度"};
  }
  return {"?", "未知"};
}

// ----------------------------------------------------------------------------
// NODE_ 行触发域: N(name, type, args, trigger[, flush]) → 消费者用 NODE_COMPUTE(__VA_ARGS__) / NODE_FLUSH(__VA_ARGS__)
// ----------------------------------------------------------------------------
// ----------------------------------------------------------------------------
// TRIGGER: 节点 compute()/flush() 的采样域. 每个节点在节点文件末尾的 NODE_ 宏里
// 声明 (compute 触发, flush 触发), 档的 DAG (lob/core/Graph.hpp / bar/core/Graph.hpp) 按 CMake 汇总的 NODES 表展开成直线调度代码.
// ----------------------------------------------------------------------------
enum class Trigger : uint8_t {
  onTaker,  // 成交单
  onMaker,  // 挂单
  onCancel, // 撤单
  onTick,   // 每笔订单 (增/删/改/成交)
  onDepth,  // 盘口更新 (depth_updated)
  onMinute, // 分钟边界 (L_1min 每分钟一次, 含无成交分钟: 降频型节点对空分钟按自身约定归零 / 延续, 不产 NaN)
  on5Min,   // n 分钟箱末 (L_<n>min 每箱一次, 箱末分钟 onMinute 之后, 细箱先于粗箱; 含无成交箱, 同 onMinute 约定)
  on15Min,
  on30Min,
  on60Min,
  onClose,  // 收盘 (L_1day 一日一次, 末分钟 on60Min 之后; 整日箱, 含无成交日, 同 onMinute 约定)
  onSettle, // 盘后 (onClose 之后, L_1day 行写之前): 日频 PIT 推进到次日盘前 (Fund); 本域节点读到的是本日收盘全部节点值
};
// onMinute .. onClose = 层 L_1min .. L_1day 的收行节拍 (同序连续, 见 features/schema/Schema.hpp beat_of)
// 日频节点 = flush 域 onClose / onSettle: 输出口跨天保留 (不 reset), 盘中下游读到的 = 前一交易日 L_1day 行的值
inline constexpr bool is_day_trigger(Trigger t) { return t == Trigger::onClose || t == Trigger::onSettle; }

#define NODE_COMPUTE(ct, ...) Trigger::ct
#define NODE_FLUSH(ct, ...) NODE_FLUSH_I(__VA_ARGS__ __VA_OPT__(, ) ct)
#define NODE_FLUSH_I(ft, ...) Trigger::ft

// 层注册表 (唯一事实源): X(LVL, unit, token) —— 层名 = FeatureLevel 枚举名 = 字段表 / CS / 文件层标; 层号细 → 粗.
//   L_sec 秒: 事件秒才有行 (稀疏)    L_1min 分钟: 每分钟边界一行 (稠密)
//   L_5min / L_15min / L_30min / L_60min 分钟箱: 每箱末一行 (稠密, 箱长 = kBinLens, 箱见 TimeIndex.hpp)
//   L_1day 日: 收盘一行
#define ALL_LEVELS(X, ...)                              \
  X(L_sec, "s", "1s" __VA_OPT__(, ) __VA_ARGS__)        \
  X(L_1min, "min", "1m" __VA_OPT__(, ) __VA_ARGS__)     \
  X(L_5min, "5min", "5m" __VA_OPT__(, ) __VA_ARGS__)    \
  X(L_15min, "15min", "15m" __VA_OPT__(, ) __VA_ARGS__) \
  X(L_30min, "30min", "30m" __VA_OPT__(, ) __VA_ARGS__) \
  X(L_60min, "60min", "60m" __VA_OPT__(, ) __VA_ARGS__) \
  X(L_1day, "d", "1d" __VA_OPT__(, ) __VA_ARGS__)

// 落盘层 (语义层号, 全档同一套; 档可以缺层; 层号 细 → 粗). 枚举名 = 层名 = 字段表层标 (FIELDS_<LVL>_ / CS(ns, <LVL>, ...)) = 日文件名
// 行由 worker 在本层节拍写 (core::Ts / core::Cs), 值 = 被引节点输出口的最新值 (Node::out = 节点 y), 与节点 flush 域无关:
//   高频行引低频节点 = 最近一次低频值 (日频节点 → 分钟行读到前一交易日 L_1day 行的值; on30Min 节点 → 分钟行读到上一箱值);
//   低频行引高频节点 = 节拍时刻 (箱末 / 收盘) 的值.
//   节点间只经输出口传值, 对齐由输出口天然完成, DAG 里不写对齐; 张量只经 worker 预设接口 (store::Store) 读写, 节点不碰.
#define LEVEL_ENUM_ONE(name, unit, token) name,
enum FeatureLevel : size_t { ALL_LEVELS(LEVEL_ENUM_ONE) };
#undef LEVEL_ENUM_ONE
// 分钟箱层: 层号连续, 第 i 个箱层 (L_5min + i) 的箱长 = kBinLens[i]
inline constexpr bool is_bin_level(size_t level) { return level >= L_5min && level < L_5min + kBinLevels; }
static_assert(L_5min + kBinLevels == L_1day && kBinLens[0] == 5 && kBinLens[1] == 15 && kBinLens[2] == 30 && kBinLens[3] == 60,
              "分钟箱层号须与 kBinLens 同序连续");
// 层 level (L_1min .. L_1day) 的收行节拍: 该层行收行时跑的触发域 (onMinute / on<n>Min / onClose)
constexpr Trigger beat_of(size_t level) { return static_cast<Trigger>(static_cast<size_t>(Trigger::onMinute) + level - L_1min); }
static_assert(beat_of(L_1min) == Trigger::onMinute && beat_of(L_5min) == Trigger::on5Min && beat_of(L_60min) == Trigger::on60Min &&
                  beat_of(L_1day) == Trigger::onClose,
              "触发域 onMinute .. onClose 须与层 L_1min .. L_1day 同序连续");

// 层 (+ 节点 flush 域) → TS 列的有效性标志 (不逐列写)
//   L_1min / 分钟箱层 / L_1day 稠密: 每个节拍都写行 (无成交分钟各节点归零 / 延续, 见 Sample / lob::Core) → ALL, 不受 ts_valid 门控;
//   L_sec 事件稀疏: 只有事件秒有行 → DATA / DEPTH (onDepth 节点) 按 ts_valid 门控
constexpr data::orders::ValidType valid_of(size_t level, Trigger flush) {
  return level != L_sec ? data::orders::kValidAll : flush == Trigger::onDepth ? data::orders::kValidDepth
                                                                              : data::orders::kValidData;
}

// ----------------------------------------------------------------------------
// SRC 列解析 (字段表消费者共用)
//   SRC_KIND_##src      → FeatureDataType
//   SRC_VALID_##src     → data::orders::ValidType (TS 看本层 + 节点 flush 域: 需要 kLevel 与 node_flush::<node>, 见 features/schema/Tier.hpp)
//   SRC_TS_TF_##src     → ts::TfId:: (TS 行取 Tf, 其余 None; 消费者需 include method/Ts.hpp)
//   SRC_CS_TF_##src / SRC_CS_METHOD_##src → cs::TfId:: / cs::MethodId:: (CS 行取, 其余 None; 消费者需 include method/Cs.hpp)
//   SRC_DISPATCH(P, code, src) → P_TS(code, node, port, Tf) / P_CS(code, ns, level, s, Tf, Method) /
//                                P_LB(code, port) / P_META(code, port)   (消费者按来源各定义一组 P_*)
// ----------------------------------------------------------------------------
#define SRC_KIND_TS(...) FeatureDataType::TS
#define SRC_KIND_CS(...) FeatureDataType::CS
#define SRC_KIND_LB(port) FeatureDataType::LB
#define SRC_KIND_META(port) FeatureDataType::META

#define SRC_VALID_TS(node, port, tf) valid_of(kLevel, node_flush::node)
#define SRC_VALID_CS(ns, l, ...) (l == L_sec ? data::orders::kValidData : data::orders::kValidAll) // 截面随源层: L_1min / 分钟箱层 / L_1day 稠密 (门控本就只看 cs_valid)
#define SRC_VALID_LB(port) data::orders::kValidAll                                                 // 标签全行写 (缺口用可成交时刻顶上, 见 LabelHold), 与 L_1min 特征同稠密
#define SRC_VALID_META(port) data::orders::kValidAll

#define SRC_TS_TF_TS(node, port, tf) ts::TfId::tf
#define SRC_TS_TF_CS(...) ts::TfId::None
#define SRC_TS_TF_LB(port) ts::TfId::None
#define SRC_TS_TF_META(port) ts::TfId::None

#define SRC_CS_TF_TS(...) cs::TfId::None
#define SRC_CS_TF_CS(ns, l, s, tf, m) cs::TfId::tf
#define SRC_CS_TF_LB(port) cs::TfId::None
#define SRC_CS_TF_META(port) cs::TfId::None

#define SRC_CS_METHOD_TS(...) cs::MethodId::None
#define SRC_CS_METHOD_CS(ns, l, s, tf, m) cs::MethodId::m
#define SRC_CS_METHOD_LB(port) cs::MethodId::None
#define SRC_CS_METHOD_META(port) cs::MethodId::None

#define SRC_ARGS_TS(node, port, tf) TS, node, port, tf
#define SRC_ARGS_CS(ns, l, s, tf, m) CS, ns, l, s, tf, m
#define SRC_ARGS_LB(port) LB, port
#define SRC_ARGS_META(port) META, port
#define SRC_DISPATCH(prefix, code, src) SRC_DISPATCH_I(prefix, code, SRC_ARGS_##src)
#define SRC_DISPATCH_I(prefix, code, ...) SRC_DISPATCH_II(prefix, code, __VA_ARGS__)
#define SRC_DISPATCH_II(prefix, code, kind, ...) prefix##_##kind(code __VA_OPT__(, ) __VA_ARGS__)

// ----------------------------------------------------------------------------
// 特征档 (tier) = 数据源. 一档一套节点表 / 字段表 / 特征库:
//   Lob  lob/node/   L2 逐笔 → 订单簿还原 (K 线亦由逐笔重采样); 池内算, 池在 features/<pool>/
//   Bar  bar/node/   分钟 K (bar1m, 非订单簿还原) + 基本面; 全市场算, 池在 features/all/ (池名单也由它产出)
//   两档 TS / CS 列名全局唯一 (features/schema/Meta.cpp 断言; 因子层按名拼接), META 元列 / LB 标签列各档同名同语义.
//   档间只许截面旁读 (TIER_SIDES): 时序是资产内纯函数, 不跨档; 同一列只在一档算 (Lob 要基本面就旁读 Bar, 不重算).
//
// 档注册: X(Tier, ns) —— Tier = CMake 生成宏前缀 / TierId 枚举名, ns = C++ 命名空间
#define ALL_TIERS(X) \
  X(Lob, lob)        \
  X(Bar, bar)

// 落盘层注册 (档 × 层, 一格一行): X(Tier, ns, LVL); 层号 = 语义层号 (FeatureLevel), 宏名 / 层名 / 行数由层号定 (ALL_LEVELS / level_rows)
//   L_sec    秒频 (T = kLSecRows). 预留层: 目前只有 ts_valid / cs_valid 两列, 是"暂时", 不是"无用" ——
//         秒频算力贵 (每笔触发, 每列行数是 L_1min 的 60 倍), 进 L_sec 的特征要精挑细选后才加.
//         不要删 Lob 的 L_sec, 不要把层系统退化成只有 L_1min, 也不要因 L_sec 暂无特征就删它的写 / CS 节拍 / 落盘 / 读路径.
//   L_1min    分钟频 (T = kL1minRows)
//   L_5min / L_15min / L_30min / L_60min  分钟箱频 (T = bin_rows(n)): 箱末行 (core::Ts::close_row 写, 箱划分见 TimeIndex.hpp);
//            on5Min / on15Min / on30Min / on60Min 节点的原生层
//   L_1day    日频 (T = kL1dayRows): 收盘行 (= 整日箱, core::Ts::close_row 末分钟写, onSettle 之后); onClose / onSettle 节点的原生层.
//            行 D = D 日收盘后至 D+1 开盘前可知的值, D+1 盘中全程可 act on (高频读它即读前一交易日行).
//            onSettle 节点的列 (+ 同层继承它的 CS) 是盘后列 (FieldInfo::settle): 含收盘后信息 (次日盘前态), 本层盘中网格
//            (读端日层 / 非盘后截面) 也读前一交易日行 (= 当日适用), 不必手工 TsDelayRoll; onClose 节点的列本层读当日行
//            本身是日频的数据 (基本面 / 状态 / 池) 放这里, 不在分钟层逐分钟复写
//   每层每天一个日文件, 内带列目录, 按列选读 (见 store/file/Day.hpp; 列是否沿 T 轴 XOR 差分由写端逐列按数据定)
#define TIER_LEVELS(X) \
  X(Lob, lob, L_sec)   \
  X(Lob, lob, L_1min)  \
  X(Bar, bar, L_1min)  \
  X(Bar, bar, L_5min)  \
  X(Bar, bar, L_15min) \
  X(Bar, bar, L_30min) \
  X(Bar, bar, L_60min) \
  X(Bar, bar, L_1day)

// 档间旁读: X(ns, side) —— ns 档的截面行可读 side 档任意层的列 (CS(side, level, src, ...) / NeutralRank 上下文);
// 跨档跨层读一律 level_asof 投影 (读端 Source 同一份); side 档当日缺池 → 断言 (不等它, 不替它算)
#define TIER_SIDES(X) X(lob, bar)

} // namespace features
