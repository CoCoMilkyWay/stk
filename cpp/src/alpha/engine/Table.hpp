// Table — 因子层公共类型 (各服务与装载层共用):
//   因子层 FactorLevel (FactorLevelId / PerFactorLevel) + 持有期开关仓描述 HoldPts ↔ 网格层 / 因子子目录 / K 线列;
//   字段表视图 FeatureTable (X 叶 ↔ Y 门控 / 标签 / 成本 + K 线 / 复权 / 估值七叶; 每进程代按层建一次 table_of, 全仓共享) ⇄ 提频表 lift_of (live 档);
//   作用域 FactorScope (+ 年数上限 year_cap) + 请求 Request<Spec> / FactorRef (+ 择时口径 timed); 评估结果 EvalStat + AlphaDist.
#pragma once

#include "alpha/cost/Model.hpp"
#include "data/orders/Order.hpp" // data::orders::ValidType
#include "disk/Disk.hpp"
#include "factor/expr/Expr.hpp"
#include "factor/stat/Book.hpp" // TurnFlow (账集流水)
#include "factor/stat/Contract.hpp"
#include "factor/stat/Fold.hpp"          // HoldStat
#include "factor/stat/Roll.hpp"          // Roll (因子表 score)
#include "features/schema/Feature.hpp"   // Feature
#include "features/store/Lib.hpp"        // store::Lib (请求的库清单)
#include "features/store/Request.hpp"    // store::Request / read_plan
#include "math/distribution/PdfSnap.hpp" // AggPdf

#include <array>
#include <cassert>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace alpha::engine {

// 表的一行 (算子 / 因子) 在本轮里的进度
enum class RowState : uint8_t { Pending,
                                Running,
                                Done };

// ---- 因子层 (唯一真相 FACTOR_LEVELS: 加层只加一行) ↔ 网格层 / 因子子目录 / K 线列 ----
//   因子层 = 网格 (行 / d 的单位) = 所用特征的最细层; 因子基只按层分 (output/alpha/factors/<层>/, 各池共享), 权重按池 × 层 (output/alpha/weights/<池>/<层>/; 任何池都能用任何层).
//   标签库 (门控 ts / cs_valid + 标签 + K 线, 恒取网格层本层列, 同行) = 因子池的 Bar 库 (label_lib); 截面 = 该库 cs_valid
//   (all: 当日活跃; 子池: 当日成员 = all Bar 库选股表在 D 之前调仓行选出的).
//   特征叶写全名 档.层.列 (kLevelToken): bar.* / lob.* = 因子池的 Bar / Lob 库; 叶可来自任意不细于网格的层 (level_asof 投影).
//   成本: 各层都有全部金额段; 冲击平面 = 成本模型 (alpha/cost/Model.hpp) 逐格现算, 输入 = 标签库 (Bar) 的前一交易日 L_1day 列 ⇄ L_1min 列按本层行 as-of
//   评估期 = 标签库 + 所用库 落盘日的交集的最近 N 年 (FactorScope::years; 不看 config 区间)
//   层间的差别全在表里 (网格层 / 名; K 线列名式随网格层 kline_code); 层几何 Geo 由网格层定 (行数 = level_valid_rows, 行末分钟与 level_end_sec 对账),
//   服务 / 装载 / UI 不按层分支
//   live 档 (FactorLevel::live, 末行; 层条居首) = 提频档: 网格 L_1min, 无因子基 / 权重目录; 其行 = 可提频且搜全的层里过线的权重 (File.hpp scan_levels), 各在其因子层的提频表上逐分钟评 (见下【提频】)
// 档 → 库 (因子池 pool 下): 各档列在 pool 的该档库 (lib_id). 叶 / 门控 / 标签 / 成本 / K 线 / 日频原料同一条
inline features::LibId label_lib(features::PoolId pool) { return features::lib_id(pool, features::TierId::Bar); } // 标签库 = 因子池的 Bar 库
// 因子层下标 (kFactorLevels, 细 → 粗, live 档末位; 与 PoolId / TierId 对仗)
using FactorLevelId = uint8_t;
struct FactorLevel {
  FactorLevelId id = 0;
  size_t level = 0;                                                 // 网格层 (FeatureLevel)
  const char *name = "";                                            // 子目录名 / UI 名
  bool live = false;                                                // live 档 (提频档)
  int seg = 0;                                                      // 每日行数 (= level_valid_rows(level) = Geo::S)
  constexpr factor::Geo geo() const { return factor::geo_of(seg); } // 层几何 (factor/Contract.hpp【层几何】)
};
#define FACTOR_LEVELS(X)               \
  X(features::L_1min, "min", false)    \
  X(features::L_5min, "5min", false)   \
  X(features::L_15min, "15min", false) \
  X(features::L_30min, "30min", false) \
  X(features::L_60min, "60min", false) \
  X(features::L_1day, "day", false)    \
  X(features::L_1min, "live", true)
#define FACTOR_LEVEL_ROW(level, name, live) FactorLevel{0, level, name, live, static_cast<int>(features::level_valid_rows(level))},
inline constexpr auto kFactorLevels = [] {
  std::array a{FACTOR_LEVELS(FACTOR_LEVEL_ROW)};
  for (size_t i = 0; i < a.size(); ++i)
    a[i].id = static_cast<FactorLevelId>(i);
  return a;
}();
#undef FACTOR_LEVEL_ROW
inline constexpr size_t kFactorLevelCount = kFactorLevels.size();
inline constexpr const FactorLevel &factor_level(FactorLevelId lv) {
  assert(lv < kFactorLevelCount);
  return kFactorLevels[lv];
}
// 网格层 level 的因子层 (live 档不算; 不在表里 → assert)
inline constexpr FactorLevelId factor_level_of(size_t level) {
  for (const FactorLevel &l : kFactorLevels)
    if (l.level == level && !l.live)
      return l.id;
  assert(false && "网格层不是因子层");
  return 0;
}
inline constexpr FactorLevelId kLiveLevel = static_cast<FactorLevelId>(kFactorLevelCount - 1);
static_assert(kFactorLevels[kLiveLevel].live && kFactorLevels[kLiveLevel].level == features::L_1min, "live 档 = 末行, 网格 L_1min");

// ---- 【提频】层 lv 的因子在 live 档网格 (L_1min) 上逐分钟评 = 相位交错的 step 套 lv 网格 (一个因子行占 step 个网格行, step = 网格每日行数 / lv 每日行数) ----
//   算子: TS (SELF) 节点在相位交错的视图上跑 (factor/expr/Dag.hpp step: 每列一个相位一只资产 = 一套 lv 网格, 窗 / 滞后 / 段内位置按 lv 行); CS 节点照网格行 (同一分钟的截面)
//   叶 (load_x): 网格行 t 收末一根 lv 行 (行末 = 网格行末 t, 窗 (t − step, t], 块首截断) —
//     lv 本层的 K 线 / 量额叶 (kLifts, 按本层式化名 kline_code 认; 后复权价再 × 复权比) = 网格层 K 线在窗上的聚合 (有成交分钟的首开 / 极值, 末收, 量额和, 额 / 量);
//     lv 本层其余盘中叶 = 已收的末一根 lv 行 (持有前值); 更粗层 / 盘后列 = as-of 投影 (与 lv 网格同一投影)
//     ⇒ t 恰是 lv 行末时全部叶取该 lv 行的原值: 因子值与原层逐位重合, 其间 = 滑窗插值; 门控 / 标签 / 成本 = 网格层的 (逐分钟建仓)
//   可提频: lv 的行等长 (N · S = 一日分钟数: min / 15min / day; 分钟箱层开盘箱 15 分钟不等长) ∧ 无 ROLL × ALL 算子 (N 元回归: 窗 = 网格行的标签) ∧ 持有期在网格层
inline constexpr bool liftable(FactorLevelId lv) {
  const FactorLevel &l = factor_level(lv);
  return !l.live && l.geo().N * l.geo().S == factor::kSegMax;
}
enum class Agg : uint8_t { None,
                           First,  // 有成交分钟的首开 (无成交 = 末收)
                           High,   // 有成交分钟的最高 (同上)
                           Low,    // 有成交分钟的最低 (同上)
                           Last,   // 末收
                           Volume, // 量和
                           Amount, // 额和
                           Vwap }; // 额和 / 量和 (无成交 = 末收)
struct LiftRule {
  const char *f; // 列名主干 (本层式化名 kline_code(层, f))
  Agg agg;
  bool adj; // 后复权价: 聚合后 × 复权比
};
inline constexpr LiftRule kLifts[] = {{"open", Agg::First, false}, {"high", Agg::High, false}, {"low", Agg::Low, false}, {"close", Agg::Last, false}, {"volume", Agg::Volume, false}, {"amount", Agg::Amount, false}, {"vwap", Agg::Vwap, false}, {"open_adj", Agg::First, true}, {"high_adj", Agg::High, true}, {"low_adj", Agg::Low, true}, {"close_adj", Agg::Last, true}, {"vwap_adj", Agg::Vwap, true}};
FactorLevelId factor_level_of(std::string_view name); // name (FactorLevel::name) 不在表里 → assert
// 按因子层下标的数组 (与 PerTier / PerLib 对仗)
template <class X>
struct PerFactorLevel {
  std::array<X, kFactorLevelCount> v{};
  constexpr X &operator[](FactorLevelId l) { return v[l]; }
  constexpr const X &operator[](FactorLevelId l) const { return v[l]; }
};
// 叶名里的层段 (档.层.列 的中段) = kLevelToken (features/schema/Levels.hpp, ALL_LEVELS 表), 下标 = FeatureLevel
// 持有期在因子层 lv 上的开 / 清仓 = rule/Label.hpp【协议表 1】的一行: 各一个 时点 @ 价 (UI 凡显示开关仓处同一份; 由层表 + Geo 推, 不按层分支)
struct HoldPoint {
  std::string at, price;
};
struct HoldPts {
  HoldPoint open, close;
};
HoldPts hold_pts(rule::HoldId hold, FactorLevelId lv);
std::string hold_desc(rule::HoldId hold, FactorLevelId lv); // "开仓: C(层) @ 价, 清仓: 点 @ 价"
std::vector<std::string> row_clocks(FactorLevelId lv);      // [seg] 各行的行末时刻 HH:MM (日层 = 15:00)
// 因子目录 = 两层: 因子基 <名>.json (file 节点: 模板 / 名字 / 收益口径) × 本池权重 <名>.json (weight 节点, 同名: 搜出的权重 / 搜索结局 / 评估派生)
//   + 各自的 Search 日志 <名>.log (log 节点, 同键, 在 run/ 下同构位置). 键定到 (池, 层); 基的路径不含池段 = 各池共享.
//   正式 = 基 output/alpha/factors/<层>/ (全局) × 权重 output/alpha/weights/<池>/<层>/; Agent 候选 = 会话作用域的 factors/ × weights/ (agent/app/lab/Desk.cpp)
struct FactorDir {
  disk::Node file = disk::FactorFile, weight = disk::WeightFile, log = disk::RunSearchLog;
  disk::Key key;
  disk::Key of(std::string_view name) const; // 文件名 (含 .json) → 该文件的键 (基 / 权重 / 日志同一个); 不合布局 → assert
  std::filesystem::path path(std::string_view name) const { return disk::path(file, of(name)); }
  std::filesystem::path log_path(std::string_view name) const { return disk::path(log, of(name)); }
  std::vector<disk::Key> weights_of(std::string_view name) const; // 基 name 在各池的权重 (基跨池共享 → 全部池; 否则只本池), 盘上有的
  std::string dir() const;                                        // 基目录 | 权重目录 (显示 / 换作用域判据)
  std::vector<std::string> files() const;                         // 盘上的因子基文件名, 名序
  bool operator==(const FactorDir &) const = default;
};
FactorDir factor_dir_of(const std::string &pool, FactorLevelId lv);
// 请求的库清单 (GUI 线程读): 因子池两档库 (Bar = 标签库 / bar.* 叶 / 日频原料; Lob = lob.* 叶); 余库空. 未建库的清单 ready() == false
features::PerLib<features::store::Lib> factor_libs(const std::string &pool);

// ---- 字段表视图 (GUI 线程从 Feature 建一次, 每层一份全部页共享, worker 只读; 与池无关) ----
// 一列 = (档, 层, 列下标), 库随因子池定 (lib_id(池, 档)): 叶 / 门控 / 标签 / 成本 / K 线 / 日频原料同一个类型, 进读计划同一个 ref
inline constexpr uint32_t kNoCol = UINT32_MAX; // 无此列 (锚点型持有期的名义列 / 空叶位)
struct Col {
  features::TierId tier = features::TierId::Bar;
  size_t level = 0;
  uint32_t col = kNoCol; // 该 (档, 层) 列下标
  bool has() const { return col != kNoCol; }
  features::ColRef ref(features::PoolId pool) const {
    assert(has());
    return {features::lib_id(pool, tier), static_cast<uint8_t>(level), static_cast<uint16_t>(col)};
  }
};
struct FeatureCol : Col {
  std::string code; // 叶名 档.层.列
  data::orders::ValidType vt = data::orders::kValidAll;
  bool allowed = false;                             // 可作因子输入 (TS / CS 特征); 标签 / ts_valid / cs_valid 不许 (前视)
  bool target = false;                              // N 元回归的目标叶 (网格层本层的做多标签列, y.labels 收的持有期; 不可写进表达式, 由 h 推出)
  features::ts::TfId tf = features::ts::TfId::None; // 落盘元素变换
  Agg agg = Agg::None;                              // 提频聚合 (提频表的因子层本层 K 线 / 量额叶; 【提频】)
  bool adj = false;                                 // 提频后复权价 (聚合后 × 复权比)
};
// X ↔ Y 两侧装载平面 (XCols / YCols ↔ Load LeafId / YSpec → XPlanes / YPlanes, load_x / load_y → Store::pin):
//   X = 因子输入叶 = Lob 档 (只 min 层有) 及 Bar 档不细于网格的各层全部列 (含日层估值七叶 val[PoolVal])
//   Y = 门控 / 标签 = Bar 档网格层本层列; 成本模型两半 = Bar 档 L_1day 列 (前一交易日) ⇄ L_1min 列 (level_asof 投影到网格行)
//   b = K 线叶定位 (BCols); 池成员 / 持仓权 / 行业 / 市值 / 收益 取选股表原料带 pool::Strip
// 叶的身份 = leaves 下标 (字段表编译期定 → 同层进程内不变; 叶名只在 Dag / 解析边界, 装载 / 缓存 / 引擎全按 LeafId)
using LeafId = uint32_t;
struct XCols {
  std::vector<FeatureCol> leaves;                                       // 全部叶 (可选与不可选)
  std::map<std::string, LeafId, std::less<>> index;                     // 叶名 → LeafId
  const FeatureCol *find(std::string_view code) const;                  // 不在 → nullptr
  std::vector<LeafId> ids(const std::vector<std::string> &codes) const; // 须都在
};
// 池估值七口 (收益率口径 = 分子 / 市值, 按 Weight 平均: 等权 = 个股均值, 加权 = 整体法 Σ分子 / Σ市值; Ledger → Market VAL / MARGIN 页):
//   估值五口 [kValEp, kValRz): EP = 净利, BP = 权益, SP = 营收, CP = 经营现金流, DY = 分红 (高 = 便宜, 分子过 0 连续; 个股不可算 → 不计入)
//   两融两口 [kValRz, kPoolVals): RZ = 融资余额, RQ = 融券余额 (非两融标的计 0 照入平均; 成员全无余额 → NaN)
enum PoolVal : int { kValEp,
                     kValBp,
                     kValSp,
                     kValCp,
                     kValDy,
                     kValRz,
                     kValRq };
inline constexpr int kPoolVals = 7, kMarginVals = kPoolVals - kValRz;
inline constexpr bool margin_val(int m) { return m >= kValRz; }
// 各口的日频输入叶 (Ledger pool_val_leaves 的下标 = PoolVal, bar.1d.<列>): 归母净利 TTM / 归母普通股权益 MRQ / 营业总收入 TTM / 经营现金流 TTM / 股息率 TTM
// / 融资余额 / 融券余额
inline constexpr const char *kPoolValCols[kPoolVals] = {"pl_npp_ttm", "bs_eq", "pl_rev_ttm", "cf_ocf_ttm", "dy_ttm", "rz_bal", "rq_bal"};
// 一个持有期的标签列: lb_<h> 做多收益 / lb_nom_<h> 名义收益 (只偏移型)
struct LabCols {
  Col lv, nv;
};
struct YCols {
  Col ts;                        // ts_valid (当日有成交)
  Col cs;                        // cs_valid (标签 + 截面门控平面)
  Col entry;                     // lb_entry_ok 建仓可成交码 (各持有期共用; Stat 仓位感知 (factor/stat/Pos.hpp))
  rule::Holds holds;             // 本层合法 (hold_ok) 的持有期 = 有标签列的 (UI 按下标切持有期)
  LabCols lab[rule::kHoldCount]; // [HoldId]
  Col cost_day[cost::kDayN];     // 成本模型日半: Bar 档 L_1day kDayCols (按前一交易日读)
  Col cost_row[cost::kRowN];     // 成本模型行半: Bar 档 L_1min kRowCols (本层行 as-of)
  bool has(rule::HoldId h) const { return holds.has(h); }
};
// K 线叶 (Bar 档按名定位; 缺 = 空): 网格层本层 开高低收 (列名 = 本层式 kline_code, 不复权; features/schema/Levels.hpp K 线列) / 量 · 额 (本层式化名, 无则裸名)
//   ⇄ L_1day 前收 (次日除权后: 盘中网格读到的是前一交易日行 = 当日前收; 跨日复权 / 池等权逐行指数的隔夜收益, 见 rule/Bench.hpp RefPrice) / 涨跌停 / 行业 / 总股本;
//   列 (档, 层, 列) 给按列直读的 (Inspect K 线流) ⇄ 叶 leaf 给经引擎装载的 (Agent 观察); 原值一律 ts::raw(tf, 落盘值)
enum class Bar : uint8_t { Open,
                           High,
                           Low,
                           Close,
                           Volume,
                           Amount,
                           PreClose,
                           LimUp,
                           LimDn,
                           Ind,
                           Shares,
                           Count };
inline constexpr int kBars = static_cast<int>(Bar::Count);
struct BarCol : Col {
  LeafId leaf = kNoCol;                             // X 叶 (可作因子输入的才有)
  features::ts::TfId tf = features::ts::TfId::None; // 落盘元素变换
};
struct BCols {
  BarCol at[kBars];
  BarCol &operator[](Bar b) { return at[static_cast<int>(b)]; }
  const BarCol &operator[](Bar b) const { return at[static_cast<int>(b)]; }
};
struct FeatureTable {
  FactorLevelId lv = 0;                       // 因子层 (叶 / d / TOD 的单位: 解析 / 回看 / 叶集按它)
  FactorLevelId grid = 0;                     // 网格层 (平面的行 / 门控 / 标签 / 成本 / K 线; = lv, 提频表 = live 档)
  int seg = 0;                                // 网格每日行数 = factor_level(grid).seg (张量形)
  int step = 1;                               // 一个因子行占的网格行数 = seg / factor_level(lv).seg (提频 > 1; factor/expr/Dag.hpp step)
  const features::Feature *feature = nullptr; // 元数据 (读计划 store::read_plan; SharedData 常驻)
  XCols x;
  YCols y;
  BCols b;
  Col ratio[2];                                               // 提频后复权叶的复权比 = ratio[0] / ratio[1] = 日层 close_adj_day / close_day (as-of; 提频表才有)
  int eseg() const { return seg / step; }                     // 因子层每日行数 (解析 / 回看 / TS 根窗)
  int look(int rows) const { return rows * step + step - 1; } // 因子行的回看 → 网格行 (提频另加滑窗的前 step − 1 行)
  std::string name() const;                                   // 身份 (平面缓存 / 年数封顶): 层名; 提频表 = <网格层名>.<因子层名>
  factor::expr::FeatureLookup lookup() const;                 // 给 Expr::parse 注入 (比因子层细的层 → FINER; 回归目标 = label_leaf, 提频表无)
  // 持有期 hold 的回归目标叶名 (y.lab 的做多列); 本层无该持有期 → 空串
  std::string label_leaf(rule::HoldId hold) const;
  // 因子层 = 最细叶层: 无叶落在网格层 → false + err (该放更粗的层目录). parse 过的模板调 (目标叶不计)
  bool check_grid(const factor::expr::Expr &e, std::string &err) const;
  // 已校验过的规范串 (scan / 构建器出的模板 / 权重) 再解析; 不成 → assert
  factor::expr::Expr reparse(std::string_view canon) const;
  // 模板的自由 h 落为 hold 再解析 (Search / 权重比对按所评持有期; 无自由 h 即 reparse)
  factor::expr::Expr reparse_at(std::string_view canon, rule::HoldId hold) const;
};
// LB 列按协议表 (rule/Label.hpp) 拼名定位: Bar 档 lb_<token> / lb_nom_<token> 标签 + lb_entry_ok
FeatureTable build_feature_table(const features::Feature &feature, FactorLevelId lv);
// 按层缓存的字段表 (每进程代一份, Alpha / Market / Agent 线程安全共享): 首次用到该层时建
std::shared_ptr<const FeatureTable> table_of(const features::Feature &feature, FactorLevelId lv);
// 层 lv (liftable) 的提频表 (【提频】; 同 table_of 按层缓存): 叶 = lv 表的 (本层 K 线 / 量额叶标聚合), 网格 / 门控 / 标签 / 成本 / K 线 = live 档的
std::shared_ptr<const FeatureTable> lift_of(const features::Feature &feature, FactorLevelId lv);
// 提频表 lt 上解析 src (因子层的写法): 不成 / 有 ROLL × ALL 算子 → false + err
bool lift_parse(const FeatureTable &lt, std::string_view src, factor::expr::Expr &e, std::string &err);

// 本地时间 "YYYY-MM-DD HH:MM" (StatScope::time: Inspect 结果的评估时刻)
std::string now_str();

// ---- 请求 (GUI 线程解析 config, worker 不碰) = 作用域 + 服务自己的 Spec (与 store::Request<Spec> 对仗) ----
// 作用域: 各服务同一份; 评估期 / A 轴按因子在 worker 解析 (Scope domain_of)
inline constexpr int kEvalYears = 1; // 评估期默认只留最近几年 (Alpha 页顶 / Agent Mine 页各自可改)
struct FactorScope {
  FactorLevelId lv = 0;                        // 因子层 (= ft->lv)
  std::string pool;                            // 因子池
  FactorDir dir;                               // factor_dir_of(pool, lv)
  std::shared_ptr<const FeatureTable> ft;      // 该层字段表 (每层建一次, 各请求共享; worker 只读)
  features::PerLib<features::store::Lib> libs; // factor_libs
  int years = 0;                               // 评估期只留最近几年 (0 = 全期: Market 组合)
  rule::CostSpec cost;                         // Config::cost (成本金额段 + 冲击封顶)
  bool gpu = false;
  base::Ymd clip0 = 0, clip1 = 99999999; // 评估期再截取 [clip0, clip1] (含两端; 预热仍在截下的一段之前; 缺省 = 不截)
  bool clipped() const { return clip0 > 0 || clip1 < 99999999; }
};
// 层 / 池 / 目录 / 字段表 / 年数 / 封顶 / 成本口径 (cost) / 后端恒填; 资产轴未就绪 (axis_ready 假: 数据库未扫) / 标签库未建 → false (libs 不可用)
bool make_factor_scope(bool axis_ready, const rule::CostSpec &cost, std::shared_ptr<const FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorScope &sc);
// live 档作用域 sc 换成层 lv 的提频表 (池 / 目录 / 年数 / 库 / 成本 / 后端照旧)
FactorScope lift_scope(const FactorScope &sc, FactorLevelId lv);
// 评估年数上限 (池 × 字段表 FeatureTable::name; 本次运行内只降不升, 线程安全): 整期一块的作业装不下时记下装得下的最多年数, UI 年数随之封顶 (0 = 未触顶);
//   year_cap 按页顶的层问: live 档 = 各提频表的最紧者
void cap_years(const std::string &pool, const std::string &table, int years);
int year_cap(const std::string &pool, FactorLevelId lv);
template <class Spec>
struct Request {
  FactorScope scope;
  Spec spec;
  bool reload = false; // 弃作用域缓存整体重读 (特征库重算过 / 手动 Recompute; 每轮本就重读的服务不看)
};
// 一个因子 (Inspect 请求 / Portfolio 条目同一份): 具体规范串 (含方向; 已校验, worker 用 scope.ft->reparse 再解析) + 口径 + 收益口径 (文件 type) + 调仓时刻 (缺省每行一批)
struct FactorRef {
  std::string expr;
  factor::stat::Frame frame = factor::stat::Frame::Cs;
  factor::stat::Ret ret = factor::stat::Ret::Excess;
  rule::HoldRows at; // 各持有期的调仓时刻 (评估口径 Mode::at); Inspect 请求里 = 钉住的档 (≥ 0; 择时口径日内 rIC 上手点的)
};
// 择时口径 (因子表 / Inspect 的展示口径): CS 因子在日内层各持有期只在日内 rIC 均值最高的时刻调仓 (TS 自身按时序分位择机, 日层一日一行, 都照每行一批);
//   = 同一作业两趟 (Engine.hpp): 每行一批 → 日内 rIC 定调仓时刻 → 按它再一趟. Search 打分 / Agent 判优仍按每行一批; 组合账按条目 peak 的调仓时刻 (PortfolioItem::ref)
inline bool timed(factor::stat::Frame f, int seg) { return f == factor::stat::Frame::Cs && seg > 1; }

// ---- 评估结果 (Run 行 / Inspect 结果同一份) ----
struct StatScope {
  std::string pool, backend, time;
  base::Ymd start_date = 0, end_date = 0; // 评估期首末 (所用库落盘日交集的最近 years 年)
  int years = 0;                          // = FactorScope::years (0 = 全期)
  int days = 0, T = 0, A = 0;
  double cost_top = 0.0; // 冲击封顶 (Config::cost.top, 账集逐格生效)
};
// 一个持有期的换手 = stat/Book.hpp 因子账集的流水 (Probe.hpp TurnP 逐日之和): 层级 l (0 = 整组, 1 + j = 尾部 j) 的多空本 = 两端两本的均 (Run / Inspect 同一份 book_rows):
// 两端按 Δw 记两侧成交量; 两侧量 + 不可成交量, 各金额段另各一份模型冲击 (Config::cost.top 封顶, 输入不可用 / 卖不出 = 封顶); 已实现 (÷ h̄, 记建仓日, 与 Realize 同约);
// 账目 / 年换手由 Book.hpp 的派生量按口径段与 Fee 现算 (整组 lv[0] 落 stat.turn; Inspect 期限结构净线从它算)
struct TurnStat {
  rule::TurnFlow lv[factor::stat::kLevels];
  void merge(const TurnStat &o) {
    for (int l = 0; l < factor::stat::kLevels; ++l)
      lv[l].merge(o.lv[l]);
  }
};
// 一个持有期的调仓缓冲 (stat/Book.hpp buf_members / buf_rows, Probe BufP): 持仓率行 kBufRatios × 缓冲率档 buf_n 各一本做多账 (留仓守偏离带 kRebalBand),
//   收益和 (按收益口径) + 两侧流水 都已实现 (÷ h̄, 与 TurnStat 同约) + 日均持仓只数; 账目由 pnl 按口径段与 Fee 现算.
//   锚点型持有期从不交接: 各缓冲率档同一份
struct BufStat {
  double ret[factor::stat::kBufRowN][factor::stat::kBufs] = {};
  rule::TurnFlow flow[factor::stat::kBufRowN][factor::stat::kBufs];
  float hold[factor::stat::kBufRowN][factor::stat::kBufs] = {};
};
inline constexpr double kBufMinHold = 5.0; // 日均持仓不足此只数的本不参与比较 (因子表 / Inspect 的名次与最优格, Agent 的缓冲多头最优本)
// 因子表迷你 PDF: Inspect 同款 Kll PDF (AggPdf) 线性插值到 [lo, hi] 上等距 kMiniPdfPts 点, y 按峰值归一到 [0, 1]; lo == hi → 无 (不画)
inline constexpr int kMiniPdfPts = 32;
struct MiniPdf {
  float lo = 0.f, hi = 0.f;
  float y[kMiniPdfPts] = {};
  bool has() const { return hi > lo; }
};
// 因子表日内 rIC 小图: 全部开仓行的逐行 rIC 按段内行沿交易日取均值, 每 tod_bin(S) 行并一点 (L_1min 5 行 = 5 分钟一点; 其余层一行一点); y 无样本 = NaN
inline constexpr int kMiniTodPts = 51;
constexpr int tod_bin(int S) { return (S + kMiniTodPts - 1) / kMiniTodPts; }
struct MiniTod {
  int n = 0; // 点数 = ⌈S / tod_bin(S)⌉ (0 = 无)
  float y[kMiniTodPts] = {};
  bool has() const { return n > 0; }
};
// 尾部分层 (Stat 契约【尾部】, Row::tail): 两端组内更极端的一截, 占该组 tail_frac(j)
using factor::stat::kTails;
// 分层净值线表 (Probe NavP 出, Inspect 左上 / agent eval_factor 的分层图): 分层 = 20 组 + 两端各 kTails 级尾部, LS = 整组 + 各级尾部;
// 全量 = 绝对分层 / 超额分层 / 绝对 LS / 超额 LS 四段 (kNavLines), 只要超额 = 超额分层 / 超额 LS 两段 (kNavExcess)
inline constexpr int kNavLayers = factor::stat::kGroups + factor::stat::kEnds * kTails;
inline constexpr int kNavLs = 1 + kTails;
inline constexpr int kNavLines = 2 * (kNavLayers + kNavLs);
inline constexpr int kNavExcess = kNavLayers + kNavLs;
inline constexpr int layer_tail(int e, int j) { return factor::stat::kGroups + e * kTails + j; }
// alpha 分布 (Inspect 左下右半图 / Run 落因子表小图, 同一份 Probe alpha_dist): 样本 = 池内有效格 (rx 有效 ∧ alpha 有效), 组号 = group_of(rx)
// (与 Stat 同一组); 取值 = 规范串的值 (前导 '-' 即 −alpha, 组随之倒序, 与 oriented 同读法). 与持有期无关
inline constexpr float kAlphaTail = 0.004f; // 截尾分位: [P0.4, P99.6]
struct AlphaDist {
  math::distribution::AggPdf pdf;                     // 截尾 [lo, hi] 内样本的 PDF (255 点全落在主体上, 重尾不压扁); 只画图, 矩不用它
  uint64_t n = 0;                                     // 全体样本数 (不截尾, 下同)
  float mean = 0.f, sd = 0.f, skew = 0.f, kurt = 0.f; // 全体矩
  float lo = 0.f, hi = 0.f;                           // 截尾范围 = 全体的 kAlphaTail / 1 − kAlphaTail 分位
  float bound[factor::stat::kGroups - 1] = {};        // G_k | G_{k+1} 边界 = 逐行 (G_k 最大值 + G_{k+1} 最小值) / 2 的行平均 (TS 口径组间交叠, 仅示意)
  float share[factor::stat::kGroups] = {};            // 组占全体比例
  float gmean[factor::stat::kGroups] = {};            // 组均值
  std::vector<float> series;                          // 逐行截面均值 (有样本的行, 时序)
};
// 一个持有期一个自然年的分层统计 (Probe years_of: 年内逐日 Sum / 流水之和, 与全期同一 stat_of / turn_ann; 已定向, 毛收益): 只取判稳定性的几项
struct YearStat {
  int year = 0, n = 0, wins = 0;         // 年 / 年内有统计 (ok) 的行数 / 年内收尾的滚动窗数
  float mono = 0.f, ls = 0.f, ric = 0.f; // 分层单调性 / 每期毛多空均值 / rIC 均值
  float med = 0.f;                       // 年内收尾的滚动窗 mono 的中位 (wins = 0 → 0)
  float turn = 0.f;                      // 年换手 (倍, 整组两端单边均; turn_ann 同式, 不足一年的年同样年化)
};
// 一个根的评估结果 (Run 行 / Inspect 结果 / Agent 观察同一份; Engine ForestPass::fill 填全部: 探针组 EvalProbes::fill 取探针, scope / eval_ms 取消费者;
// 落盘两向同一份清单 StatJson io: json_of ⇄ load_eval)
struct EvalStat {
  StatScope scope;                       // stat 的作用域 (Load stat_scope)
  double eval_ms = 0;                    // 子树算子节点 wall 之和 (与 hold 无关: 因子平面只算一遍, Stat 按持有期复用它)
  float valid_pct = 0.f, rank_pct = 0.f; // 池内有效率 / 可秩率 (Probe CoverP)
  int n_hold = 0;
  factor::stat::HoldStat hold[rule::kHoldCount]; // [hold], 毛收益口径
  TurnStat turn[rule::kHoldCount];               // [hold] 换手流水 (年换手 / 成本 / Inspect 净线从它算)
  BufStat buf[rule::kHoldCount];                 // [hold] 调仓缓冲 (因子表 buf~ / Inspect 缓冲热力图)
  MiniPdf ic_pdf[rule::kHoldCount];              // [hold] 逐行 rIC (ok 行) 分布 (Probe IcPdfP; 因子表小图)
  MiniTod tod[rule::kHoldCount];                 // [hold] 日内逐时刻 rIC (全部开仓行, 与调仓时刻无关; Probe IcPdfP; 因子表小图)
  std::vector<YearStat> years[rule::kHoldCount]; // [hold] 分年 (年升序, 只列有统计行 ≥ 3 的年)
  factor::stat::Roll roll[rule::kHoldCount];     // [hold] 滚动窗统计 (Probe HoldP; 中位窗 mono = 父行代表权重的 score, stat/Roll.hpp)
  MiniPdf alpha_pdf;                             // alpha 分布 (截尾; Probe AlphaP; 与持有期无关)
  const factor::stat::HoldStat *find_hold(rule::HoldId hold_m) const {
    for (int j = 0; j < n_hold; ++j)
      if (hold[j].hold == hold_m)
        return &hold[j];
    return nullptr;
  }
  const factor::stat::Roll &roll_of(const factor::stat::HoldStat &h) const { // h = 本行 hold[] 之一
    assert(&h >= hold && &h < hold + n_hold);
    return roll[&h - hold];
  }
  const MiniPdf *find_ic_pdf(rule::HoldId hold_m) const {
    const factor::stat::HoldStat *h = find_hold(hold_m);
    return h ? &ic_pdf[h - hold] : nullptr;
  }
  const MiniTod *find_tod(rule::HoldId hold_m) const {
    const factor::stat::HoldStat *h = find_hold(hold_m);
    return h ? &tod[h - hold] : nullptr;
  }
  const std::vector<YearStat> *find_years(rule::HoldId hold_m) const {
    const factor::stat::HoldStat *h = find_hold(hold_m);
    return h ? &years[h - hold] : nullptr;
  }
  const TurnStat &turn_of(const factor::stat::HoldStat &h) const { // h = 本行 hold[] 之一
    assert(&h >= hold && &h < hold + n_hold);
    return turn[&h - hold];
  }
  const BufStat &buf_of(const factor::stat::HoldStat &h) const { // h = 本行 hold[] 之一
    assert(&h >= hold && &h < hold + n_hold);
    return buf[&h - hold];
  }
};

} // namespace alpha::engine