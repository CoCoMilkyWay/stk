#pragma once

#include "alpha/engine/cost/Model.hpp"
#include "alpha/engine/factors/model/Level.hpp"
#include "data/engine/orders/Validity.hpp"
#include "features/engine/method/TsId.hpp"
#include "features/engine/schema/Levels.hpp"
#include "lib/factor/expr/Expr.hpp"
#include <cassert>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace features {
struct Feature;
}

namespace alpha::factors {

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
  bool allowed = false; // 可作因子输入 (TS / CS 特征); 标签 / ts_valid / cs_valid 不许 (前视)
  bool target = false;  // N 元回归的目标叶 (网格层本层的做多标签列, y.labels 收的持有期; 不可写进表达式, 由 h 推出)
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
  struct Use {
    const FeatureCol *lob = nullptr, *target = nullptr;
    size_t finest = features::kLevelCount;
    features::LibMask libs(features::PoolId pool) const {
      return features::lib_bit(label_lib(pool)) | (lob ? features::lib_bit(lob->ref(pool).lib) : 0);
    }
    void add(const FeatureCol &c);
  };
  Use use(const factor::expr::Expr &e) const;
};
// 一个持有期的标签列: lb_<h> 做多收益 / lb_nom_<h> 名义收益 (只偏移型)
struct LabCols {
  Col lv, nv;
};
struct YCols {
  Col ts;                        // ts_valid (当日有成交)
  Col cs;                        // cs_valid (标签 + 截面门控平面)
  Col entry;                     // lb_entry_ok 建仓可成交码 (各持有期共用; Stat 仓位感知 (lib/factor/stat/rank/Pos.hpp))
  rule::Holds holds;             // 本层合法 (hold_ok) 的持有期 = 有标签列的 (UI 按下标切持有期)
  LabCols lab[rule::kHoldCount]; // [HoldId]
  Col cost_day[cost::kDayN];     // 成本模型日半: Bar 档 L_1day kDayCols (按前一交易日读)
  Col cost_row[cost::kRowN];     // 成本模型行半: Bar 档 L_1min kRowCols (本层行 as-of)
  bool has(rule::HoldId h) const { return holds.has(h); }
};
// K 线叶 (Bar 档按名定位; 缺 = 空): 网格层本层 开高低收 (列名 = 本层式 kline_code, 不复权; features/engine/schema/Levels.hpp K 线列) / 量 · 额 (本层式化名, 无则裸名)
//   ⇄ L_1day 前收 (次日除权后: 盘中网格读到的是前一交易日行 = 当日前收; 跨日复权 / 池等权逐行指数的隔夜收益, 见 lib/rule/Bench.hpp RefPrice) / 涨跌停 / 行业 / 总股本;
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
  FactorLevelId lv = 0;                       // 因子层
  int seg = 0;                                // = factor_level(lv).seg (张量形 / 解析的每日行数)
  const features::Feature *feature = nullptr; // 元数据 (读计划 store::read_plan; SharedData 常驻)
  XCols x;
  YCols y;
  BCols b;
  factor::expr::FeatureLookup lookup() const; // 给 Expr::parse 注入 (比网格细的层 → FINER; 回归目标 = label_leaf)
  // 持有期 hold 的回归目标叶名 (y.lab 的做多列); 本层无该持有期 → 空串
  std::string label_leaf(rule::HoldId hold) const;
  bool parse_template(std::string_view src, factor::expr::Expr &e, factor::stat::Frame &frame, std::string &err) const;
  bool parse_value(std::string_view src, factor::expr::Expr &e, std::string &err) const;
  // 模板与具体因子都要核根和最细叶层；普通子式只走 parse_value。
  bool check_root(const factor::expr::Expr &e, factor::stat::Frame &frame, std::string &err) const;
  // 已校验过的规范串 (scan / 构建器出的模板 / 权重) 再解析; 不成 → assert
  factor::expr::Expr reparse(std::string_view canon) const;
};
// LB 列按协议表 (lib/rule/Label.hpp) 拼名定位: Bar 档 lb_<token> / lb_nom_<token> 标签 + lb_entry_ok
FeatureTable build_feature_table(const features::Feature &feature, FactorLevelId lv);
// 按层缓存的字段表 (每进程代一份, Alpha / Market / Agent 线程安全共享): 首次用到该层时建
std::shared_ptr<const FeatureTable> table_of(const features::Feature &feature, FactorLevelId lv);

} // namespace alpha::factors
