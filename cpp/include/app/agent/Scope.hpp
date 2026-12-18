#pragma once

// =============================================================================
// Scope — 作用域 (池 × 因子层 × 持有期 × 评估年数 × 开放的叶与算子) + 开放位表 Opened + 无状态目录 catalog + 层与持有期的成文
// =============================================================================
//   作用域是人在 Mine 页选的 (Tools 页随它); 绑上候选台 (Desk.hpp) 即得该作用域的上下文 Context
//   Opened    作用域落到一层特征表上的开放位表 ([LeafId] / [OpId]), O(1) 判开放; 候选台的查验与观察核同一份
//   catalog   池 / 因子层 / 持有期的可选项 · GPU 可用 · 就绪判据 · 落盘键 (不持状态)
// =============================================================================

#include "rule/Label.hpp"
#include "disk/Disk.hpp"
#include "app/agent/Enum.hpp"

#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}

namespace alpha::engine {
struct FeatureTable;
struct FeatCol;
} // namespace alpha::engine

namespace factor::expr {
struct Node;
struct Expr;
} // namespace factor::expr

namespace agent::app {

// 特征来源: bar = Bar 档 (因子池 Bar 库, 含基本面 / 估值的 Fund 族), 恒开放; lob = Lob 档 (因子池 Lob 库), 可选
enum class Src : uint8_t { Bar,
                           Lob };
struct SrcDef {
  const char *id;
};
inline constexpr SrcDef kSrcs[] = {{"bar"}, {"lob"}};
AGENT_ROWS(Src, kSrcs, Lob);

// 人开放给 agent 的一类 (特征叶 / 算子): all = 全开 (此后新加的也开); 否则只开 on 里的
struct Open {
  bool all = true;
  std::set<std::string> on;
  bool has(const std::string &k) const { return all || on.contains(k); }
  bool operator==(const Open &) const = default;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Open, all, on)

inline constexpr int kEvalYears = 1;
struct Scope {
  std::string pool;
  int level = -1;                     // 因子层下标
  rule::HoldId hold = rule::kHoldT1;              // 持有期
  bool lob = true;                    // 开放 lob 叶
  int years = kEvalYears;             // 评估期只留最近几年 (≥ 1)
  std::map<std::string, Open> leaves; // 因子层名 → 该层开放的叶; 没有该层 = 全开
  Open ops;                           // 开放的算子
  bool has(Src s) const { return s == Src::Bar || lob; }
  const Open &leaves_of(const std::string &lv) const {
    static const Open kAll;
    const auto it = leaves.find(lv);
    return it == leaves.end() ? kAll : it->second;
  }
  bool operator==(const Scope &) const = default;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Scope, pool, level, hold, lob, years, leaves, ops)

Src src_of(const alpha::engine::FeatCol &c);

struct Opened {
  std::vector<uint8_t> leaves; // [LeafId]
  std::vector<uint8_t> ops;    // [OpId]
  bool lob_open = true, has_lob = false;

  static Opened of(const alpha::engine::FeatureTable &ft, const Scope &sc, bool has_lob); // 作用域在该层开放的 (本层退化的算子不开放)
  bool has(const alpha::engine::FeatureTable &ft, const factor::expr::Node &n) const;
  bool all_open(const alpha::engine::FeatureTable &ft, const factor::expr::Expr &e) const;
  std::string closed_err(const alpha::engine::FeatureTable &ft, const factor::expr::Expr &e) const;
};

struct Choice {
  int key = 0; // 池 / 层下标, 或 HoldId
  std::string name;
};

// ---- 层与持有期的成文 (张量头 / 系统提示同一份) ----
std::string HoldRows(rule::HoldId h, int seg);                         // 持有期一格: "15m (1 行)" / "close (至当日收盘)" / "T+1O (至次日开盘)" / "T+2 (34 行)"
std::string HoldWhere(rule::HoldId h, int seg);                        // 持有期一句: "T+2 (34 行, 2 日后同一行平)"
std::string RowsOf(const std::string &level, int seg, int open); // 层的行一句: "15m 层, 竞价 1 + 连续 16" / "1d 层, 每天 1 行 (收盘)" (张量头的 "行" 维)

// ---- 无状态作用域目录 ----
namespace catalog {
std::vector<Choice> pools();
struct PoolRow {
  int key = 0;
  std::string name, name_cn;
  Per<Src, bool> built{};
  size_t factors = 0;
};
std::vector<PoolRow> pool_rows(int level);
bool pool_movable(int at);
void move_pool(state::SharedData &data, int from, int to);
std::string pool_cn(const std::string &pool);
std::vector<Choice> levels();
std::shared_ptr<const alpha::engine::FeatureTable> table(const state::SharedData &data, int level); // 该层的特征表
std::vector<Choice> holds(const state::SharedData &data, int level);
std::string hold_desc(rule::HoldId hold, int level);
void fit(const state::SharedData &data, Scope &sc); // 池 / 层 / 持有期不在目录里的取首个 (该层无可搜持有期则持有期不动)
bool gpu();
bool ready(const state::SharedData &data, const Scope &sc, bool gpu);
std::string hold_miss(const state::SharedData &data, const Scope &sc); // 持有期在该层不可搜的原因 (空 = 可搜)
std::string open_miss(const state::SharedData &data, const Scope &sc); // 没有开放的本层叶或算子时的原因 (空 = 都有)
std::string label(const Scope &sc);
disk::Key key(const Scope &sc, bool test);
} // namespace catalog

} // namespace agent::app
