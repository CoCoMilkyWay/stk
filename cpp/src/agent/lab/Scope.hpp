// Scope — 作用域 (池 × 因子层 × 持有期 × 评估年数 × 开放的叶与算子) + 外部输入 Ground + 开放位表 Opened + 层与持有期的成文
//   作用域是人在 Mine 页选的 (Tools 页随它); 绑上候选台 (Desk.hpp) 即得该作用域的上下文 Context
//   Ground    绑作用域时由服务层 (app/Catalog.hpp ground_of) 从进程态取来的外部输入; 引擎只认它, 不读进程态
//   Opened    作用域落到一层特征表上的开放位表 ([LeafId] / [OpId]), O(1) 判开放; 候选台的查验与观察核同一份
#pragma once

#include "agent/core/Enum.hpp"
#include "lib/disk/Disk.hpp"
#include "lib/rule/Fee.hpp"
#include "lib/rule/Label.hpp"

#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

namespace data::asset {
struct Asset;
}

namespace features {
struct Feature;
}

namespace alpha::factors {
struct FeatureTable;
struct FeatureCol;
} // namespace alpha::factors

namespace factor::expr {
struct Node;
struct Expr;
} // namespace factor::expr

namespace agent {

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
  rule::HoldId hold = rule::kHoldT1;  // 持有期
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
  std::string label() const;          // "池 / 层 / 持有期"
  disk::Key key(bool test) const;     // 落盘键 (会话目录 / 候选目录)
  bool operator==(const Scope &) const = default;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Scope, pool, level, hold, lob, years, leaves, ops)

// 外部输入: 资产 (轴 / 逐笔帧目录) · 特征元数据 · 费率 · 成本口径; 指针随进程代存活 (换代即进程内重启, 会话随之重绑)
struct Ground {
  const data::asset::Asset *asset = nullptr;
  const features::Feature *feature = nullptr;
  rule::Fee fee;
  rule::CostSpec cost;
};

Src src_of(const alpha::factors::FeatureCol &c);

struct Opened {
  std::vector<uint8_t> leaves; // [LeafId]
  std::vector<uint8_t> ops;    // [OpId]
  bool lob_open = true, has_lob = false;

  static Opened of(const alpha::factors::FeatureTable &ft, const Scope &sc, bool has_lob); // 作用域在该层开放的 (本层退化的算子不开放)
  bool has(const alpha::factors::FeatureTable &ft, const factor::expr::Node &n) const;
  bool all_open(const alpha::factors::FeatureTable &ft, const factor::expr::Expr &e) const;
  std::string closed_err(const alpha::factors::FeatureTable &ft, const factor::expr::Expr &e) const;
};

// ---- 层与持有期的成文 (张量头 / 系统提示同一份) ----
std::string hold_cell(rule::HoldId h, int seg);                   // 持有期一格: "15m (1 行)" / "close (至当日收盘)" / "T+1O (至次日开盘)" / "T+2 (34 行)"
std::string hold_where(rule::HoldId h, int seg);                  // 持有期一句: "T+2 (34 行, 2 日后同一行平)"
std::string rows_of(const std::string &level, int seg, int open); // 层的行一句: "15m 层, 竞价 1 + 连续 16" / "1d 层, 每天 1 行 (收盘)" (张量头的 "行" 维)

} // namespace agent
