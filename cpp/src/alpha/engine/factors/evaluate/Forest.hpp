#pragma once

#include "alpha/engine/factors/model/Result.hpp"
#include "alpha/engine/factors/model/Table.hpp"
#include "lib/factor/expr/Dag.hpp"
#include <deque>
#include <span>
#include <vector>

namespace alpha::factors {

// ---- 森林: 因子根 + 可选纯表达式根 + LeafId 一步到位 ----
struct Root {
  const factor::expr::Expr *e = nullptr;
  factor::stat::Mode m; // 评估口径 (口径 / 方向 = 规范串的方向记号 / 收益口径 = 因子文件 type / 调仓时刻; Stat 契约【视图】)
  int alpha = -1;       // 森林中归一前的节点
};

struct Forest {
  struct Guard {
    int node, arg, feature;
    factor::Dom dom;
  };
  factor::expr::Dag d;
  std::vector<LeafId> leaves;        // d.features 对应的 LeafId
  std::vector<Root> r;               // [k] 因子根 ↔ d.roots[k] (k < r.size()); 其后 d.roots[r.size()..] 为纯表达式根
  std::vector<std::vector<int>> at;  // [node] → 因子根 k
  std::vector<std::vector<int>> sub; // [根] → 子树节点 (种时一次; 值域核 / 子树 wall 逐块复用)
  std::vector<Guard> guards;         // 直连严格域输入的叶须在全轴核验
  int candidates = 1;                // 设备 Stat 会话容量; 多候选须保留根槽
  size_t size() const { return r.size(); }
};

// 纯表达式根的平面在走完后按根取 → 有纯表达式根即保根槽 (Dag.hpp keep_roots)
Forest plant_forest(const FeatureTable &ft, std::span<const Root> rs, bool need_x, std::span<const factor::expr::Expr *const> plain = {});

// 根集: 条目 e = 第 e 次 add (调用方唯一的把手) → 其根 of[e]; 根号 = 森林批依次的根序:
//   因子根 r (按 规范串 (含方向) × 评估口径 去重, 式子自持 es) ⇄ 纯表达式根 plain (式子由调用方持有; 只取平面不经 Stat; 在全部因子根之后)
struct Roots {
  std::deque<factor::expr::Expr> es;
  std::vector<Root> r;
  std::vector<const factor::expr::Expr *> plain;
  std::vector<int> of;
  Roots() = default;
  // 一组因子 refs 依次作条目
  Roots(const FeatureTable &ft, std::span<const FactorRef> refs);
  // 因子根 (已解析的式 e × 评估口径 m) → 条目号
  int add(factor::expr::Expr e, const factor::stat::Mode &m);
  // 因子 x (规范串 / 口径 / 收益口径 / 调仓时刻; 方向随规范串) → 条目号
  int add(const FeatureTable &ft, const FactorRef &x);
  // 纯表达式根 e → 条目号
  int add_plain(const factor::expr::Expr &e);
  // 回看行数 = 各根表达式 lookback 的最大值 (因子根 + 纯表达式根)
  int look(int seg) const;
  // 种成森林批: 因子根每张 ≤ batch 根, 纯表达式根在末张之末 (无根 = 无森林)
  std::vector<Forest> plant(const FeatureTable &ft, int batch, bool need_x) const;
};

} // namespace alpha::factors
