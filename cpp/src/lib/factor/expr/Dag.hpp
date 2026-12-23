// 因子 DAG: 表达式树 → 去重的算子节点序列 + 缓冲槽计划 (CPU / GPU 两个 evaluator 共用同一份计划)
//   build:  Expr 各子树按规范串去重 (TsAdd(x, x) / 多处引用同一子式只算一次), 后序拓扑排 (根 = 末节点);
//           特征叶也是节点 (op = -1, feature = 输入平面下标), 算子输入统一指向节点.
//   plan:   活性分析 → 槽复用: 节点 i 的输出占一个槽, 最后一个消费者执行完即回收其槽;
//           n_slots = 峰值同时存活的中间量数, 通常 2..3, 与树大小无关 → 内存 / 显存按槽数预分配, eval 期零分配.
//   evaluator 只按计划走: 取输入槽 → 跑算子写输出槽 (复用已在计划里排好); 参数搜索时改 nodes[].p 重跑即可 (计划不变).
//   build_forest: 多个 Expr 合成一张 DAG (跨因子公共子式只算一次 = tensor share); roots[k] = 第 k 棵的根 (同规范串 → 同节点).
//           根节点算完要先被调用方消费 (Stat), 再被覆盖: plan 把根视作"自己消费自己", 无后续消费者时其槽在自己执行完即回收,
//           后面的节点可能覆盖它 ⇒ 多根森林只能边走边消费 (walk), 不能走完再按根取 (eval 只给单树).
//           keep_roots = true: 根的槽永不回收 (每根独占一槽, 全部根同时存活到走完), 调用方走完再按根取 (引擎的纯表达式根).
//   fuse:   逐点链融合 (build / build_forest 默认开): 非根、只有一个消费者且消费者也是逐点 (定元 POINT × SELF) 的逐点节点
//           并进消费者, 一组 = 一个融合节点 (Contract Fuse 程序, 外部输入走 in[0..n_in)), 中间量不落平面.
//           被并的节点不再出现在 nodes / keys 里 —— 要按 Expr 子树找中间节点的调用方传 fuse = false.
//   本头只管结构与槽计划, 不含任何后端, 也不含并行策略 (Run 与 search 的并行方案不同, 各在自己的 evaluator 里).
#pragma once

#include "lib/factor/contract/Fuse.hpp"
#include "lib/factor/expr/Expr.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <string>
#include <vector>

namespace factor::expr {

struct DagNode {
  int op = -1;          // expr::kOps 下标; -1 = 特征叶; 融合节点 = 组末步的算子 (显示 / 归类用, 执行看 fu)
  int feature = -1;     // 叶: Dag::features 下标 (输入平面)
  int n_in = 0;         // 输入数: 算子 = 元数 (N 元含目标叶), 融合 = 外部输入数
  int in[kFuseIn] = {}; // 输入节点下标 (前 n_in 个有效)
  Param p;              // 本节点参数 (融合节点不用, 各步参数在 fu 里)
  Fuse fu;              // 逐点链融合程序; fu.n = 0 = 普通算子节点
  int slot = -1;        // 算子节点的输出槽; 叶 = -1 (直接用输入平面)
};
static_assert(kFuseIn >= kMaxIn, "输入槽要盖住算子的元数上限");

struct Dag {
  std::vector<DagNode> nodes;        // 后序拓扑, 根 = 末节点
  std::vector<std::string> keys;     // 节点子树规范串 (下标同 nodes): 外部按 Expr 子树 (expr::to_string(e, ei)) 找节点
  std::vector<std::string> features; // 去重特征 code (首见序), 下标 = 输入平面下标
  std::vector<int> roots;            // build_forest: roots[k] = 第 k 个 Expr 的根节点 (可重复); build: 空
  int n_slots = 0;
  int n_ops = 0;

  int root() const {
    assert(!nodes.empty());
    return static_cast<int>(nodes.size()) - 1;
  }
  bool is_root(int i) const {
    for (int r : roots)
      if (r == i)
        return true;
    return false;
  }
  // 节点 r 的子树 (含 r, 升序; 拓扑序 ⇒ 逆扫一遍)
  std::vector<int> subtree(int r) const;
};
// 可融合的逐点算子 = 定元 POINT × SELF (融合步只有 3 个实参槽; N 元 TsLinFix 自成节点)
inline bool pointwise(int op) {
  const expr::OpInfo &o = expr::kOps[op];
  return o.t == T::POINT && o.a == A::SELF && !expr::nary(o);
}

// 活性分析 + 槽分配 (build 末尾调; 改参数不改结构则不必重做). keep_roots 见文件头 build_forest
void plan(Dag &d, bool keep_roots = false);
Dag build(const expr::Expr &e, bool fuse = true);

// 按指定子树种根, 不复制或重解析表达式。
struct DagRoot {
  const Expr &e;
  int node = 0;
};
Dag build_forest(const std::vector<DagRoot> &es, bool keep_roots = false);

} // namespace factor::expr
