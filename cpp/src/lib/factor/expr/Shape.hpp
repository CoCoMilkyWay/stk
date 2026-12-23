#pragma once

#include "lib/factor/expr/Expr.hpp"

#include <map>

namespace factor::expr::detail {

// 写法号 (文件头 复用): 同一写法的节点同号, 号按首见序; 叶 = 同 code, 算子 = 同名同参数段且子写法依次相同 (目标叶不入: 由父的 h 定)
struct Shape {
  std::vector<int> id;  // 节点 → 写法号 (-1 = 未算)
  std::vector<int> rep; // 写法号 → 首见节点
  explicit Shape(const Expr &e) : id(e.nodes.size(), -1), e_(e) {}
  int of(int i);

private:
  const Expr &e_;
  std::map<std::string, int> m_;
};

} // namespace factor::expr::detail
