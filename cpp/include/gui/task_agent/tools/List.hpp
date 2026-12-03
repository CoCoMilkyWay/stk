#pragma once

// =============================================================================
// List — 列表型结果的骨架 (find.* / doc.reports / doc.factors 同一套): 命中 → 窗口 → 版式
// =============================================================================
//   命中: 调用的 query 过检索 (text::match: 全中 → 放宽为含任一词 → 各词单独命中数); 可列的 all 项 = 命中数 (工具可再滤 / 并组后改写)
//   窗口: [skip, end()) = 调用的 skip / n; 没列完给接着看的 skip
//   版式: ### 命中 ([放宽] + 计数 + 窗口) → [### 版图] → ### 列表 → #### 节 + 口径 + 表 → 没列完
//         没得列 = 无命中 (query 零命中: 各词单独命中数) ⇄ 共 0 (一句为什么)
//   结果 = 列表型 Res (Res::list: 一句关键数既是一行也是折叠)
// =============================================================================

#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Kit.hpp"

#include <algorithm>
#include <memory>
#include <string>
#include <utility>

namespace GUI::Agent {

struct List {
  std::string query;
  const char *unit; // 计数单位 (个 / 组 / 篇 / 条)
  int skip, n;
  text::Match mt;
  int all; // 可列的项数

  template <class Hay>
  List(const Call &c, const char *u, size_t N, Hay hay)
      : query(c.str("query")), unit(u), skip(c.num("skip")), n(c.num("n")), mt(text::match(query, N, hay)), all(static_cast<int>(mt.hits.size())) {}

  int end() const { return std::min(all, skip + n); } // 窗口末 (不含)
  int shown() const { return std::max(0, end() - skip); }

  // 计数一句: "<where>共 N <unit><noun>" / "<where>命中 "q" 的 N <unit><noun>"
  std::string count(const std::string &where, const std::string &noun = {}) const {
    return where + (query.empty() ? "共 " : "命中 \"" + query + "\" 的 ") + text::thou(all) + " " + unit + noun;
  }
  // 窗口一句: "列前 k <unit>" / "列第 s <unit>起的 k <unit>"
  std::string window() const {
    const std::string k = std::to_string(shown()) + " " + unit;
    return skip ? "列第 " + std::to_string(skip + 1) + " " + unit + "起的 " + k : "列前 " + k;
  }

  // 没得列 (all = 0): query 零命中 = 无命中 (各词单独命中数 + more); 否则 = 共 0 + why
  ResPtr nothing(const std::string &why, const std::string &more = {}) const {
    auto r = std::make_shared<Res>();
    if (!query.empty() && mt.hits.empty())
      r->none(), r->pg.line(mt.none_line(more));
    else
      r->list(std::string("共 0 ") + unit), r->pg.line(why);
    return r;
  }
  // 有得列: 列表型结果 (一句关键数 gist) + ### 命中 ([放宽] + what)
  ResPtr found(std::string gist, const std::string &what) const {
    auto r = std::make_shared<Res>();
    r->list(std::move(gist));
    r->pg.h3("命中").bullets({mt.loose_note() + what});
    return r;
  }
  // ### 列表 → #### 节 + 口径 + 表 → 没列完
  void table(Res &r, const std::string &h4, const std::string &caliber, Tab t) const {
    r.pg.h3("列表").h4(h4).bullets({"口径: " + caliber}).table(std::move(t));
    if (const std::string tl = text::tail(unit, all, skip, shown()); !tl.empty())
      r.pg.bullets({tl});
  }
};

} // namespace GUI::Agent
