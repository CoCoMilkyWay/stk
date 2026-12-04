#pragma once

// =============================================================================
// List — 列表型结果的骨架 (find.* / doc.reports / doc.factors 同一套): 命中 → 窗口 → 版式
// =============================================================================
//   命中: 项的序列 (各自带检索面 hay) 过调用的 query (text::match: 全中 → 放宽为含任一词 → 各词单独命中数); 工具把命中再滤 / 并组成可列的项
//   窗口: 可列的项交 found 定数, page(项) = [skip, skip + n) 那一段; 没列完给接着看的 skip
//   版式: ### 命中 ([放宽] + 计数 + 排序 · 窗口) → [### 版图] → ### 列表 → #### 节 + 口径 + 表 → 没列完
//         没得列 = 无命中 (query 零命中: 各词单独命中数; 本工具的 none 模式) ⇄ 共 0 (一句为什么; 同有得列的模式)
//   结果 = 列表型 Res (Res::list: 一句关键数既是一行也是折叠)
// =============================================================================

#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Kit.hpp"

#include <algorithm>
#include <cassert>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Agent {

struct List {
  // 计数的写法: 命中一节 "<where><计数><noun><aside>; [<order>, ]<window>" ⇄ 一行 "<计数><noun><top><aside>"
  struct Head {
    std::string where;  // 在哪 (只在命中一节)
    std::string noun;   // 单位后的名词
    std::string aside;  // 计数后的补充 (两处都写)
    std::string order;  // 排序 (空 = 原序)
    std::string window; // 窗口 (空 = 按 skip / n)
    std::string top;    // 首项 (只在一行)
  };

  std::string query;
  Mode mode;        // 有得列的模式
  const char *unit; // 计数单位 (个 / 组 / 篇 / 条)
  int skip, n;
  text::Match mt;
  int all = 0; // 可列的项数 (found 定)

  template <class V>
  List(const Call &c, Mode m, const char *u, const V &items) : query(c.str("query")), mode(m), unit(u), skip(c.num("skip")), n(c.num("n")), mt(text::match(query, items)) {}

  int end() const { return std::min(all, skip + n); } // 窗口末 (不含)
  int shown() const { return std::max(0, end() - skip); }

  // 计数: "<where>共 N <unit><noun>" / "<where>命中 "q" 的 N <unit><noun>"
  std::string count(const std::string &where, const std::string &noun) const {
    return where + (query.empty() ? "共 " : "命中 \"" + query + "\" 的 ") + text::thou(all) + " " + unit + noun;
  }
  // 窗口: "列前 k <unit>" / "列第 s <unit>起的 k <unit>"
  std::string window() const {
    const std::string k = std::to_string(shown()) + " " + unit;
    return skip ? "列第 " + std::to_string(skip + 1) + " " + unit + "起的 " + k : "列前 " + k;
  }

  // 没得列: query 零命中 = 无命中 (各词单独命中数 + more); 否则 = 共 0 + why
  ResPtr nothing(const std::string &why, const std::string &more = {}) const {
    auto r = std::make_shared<Res>();
    if (const Mode none = ModeIn(def(mode).box(), "none"); !query.empty() && mt.hits.empty())
      r->list(none, def(none).cn), r->pg.line(mt.none_line(more));
    else
      r->list(mode, std::string("共 0 ") + unit), r->pg.line(why);
    return r;
  }
  // 有得列 (k 项): 列表型结果 (一行 = 计数 + 首项) + ### 命中 ([放宽] + 计数 + 排序 · 窗口)
  ResPtr found(size_t k, const Head &h) {
    all = static_cast<int>(k);
    auto r = std::make_shared<Res>();
    r->list(mode, count("", h.noun) + h.top + h.aside);
    r->pg.h3("命中").bullets({mt.loose_note() + count(h.where, h.noun) + h.aside + "; " + (h.order.empty() ? "" : h.order + ", ") + (h.window.empty() ? window() : h.window)});
    return r;
  }
  // 窗口里的项
  template <class T>
  std::span<const T> page(const std::vector<T> &v) const {
    assert(v.size() == static_cast<size_t>(all) && "项数即 found 定的数");
    return std::span<const T>(v).subspan(static_cast<size_t>(std::min(skip, all)), static_cast<size_t>(shown()));
  }
  // ### 列表 → #### 节 + 口径 + 表 → 没列完
  void table(Res &r, const std::string &h4, std::vector<Item> caliber, Tab t) const {
    r.pg.h3("列表").h4(h4).bullets({How(std::move(caliber))}).table(std::move(t));
    if (const std::string tl = text::tail(unit, all, skip, shown()); !tl.empty())
      r.pg.bullets({tl});
  }
};

} // namespace GUI::Agent
