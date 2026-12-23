// find.notes — 查全局记录: kind / query / n / skip → 不给 kind: 每类一张概览表; 给 kind: 每条一节全文 → 列表版式 (窗口按类各取)
#include "agent/engine/rig/Notes.hpp"
#include "agent/engine/rig/Feed.hpp"
#include "agent/engine/rig/List.hpp"
#include "features/engine/store/file/Pools.hpp"
#include "lib/base/text/Str.hpp"

namespace agent {

namespace {

// 作用域 "池 / 层 / 持有期" 写成 "池显示名 · 层 · 持有期" (记录跨池表留存: 池已不在当前池表的照写池名)
std::string scope_text(std::string s) {
  const size_t e = s.find(" / ");
  const std::string_view pool = std::string_view(s).substr(0, e);
  for (const features::store::PoolDef &d : features::store::feature_pools())
    if (d.name == pool) {
      s.replace(0, pool.size(), d.name_cn);
      break;
    }
  for (size_t p = s.find(" / "); p != std::string::npos; p = s.find(" / ", p))
    s.replace(p, 3, " · ");
  return s;
}

} // namespace

ResPtr run_find_notes(const Call &c, Seat &s) {
  const std::string kind = c.str("kind");
  // 所选各类的记录摊平 (类序, 类内新到旧) 一起过 query, 命中再按类分回
  struct Group {
    NoteKind k;
    int hit = 0;
    std::vector<const Note *> items;
  };
  std::vector<Group> gs;
  std::vector<const Note *> flat;
  std::vector<size_t> group; // [flat] 所在组
  for (const NoteKind k : kVals<NoteKind>) {
    if (!kind.empty() && kind != def(k).id)
      continue;
    gs.push_back({k});
    const std::vector<Note> &v = s.notes.of(k);
    for (auto it = v.rbegin(); it != v.rend(); ++it)
      flat.push_back(&*it), group.push_back(gs.size() - 1);
  }
  List ls(c, kind.empty() ? Mode::FindNotesList : Mode::FindNotesFull, "条", flat);
  if (ls.mt.hits.empty())
    return ls.nothing("还没有记录");
  for (const size_t i : ls.mt.hits)
    if (Group &g = gs[group[i]]; g.hit++ >= ls.skip && static_cast<int>(g.items.size()) < ls.n)
      g.items.push_back(flat[i]);
  std::string count, rest;
  for (const Group &g : gs) {
    count += (count.empty() ? "" : " · ") + std::string(def(g.k).cn()) + " " + std::to_string(g.hit) + " 条";
    if (ls.skip + static_cast<int>(g.items.size()) < g.hit)
      rest += (rest.empty() ? "" : " · ") + std::string(def(g.k).cn()) + " 共 " + std::to_string(g.hit) + " 条";
  }
  // 窗口按类各取 (skip / n 各类同用)
  const std::string window = std::string(kind.empty() ? "各类" : "") + (ls.skip ? "跳过最新 " + std::to_string(ls.skip) + " 条后" : "") +
                             (kind.empty() ? "至多列 " + std::to_string(ls.n) + " 条; 要看全文就给 `kind`" : "列 " + std::to_string(gs.front().items.size()) + " 条");
  ResPtr res = ls.found(ls.mt.hits.size(), {.where = kind.empty() ? std::string("全局记录") : std::string(def(gs.front().k).cn()), .aside = kind.empty() ? " (" + count + ")" : std::string(), .order = "新到旧", .window = window});
  Res &R = *res;
  R.pg.h3("列表");
  if (kind.empty()) {
    for (const Group &g : gs) {
      R.pg.h4(def(g.k).cn());
      if (g.items.empty()) {
        R.pg.bullets({"(无)"});
        continue;
      }
      Tab t{{"编号", "日期", "作用域", "标题", "附议"}, {}};
      for (const Note *x : g.items)
        t.rows.push_back({x->id, x->time.substr(0, 10), scope_text(x->scope), x->title(), std::to_string(s.notes.backers(*x))});
      R.pg.table(std::move(t));
    }
  } else {
    for (const Note *x : gs.front().items) {
      R.pg.h4(x->id + " " + x->title());
      const int b = s.notes.backers(*x);
      std::vector<Item> v{x->time.substr(0, 10) + " · " + scope_text(x->scope) + (x->ref.empty() ? "" : " · 附议 " + x->ref) + (b > 0 ? " · 有 " + std::to_string(b) + " 条附议" : "")};
      const std::string body = x->body();
      for (const std::string_view line : base::str::lines(body))
        if (!line.empty())
          v.emplace_back(std::string(line));
      R.pg.bullets(std::move(v));
    }
  }
  if (!rest.empty()) // 没列完的各类并成一行 (skip 各类同用)
    R.pg.bullets({"没列完: " + rest + ", 接着看 skip=" + std::to_string(ls.skip + ls.n)});
  return res;
}

template <>
Draw sample<Mode::FindNotesList>(Feed &) { return {.tool = Tool::FindNotes}; }

template <>
Draw sample<Mode::FindNotesFull>(Feed &p) {
  return {.tool = Tool::FindNotes, .args = {{"kind", def(kVals<NoteKind>[static_cast<size_t>(p.below(static_cast<int>(kNum<NoteKind>)))]).id}}};
}

} // namespace agent
