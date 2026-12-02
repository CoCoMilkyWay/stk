// find.notes — 查全局记录: kind / query / n / skip → 不给 kind: 每类一张概览表; 给 kind: 每条一节全文 → 列表版式
#include "gui/task_agent/Notes.hpp"
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/find/Find.hpp"

#include <algorithm>

namespace GUI::Agent {

using json = nlohmann::ordered_json;

namespace {

// 检索面: 记录的各栏 (小写)
std::string hay_of(const Note &x) {
  std::string hay;
  for (const auto &[k, v] : x.fields.items())
    hay += v.get_ref<const std::string &>() + '\n';
  return text::lower(hay);
}

// 作用域 "池 / 层 / 持有期" 写成 "池 · 层 · 持有期"
std::string scope_text(std::string s) {
  for (size_t p = s.find(" / "); p != std::string::npos; p = s.find(" / ", p))
    s.replace(p, 3, " · ");
  return s;
}

} // namespace

ToolOut FindNotes(const Call &c, Seat &s) {
  const std::string kind = c.str("kind");
  const int n = c.num("n"), skip = c.num("skip");
  auto res = std::make_shared<Res>();
  Res &R = *res;
  // 所选各类的记录摊平 (类序, 类内新到旧) 一起过 query, 命中再按类分回
  struct Group {
    NoteKind k;
    int hit = 0;
    std::vector<const Note *> items;
  };
  std::vector<Group> gs;
  std::vector<std::pair<size_t, const Note *>> flat; // (组, 记录)
  std::vector<std::string> hays;
  for (const NoteKind k : kVals<NoteKind>) {
    if (!kind.empty() && kind != def(k).id)
      continue;
    gs.push_back({k});
    const std::vector<Note> &v = s.notes.of(k);
    for (auto it = v.rbegin(); it != v.rend(); ++it)
      flat.emplace_back(gs.size() - 1, &*it), hays.push_back(hay_of(*it));
  }
  const text::Match mt = text::match(c.str("query"), flat.size(), [&](size_t i) -> const std::string & { return hays[i]; });
  for (const size_t i : mt.hits)
    if (Group &g = gs[flat[i].first]; g.hit++ >= skip && static_cast<int>(g.items.size()) < n)
      g.items.push_back(flat[i].second);
  const std::string q = c.str("query").empty() ? "" : " (query 命中)";
  std::string count, gist, rest;
  for (const Group &g : gs) {
    count += (count.empty() ? "" : " · ") + std::string(def(g.k).cn) + " " + std::to_string(g.hit) + " 条";
    gist += (gist.empty() ? "" : " · ") + std::string(def(g.k).cn) + " " + std::to_string(g.hit);
    if (skip + static_cast<int>(g.items.size()) < g.hit)
      rest += (rest.empty() ? "" : " · ") + std::string(def(g.k).cn) + " 共 " + std::to_string(g.hit) + " 条";
  }
  if (mt.hits.empty()) {
    if (c.str("query").empty())
      R.list(gist), R.pg.line("还没有记录");
    else
      R.none(), R.pg.line(mt.none_line());
    return Done(std::move(res));
  }
  R.list(gist);
  // 没列完的各类并成一行 (skip 各类同用)
  const auto tail = [&] {
    if (!rest.empty())
      R.pg.bullets({"没列完: " + rest + ", 接着看 skip=" + std::to_string(skip + n)});
  };
  if (kind.empty()) {
    R.pg.h3("命中").bullets({mt.loose_note() + count + q + "; 各类列最近 " + std::to_string(n) + " 条, 新到旧; 要看全文就给 `kind`"});
    R.pg.h3("列表");
    for (const Group &g : gs) {
      R.pg.h4(def(g.k).cn);
      if (g.items.empty()) {
        R.pg.bullets({"(无)"});
        continue;
      }
      Tab t{{"编号", "日期", "作用域", "标题", "附议"}, {}};
      for (const Note *x : g.items)
        t.rows.push_back({x->id, x->time.substr(0, 10), scope_text(x->scope), x->title(), std::to_string(s.notes.backers(*x))});
      R.pg.table(std::move(t));
    }
    tail();
    return Done(std::move(res));
  }
  const Group &g = gs.front();
  R.pg.h3("命中").bullets({mt.loose_note() + count + q + ", 新到旧"});
  R.pg.h3("列表");
  for (const Note *x : g.items) {
    R.pg.h4(x->id + " " + x->title());
    const int b = s.notes.backers(*x);
    std::vector<Item> v{x->time.substr(0, 10) + " · " + scope_text(x->scope) + (x->ref.empty() ? "" : " · 附议 " + x->ref) + (b > 0 ? " · 有 " + std::to_string(b) + " 条附议" : "")};
    const std::string body = x->body();
    for (size_t a = 0, e; a < body.size(); a = e + 1) {
      e = std::min(body.find('\n', a), body.size());
      if (e > a)
        v.emplace_back(body.substr(a, e - a));
    }
    R.pg.bullets(std::move(v));
  }
  tail();
  return Done(std::move(res));
}

Draw SampleFindNotesList(Feed &) { return {.tool = Tool::FindNotes}; }

Draw SampleFindNotesFull(Feed &p) {
  return {.tool = Tool::FindNotes, .args = {{"kind", def(kVals<NoteKind>[static_cast<size_t>(p.below(static_cast<int>(kNum<NoteKind>)))]).id}}};
}

} // namespace GUI::Agent
