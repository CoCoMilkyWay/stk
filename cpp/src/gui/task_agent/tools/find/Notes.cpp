// find.notes — 查全局记录: kind / query / n / skip → 不给 kind: 每类一张概览表; 给 kind: 每条一节全文 → 列表版式
#include "gui/task_agent/Notes.hpp"
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/find/Find.hpp"

#include <algorithm>

namespace GUI::Agent {

using json = nlohmann::ordered_json;

namespace {

bool matches(const Note &x, const std::vector<std::string> &ws) {
  if (ws.empty())
    return true;
  std::string hay;
  for (const auto &[k, v] : x.fields.items())
    hay += v.get_ref<const std::string &>() + '\n';
  hay = text::lower(hay);
  return std::all_of(ws.begin(), ws.end(), [&](const std::string &w) { return text::has_word(hay, w); });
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
  const std::vector<std::string> ws = text::words(c.str("query"));
  auto res = std::make_shared<NotesRes>();
  ListRes &R = *res;
  struct Group {
    NoteKind k;
    int hit = 0;
    std::vector<const Note *> items;
  };
  std::vector<Group> gs;
  for (const NoteKind k : kVals<NoteKind>) {
    if (!kind.empty() && kind != def(k).id)
      continue;
    Group g{k};
    const std::vector<Note> &v = s.notes.of(k);
    for (auto it = v.rbegin(); it != v.rend(); ++it)
      if (matches(*it, ws) && g.hit++ >= skip && static_cast<int>(g.items.size()) < n)
        g.items.push_back(&*it);
    gs.push_back(std::move(g));
  }
  const std::string q = ws.empty() ? "" : " (query 命中)";
  std::string count;
  for (const Group &g : gs)
    count += (count.empty() ? "" : " · ") + std::string(def(g.k).cn) + " " + std::to_string(g.hit) + " 条";
  R.gist = count;
  const int total = static_cast<int>(std::ranges::fold_left(gs, 0, [](int a, const Group &g) { return a + g.hit; }));
  if (!total) {
    R.none = !ws.empty();
    if (R.none)
      R.gist = "无命中";
    R.pg.line(R.none ? "没有命中 query 的记录; 去掉一个词再查" : "还没有记录");
    return Done(std::move(res));
  }
  if (kind.empty()) {
    R.pg.h3("命中").bullets({count + q + "; 各类列最近 " + std::to_string(n) + " 条, 新到旧; 要看全文就给 `kind`"});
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
      if (const std::string tl = find::tail("条", g.hit, skip, static_cast<int>(g.items.size())); !tl.empty())
        R.pg.bullets({tl});
    }
    return Done(std::move(res));
  }
  const Group &g = gs.front();
  R.pg.h3("命中").bullets({count + q + ", 新到旧"});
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
  if (const std::string tl = find::tail("条", g.hit, skip, static_cast<int>(g.items.size())); !tl.empty())
    R.pg.bullets({tl});
  return Done(std::move(res));
}

std::string HeadFindNotes(const Call &c) { return c.text(); }

Draw SampleFindNotesList(Feed &) { return {.tool = Tool::FindNotes}; }

Draw SampleFindNotesFull(Feed &p) {
  return {.tool = Tool::FindNotes, .args = {{"kind", def(kVals<NoteKind>[static_cast<size_t>(p.below(static_cast<int>(kNum<NoteKind>)))]).id}}};
}

} // namespace GUI::Agent
