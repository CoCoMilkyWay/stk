// find.notes — 查全局记录: 输入 kind / scope / query / n / skip → NotesRes (各类条数与标题, 或一类逐条全文; 每类新到旧跳过 skip 条列 n 条) → 原文; 展示见 ui/find/FindNotes.cpp
#include "gui/task_agent/Prompt.hpp"
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/Find.hpp"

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

std::string relation(const Notes &notes, const Note &x) {
  std::string s;
  if (!x.ref.empty())
    s += " · 附议 " + x.ref;
  if (const int b = notes.backers(x); b > 0)
    s += " · 有 " + std::to_string(b) + " 条附议";
  return s;
}

} // namespace

std::string NotesRes::text() const {
  const std::string filter = (here ? std::string(" · 只看本作用域") : std::string()) + (query ? std::string(" · query 命中") : std::string());
  const auto head = [&](const Group &g) { return "## " + std::string(def(g.kind).cn) + " (" + std::to_string(g.hit) + " 条" + filter + ", 新到旧)\n"; };
  const auto tail = [&](const Group &g) { return ListTail(g.hit, skip, static_cast<int>(g.items.size())); };
  std::string s;
  if (kind.empty()) {
    for (const Group &g : groups) {
      s += head(g);
      for (const Item &x : g.items)
        s += "- " + x.id + " · " + x.time.substr(0, 10) + " · " + x.scope + " · " + x.title + x.relation + "\n";
      s += (g.items.empty() && !g.hit ? "(无)\n" : tail(g)) + "\n";
    }
    return s + "要看全文就给 kind\n";
  }
  const Group &g = groups.front();
  s += head(g);
  if (!g.hit)
    return s + "(无)\n";
  for (const Item &x : g.items) {
    s += "\n### " + x.id + " " + x.title + "\n- " + x.time + " · " + x.scope + x.relation + "\n";
    for (const std::string &b : x.body)
      s += "- " + b + "\n";
  }
  return s + tail(g);
}

std::string NotesRes::title() const {
  std::string s;
  for (const Group &g : groups)
    s += (s.empty() ? "" : " · ") + std::string(def(g.kind).cn) + " " + std::to_string(g.hit) + " 条";
  return s + (here ? " · 只看本作用域" : "") + (query ? " · query 命中" : "");
}

ToolOut FindNotes(const Call &c, Seat &s) {
  auto res = std::make_shared<NotesRes>();
  NotesRes &R = *res;
  R.kind = c.str("kind"), R.skip = c.num("skip");
  const int n = c.num("n");
  const std::string scope = c.str("scope") == "here" ? s.scope : std::string();
  const std::vector<std::string> ws = text::words(c.str("query"));
  R.here = !scope.empty(), R.query = !ws.empty();
  const auto group = [&](NoteKind k) {
    NotesRes::Group g{.kind = k};
    const std::vector<Note> &v = s.notes.of(k);
    for (auto it = v.rbegin(); it != v.rend(); ++it) {
      if ((!scope.empty() && it->scope != scope) || !matches(*it, ws))
        continue;
      if (g.hit++ < R.skip || static_cast<int>(g.items.size()) >= n)
        continue;
      NotesRes::Item x{it->id, it->time, it->scope, it->title(), relation(s.notes, *it), {}};
      const std::string b = it->body();
      for (size_t a = 0, e; a < b.size(); a = e + 1) {
        e = b.find('\n', a);
        x.body.push_back(b.substr(a, e - a));
      }
      g.items.push_back(std::move(x));
    }
    R.groups.push_back(std::move(g));
  };
  if (R.kind.empty())
    for (const NoteKind k : kVals<NoteKind>)
      group(k);
  else
    group(IdOf<NoteKind>(R.kind));
  return Done(std::move(res));
}

json SampleFindNotes(Feed &p) {
  return {{"kind", p.pick(Tool::FindNotes, "kind")}, {"scope", p.coin(0.3) ? "here" : "all"}, {"query", ""}, {"n", 10 + p.below(10)}};
}

} // namespace GUI::Agent
