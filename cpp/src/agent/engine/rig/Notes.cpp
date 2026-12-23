#include "agent/engine/rig/Notes.hpp"
#include "agent/engine/base/Text.hpp"
#include "lib/base/text/Str.hpp"
#include "lib/disk/Disk.hpp"

#include <algorithm>
#include <cassert>
#include <sstream>
#include <utility>

namespace agent {

// ============================================================================
// 跨会话全局记录板 Notes
// ============================================================================
// 一条一行 (jsonl): 类别 = 文件, 检索面 hay 由 fields 派生, 都不落
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Note, id, time, scope, session, step, ref, fields)

namespace {

using json = nlohmann::ordered_json;

disk::Key note_key(bool test, NoteKind k) { return {.test = test, .name = def(k).id}; }

std::string hay_in(const json &fields) {
  std::string hay;
  for (const auto &[k, v] : fields.items())
    hay += v.get_ref<const std::string &>() + '\n';
  return base::str::lower(hay);
}

} // namespace

NoteKind note_of(Tool t) {
  for (const NoteKind k : kVals<NoteKind>)
    if (def(k).tool == t)
      return k;
  assert(false && "不是提交记录的工具");
  return NoteKind::Feature;
}

// 正文: 标题之外的各栏 "中文名: 值" 一行一项 (参数表序; 空的不写)
std::string Note::body() const {
  std::string s;
  for (const ArgDef &a : args_of_tool(def(kind).tool)) {
    if (std::string_view(a.key) == "title" || !fields.contains(a.key))
      continue;
    if (const std::string &v = fields.at(a.key).get_ref<const std::string &>(); !v.empty())
      s += std::string(a.cn) + ": " + v + "\n";
  }
  return s;
}

void Notes::load(bool test) {
  test_ = static_cast<int>(test);
  for (const NoteKind k : kVals<NoteKind>) {
    std::vector<Note> &v = notes_[k];
    v.clear();
    if (!disk::load(disk::AgentNoteFile, note_key(test, k), [&](const std::string &text) { // 读不回 (坏行 / 缺标题 / 栏不是字串 / 编号不合) → 已删, 同无记录
          std::istringstream f(text);
          for (std::string line; std::getline(f, line);) {
            if (line.empty())
              continue;
            Note &x = v.emplace_back(json::parse(line).get<Note>());
            disk::need(x.fields.is_object() && x.fields.contains("title"), "全局记录: 缺标题");
            disk::need(x.id.size() > 1 && x.id[0] == def(k).prefix && std::all_of(x.id.begin() + 1, x.id.end(), [](char c) { return c >= '0' && c <= '9'; }), "全局记录: 编号不合");
            x.kind = k, x.hay = hay_in(x.fields);
          }
          return true;
        }))
      v.clear();
  }
}

const Note *Notes::find(NoteKind k, const std::string &id) const {
  const std::vector<Note> &v = of(k);
  const auto it = std::find_if(v.begin(), v.end(), [&](const Note &x) { return x.id == id; });
  return it == v.end() ? nullptr : &*it;
}

int Notes::backers(const Note &n) const {
  const std::vector<Note> &v = of(n.kind);
  return static_cast<int>(std::count_if(v.begin(), v.end(), [&](const Note &x) { return x.ref == n.id; }));
}

std::string Notes::next(NoteKind k) const {
  int no = 0;
  for (const Note &x : of(k))
    no = std::max(no, std::stoi(x.id.substr(1)));
  return def(k).prefix + std::to_string(no + 1);
}

const Note &Notes::add(const Call &c, std::string scope, std::string session, int step) {
  assert(test_ >= 0 && "先 load");
  const NoteKind k = note_of(c.tool);
  std::vector<Note> &v = notes_[k];
  Note x{.kind = k,
         .id = next(k),
         .time = text::local("%Y-%m-%d %H:%M"),
         .scope = std::move(scope),
         .session = std::move(session),
         .ref = c.str("ref"),
         .step = step,
         .fields = c.args};
  x.fields.erase("ref");
  x.hay = hay_in(x.fields);
  assert(x.ref.empty() || find(k, x.ref));
  v.push_back(std::move(x));
  rewrite(k); // 整份原子替换 (追加写被杀会留半行)
  return v.back();
}

void Notes::rewrite(NoteKind k) const {
  std::string s;
  for (const Note &x : of(k))
    s += json(x).dump() + "\n";
  disk::write(disk::AgentNoteFile, note_key(test_, k), s);
}

void Notes::erase(NoteKind k, const std::string &id) {
  assert(test_ >= 0 && "先 load");
  std::vector<Note> &v = notes_[k];
  const size_t n = std::erase_if(v, [&](const Note &x) { return x.id == id; });
  assert(n == 1);
  for (Note &x : v)
    if (x.ref == id)
      x.ref.clear();
  rewrite(k);
}

std::vector<const Note *> Notes::filed(const std::string &session, int from) const {
  std::vector<const Note *> out;
  for (const std::vector<Note> &v : notes_)
    for (const Note &x : v)
      if (x.session == session && x.step >= from)
        out.push_back(&x);
  return out;
}

void Notes::drop(const std::string &session, int from) {
  assert(test_ >= 0 && "先 load");
  for (const NoteKind k : kVals<NoteKind>)
    if (std::erase_if(notes_[k], [&](const Note &x) { return x.session == session && x.step >= from; }) > 0)
      rewrite(k);
}

std::string notes_brief(const Notes &notes, const std::string &scope) {
  std::string s;
  bool first = true;
  for (const NoteKind k : kVals<NoteKind>) {
    const std::vector<Note> &v = notes.of(k);
    s += (first ? "" : " · ") + std::string(def(k).cn()) + " " + std::to_string(v.size());
    first = false;
    if (k == NoteKind::Insight)
      s += " (本作用域 " + std::to_string(std::count_if(v.begin(), v.end(), [&](const Note &x) { return x.scope == scope; })) + ")";
  }
  return s;
}

} // namespace agent
