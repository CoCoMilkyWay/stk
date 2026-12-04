// Notes — 见头文件
#include "gui/task_agent/Notes.hpp"
#include "disk/Disk.hpp"
#include "gui/task_agent/Text.hpp"

#include <algorithm>
#include <cassert>
#include <sstream>
#include <utility>

namespace GUI::Agent {

// =============================================================================
// 跨会话全局记录板 Notes
// =============================================================================
namespace {

using json = nlohmann::ordered_json;

disk::Key note_key(bool test, NoteKind k) { return {.test = test, .name = def(k).id}; }

json line_of(const Note &x) {
  return {{"id", x.id}, {"time", x.time}, {"scope", x.scope}, {"session", x.session}, {"step", x.step}, {"ref", x.ref}, {"fields", x.fields}};
}

std::string hay_in(const json &fields) {
  std::string hay;
  for (const auto &[k, v] : fields.items())
    hay += v.get_ref<const std::string &>() + '\n';
  return text::lower(hay);
}

} // namespace

NoteKind NoteOf(Tool t) {
  for (const NoteKind k : kVals<NoteKind>)
    if (def(k).tool == t)
      return k;
  assert(false && "不是提交记录的工具");
  return NoteKind::Feature;
}

// 正文: 标题之外的各栏 "中文名: 值" 一行一项 (参数表序; 空的不写)
std::string Note::body() const {
  std::string s;
  for (const ArgDef &a : ArgsOfTool(def(kind).tool)) {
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
    if (!disk::exists(disk::AgentNoteFile, note_key(test, k)))
      continue;
    std::istringstream f(disk::read(disk::AgentNoteFile, note_key(test, k)));
    for (std::string line; std::getline(f, line);) {
      if (line.empty())
        continue;
      const json j = json::parse(line);
      v.push_back({.kind = k,
                   .id = j.at("id").get<std::string>(),
                   .time = j.at("time").get<std::string>(),
                   .scope = j.at("scope").get<std::string>(),
                   .session = j.at("session").get<std::string>(),
                   .ref = j.at("ref").get<std::string>(),
                   .step = j.at("step").get<int>(),
                   .fields = j.at("fields"),
                   .hay = hay_in(j.at("fields"))});
      assert(v.back().fields.contains("title"));
    }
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
  const NoteKind k = NoteOf(c.tool);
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
  disk::append(disk::AgentNoteFile, note_key(test_, k), line_of(x).dump());
  v.push_back(std::move(x));
  return v.back();
}

void Notes::rewrite(NoteKind k) const {
  std::string s;
  for (const Note &x : of(k))
    s += line_of(x).dump() + "\n";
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

std::string NotesBrief(const Notes &notes, const std::string &scope) {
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

} // namespace GUI::Agent
