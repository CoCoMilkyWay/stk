#pragma once

// =============================================================================
// Notes — 跨会话全局记录板 (I / F / B)
// =============================================================================
//   Notes  跨会话全局记录 (output/agent/<main|test>/notes/<类>.jsonl):
//            发现 (I) / 特征申请 (F) / 问题 (B, bug 与 idea, 含工具申请); 研究员看过可逐条删; 回退时 drop 删掉对应步提的
//   类的 id = 提它的 note 组 op (note.insight / note.feature / note.issue) = find.notes 的 kind
// =============================================================================

#include "gui/task_agent/Enum.hpp"
#include "gui/task_agent/Tools.hpp"
#include "nlohmann/json.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace GUI::Agent {

enum class NoteKind : uint8_t { Insight,
                                Feature,
                                Issue };
struct NoteKindDef {
  const char *id, *cn;
  char prefix;
  Tool tool;
};
inline constexpr NoteKindDef kNoteKinds[] = {{"insight", "发现", 'I', Tool::NoteInsight},
                                             {"feature", "特征申请", 'F', Tool::NoteFeature},
                                             {"issue", "问题", 'B', Tool::NoteIssue}};
AGENT_ROWS(NoteKind, kNoteKinds, Issue);
constexpr bool note_kinds_ok() {
  for (const NoteKindDef &k : kNoteKinds)
    if (def(k.tool).box != Box::Note || def(k.tool).op() != k.id)
      return false;
  return true;
}
static_assert(note_kinds_ok(), "记录的类 id = 提它的 note 组 op");
NoteKind NoteOf(Tool t);

struct Note {
  NoteKind kind;
  std::string id, time, scope, session, ref;
  int step = 0; // 会话里提它的那一步
  nlohmann::ordered_json fields;
  std::string hay; // 检索面: 各栏 (小写, find.notes 的 query 查它)
  std::string title() const { return fields.at("title").get<std::string>(); }
  std::string body() const;
};

class Notes {
public:
  void load(bool test);
  bool loaded(bool test) const { return test_ == static_cast<int>(test); }
  const std::vector<Note> &of(NoteKind k) const { return notes_[k]; }
  const Note *find(NoteKind k, const std::string &id) const;
  int backers(const Note &n) const;
  std::string next(NoteKind k) const; // 下一条的编号
  const Note &add(const Call &c, std::string scope, std::string session, int step);
  void erase(NoteKind k, const std::string &id); // 附议它的改为独立一条
  std::vector<const Note *> filed(const std::string &session, int from = 1) const;
  void drop(const std::string &session, int from);

private:
  void rewrite(NoteKind k) const;
  int test_ = -1;
  Per<NoteKind, std::vector<Note>> notes_;
};

std::string NotesBrief(const Notes &notes, const std::string &scope);

} // namespace GUI::Agent
