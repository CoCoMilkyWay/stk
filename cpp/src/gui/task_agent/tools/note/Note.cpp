// 记录 (note.insight / note.feature / note.issue): 三个子操作同一套落记录 → 编号一行; ref 不成 = 没做成
#include "gui/task_agent/tools/note/Note.hpp"
#include "gui/task_agent/Notes.hpp"
#include "gui/task_agent/tools/Feed.hpp"

namespace GUI::Agent {

using json = nlohmann::ordered_json;

namespace {

ToolOut file(const Call &c, Seat &s) {
  const NoteKind k = NoteOf(c.tool);
  const std::string ref = c.str("ref");
  if (!ref.empty() && !s.notes.find(k, ref))
    return Fail("ref: 没有" + std::string(def(k).cn) + " " + ref + "; ref 写 find.notes 里同类已有一条的编号 (编号首字母 " + def(k).prefix + "), 新提的不写",
                "没有" + std::string(def(k).cn) + " " + ref);
  const std::string id = s.dry ? s.notes.next(k) : s.notes.add(c, catalog::label(s.desk.scope()), s.session, s.me).id;
  auto r = std::make_shared<NoteRes>();
  r->gist = "已记为 " + id + (ref.empty() ? "" : " (附议 " + ref + ")");
  r->pg.line(r->gist + "; 全局可见: 研究员在界面里看, 后续会话用 find.notes 查得到");
  return Done(std::move(r));
}

} // namespace

ToolOut NoteInsight(const Call &c, Seat &s) { return file(c, s); }
ToolOut NoteFeature(const Call &c, Seat &s) { return file(c, s); }
ToolOut NoteIssue(const Call &c, Seat &s) { return file(c, s); }
std::string HeadNoteInsight(const Call &c) { return c.text(); }
std::string HeadNoteFeature(const Call &c) { return c.text(); }
std::string HeadNoteIssue(const Call &c) { return c.text(); }

Draw SampleNoteInsight(Feed &p) {
  const std::vector<std::string> refs = p.refs(1);
  return {.tool = Tool::NoteInsight,
          .args = {{"title", "示例: 尾盘信号在次日开盘前兑现完"},
                   {"evidence", (refs.empty() ? StepTag(1) : refs.front()) + " view 因子模式的开仓前后: 持有期末与当日收盘持平"},
                   {"reach", "本作用域; 其他持有期没验证"},
                   {"use", "尾盘类因子不宜配长持有期"}}};
}

Draw SampleNoteFeature(Feed &p) {
  return {.tool = Tool::NoteFeature,
          .args = {{"title", "示例: 撤单前挂单存续时长"},
                   {"define", "lob 逐笔撤单: 每笔撤单距其挂出的交易秒, 按分钟取中位数; 日内可见"},
                   {"mechanism", "短存续撤单多 = 试探性挂单 / 幌骗, 可能预示短期反转"},
                   {"gap", "现有叶只有撤单额与笔数, 没有存续时长 (查过 " + p.leaf() + ")"}}};
}

Draw SampleNoteIssue(Feed &p) {
  return {.tool = Tool::NoteIssue, .args = {{"title", "示例: 想按行业看分层"}, {"type", p.coin(0.5) ? "idea" : "bug"}, {"detail", "现在怎样、改成怎样、为什么"}}};
}

Draw SampleNoteFail(Feed &) {
  return {.tool = Tool::NoteFeature,
          .args = {{"title", "示例: 大单挂单存续时长"}, {"define", "…"}, {"mechanism", "…"}, {"gap", "…"}, {"ref", std::string(1, def(NoteKind::Feature).prefix) + "9999"}}};
}

} // namespace GUI::Agent
