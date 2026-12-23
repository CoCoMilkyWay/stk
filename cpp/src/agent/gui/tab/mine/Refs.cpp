// Agent → Mine 页: 参考 —— 发给 agent 的特征表 / 算子表 / 工具表 + 本会话要求
#include "agent/gui/tab/mine/Common.hpp"
#include "lib/base/text/Str.hpp"

namespace agent::gui::detail {

// ---- 参考: 发给 agent 的特征表 / 算子表 / 工具表 (等高行) ----
// 人勾开放 (特征 / 算子页同一份): 一帧至多一处改动 (全选 / 全清 = 列出的行, 或单行勾的), 表画完再落;
// 勾满 = 回到全开 (此后新加的也开), 否则白名单
struct Picker {
  const agent::Open &open;
  bool locked;
  std::optional<bool> bulk;                        // 按了全选 / 全清
  std::optional<std::pair<std::string, bool>> one; // 单行勾的 (键, 开关)

  void bar() {
    const char *why = locked ? "有会话 (在走或停着) 时不可改; 关闭会话后改, 下次 新建 生效" : "只动列出的行 (过滤后); 勾满 = 全开, 此后新加的也开; 否则只开勾了的";
    ImGui::BeginDisabled(locked);
    for (const bool on : {true, false}) {
      ImGui::SameLine();
      if (ImGui::Button(on ? "全选" : "全清", btn_size()))
        bulk = on;
      tip(why);
    }
    ImGui::EndDisabled();
  }
  // 一行的开放勾选框; 关着的行字变灰 (到 end)
  void cell(const std::string &key) {
    bool on = open.has(key);
    ImGui::TableNextColumn();
    ImGui::BeginDisabled(locked);
    if (ImGui::Checkbox(("##pick_" + key).c_str(), &on))
      one = {key, on};
    ImGui::EndDisabled();
    if (!open.has(key))
      ImGui::PushStyleColor(ImGuiCol_Text, ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled));
  }
  void end(const std::string &key) const {
    if (!open.has(key))
      ImGui::PopStyleColor();
  }
  // 落: all = 本表全部项, shown = 列出的, key = 项的键; 没改动 = 空
  template <class T>
  std::optional<agent::Open> apply(const std::vector<T> &all, const std::vector<const T *> &shown, std::string T::*key) const {
    if (!bulk && !one)
      return std::nullopt;
    agent::Open o = open;
    if (o.all) {
      o = {false, {}};
      for (const T &x : all)
        o.on.insert(x.*key);
    }
    const auto set = [&](const std::string &k, bool on) {
      if (on)
        o.on.insert(k);
      else
        o.on.erase(k);
    };
    if (bulk)
      for (const T *x : shown)
        set(x->*key, *bulk);
    else
      set(one->first, one->second);
    if (std::ranges::all_of(all, [&](const T &x) { return o.on.contains(x.*key); }))
      o = {};
    return o;
  }
};

// 本层全部叶 (来源未开放的不列), 逐行勾开放给 agent 的
void leaves_panel(TabMineState &s, agent::Scope &sc, const agent::Context &c, bool locked) {
  Picker pk{sc.leaves_of(c.level), locked};
  filter_bar(s.leaf_filter, "leaf");
  std::vector<const agent::Leaf *> shown;
  agent::Per<agent::Src, int> n{}, on{}; // [Src] 列出的叶 / 其中开放的
  for (const agent::Leaf &l : c.all_leaves) {
    if (!sc.has(l.src) || !passes(s.leaf_filter, [&] { return l.code + ' ' + l.name_cn + ' ' + l.desc + ' ' + l.family; }))
      continue;
    shown.push_back(&l);
    ++n[l.src];
    on[l.src] += pk.open.has(l.code);
  }
  pk.bar();
  std::string counts;
  for (const agent::Src src : agent::kVals<agent::Src>)
    if (n[src] > 0)
      counts += (counts.empty() ? "" : " · ") + std::string(agent::def(src).id) + " " + std::to_string(on[src]) + "/" + std::to_string(n[src]);
  ImGui::SameLine();
  ImGui::TextDisabled("开放 / 列出: %s 个叶, 模板里写全名; 悬浮看公式与说明", counts.c_str());
  if (begin_table("##leaves", {"开放", "叶", "中文名", "说明"})) {
    rows(shown.size(), [&](size_t i) {
      const agent::Leaf &l = *shown[i];
      pk.cell(l.code);
      ImGui::TableNextColumn();
      ImGui::TextUnformatted(l.code.c_str());
      if (ImGui::IsItemHovered())
        kit::tip("%s", l.formula.c_str());
      ImGui::TableNextColumn();
      ImGui::TextUnformatted(l.name_cn.c_str());
      ImGui::TableNextColumn();
      one_line(l.desc);
      pk.end(l.code);
    });
    ImGui::EndTable();
  }
  std::optional<agent::Open> next = pk.apply(c.all_leaves, shown, &agent::Leaf::code);
  if (!next)
    return;
  if (next->all)
    sc.leaves.erase(c.level);
  else
    sc.leaves[c.level] = std::move(*next);
}

// 全部算子, 逐行勾开放给 agent 的
void ops_panel(TabMineState &s, agent::Scope &sc, const agent::Context &c, bool locked) {
  Picker pk{sc.ops, locked};
  filter_bar(s.op_filter, "op");
  std::vector<const agent::Op *> shown;
  int on = 0;
  for (const agent::Op &o : c.all_ops) {
    if (!passes(s.op_filter, [&] { return o.name + ' ' + o.name_cn + ' ' + o.note; }))
      continue;
    shown.push_back(&o);
    on += pk.open.has(o.name);
  }
  pk.bar();
  ImGui::SameLine();
  ImGui::TextDisabled("开放 / 列出: %d/%zu 个算子; 悬浮看签名与定义", on, shown.size());
  if (begin_table("##ops", {"开放", "算子", "中文名", "输出域", "说明"})) {
    rows(shown.size(), [&](size_t i) {
      const agent::Op &o = *shown[i];
      pk.cell(o.name);
      ImGui::TableNextColumn();
      ImGui::TextUnformatted(o.name.c_str());
      if (ImGui::IsItemHovered())
        kit::tip("签名: %s\n定义: %s", o.sig.c_str(), o.tex.c_str());
      ImGui::TableNextColumn();
      ImGui::TextUnformatted(o.name_cn.c_str());
      ImGui::TableNextColumn();
      ImGui::TextUnformatted(o.out.c_str());
      ImGui::TableNextColumn();
      one_line(o.note);
      pk.end(o.name);
    });
    ImGui::EndTable();
  }
  if (std::optional<agent::Open> next = pk.apply(c.all_ops, shown, &agent::Op::name))
    sc.ops = std::move(*next);
}

// 工具表 = 系统提示 "工具" 节的同一份 (kTools); 悬浮说明看该工具的 README; ask_human 只在可提问的会话里发给 agent
void tools_panel(TabMineState &s) {
  filter_bar(s.tool_filter, "tool");
  ImGui::SameLine();
  ImGui::TextDisabled("%zu 个调度单元; 悬浮参数看类型与说明, 悬浮工具看说明", agent::kNum<agent::Tool>);
  std::vector<agent::Tool> shown;
  for (const agent::Tool t : agent::kVals<agent::Tool>)
    if (passes(s.tool_filter, [&] { return std::string(agent::def(t).id) + ' ' + agent::def(t).cn; }))
      shown.push_back(t);
  if (!begin_table("##tools", {"工具", "中文名", "执行", "参数", "类别"}))
    return;
  rows(shown.size(), [&](size_t i) {
    const agent::Tool t = shown[i];
    const agent::ToolMeta &m = agent::def(t);
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(m.id);
    tip_long([&] { return box_doc(m.box); });
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(m.cn);
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(agent::def(m.form).cn);
    ImGui::TableNextColumn();
    std::string keys;
    for (const agent::ArgDef &a : args_of_tool(t))
      keys += (keys.empty() ? "" : " ") + std::string(a.key);
    ImGui::TextUnformatted(keys.empty() ? "—" : keys.c_str());
    if (!keys.empty())
      tip_long([&] { return base::str::join(args_of_tool(t), "\n", [](const agent::ArgDef &a) { return arg_text(a); }); });
    ImGui::TableNextColumn();
    ImGui::TextUnformatted((std::string(agent::def(m.cat()).cn) + (t == agent::Tool::AskHuman ? " (只在可提问的会话里给)" : "")).c_str());
  });
  ImGui::EndTable();
}

// 本会话要求: 过程页顶的折叠块 (默认展开, 开会话即折起; 折起时悬浮看全文). 有会话时只读 = 已随首条发出的那份; 其余时候编辑下次 新建 / 自检 要发的
void remark_panel(TabMineState &s, const app::Mine &m) {
  const bool live = m.held();
  const std::string &text = live ? m.setup.remark : s.remark;
  if (s.fold_remark)
    ImGui::SetNextItemOpen(false, ImGuiCond_Always), s.fold_remark = false;
  const std::string label = "本会话要求 · " + (text.empty() ? std::string("无") : chars(text)) + "###remark";
  if (!kit::fold(label.c_str(), ImGuiTreeNodeFlags_DefaultOpen)) {
    if (!text.empty())
      tip_long(text);
    return;
  }
  if (live) {
    text.empty() ? wrapped_dim("(无)") : wrapped(text);
    return;
  }
  ImGui::TextDisabled("只对下一段会话: 附在首条消息 (自检会话的首条) 末尾发给 agent, 不改模板; 例: 着重测试某些算子 / 特征, 或交代这次的背景");
  kit::input_multiline("##remark", s.remark, ImVec2(-1, ImGui::GetTextLineHeightWithSpacing() * 4));
}

} // namespace agent::gui::detail
