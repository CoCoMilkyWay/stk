// Config 页 — 见 gui/task_agent/TaskAgent.hpp
//   版式: 按生效时机分三节 (每段 = Mine::Leg / 每会话 = Mine::Setup / 提示词), 节内一行一项: 左列项名 (悬浮看说明), 右列控件
#include "gui/task_agent/Prompt.hpp"
#include "gui/task_agent/ui/Pages.hpp"
#include "gui/task_agent/ui/Widgets.hpp"

#include <algorithm>
#include <string>
#include <type_traits>
#include <vector>

namespace GUI::Agent::page {

using namespace ui;

namespace {

float em(float n) { return ImGui::GetFontSize() * n; }
constexpr float kLabelW = 5.0f, kNumW = 7.0f, kGap = 1.5f; // 左列宽 / 数框宽 / 同行两格的间距 (字宽)

std::string model_label(const llm::Model &m) { return m.name == m.id ? m.id : m.name + "  (" + m.id + ")"; }

// 枚举表的下拉 (项名 = 表的一列); 返回 = 选了一项
template <Tabled E, class Row>
bool combo(const char *id, E &e, const char *Row::*col) {
  bool picked = false;
  if (ImGui::BeginCombo(id, def(e).*col)) {
    for (const E x : kVals<E>)
      if (ImGui::Selectable(def(x).*col, x == e))
        e = x, picked = true;
    ImGui::EndCombo();
  }
  return picked;
}

// 节标题: 名 · 生效时机, 下接分隔线
void section(const char *title, const char *when) {
  ImGui::Dummy(ImVec2(0.0f, em(0.5f)));
  ImGui::TextColored(kColHead, "%s", title);
  ImGui::SameLine();
  ImGui::TextDisabled("· %s", when);
  ImGui::Separator();
}

// 行首项名 (左列, 悬浮看 hint); 光标移到右列
void label(const char *name, const char *hint = nullptr) {
  ImGui::AlignTextToFramePadding();
  ImGui::TextUnformatted(name);
  if (hint)
    tip(hint);
  ImGui::SameLine(em(kLabelW));
}

// 一格数: 前缀 [值] 单位 (unit 可空; hint 挂在数框上)
template <class T>
void num(const char *id, const std::string &pre, T &v, T step, T fast, const char *fmt, const char *unit = nullptr, const char *hint = nullptr) {
  static_assert(std::is_same_v<T, int> || std::is_same_v<T, double>);
  ImGui::TextUnformatted(pre.c_str());
  ImGui::SameLine();
  ImGui::SetNextItemWidth(em(kNumW));
  ImGui::InputScalar(id, std::is_same_v<T, int> ? ImGuiDataType_S32 : ImGuiDataType_Double, &v, &step, &fast, fmt);
  if (hint)
    tip(hint);
  if (unit) {
    ImGui::SameLine();
    ImGui::TextUnformatted(unit);
  }
}

void gap() { ImGui::SameLine(0.0f, em(kGap)); }

} // namespace

void render_config(Ui &s) {
  Options &o = s.opt;

  // ---- 每段 ----
  section("每段", "下次 New / 继续 生效");

  label("后端");
  ImGui::SetNextItemWidth(em(8.0f));
  if (combo("##backend", o.backend, &BackendDef::name))
    o.model = first_model(s, o.backend);
  ImGui::SameLine();
  if (has_key(o.backend))
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Ready), "key 已填");
  else
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "key 未填 (output/config/agent/keys.json)");

  label("连接", "各后端分别选直连 / 代理, 代理地址共用 (HTTPS 后端 CONNECT, Devin 子进程经 HTTPS_PROXY); 改了即重新嗅探模型");
  ImGui::BeginDisabled(s.sniff.any());
  int via = o.via_proxy[o.backend];
  bool toggled = ImGui::RadioButton("直连", &via, 0);
  ImGui::SameLine();
  toggled |= ImGui::RadioButton("代理", &via, 1);
  if (toggled && static_cast<bool>(via) != o.via_proxy[o.backend]) {
    o.via_proxy[o.backend] = via;
    sniff(s, o.backend);
  }
  gap();
  ImGui::TextUnformatted("HTTP 代理");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(em(9.0f));
  input_text("##proxy_host", o.proxy_host);
  bool addr = ImGui::IsItemDeactivatedAfterEdit();
  ImGui::SameLine(0.0f, ImGui::GetStyle().ItemInnerSpacing.x);
  ImGui::TextUnformatted(":");
  ImGui::SameLine(0.0f, ImGui::GetStyle().ItemInnerSpacing.x);
  ImGui::SetNextItemWidth(em(4.0f));
  ImGui::InputInt("##proxy_port", &o.proxy_port, 0, 0);
  o.proxy_port = std::clamp(o.proxy_port, 1, 65535);
  addr |= ImGui::IsItemDeactivatedAfterEdit();
  if (addr)
    for (const Backend b : kVals<Backend>)
      if (o.via_proxy[b])
        sniff(s, b);
  ImGui::EndDisabled();

  label("模型", "内置会话继续时换了后端或模型, 对话历史照时间线重开");
  const std::vector<llm::Model> &ms = s.sniff.got[o.backend].list;
  const std::string &sniff_err = s.sniff.got[o.backend].error;
  const auto cur = std::find_if(ms.begin(), ms.end(), [&](const llm::Model &m) { return m.id == o.model; });
  ImGui::SetNextItemWidth(em(22.0f));
  ImGui::BeginDisabled(ms.empty());
  if (ImGui::BeginCombo("##model", cur == ms.end() ? o.model.c_str() : model_label(*cur).c_str())) {
    for (const llm::Model &m : ms)
      if (ImGui::Selectable(model_label(m).c_str(), m.id == o.model))
        o.model = m.id;
    ImGui::EndCombo();
  }
  ImGui::EndDisabled();
  ImGui::SameLine();
  if (s.sniff.busy(o.backend)) {
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Busy), "嗅探中");
  } else if (has_key(o.backend)) {
    if (ImGui::Button("重新嗅探"))
      sniff(s, o.backend);
    ImGui::SameLine();
    if (!sniff_err.empty())
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Error), "嗅探失败: %s", sniff_err.c_str());
    else if (ms.empty())
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "该后端无可用模型");
    else
      ImGui::TextDisabled("%zu 个可用", ms.size());
  }

  label("评估");
  const bool gpu_ok = catalog::gpu(), gpu = use_gpu(s);
  ImGui::BeginDisabled(!gpu_ok);
  if (ImGui::RadioButton("GPU", gpu))
    o.gpu = true;
  ImGui::SameLine();
  if (ImGui::RadioButton("CPU", !gpu))
    o.gpu = false;
  ImGui::EndDisabled();
  if (!gpu_ok) {
    ImGui::SameLine();
    ImGui::TextDisabled("本机无 GPU");
  }

  label("预算", "每段 (New / 继续 起) 的上限: 到了本段即停下等你, 按 继续 开下一段");
  num("##budget_steps", "步数 ≤", o.budget.steps, 1, 10, "%d");
  o.budget.steps = std::max(o.budget.steps, 0);
  gap();
  num("##budget_minutes", "用时 ≤", o.budget.minutes, 1, 10, "%d", "分钟");
  o.budget.minutes = std::max(o.budget.minutes, 0);
  gap();
  ImGui::TextDisabled("0 = 不限");

  // ---- 每会话 ----
  section("每会话", "下次开会话生效 (New / 外部 agent 的 open)");

  label("入库门槛", "agent 提交的候选至少一个权重两条同时达到才进正式因子库");
  num("##gate_min", std::string(kGateName) + " ≥", o.gate.min, 0.01, 0.1, "%.3f", nullptr,
      "全期 mono = 评估期 20 组每期超额均值对组号的 Spearman (Search 的目标是它的滚动窗版: 中位窗 mono)");
  gap();
  num("##gate_turn", "年换手 <", o.gate.turn, 10.0, 100.0, "%.0f", "倍", "年换手 = 两端单边换手的年化倍数 (同一权重; 判优表与 find.tried 的年换手列)");

  label("提问", "开: agent 可在关键分岔向你提问 (每题带推荐), 等你选答后接着做\n关: 工具表里没有 ask_human, agent 自定方向, 全自动挖掘");
  ImGui::Checkbox("允许 agent 向你提问 (ask_human)", &o.ask);

  // ---- 提示词 ----
  section("提示词", "保存后下次组消息生效; {{键}} 占位");

  const auto reload = [&] {
    s.prompt_text = LoadPrompt(o.prompt);
    s.prompt_disk = s.prompt_text;
  };
  label("模板");
  ImGui::SetNextItemWidth(em(8.0f));
  if (combo("##prompt_msg", o.prompt, &MsgDef::id) || !s.prompt_disk)
    reload();
  const bool dirty = s.prompt_text != *s.prompt_disk;
  ImGui::SameLine();
  if (ImGui::Button("重读"))
    reload();
  tip("按盘上原文重读 (丢掉未保存的改动)");
  ImGui::SameLine();
  ImGui::BeginDisabled(!dirty);
  if (ImGui::Button("保存")) {
    SavePrompt(o.prompt, s.prompt_text);
    s.prompt_disk = s.prompt_text;
  }
  ImGui::EndDisabled();
  ImGui::SameLine();
  if (dirty)
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "未保存");
  else
    ImGui::TextDisabled("已保存");
  gap();
  ImGui::TextDisabled("%s", PromptPath(o.prompt).c_str());
  input_multiline("##prompt_text", s.prompt_text, ImVec2(-1, -1));
}

} // namespace GUI::Agent::page
