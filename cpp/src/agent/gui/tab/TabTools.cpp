#include "agent/gui/tab/TabTools.hpp"
#include "agent/app/Prompt.hpp"
#include "agent/engine/rig/Drill.hpp"
#include "agent/engine/tools/registry/Registry.hpp"
#include "agent/gui/widget/Controls.hpp"
#include "agent/gui/widget/ToolResult.hpp"
#include "lib/base/text/Format.hpp"
#include "lib/base/text/Str.hpp"
#include "shared/gui/theme/Theme.hpp"

#include "imgui.h"
#include "nlohmann/json.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <algorithm>
#include <cassert>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace agent::gui {

using json = nlohmann::ordered_json;

struct TabToolsState::Impl : agent::Drill {
  // 输入: 每个工具各一份
  agent::Tool tool = agent::Tool::View;
  agent::Per<agent::Tool, json> args;
  agent::Per<agent::Tool, std::optional<agent::Gate>> nudge; // 随机输入带的门槛改写 (finish 的后门): 随它那组参数, 参数一改即清
  agent::Per<agent::Tool, std::string> raw;
  bool json_mode = false;
  std::string json_err;
  agent::LabLive live; // 工作台的调用一个一步 (在跑的恒是末步的, 同会话)

  int next() const { return step() + 1; } // 下一个调用的编号
  agent::Act &act_of(size_t i) { return *timeline[i].act; }

  void clear() {
    assert(!busy());
    flush();
    timeline.clear();
  }

  // 本工具随机一个模式的一组输入
  void draft() {
    std::vector<agent::Mode> ms;
    for (const agent::Mode m : agent::kVals<agent::Mode>)
      if (agent::def(m).tool == tool && sampled(m))
        ms.push_back(m);
    const agent::Draw d = sample(ms[std::uniform_int_distribution<size_t>(0, ms.size() - 1)(rng)]);
    args[tool] = d.args, nudge[tool] = d.gate;
    raw[tool] = args[tool].dump(2);
    json_err.clear();
  }

  void abort() {
    if (acting())
      abort_act();
    else
      lab.cancel();
  }

  void poll() {
    pump_act();
    lab.live(live);
  }
};

TabToolsState::TabToolsState() : impl_(std::make_unique<Impl>()) {}
TabToolsState::~TabToolsState() = default;
void TabToolsState::update() { impl_->poll(); }
bool TabToolsState::busy() const { return impl_->busy(); }
std::optional<agent::Tool> TabToolsState::running() const {
  const agent::Act *a = impl_->acting();
  return a ? std::optional(a->call.tool) : std::nullopt;
}

namespace {

bool long_field(agent::Tool t, const agent::ArgDef &a) {
  const std::string_view k = a.key;
  return agent::def(t).box == agent::Box::Note || k == "note" || k == "expr";
}

// 表单: 参数表逐项一个控件 (缺的按 seed_json 补上); 返回 = 改了
bool form(agent::Tool t, json &args) {
  bool changed = false;
  for (const agent::ArgDef &a : agent::args_of_tool(t)) {
    if (!args.contains(a.key))
      args[a.key] = seed_json(a);
    json &v = args[a.key];
    ImGui::PushID(a.key);
    ImGui::TextColored(!a.required() ? ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled) : kit::theme::kAcc, "%s %s", a.key, a.cn);
    tip_long([&] { return arg_text(a); });
    ImGui::SameLine(em(9.0f));
    ImGui::SetNextItemWidth(-1);
    switch (a.type) {
    case agent::Arg::Str: {
      std::string s = v.is_string() ? v.get<std::string>() : std::string();
      if (!a.choices.empty()) {
        if (ImGui::BeginCombo("##v", s.empty() ? "(空)" : s.c_str())) {
          if (a.empty_ok() && ImGui::Selectable("(空)", s.empty()))
            v = "", changed = true;
          for (const std::string_view o : a.choices) {
            const std::string opt(o);
            if (ImGui::Selectable(opt.c_str(), o == s))
              v = opt, changed = true;
          }
          ImGui::EndCombo();
        }
      } else if (long_field(t, a) ? kit::input_multiline("##v", s, ImVec2(-1, ImGui::GetTextLineHeightWithSpacing() * 2.6f)) : kit::input_text("##v", s)) {
        v = s, changed = true;
      }
      break;
    }
    case agent::Arg::Int: {
      int x = v.is_number_integer() ? v.get<int>() : a.lo;
      if (ImGui::InputInt("##v", &x))
        v = std::clamp(x, a.lo, a.hi), changed = true;
      break;
    }
    case agent::Arg::Bool: {
      bool x = v.is_boolean() && v.get<bool>();
      if (ImGui::Checkbox("##v", &x))
        v = x, changed = true;
      break;
    }
    case agent::Arg::Strs: {
      std::string s;
      if (v.is_array())
        for (const json &x : v)
          s += (s.empty() ? "" : "\n") + (x.is_string() ? x.get<std::string>() : x.dump());
      if (kit::input_multiline("##v", s, ImVec2(-1, ImGui::GetTextLineHeightWithSpacing() * 2.6f))) {
        json arr = json::array();
        for (const std::string_view line : base::str::lines(s))
          if (const std::string_view t = base::str::trim(line); !t.empty())
            arr.push_back(std::string(t));
        v = std::move(arr), changed = true;
      }
      tip("一行一项");
      break;
    }
    case agent::Arg::Obj:
    case agent::Arg::Questions: {
      std::string s = v.dump(2);
      if (kit::input_multiline("##v", s, ImVec2(-1, ImGui::GetTextLineHeightWithSpacing() * 8.0f)))
        if (const json p = json::parse(s, nullptr, false); !p.is_discarded())
          v = p, changed = true;
      tip(a.type == agent::Arg::Obj ? "JSON 对象" : "JSON 数组, 每题 {prompt, options, multiple, recommended}");
      break;
    }
    }
    ImGui::PopID();
  }
  return changed;
}

// 文本框填满所在栏余下的高 (下面另留 keep 行)
float fill_lines(float keep) { return std::max(3.0f, ImGui::GetContentRegionAvail().y / ImGui::GetTextLineHeightWithSpacing() - keep); }

} // namespace

void render_tab_tools(const state::SharedData &data, agent::Tool tool, const agent::Scope &sc, const agent::Gate &gate, bool gpu, bool blocked, TabToolsState &ui) {
  TabToolsState::Impl &b = *ui.impl_;
  if (b.tool != tool)
    b.tool = tool, b.json_err.clear();
  const bool held = b.busy();
  // ---- 作用域 = Mine 页的那份 (不在这里改; 变了就重绑, 工作台的调用清空); 不能用的只给警告 ----
  const auto warn = [](const std::string &message) { wrapped(color(state::TaskStatus::Kind::Warn), message); };
  const std::string where = "作用域 (Mine 页) " + sc.label() + ": ";
  if (const std::string miss = app::catalog::hold_miss(sc); !miss.empty()) {
    warn(where + miss + "; 到 Mine 页改");
    return;
  }
  if (!held && b.desk.scope() != sc) {
    b.bind(app::ground_of(data), sc, false);
    b.timeline.clear();
    b.refresh(gpu);
  }
  if (b.desk.scope() != sc) {
    warn(where + "与工作台在跑的调用所用的不同, 等它做完或停止");
    return;
  }
  const agent::Context &ctx = *b.desk.ctx();
  if (ctx.days.empty())
    warn(where + "评估期未就绪 (开放的叶与标签库没有共同的落盘日): 观察与回测不能跑");
  if (const std::string miss = app::catalog::open_miss(sc); !miss.empty())
    warn(miss);

  // ---- 一行: 工具 (悬浮看说明) · 工作台 (下一个调用的编号 / 门槛) · 清空 ----
  const agent::ToolMeta &m = agent::def(b.tool);
  label("工具");
  ImGui::TextColored(kit::theme::kAcc, "%s — %s", m.id, m.cn);
  tip_long([&] { return box_doc(m.box); });
  ImGui::SameLine();
  ImGui::TextDisabled("(%s)", agent::def(m.form).cn);
  gap();
  ImGui::TextDisabled("下一个 %s · 门槛 %s ≥ %.3f 且年换手 < %.0f 倍 (Config 页)", agent::step_tag(b.next()).c_str(), agent::kGateName, gate.min, gate.turn);
  tip_long([&] { return "作用域 = Mine 页的 " + sc.label() + " · 评估期 " + ctx.window + "\n会话类工具 (提交 / 记录) 只在内存: 全局记录只给编号不落盘, 提交只查门槛"; });
  ImGui::SameLine();
  ImGui::BeginDisabled(held);
  if (ImGui::Button("清空", btn_size()))
    b.clear();
  ImGui::EndDisabled();
  tip("丢掉工作台的调用, 从 #1 起 (已落的候选文件不动)");

  // ---- 当前输入对应的调用: 校验 + 工作台里跑过同样参数的最近一次 (在问研究员的 ask_human 恒是它) ----
  json &in = b.args[b.tool];
  if (in.is_null())
    b.draft();
  std::vector<std::string> errs;
  agent::Call cur;
  const bool valid = b.json_err.empty() && call_of(b.tool, in, "args", cur, errs);
  const size_t n = b.timeline.size();
  std::optional<size_t> hit;
  if (b.asking() && b.acting()->call.tool == b.tool)
    hit = n - 1;
  else if (valid)
    for (size_t i = n; i-- > 0 && !hit;)
      if (const agent::Call &c = b.act_of(i).call; c.tool == b.tool && c.args == cur.args)
        hit = i;

  const float top = std::max(ImGui::GetContentRegionAvail().y * 0.4f, ImGui::GetTextLineHeightWithSpacing() * 12.0f);

  // ---- 输入 (左): 随机 / JSON → 运行 · 停止 · 调用 → 表单 ----
  kit::begin_panel("##tools_in", kit::Tone::Mid, ImVec2(ImGui::GetContentRegionAvail().x * 0.5f, top));
  ImGui::AlignTextToFramePadding();
  ImGui::TextColored(kit::theme::kAcc, "输入");
  ImGui::SameLine();
  if (ImGui::Button("随机", btn_size()))
    b.draft();
  tip("按本作用域取材出一组用得上的参数: 开放的叶 / 候选名 (没有就拿本层的叶套开放的归一根) / 本层的行与时段 / 当日有逐笔的票 / "
      "调参的模板过落文件的全部查验 (本层叶 · 开放算子 · 不与已试 / 正式库同式 · 名字未用) / 提交取最好的候选 (入库 / 未入库两种按门槛改写取, 参数一改即不改写); 每次随机取该工具的一个模式");
  ImGui::SameLine();
  if (ImGui::Checkbox("JSON", &b.json_mode))
    b.raw[b.tool] = in.dump(2), b.json_err.clear();

  const bool needs_scope = m.scope();
  const bool can_run = !held && !blocked && valid && (!needs_scope || !ctx.days.empty());
  ImGui::BeginDisabled(!can_run);
  if (kit::primary("运行", btn_size())) {
    b.run(cur, b.nudge[b.tool].value_or(gate), gpu);
  }
  ImGui::EndDisabled();
  tip(blocked                           ? "Mine 页的会话在走 (不并跑)"
      : needs_scope && ctx.days.empty() ? "本作用域评估期未就绪"
      : !valid                          ? "参数不合 (见下)"
                                        : "按参数表校验后执行 (与会话同一条路径)");
  ImGui::SameLine();
  ImGui::BeginDisabled(!held);
  if (ImGui::Button("停止", btn_size()))
    b.abort();
  ImGui::EndDisabled();
  if (b.acting() && !b.asking()) {
    ImGui::SameLine();
    ImGui::ProgressBar(static_cast<float>(b.live.frac), ImVec2(em(kBarW), 0));
  }
  const auto label_of = [&](size_t i) {
    const agent::Act &a = b.act_of(i);
    const std::string state = !a.span.ended() ? " · 执行中…" : (a.out.ok ? "" : " · 没做成") + std::string(" · ") + base::dur(a.span.len(a.span.t1));
    return agent::step_tag(static_cast<int>(i) + 1) + " " + a.call.text() + state;
  };
  ImGui::SameLine();
  ImGui::SetNextItemWidth(-1);
  const std::string preview = !valid ? std::string("(参数不合)") : hit ? label_of(*hit)
                                                                       : "(未跑) " + cur.text();
  if (ImGui::BeginCombo("##acts", preview.c_str(), ImGuiComboFlags_HeightLarge)) {
    bool any = false;
    for (size_t i = n; i-- > 0;) {
      if (b.act_of(i).call.tool != b.tool)
        continue;
      any = true;
      if (ImGui::Selectable((label_of(i) + "###act" + std::to_string(i)).c_str(), hit == i))
        in = b.act_of(i).call.args, b.raw[b.tool] = in.dump(2), b.json_err.clear(), b.nudge[b.tool].reset();
    }
    if (!any)
      ImGui::TextDisabled("工作台里还没跑过 %s", m.id);
    ImGui::EndCombo();
  }
  tip("调用 = 当前输入: 工作台里跑过同样参数的显示它的编号与结局, 原文与展示随之; 下拉选跑过的一次即载入它的参数");
  if (!b.json_err.empty() || !errs.empty())
    wrapped(color(state::TaskStatus::Kind::Error), b.json_err.empty() ? base::str::join(errs, "\n") : b.json_err);
  ImGui::BeginChild("##form", ImVec2(0, 0));
  if (b.json_mode) {
    if (kit::input_multiline("##raw", b.raw[b.tool], ImVec2(-1, -1))) {
      const json p = json::parse(b.raw[b.tool], nullptr, false);
      if (!p.is_discarded() && p.is_object())
        in = p, b.json_err.clear(), b.nudge[b.tool].reset();
      else
        b.json_err = "JSON 不合法 (须是参数对象)";
    }
  } else if (form(b.tool, in)) {
    b.raw[b.tool] = in.dump(2), b.json_err.clear(), b.nudge[b.tool].reset();
  }
  ImGui::EndChild();
  kit::end_panel();

  // ---- 原文 (右): 交给 agent 的那段 ----
  ImGui::SameLine();
  kit::begin_panel("##tools_out", kit::Tone::Mid, ImVec2(0, top));
  ImGui::TextColored(kit::theme::kAcc, "原文 (交给 agent 的)");
  if (hit && b.act_of(*hit).span.ended()) {
    const agent::Act &a = b.act_of(*hit);
    const std::string title = "## " + app::call_title(a, static_cast<int>(*hit) + 1);
    ImGui::SameLine();
    ImGui::TextDisabled("%s", chars(a.out.text).c_str());
    copy_btn("复制##out", title + "\n\n" + a.out.text);
    wrapped_dim(title);
    if (!a.out.fold.empty())
      wrapped(color(state::TaskStatus::Kind::Ready), "折叠后: " + app::fold_text(a, static_cast<int>(*hit) + 1));
    box(a.out.text, false, fill_lines(0.5f), false);
  } else {
    ImGui::TextDisabled("%s", hit ? "执行中…" : "这组参数还没跑");
  }
  kit::end_panel();

  // ---- 展示 (底, 全宽): 该工具独有的界面 ----
  kit::begin_panel("##tools_show", kit::Tone::Mid, ImVec2(0, -1));
  ImGui::TextColored(kit::theme::kAcc, "展示");
  if (!hit) {
    ImGui::TextDisabled("%s", valid ? "这组参数还没跑: 按 运行" : "参数不合, 改好再 运行");
  } else if (agent::Act &a = b.act_of(*hit); b.asking() && *hit + 1 == n) {
    if (edit_asked(as<agent::Tool::AskHuman>(a)->asked))
      b.answer_act();
  } else if (!a.span.ended()) {
    ImGui::TextColored(color(state::TaskStatus::Kind::Busy), "执行中… %.0f%%", b.live.frac * 100.0);
  } else {
    if (!a.out.ok)
      wrapped(color(state::TaskStatus::Kind::Warn), a.out.res ? "没做成 (原文见上)" : a.out.text);
    if (a.out.res)
      draw_res(a);
  }
  kit::end_panel();
}

} // namespace agent::gui
