// Agent → Mine 页: 会话行 (开 / 控 / MCP + 续行)
#include "agent/gui/tab/mine/Common.hpp"
#include "lib/base/text/Str.hpp"

namespace agent::gui::detail {

// ---- 会话行: 开 (新建 / 自检 / 样例 / 载入) · 控 (继续 / 交答案 / 停止 / 关闭) · MCP; 续行 = 在跟的会话 · 样例进度 · 消息 ----
void load_session(const state::SharedData &data, app::Mine &m, TabMineState &ui, const app::Saved &x) {
  if (!app::catalog::ready(data, x.brief.sc, false)) {
    ui.msg = "这段会话的作用域未就绪 (资产轴未扫描或标签库未建)";
    return;
  }
  if (!m.load(data, x.key))
    ui.msg = "这段会话的存档读不回, 整段已删";
}

// 载入菜单: 本作用域存过的会话, 新到旧; 一行 = 时刻 / 步数 / 停下原因 / 候选与入库 / 大脑, 悬浮看目录与要求
void saved_menu(const state::SharedData &data, app::Mine &m, TabMineState &ui, const agent::Scope &sc) {
  if (ui.saved.empty()) {
    ImGui::TextDisabled("本作用域 (%s) 还没有存过的会话", sc.label().c_str());
    return;
  }
  for (const app::Saved &x : ui.saved) {
    const app::Summary &b = x.brief;
    const std::string why = b.reason.empty() ? "没停稳就退出了" : b.reason;
    const std::string label = stamp_text(x.key.stamp) + (x.key.test ? " · 自检" : "") + " · " + std::to_string(b.steps) + " 步 · " + base::str::head(why, 24) + " · 候选 " +
                              std::to_string(b.cands) + " · 入库 " + std::to_string(b.adopted.size()) + " · " + b.brain + "###" + x.dir;
    if (ImGui::Selectable(label.c_str())) {
      load_session(data, m, ui, x);
      ImGui::CloseCurrentPopup();
    }
    tip_long([&] { return x.dir + "\n用时 " + base::dur(b.elapsed) + " · 有参数组 " + std::to_string(b.weights) + " · 停下原因: " + why + (b.remark.empty() ? "" : "\n本会话要求: " + b.remark); });
  }
}

void session_row(const state::SharedData &data, Workspace &workspace, const agent::Scope &active_sc, bool tools_running, TabMineState &ui) {
  app::Mine &m = *workspace.mine;
  const auto blocked = [&] { return tools_busy(workspace, tools_running); };
  const AgentOptions &o = workspace.opt;
  const bool has_hold = !app::catalog::holds(active_sc.level).empty();
  const bool keyed = has_key(o.backend);
  const bool bound = m.desk.scope() == active_sc;
  const bool has_leaves = bound && !m.desk.ctx()->leaves.empty(), has_ops = bound && !m.desk.ctx()->ops.empty();
  const char *llm_not = blocked()              ? "Tools 页的调用在跑 (不并跑, 等它做完或停止)"
                        : !keyed               ? "所选后端的 key 未填 (output/config/agent/keys.json)"
                        : !model_ok(workspace) ? "模型未就绪 (Config 页: 嗅探中 / 嗅探失败 / 无可用模型)"
                                               : nullptr;

  label("会话");
  const bool can_new = !m.live() && m.idle() && !llm_not && has_hold && has_leaves && has_ops;
  const char *why_not = llm_not                   ? llm_not
                        : has_hold && !has_leaves ? "没有开放的特征叶 (本层无叶, 或特征页一个没勾)"
                        : has_hold && !has_ops    ? "没有开放的算子 (算子页一个没勾)"
                                                  : nullptr;
  const auto begin_session = [&](bool test) {
    app::Mine::Setup st = setup_of(o);
    st.sc = active_sc;
    st.test = test;
    st.remark = std::string(base::str::trim(ui.remark));
    if (std::string err = m.try_open(data, std::move(st), leg_of(o, use_gpu(workspace))); !err.empty())
      ui.msg = std::move(err);
  };
  ImGui::BeginDisabled(!can_new);
  if (ImGui::Button("新建", btn_size()))
    begin_session(false);
  ImGui::EndDisabled();
  tip(why_not ? why_not
              : "按当前作用域与 Config 开新会话: 打包规则与工具表发给内置大模型, 它调工具看数据、回测、提交\n"
                "资产轴与标签就绪才开得成; 停着的会话已存盘, 换下也能再载入");
  ImGui::SameLine();
  ImGui::BeginDisabled(!can_new);
  if (ImGui::Button("自检", btn_size()))
    begin_session(true);
  ImGui::EndDisabled();
  tip(why_not ? why_not
              : "开一段自检会话: 同样的系统提示, 首条换成 test 模板, 让 agent 把每个工具都调一遍, 问题记 note.issue, 末了总评\n"
                "候选 / 日志 / 全局记录进 agent/test 目录, finish 的提交只查门槛不拷进正式库");
  ImGui::SameLine();
  const bool can_out = !m.live() && m.idle() && !blocked() && has_hold && has_leaves && has_ops;
  ImGui::BeginDisabled(!can_out);
  if (ImGui::Button("样例", btn_size())) {
    if (!workspace.output)
      workspace.output = std::make_unique<app::Output>();
    workspace.output->start(data, active_sc, o.gate, use_gpu(workspace));
  }
  ImGui::EndDisabled();
  tip("输出样例: 用 Tools 页的随机输入把每个工具的每个模式各调一次, 原文落到 output/run/agent/tools/ (逐工具 / 逐模式一份, 每次整体重写)\n"
      "候选进 agent/test 目录, 不落全局记录, finish 只查门槛; ask_human 自动作答");
  ImGui::SameLine();
  ImGui::BeginDisabled(m.live() || !m.idle() || blocked());
  if (ImGui::Button("载入", btn_size())) {
    m.log.flush();
    ui.saved = app::saved_sessions(active_sc);
    ImGui::OpenPopup("##saved");
  }
  ImGui::EndDisabled();
  tip("载入本作用域 (池 / 层 / 持有期) 存过的一段会话: 停在它停下处, 可继续, 也可右键某一步回退");
  if (ImGui::BeginPopup("##saved")) {
    saved_menu(data, m, ui, active_sc);
    ImGui::EndPopup();
  }
  gap();
  const char *resume_not = blocked()    ? "Tools 页的调用在跑 (不并跑, 等它做完或停止)"
                           : m.remote() ? nullptr
                                        : llm_not;
  const bool can_resume = m.phase() == Phase::Pause && m.idle() && !resume_not;
  ImGui::BeginDisabled(!can_resume);
  if (ImGui::Button("继续", btn_size())) {
    const bool gpu = use_gpu(workspace);
    if (!app::catalog::ready(data, m.setup.sc, gpu)) {
      ui.msg = "资产轴未就绪 (先在 Data 页扫描) 或标签库未建";
    } else {
      ui.msg.clear();
      m.resume(data, leg_of(o, gpu));
      ui.pinned = true;
    }
  }
  ImGui::EndDisabled();
  tip_long([&] {
    return m.phase() != Phase::Pause ? std::string("会话停着时可用: 接着停下处走")
           : resume_not              ? std::string(resume_not)
           : m.remote()              ? "继续 = " + m.hint() + "\n恢复外部会话 (等外部 agent 调无参 run 接着做); 评估后端 / 预算按 Config 当前的, 本段预算从此刻起算"
                                     : "继续 = " + m.hint() + "\n后端 / 模型 / 评估后端 / 预算按 Config 当前的; 本段预算从此刻起算";
  });
  ImGui::SameLine();
  ImGui::BeginDisabled(m.phase() != Phase::Choose);
  if (kit::primary("交答案", btn_size()))
    m.answer();
  ImGui::EndDisabled();
  tip("agent 用 ask_human 提问时可用: 把选好的答案与附言交给 agent, 接着执行余下的调用");
  ImGui::SameLine();
  ImGui::BeginDisabled(!m.live());
  if (ImGui::Button("停止", btn_size()))
    m.cancel();
  ImGui::EndDisabled();
  tip("立即停下: 在收的回复作废 (继续即重发本条); 在跑的调用作废 (落了文件的回测删掉候选; 在等你答的 ask_human 记为没答); 之后可继续 / 回退");
  ImGui::SameLine();
  ImGui::BeginDisabled(m.phase() != Phase::Pause || !m.idle());
  if (ImGui::Button("关闭", btn_size()))
    m.close();
  ImGui::EndDisabled();
  tip("放下这段停着的会话 (已存盘, 可再载入); 作用域与特征 / 算子的勾选随之解锁");
  gap();
  ImGui::TextDisabled("MCP");
  if (ImGui::IsItemClicked())
    ImGui::SetClipboardText(workspace.remote->listen().c_str());
  tip_long([&] { return "外部 agent 的 MCP 接口 " + workspace.remote->listen() + " (点击复制)\nopen 同这里按 新建 开新会话, 无参 run 接上已有外部会话"; });

  // 续行: 有一项才占
  const std::string out = workspace.output ? workspace.output->status() : std::string();
  if (!m.held() && out.empty() && ui.msg.empty())
    return;
  cont();
  bool first = true;
  const auto next = [&] {
    if (!first)
      gap();
    first = false;
  };
  if (m.held()) {
    const app::Mine::Setup &st = m.setup;
    next();
    ImGui::TextDisabled("%s%s · 近 %d 年 · %s · %s · %s", st.test ? "自检 · " : "", st.sc.label().c_str(), st.sc.years, m.brain().c_str(), m.leg.gpu ? "GPU" : "CPU",
                        st.ask ? "可提问" : "不提问");
    if (ImGui::IsItemHovered())
      kit::tip("%s", m.log.dir().c_str());
  }
  if (!out.empty()) {
    next();
    ImGui::TextDisabled("%s", out.c_str());
  }
  if (!ui.msg.empty()) {
    next();
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "%s", ui.msg.c_str());
  }
}

} // namespace agent::gui::detail
