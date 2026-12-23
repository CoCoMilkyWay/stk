#pragma once

#include "agent/app/Mine.hpp"
#include "features/gui/widget/PoolTip.hpp"
#include "imgui.h"

#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <vector>

namespace agent::gui {

struct Workspace;

struct TabMineState {
  ImGuiTextFilter leaf_filter, op_filter, tool_filter, note_filter, cand_filter;
  features::gui::PoolMarks pools;                       // 池下拉的行标 (打开时现数)
  app::Mine::Phase seen_phase = app::Mine::Phase::None; // 刚进 Choose: 切到过程页一次
  std::string msg;
  std::string seen_dir; // 界面在跟的会话目录 (空 = 无会话); 换了 = 刚开 / 载入了一段 (新建 / 自检 / 载入 / 外部 agent 的 open 同一处跟上)
  // 本会话要求 (只随下次 新建 / 自检 发, 不落 ui.json); fold_remark = 刚开会话, 下一帧把它折起
  std::string remark;
  bool fold_remark = false;
  // 过程页的跟随: pinned = 钉在底部跟新内容 (人往上滚 / 点开合即放开, 回到底部再钉); jump = 点了状态行, 跳到当前一步
  bool pinned = true, jump = false;
  float flow_y = 0.0f; // 上一帧的滚动位置
  // 两个 worker 在跑那件事的样子 (每帧 live 同步)
  agent::ChatLive chat_live;
  agent::LabLive lab_live;
  // 在收那一步: 增量总量与它上次变的时刻 (量静默)
  size_t live_n = 0;
  double live_t = 0.0;
  // 过程页展开着看 prompt (与 agent 往来的原文) 的条目 (键 = 条目标题的 id; 其余看展示)
  std::set<ImGuiID> raw;
  // 过程页各步那一块上帧的高 (视野外的步按它占位; 0 = 没量过)
  std::vector<float> step_h;
  // 载入菜单的会话一览 (打开菜单时扫)
  std::vector<app::Saved> saved;
  // 插话的草稿 (按 "插话" 进 Mine::memo 排队)
  std::string memo;
  // 过程页各步展开着的 "agent 看到的上下文" (收起即丢): 键 = 步; sig = 算它时的样子 (步数 / 这一步发出时刻 / 消息与插话字节数), 变了重算
  struct Ctx {
    std::tuple<size_t, double, size_t, size_t> sig;
    std::string body;
  };
  std::unordered_map<size_t, Ctx> ctx;
  // 回退确认框: 回到第 k 步; loss = 会丢的; open = 下一帧打开
  struct Rewind {
    int k = 0;
    app::Mine::Loss loss;
    bool open = false;
  } rewind;
  // 因子页: 选中的候选文件与它的 Search 日志 (换了选中才重读)
  std::string pick, pick_log, pick_log_of;
  // 记录页: 删除确认框在问的记录编号
  std::string note_erase;
};

void follow(const app::Mine &mine, TabMineState &ui);
void render_tab_mine(state::SharedData &data, Workspace &workspace, bool tools_running, TabMineState &ui);

} // namespace agent::gui
