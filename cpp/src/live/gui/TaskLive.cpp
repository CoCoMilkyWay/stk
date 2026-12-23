// TaskLive — 实盘: 券商客户端的持仓、下单与一键调仓 (中枢 LiveHub 券商无关; 客户端适配在 live/client/<客户端>/, 登记在 live/client/registry/Registry.hpp)
//   未连接: 两页同一个连接面板 (客户端适配表一行一个按钮)
//   Board: 持仓 · 调仓一页 (仓位总览 / 控件分组 / 持仓表行内闪电下单与卖出滑杆 / 日志) + 右栏选中行的行情图
//     (Market 的个股面板, 与 Data / Market 共用 app::MarketHub); 持仓表名前的风控标志读 beta::app::RiskHub (与 Beta / Market 共用, 任务级每帧推进)
//   Client: 客户端窗口复现 (窗口树 + GDI 绘制层 + 控件子项, 检查器 / 鼠键透传; 只经 live::Mirror); 有事务在跑即停拉、停透传
//   行情走新浪 (LiveHub 把要的码订阅给 app::MarketHub, 本地资产库就绪才有), 不读客户端的行情; Board 可见时才盯客户端 (见 live/broker/Broker.hpp 的 touch)
//   账户净值 (live/app): 每帧交快照与合并的两融条款 (行情经 AccountHub 取其当日与库外持仓的现价); 两融条款与资金流水由 LiveHub 每天自动拉, 也可人点
//   实盘因子 (日内特征库 + 打分): 流程就绪 (TaskState::ready) 起任务级每帧推进 (LiveHub::factors), 不论哪页、连没连券商
#include "live/gui/TaskLive.hpp"
#include "beta/app/hub/RiskHub.hpp"
#include "lib/kit/task/Task.hpp"
#include "lib/state/SharedData.hpp"
#include "live/app/hub/AccountHub.hpp"
#include "live/app/hub/LiveHub.hpp"
#include "live/gui/TabBoard.hpp"
#include "live/gui/TabClient.hpp"
#include "market/app/hub/MarketHub.hpp"

#include "imgui.h"
#include "lib/kit/widget/Widget.hpp"

#include <cassert>
#include <memory>
#include <utility>

namespace live::gui {

enum TabIdx {
  kTabBoard = 0,
  kTabClient = 1,
  kTabCount
};

namespace {

// 未连接: 客户端适配表一行一个连接按钮 (两页同一处)
void connect_panel(app::LiveHub &h) {
  ImGui::TextUnformatted("接券商客户端:");
  for (size_t i = 0; i < live::clients().size(); ++i) {
    const live::Client &c = live::clients()[i];
    if (kit::primary(base::strf("连接%s", c.name).c_str()))
      h.connect(i);
    ImGui::SameLine();
    ImGui::TextWrapped("%s", c.about);
  }
}

} // namespace

struct TaskLiveState {
  std::shared_ptr<market::app::MarketHub> quote; // 与 Data / Market 任务共用
  std::shared_ptr<app::AccountHub> account;      // 与 Market 任务共用
  std::shared_ptr<beta::app::RiskHub> risk;      // 风控标志 (与 Beta / Market 任务共用)
  std::unique_ptr<app::LiveHub> hub;
  live::gui::TabBoardState board_state;
  live::gui::TabClientState client_state;
};

kit::TaskHandle create_live_task(std::shared_ptr<market::app::MarketHub> quote, std::shared_ptr<app::AccountHub> account, std::shared_ptr<beta::app::RiskHub> risk) {
  auto state = std::make_shared<TaskLiveState>();
  state->quote = std::move(quote);
  state->account = std::move(account);
  state->risk = std::move(risk);

  kit::TaskHandle handle;
  handle.name = "Live";
  handle.storage = state;
  handle.tabs = {"Board", "Client"};

  handle.init = [state](state::SharedData &) { state->hub = std::make_unique<app::LiveHub>(); };

  handle.update = [state](state::SharedData &data) {
    state->hub->update(data.asset_info);
    state->account->feed(state->hub->snapshot(), state->hub->in().terms.merged);
    state->quote->frame(data, ImGui::GetFrameCount());
    state->risk->frame(data);
    if (data.task_state.ready())
      state->hub->factors(data.feature, *state->quote, data.asset.generation);
  };

  // 页状态: Client 只报连接; Board 另报实盘因子 / 事务 / 刷新. 例行的 (实盘因子逐拍打分 / 刷新) 标 quiet 不弹气泡, 只有在建 / 事务弹
  handle.status = [state](const state::SharedData &, int idx) -> state::TaskStatus {
    assert(idx >= 0 && idx < kTabCount);
    const app::LiveHub &h = *state->hub;
    if (const app::LiveFactorService *f = h.factor_service(); idx == kTabBoard && f && f->busy()) { // 实盘因子 (不等券商): 建日内特征库 / 打分
      state::TaskStatus s = state::progress_status(*f, f->building() ? "building" : "scoring");
      s.quiet = !f->building();
      return s;
    }
    if (!h.connected())
      return {};
    const live::Refresh &g = h.refresh();
    const auto &t = h.task();
    if (!g.down.empty())
      return {state::TaskStatus::Kind::Error, "down"};
    if (idx == kTabClient)
      return {state::TaskStatus::Kind::Muted, "live"};
    if (h.busy())
      return {state::TaskStatus::Kind::Busy, "running"};
    if (!g.at.segs.empty())
      return {state::TaskStatus::Kind::Busy, "refreshing", true};
    if (!g.err.empty())
      return {state::TaskStatus::Kind::Error, "refresh failed"};
    if (t && t->st == app::JobSt::Err)
      return {state::TaskStatus::Kind::Error, "failed"};
    return {state::TaskStatus::Kind::Muted, "live"};
  };

  handle.draw = [state](state::SharedData &data, int idx) {
    assert(idx >= 0 && idx < kTabCount);
    app::LiveHub &h = *state->hub;
    ImGui::BeginChild("LiveTab", ImVec2(0, 0), false);
    ImGui::Spacing();
    if (idx == kTabBoard)
      h.tick(*state->quote);
    if (!h.connected())
      connect_panel(h);
    else if (idx == kTabBoard)
      live::gui::render_tab_board(data, h, *state->quote, *state->risk, state->board_state);
    else
      live::gui::render_tab_client(h, state->client_state);
    ImGui::EndChild();
  };

  handle.destroy = [state]() {
    state->client_state.stop();
    state->board_state = live::gui::TabBoardState{};
    state->client_state = live::gui::TabClientState{};
    state->hub.reset();
  };

  return handle;
}

} // namespace live::gui
