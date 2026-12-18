// Task Live - 实盘: 券商客户端的持仓、下单与一键调仓 (中枢 LiveHub 券商无关; 客户端适配在 live/<客户端>/, 登记在 live/Clients.hpp)
//   未连接: 两页同一个连接面板 (客户端适配表一行一个按钮)
//   Board: 持仓 · 调仓一页 (仓位总览 / 控件分组 / 持仓表行内闪电下单与卖出滑杆 / 日志) + 右栏选中行的行情图
//     (Market 的个股面板, 与 Database / Market 共用 app::QuoteHub)
//   Client: 客户端窗口复现 (窗口树 + GDI 绘制层 + 控件子项, 检查器 / 鼠键透传; 只经 live::Mirror); 有事务在跑即停拉、停透传
//   行情走新浪 (LiveHub 把要的码订阅给 app::QuoteHub, 本地资产库就绪才有), 不读客户端的行情; Board 可见时才盯客户端 (见 live/Broker.hpp 的 touch)
//   账户净值 (app/live): 每帧交快照 (行情经 AccountHub 取其当日与库外持仓的现价); 两融条款与资金流水由 LiveHub 每天自动拉, 也可人点
//   实盘因子 (日内特征库 + 打分): 流程就绪 (TaskState::ready) 起任务级每帧推进 (LiveHub::factors), 不论哪页、连没连券商
#include "gui/live/TaskLive.hpp"
#include "gui/kit/Task.hpp"
#include "app/live/AccountHub.hpp"
#include "app/market/QuoteHub.hpp"
#include "app/live/LiveHub.hpp"
#include "gui/live/TabBoard.hpp"
#include "gui/live/TabClient.hpp"
#include "app/state/SharedData.hpp"

#include "gui/kit/Kit.hpp"
#include "imgui.h"

#include <cassert>
#include <memory>
#include <utility>

namespace live::gui {

enum TabIdx {
  TAB_BOARD = 0,
  TAB_CLIENT = 1,
  TAB_COUNT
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
  std::shared_ptr<market::app::QuoteHub> quote;       // 与 Database / Market 任务共用
  std::shared_ptr<app::AccountHub> account; // 与 Market 任务共用
  std::unique_ptr<app::LiveHub> hub;
  live::gui::BoardState board;
  live::gui::ClientState client;
};

kit::TaskHandle CreateLiveTask(std::shared_ptr<market::app::QuoteHub> quote, std::shared_ptr<app::AccountHub> account) {
  auto state = std::make_shared<TaskLiveState>();
  state->quote = std::move(quote);
  state->account = std::move(account);

  kit::TaskHandle handle;
  handle.name = "Live";
  handle.storage = state;
  handle.tabs = {"Board", "Client"};

  handle.Init = [state](state::SharedData &) { state->hub = std::make_unique<app::LiveHub>(); };

  handle.Update = [state](state::SharedData &data) {
    state->hub->update();
    state->account->feed(state->hub->snapshot());
    state->quote->frame(data, ImGui::GetFrameCount());
    if (data.task_state.ready())
      state->hub->factors(data.feature, *state->quote, data.asset.generation);
  };

  handle.Status = [state](const state::SharedData &, [[maybe_unused]] int idx) -> state::TaskStatus {
    assert(idx >= 0 && idx < TAB_COUNT);
    const app::LiveHub &h = *state->hub;
    if (const base::Progress *f = h.factors_progress(); f && f->busy()) // 实盘因子 (不等券商): 建日内特征库 / 打分
      return state::ProgressStatus(*f, "scoring");
    if (!h.connected())
      return {};
    const live::Refresh &g = h.refresh();
    const auto &t = h.task();
    if (!g.down.empty())
      return {state::TaskStatus::Kind::Error, "down"};
    if (h.busy())
      return {state::TaskStatus::Kind::Busy, "running"};
    if (!g.at.segs.empty())
      return {state::TaskStatus::Kind::Busy, "refreshing"};
    if (!g.err.empty())
      return {state::TaskStatus::Kind::Error, "refresh failed"};
    if (t && t->st == app::JobSt::Err)
      return {state::TaskStatus::Kind::Error, "failed"};
    return {state::TaskStatus::Kind::Muted, "live"};
  };

  handle.Draw = [state](state::SharedData &data, int idx) {
    assert(idx >= 0 && idx < TAB_COUNT);
    app::LiveHub &h = *state->hub;
    ImGui::BeginChild("LiveTab", ImVec2(0, 0), false);
    ImGui::Spacing();
    if (idx == TAB_BOARD)
      h.tick(data.asset_info, *state->quote);
    if (!h.connected())
      connect_panel(h);
    else if (idx == TAB_BOARD)
      live::gui::RenderTabBoard(data, h, *state->quote, state->board);
    else
      live::gui::RenderTabClient(h, state->client);
    ImGui::EndChild();
  };

  handle.Destroy = [state]() {
    state->client.stop();
    state->board = live::gui::BoardState{};
    state->client = live::gui::ClientState{};
    state->hub.reset();
  };

  return handle;
}

} // namespace live::gui
