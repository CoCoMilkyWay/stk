#include "shell/gui/window/Tasks.hpp"
#include "agent/gui/TaskAgent.hpp"
#include "alpha/app/hub/AlphaHub.hpp"
#include "alpha/gui/TaskAlpha.hpp"
#include "beta/app/hub/RiskHub.hpp"
#include "beta/gui/TaskBeta.hpp"
#include "data/gui/TaskData.hpp"
#include "features/app/hub/FeaturesHub.hpp"
#include "features/gui/TaskFeatures.hpp"
#include "lib/base/os/Sys.hpp"
#include "lib/base/thread/Epoch.hpp"
#include "lib/state/SharedData.hpp"
#include "live/app/hub/AccountHub.hpp"
#include "live/gui/TaskLive.hpp"
#include "market/app/hub/MarketHub.hpp"
#include "market/gui/TaskMarket.hpp"
#include "settings/gui/TaskSettings.hpp"
#include "tools/gui/TaskTools.hpp"

#include <cassert>
#include <memory>

namespace shell::gui {

// 切换选中叶子: 跨任务时触发 on_collapse/on_expand, 同任务内切 tab 不触发
void TaskTree::select(int task_idx, int tab_idx) {
  if (task_idx < 0 || task_idx >= (int)tasks.size())
    return;
  kit::TaskHandle &t = tasks[task_idx];
  // 无子项任务: tab_idx 必须是 -1
  if (t.tabs.empty())
    tab_idx = -1;
  else if (tab_idx < 0 || tab_idx >= (int)t.tabs.size())
    tab_idx = 0; // 默认首个子项

  if (selected != task_idx) {
    if (selected >= 0 && selected < (int)tasks.size() && tasks[selected].on_collapse)
      tasks[selected].on_collapse();
    selected = task_idx;
    if (t.on_expand)
      t.on_expand();
  }
  t.selected_tab = tab_idx;
}

TaskTree create_all_tasks(state::SharedData &data) {
  TaskTree tree;
  tree.tasks.reserve(9);

  // 跨任务共用的四个 Hub: 行情 (Data 的 Sync 页读状态, Market 各页 / Live 行情图用), 计算 (Beta / Alpha 两个 Compute 页, Features 读轮次),
  // 因子引擎 (Alpha 写因子 / 编辑组合, Market 画), 账户净值 (Live 交快照、拉资金流水; 行情经 market::quote::AccountFeed 取其输入与当日, Market 经行情的帧画)
  const auto account = std::make_shared<live::app::AccountHub>();
  const auto quote = std::make_shared<market::app::MarketHub>(account);
  const auto compute = std::make_shared<features::app::FeaturesHub>();
  const auto engine = std::make_shared<alpha::app::AlphaHub>();
  const auto risk = std::make_shared<beta::app::RiskHub>();
  tree.tasks.push_back(settings::gui::create_settings_task());
  tree.tasks.push_back(data::gui::create_data_task(quote));
  tree.tasks.push_back(beta::gui::create_beta_task(compute, risk));
  tree.tasks.push_back(alpha::gui::create_alpha_task(compute, engine));
  tree.tasks.push_back(market::gui::create_market_task(quote, engine, risk));
  tree.tasks.push_back(live::gui::create_live_task(quote, account, risk));
  tree.tasks.push_back(features::gui::create_features_task(compute));
  tree.tasks.push_back(agent::gui::create_agent_task());
  tree.tasks.push_back(tools::gui::create_tools_task());

  // 按 push 顺序立即 init 一遍 (与"选中才 draw"解耦, 后台检查提前起):
  // Settings 先把 settings.json 落到内存, Data 才能在第一帧前拿到真实
  // backtest range 去跑覆盖检查 —— 顺序即依赖, 不需要额外判断.
  // update 也按此序: Beta 先推进计算面, Features 同帧读到.
  for (auto &handle : tree.tasks) {
    if (handle.init)
      handle.init(data);
  }

  // 默认选中首个任务
  tree.selected = 0;
  if (tree.tasks[tree.selected].on_expand)
    tree.tasks[tree.selected].on_expand();

  return tree;
}

void cleanup_all_tasks(TaskTree &tree) {
  for (auto &handle : tree.tasks) {
    if (handle.destroy) {
      handle.destroy();
    }

    handle.init = {};
    handle.update = {};
    handle.on_expand = {};
    handle.on_collapse = {};
    handle.destroy = {};
    handle.status = {};
    handle.enabled = {};
    handle.draw = {};
    handle.tabs.clear();
    handle.selected_tab = -1;
    handle.storage.reset();
  }
  tree.tasks.clear();
  tree.selected = 0;
}

void reinit_all_tasks(TaskTree &tree, state::SharedData &data) {
  // Asset 不保留: 重建后 orders.scanned == false, DataHub 会走 RescanStorage
  // 重扫一遍 —— 一次扫描是几百次读日文件头 + 目录 (见 Asset::scan_orders),
  // 百毫秒量级, 不值得为省它把七个字段搬出来再搬回去 (帧目录与 items 必须同生
  // 同死, 漏一个就是无主下标).

  const state::Reinit carry = data.reinit;
  const int task = tree.selected, tab = tree.tasks[task].selected_tab;

  // Step 1: cleanup existing tasks (全部服务 stop + join)
  cleanup_all_tasks(tree);

  // Step 2: Completely rebuild SharedData by placement new (destroys all state); 进程级缓存换代, 各自下次用到时按盘重读
  data.~SharedData();
  base::trim_heap();
  base::next_epoch();
  new (&data) state::SharedData();
  data.reinit = {.online = carry.online, .write = carry.write};

  // Step 3: Recreate all tasks (init 按顺序立即触发), 回到原先选中的页 (未就绪的页先显示占位)
  tree = create_all_tasks(data);
  tree.select(task, tab);
}

} // namespace shell::gui
