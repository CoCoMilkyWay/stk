#pragma once

// =============================================================================
// TabTools — Agent → Tools: 主栏按类折叠, 一工具一行一页 —— 上半左输入 (随机 / 手改; Run 行后即当前输入的调用) ↔ 右原文 (交给 agent 的那段),
//         下半全宽展示 (该工具独有的界面)
// =============================================================================
//   作用域就是 Mine 页的那份 (这里不显示不改; 不能用时只给警告), 执行走与会话同一条路径 (底座 Drill = Rig + 随机源, 与输出样例同一个; tools/Feed.hpp), 原文同样按 kOutChars 截断
//   调用随输入实时对上: 工作台里跑过同样参数的显示它的编号 / 结局 / 原文 / 展示; 下拉选跑过的一次即载回它的参数
//   工作台的调用一个一步, 从 #1 起编号; 只在内存: 全局记录只给编号不落盘, 提交只查门槛不拷进正式库; eval_factor 照常落候选文件 (本作用域的候选目录)
//   各工具页共用一份工作台的调用; 与 Mine 页不并跑: 会话在走时这里不能 运行, 这里在跑时 Mine 页不能 新建 / 继续 / 载入, 也不能改作用域
// =============================================================================

#include "agent/app/lab/Result.hpp"
#include "agent/app/lab/Scope.hpp"
#include "agent/app/tools/Tools.hpp"

#include <memory>
#include <optional>

namespace state {
struct SharedData;
}

namespace agent::gui {

class TabToolsState {
public:
  TabToolsState();
  ~TabToolsState();
  TabToolsState(const TabToolsState &) = delete;
  TabToolsState &operator=(const TabToolsState &) = delete;

  void update();                                   // 每帧: 收后台结果
  bool busy() const;                               // 有调用在跑 (含等研究员答)
  std::optional<agent::app::Tool> running() const; // 在跑的调用的工具 (主栏该行标 running)

private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
  friend void render_tab_tools(TabToolsState &s, const state::SharedData &data, agent::app::Tool tool, const app::Scope &sc, const app::Gate &gate, bool gpu, bool blocked);
};

// sc = Mine 页的作用域; blocked = Mine 页的会话在走 (不能 Run)
void render_tab_tools(TabToolsState &s, const state::SharedData &data, agent::app::Tool tool, const app::Scope &sc, const app::Gate &gate, bool gpu, bool blocked);

} // namespace agent::gui
