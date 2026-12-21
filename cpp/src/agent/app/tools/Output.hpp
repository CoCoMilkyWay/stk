#pragma once

// =============================================================================
// Output — 输出样例 (Mine 页 自检 旁的 样例 按钮): 用工作台的随机输入 (tools/Feed.hpp) 把每个工具的每个模式各调一次, 落成逐工具 / 逐模式的原文
// =============================================================================
//   自有一个底座 Drill (tools/Feed.hpp, 与工作台同一个; 执行同会话一条路径), 作用域 = Mine 页的, 候选进 agent/test 目录, 不落记录 (dry); 与会话 / 工作台不并跑
//   先跑 eval_factor (之后的观察与收尾才有候选可用), 再按工具表序; ask_human 自动作答; 门槛改写走 Draw;
//   结果自报的模式 (Res::mode) 与所取的不同即记 "造不出" (如本作用域算得出权重时的无权重 / 只由研究员取消落出的 ask_human 没做成)
//   落盘 output/run/agent/tools/ (每次整体重写):
//     tools.md                 工具总表 (一模式一行)
//     <工具>/README.md         说明原文 (占位已填) + 示例返回表 + 各文件的调用
//     <工具>/NN_<模式>.md      一个模式一份: 交给 agent 的整段 (标题 + 正文); 折叠模式 = 前面进折叠样例的各调用折叠后留的, 放末位; help 不另出 (= README)
// =============================================================================

#include "agent/app/lab/Result.hpp"
#include "agent/app/lab/Scope.hpp"

#include <memory>
#include <string>

namespace state {
struct SharedData;
}

namespace agent::app {

class Output {
public:
  Output();
  ~Output();
  Output(const Output &) = delete;
  Output &operator=(const Output &) = delete;

  void start(const state::SharedData &data, const Scope &sc, const Gate &gate, bool gpu);
  void update();              // 每帧: 推进 / 收尾落盘
  bool busy() const;          // 在跑
  std::string status() const; // 进度或结果一行 (空 = 没跑过)

private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

} // namespace agent::app
