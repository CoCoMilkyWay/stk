// TaskAgent — agent 挖因子的 GUI 入口 (左栏顶层任务, 与 Factors 页互不依赖); 只画, 会话逻辑在 agent/app/Mine.hpp (大脑 = 大模型或外部 agent, 同一个页)
//   Mine    表单三行: 作用域 (池 / 因子层 / 持有期; 有会话时锁定) / 会话 (新建 / 自检 / 样例 / 载入 (本作用域存过的会话) · 继续 / 交答案 / 停止 / 关闭 · MCP 地址) / 状态:
//           一行 "现在在干什么" (停着时 = 停下原因 + 继续会做什么) + 会话要点 (用时 / token / 调用 / 候选 / 入库; 悬浮看全);
//           页签 过程 = 本会话要求 (页顶折叠块, 可空; 随首条发出, 新建 / 自检 后自动折起, 有会话时只读) + 全宽调用流 (一步一行, 主体 = 调用 #<步>:
//           问题就地点选 / 候选的回测状态与结局 / 提交 / 全局记录 / 结果原文; 展开末尾附大脑那一侧: 发出的消息 (+ 插话) · agent 看到的上下文 (展开时现算) ·
//           思考 (收取中展开, 收完折叠成用时) · 回复原文; 文本自动换行, 每块可复制; 停着时右键一步的标题: 从这步重来, 确认框写明会丢什么) + 底部插话栏
//           (排队, 随下一条发出) /
//           因子 (候选目录, 列头排序, 本会话的标出, 点一行看思路 / 结局 / Search 日志) / 发现 · 反馈 · 特征申请 · 工具申请 (全局记录, 新到旧, 可逐条删) /
//           特征 / 算子 (本层全部叶 / 全部算子, 逐行勾开放给 agent 的: 默认全开, 全选 / 全清只动过滤出的行; 有会话时只读) / 工具 (发给 agent 的同一份表);
//           这几页不必开会话: 数据取候选台 Desk (会话中候选随评估实时更新; 无会话时随作用域重绑) 与 Rig::notes
//   Config  大脑后端 (Zhipu / Cursor / Devin), 直连或代理 / 模型 (嗅探), 评估后端, 预算 (每段的步数 / 分钟上限), 入库门槛, 提问, 提示词模板 (查看 / 编辑 / 保存)
//   选项 (作用域 + Config) 改了即写 output/config/agent/ui.json, 首次 draw 读回; 与项目只经候选台 agent/lab/Desk.hpp 与右翼 Lab.hpp; 配置 agent/core/Config.hpp
//   这里只是外壳 (页签 / 每帧推进 / 选项落盘); 三页 Mine = TabMine, Tools = TabTools, Config = TabConfig, 三页的共享台面 = 任务态 TaskAgentState (选项 / 模型嗅探 / 各页的界面态; 外壳在 TaskAgent.cpp)
#pragma once

#include "agent/app/Catalog.hpp"
#include "agent/app/Mine.hpp"
#include "agent/app/Output.hpp"
#include "agent/app/Prompt.hpp"
#include "agent/app/Remote.hpp"
#include "agent/core/Config.hpp"
#include "agent/gui/TabTools.hpp"
#include "agent/mind/Llm.hpp"

#include "imgui.h"
#include "nlohmann/json.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <vector>

namespace kit {
struct TaskHandle;
}

namespace agent::gui {

using Phase = app::Mine::Phase;
using agent::llm::Backend;

inline bool has_key(Backend b) { return !agent::llm::key(b).empty(); }

// Mine / Tools / Config 页的选项 (ui.json 读写同一份字段清单), 字段序 = Config 页序:
//   作用域 (Mine 与 Tools 页共用, 含开放的叶 / 算子)
//   每段 (Mine::Leg, 下次 新建 / 继续 生效): 后端 / 连接 / 模型 / 评估后端 / 预算
//   每会话 (Mine::Setup, 下次开会话生效: 新建 或外部 agent 的 open): 入库门槛 / 可否提问
//   Config 页在看的模板
struct Opt {
  agent::Scope sc;
  Backend backend = Backend::Zhipu;
  std::string model;                     // 该后端嗅探表里的 id; 空 = 还没嗅探到
  agent::Per<Backend, bool> via_proxy{}; // 每后端直连 (缺省) / 代理, 代理地址共用
  std::string proxy_host = agent::kProxyHost;
  int proxy_port = agent::kProxyPort;
  bool gpu = true; // 偏好; 本机无 GPU 恒 CPU (use_gpu)
  app::Budget budget;
  agent::Gate gate;
  bool ask = true;                    // agent 可用 ask_human 向人提问
  app::Msg prompt = app::Msg::System; // Config 页在看的模板
  bool operator==(const Opt &) const = default;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Opt, sc, backend, model, via_proxy, proxy_host, proxy_port, gpu, budget, gate, ask, prompt)

inline agent::llm::Net net_of(const Opt &o, Backend b) { return {o.via_proxy[b], o.proxy_host, o.proxy_port}; }
inline app::Mine::Setup setup_of(const Opt &o) { return {.sc = o.sc, .gate = o.gate, .ask = o.ask}; }
inline app::Mine::Leg leg_of(const Opt &o, bool gpu) { return {.llm = {o.backend, net_of(o, o.backend), o.model}, .gpu = gpu, .budget = o.budget}; }

// 模型嗅探: 每后端一个后台 llm::models (按该后端当前连接方式); cancel 须声明在 jobs 前 (future 析构 join 时它还活着)
struct Sniffer {
  std::atomic<bool> cancel{false};
  agent::Per<Backend, std::future<agent::llm::Models>> jobs;
  agent::Per<Backend, agent::llm::Models> got;

  bool busy(Backend b) const { return jobs[b].valid(); }
  bool any() const {
    return std::any_of(jobs.begin(), jobs.end(), [](const auto &f) { return f.valid(); });
  }
  // 须不在嗅探 (赋值新 future 会先 join 被替换的那个); 无 key 不嗅
  void start(Backend b, const agent::llm::Net &net) {
    assert(!busy(b));
    got[b] = {};
    if (!has_key(b))
      return;
    if (net.proxy && net.host.empty()) {
      got[b].error = "代理地址为空";
      return;
    }
    jobs[b] = std::async(std::launch::async, [this, b, net] { return agent::llm::models(b, net, cancel); });
  }
  // 收齐 → 结果进 got, true
  bool poll(Backend b) {
    if (!busy(b) || jobs[b].wait_for(std::chrono::seconds(0)) != std::future_status::ready)
      return false;
    got[b] = jobs[b].get();
    return true;
  }
  void quit() {
    cancel.store(true, std::memory_order_relaxed);
    for (std::future<agent::llm::Models> &f : jobs)
      f = {}; // 释放即 join
  }
};

struct TaskAgentState {
  std::unique_ptr<app::Mine> mine;            // 首帧建 (destroy 释放: 对话线程 / 评估 worker 与常驻块)
  std::unique_ptr<TabToolsState> tools_state; // Tools 页的工作台 (首次进 Tools 页建)
  std::unique_ptr<app::Output> output;        // Mine 页 样例 按钮的输出样例 (首次按下建)
  std::unique_ptr<app::Remote> remote;        // 首帧建即监听: 外部 agent 经 MCP 当会话 mine 的大脑
  Opt opt;
  std::optional<Opt> opt_saved; // 上次落盘的选项; operator== 判变, 改了才序列化写盘
  Sniffer sniff;
  // Config 页提示词编辑: prompt_disk = 上次读 / 存的原文 (空 = 还没读; 与 prompt_text 不同 = 未保存)
  std::string prompt_text;
  std::optional<std::string> prompt_disk;
  // Mine 页
  ImGuiTextFilter leaf_filter, op_filter, tool_filter, note_filter, cand_filter;
  std::vector<app::catalog::PoolRow> pool_rows; // 池下拉 (打开时扫)
  Phase seen_phase = Phase::None;               // 刚进 Choose: 切到过程页一次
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

// ---- 嗅探 / 评估后端 / 工作台 (TaskAgent.cpp) ----
std::string first_model(const TaskAgentState &s, Backend b);
void sniff(TaskAgentState &s, Backend b);
bool model_ok(const TaskAgentState &s);
bool use_gpu(const TaskAgentState &s);
bool tools_busy(const TaskAgentState &s);

kit::TaskHandle create_agent_task();

} // namespace agent::gui
