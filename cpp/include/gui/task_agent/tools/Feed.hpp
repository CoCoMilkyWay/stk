#pragma once

// =============================================================================
// Feed — 随机输入: 按本作用域取材 (开放的叶 / 候选 / 评估期的日与行 / 池内代码 / 当日有逐笔的票 / 做成了的调用编号)
// =============================================================================
//   模式表 AGENT_MODES 一行一个 Sample<模式>(Feed&) → 一组大概率落到该模式的输入 Draw (调哪个调度单元 + 参数 + 后门);
//   定义在该工具的 tools/<工具>/*.cpp (与工具函数同处). 工作台的 "随机" 与输出样例同用
//   后门 (只给输出样例 / 工作台, 会话里不出现): 门槛改写 (finish 入库 / 未入库) / eval_factor 跳过 Search (无权重) / ask_human 自动作答
// =============================================================================

#include "gui/task_agent/tools/Kit.hpp"

#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Agent {

struct Spot {
  std::string code, day, clock; // 代码 / 交易日 YYYY-MM-DD / 行末时刻 HH:MM (日层空)
};

// 一组随机输入
struct Draw {
  Tool tool = Tool::View;
  nlohmann::ordered_json args = nlohmann::ordered_json::object();
  std::optional<double> gate; // 改写入库门槛
  bool hollow = false;        // eval_factor 跳过 Search
};

struct Feed {
  const Desk &desk;
  const Context &ctx;
  const std::vector<Result> &tried;
  const Gate &gate;
  Steps timeline;
  int me;
  std::mt19937_64 &rng;

  int below(int n); // [0, n)
  bool coin(double p);
  template <class T>
  const T &one(const std::vector<T> &v) {
    return v[static_cast<size_t>(below(static_cast<int>(v.size())))];
  }
  std::string leaf();                                       // 开放的叶
  std::vector<std::string> leaves(int n);                   // 至多 n 个互不相同的开放的叶
  std::vector<std::string> grid();                          // 开放的本层叶 (因子须含本层的叶)
  std::string coarse();                                     // 开放的日层叶 (没有 = 空)
  std::string sub();                                        // 本层叶套一个开放的窗口统计 (参数写死; 没有可套的 = 本层叶)
  const Result *best();                                     // 可见且有权重的候选里中位 mono 最高的 (没有 = 空)
  std::string factor();                                     // 可见且有权重的候选名; 没有就拿开放的本层叶套开放的归一根 (过查验 Desk::vet_root)
  std::string day();                                        // 评估期内的交易日 YYYY-MM-DD
  std::pair<std::string, std::string> span(int lo, int hi); // 评估期内连续 lo..hi 个交易日的首末日
  std::string code();                                       // 池内代码
  std::string clock();                                      // 本层某一行的行末时刻 (不含竞价行; 日层空)
  std::string tod(int cap, const std::string &around = {}); // 本层连续 1..cap 行的行末时段 HH:MM-HH:MM (给了 around 就罩住它; 日层空)
  Spot spot(bool lob);                                      // 池内一只票的评估期一天 (lob = 当日须有逐笔帧)
  std::string weekend(const std::string &day);              // day 之后最近的周六 YYYY-MM-DD
  std::vector<std::string> refs(int n);                     // 做成了的调用编号 (新到旧)
};

// 每个模式一个随机输入 (折叠模式没有: 由前面各模式的结果折成)
#define AGENT_SAMPLE_DECL_Normal(M) Draw Sample##M(Feed &);
#define AGENT_SAMPLE_DECL_Alt(M) Draw Sample##M(Feed &);
#define AGENT_SAMPLE_DECL_Help(M) Draw Sample##M(Feed &);
#define AGENT_SAMPLE_DECL_Fold(M)
#define AGENT_SAMPLE_DECL(M, B, T, id, cn, K, f, what, req, opt) AGENT_SAMPLE_DECL_##K(M)
AGENT_MODES(AGENT_SAMPLE_DECL)
#undef AGENT_SAMPLE_DECL

bool Sampled(Mode m);           // 有随机输入 (非折叠)
Draw SampleOf(Mode m, Feed &p); // 须 Sampled(m)

} // namespace GUI::Agent
