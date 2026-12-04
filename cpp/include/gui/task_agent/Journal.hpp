#pragma once

// =============================================================================
// Journal — 会话目录的存档与给人看的成文 (只 GUI 线程写): 时间线 JSON 契约 (读写严格成对) + log.md / report.md 成文 + 存过的会话一览
// =============================================================================
//   成文两层对仗: 给 agent 的 (系统提示 / 消息 / 上下文) 在 Prompt.hpp ⇄ 给人的 (日志头 · 每步 · 停下报告) 在这里
//   会话目录 output/agent/<模式>/sessions/<池>/<层>/<持有期>/chat/<时间>/ (disk::AgentChat, 各文件一个节点, 一律经 disk:: 读写):
//     system.md     系统提示 (开会话时写一次)
//     session.json  整份存档 (Mine 的设置 + 时间线; 调用的结构化结果只存 Res::save 给的, 载入时在当前台面上复原, 见 Rig::restore)
//     brief.json    载入菜单的一行
//     log.md        可读研究日志 (每步 = 发出 · 回复 · 调用, 各带其后的日志笔): 随存档续写 —— 封口的步 (其后另有一步, 只有回退改得动) 写过即留, 末步每次重写;
//                   开 / 载入后首存整份写, 回退 cut 把封口点退回第 k 步之前
//     report.md     停下报告
// =============================================================================

#include "disk/Disk.hpp"
#include "gui/task_agent/Scope.hpp"
#include "gui/task_agent/tools/Kit.hpp"
#include "nlohmann/json.hpp"

#include <set>
#include <string>
#include <vector>

namespace GUI::Agent {

// 载入菜单的一行 brief.json (写 Mine::save ⇄ 读 SavedSessions 同一结构)
struct Summary {
  Scope sc;
  bool test = false;
  int steps = 0, cands = 0, weights = 0; // 发出的步数 / 落下的候选 / 其中有权重的
  std::set<std::string> adopted;         // 入库的英文名
  std::string reason, brain, remark;     // 停下原因 (空 = 没停稳就退出了) / 大脑一句 / 本会话要求
  double elapsed = 0.0;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Summary, sc, test, steps, cands, weights, adopted, reason, brain, remark, elapsed)

void to_json(nlohmann::ordered_json &j, const Act &a);
void from_json(const nlohmann::ordered_json &j, Act &a);
void to_json(nlohmann::ordered_json &j, const Step &sp);
void from_json(const nlohmann::ordered_json &j, Step &sp);

class Mine;
std::string LogHead(const Mine &m);           // log.md 的头: 作用域 · 模式 / 大脑 / 评估 / 门槛 / 提问 · 来源 / 开放 / 评估期 · 本会话要求
std::string MarkLog(int n, const LogMark &m); // 第 n 步的一笔在 log.md 里的一节: 停下 / 继续 / 作废的回复 (同回复一节的写法)
std::string StopReport(const Mine &m);        // 停下报告 report.md: 停下原因 · 步数 / 调用 · 入库与未入库的提交 · 本会话提的全局记录

class Journal {
public:
  void open(disk::Key key, const std::string &system, const std::string &head);
  void reopen(disk::Key key, std::string head);
  const std::string &dir() const { return dir_; } // 会话目录 (会话的身份: 全局记录 / 外部 agent 的等待按它认)
  const std::string &head() const { return head_; }
  std::string system() const;

  void report(const std::string &text) const;
  void save(const nlohmann::ordered_json &session, const Summary &brief, Steps timeline);
  void cut(int k); // 第 k 步起的成文作废 (回退)

private:
  disk::Key key_;
  std::string dir_, head_;
  std::vector<size_t> ends_; // log.md 的封口点: [j] = 日志头 + 前 j 步的字节数 (空 = 盘上的不作数, 下次整份写)
};

nlohmann::ordered_json SessionOf(const disk::Key &key); // 存过的会话的整份存档

struct Saved {
  disk::Key key; // 含时刻 stamp 与模式 test
  std::string dir;
  Summary brief;
};
std::vector<Saved> SavedSessions(const Scope &sc);

} // namespace GUI::Agent
