#pragma once

// =============================================================================
// Journal — 会话目录的存档与给人看的成文: 时间线 JSON 契约 (读写严格成对) + log.md / report.md 成文 + 存过的会话一览
// =============================================================================
//   成文两层对仗: 给 agent 的 (系统提示 / 消息 / 上下文) 在 Prompt.hpp ⇄ 给人的 (日志头 · 每步 · 停下报告) 在这里
//   存档 save: GUI 线程只拷一份时间线快照 (结构化结果随台面变, 先各取 Res::save 摘下), 序列化 / 成文 / 写盘在落盘线程;
//     只留最新一份 (后到的顶掉还没写的), 读本会话存档前 flush, 析构前写完
//   会话目录 output/agent/<模式>/sessions/<池>/<层>/<持有期>/chat/<时间>/ (disk::AgentChat 单元, 各文件一个节点, 一律经 disk:: 读写;
//     system.md / session.json / brief.json 任一读不回 (含存了的结构化结果) 即整个会话目录删):
//     system.md     系统提示 (开会话时写一次)
//     session.json  整份存档 (Mine 的设置 + 时间线; 调用的结构化结果只存 Res::save 给的, 载入时读回 (load_results) 再在当前台面上复原 (Rig::restore))
//     brief.json    载入菜单的一行
//     log.md        可读研究日志 (每步 = 发出 · 回复 · 调用, 各带其后的日志笔): 随存档整份重写 (与 session.json 同一节拍, 回退无需另理)
//     report.md     停下报告
// =============================================================================

#include "agent/app/lab/Scope.hpp"
#include "agent/app/tools/Rig.hpp"
#include "disk/Disk.hpp"
#include "nlohmann/json.hpp"

#include <memory>
#include <set>
#include <string>
#include <vector>

namespace agent::app {

// 载入菜单的一行 brief.json (写 Mine::save ⇄ 读 saved_sessions 同一结构)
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
std::string log_head(const Mine &m);           // log.md 的头: 作用域 · 模式 / 大脑 / 评估 / 门槛 / 提问 · 来源 / 开放 / 评估期 · 本会话要求
std::string mark_log(int n, const LogMark &m); // 第 n 步的一笔在 log.md 里的一节: 停下 / 继续 / 作废的回复 (同回复一节的写法)
std::string stop_report(const Mine &m);        // 停下报告 report.md: 停下原因 · 步数 / 调用 · 入库与未入库的提交 · 本会话提的全局记录

class Journal {
public:
  Journal();
  ~Journal();
  Journal(const Journal &) = delete;
  Journal &operator=(const Journal &) = delete;

  void open(disk::Key key, std::string head);     // 绑会话目录 (开新会话 / 载入同一处)
  const std::string &dir() const { return dir_; } // 会话目录 (会话的身份: 全局记录 / 外部 agent 的等待按它认)
  const std::string &head() const { return head_; }

  void system(const std::string &text) const; // 写 system.md (开会话时一次; 读在存档读回里, Mine::load)
  void report(const std::string &text) const;
  void save(nlohmann::ordered_json session, Summary brief, Steps timeline); // session 的 timeline 栏留空, 由快照填
  void flush();                                                             // 等落盘线程写完

private:
  struct Writer;
  disk::Key key_;
  std::string dir_, head_;
  std::unique_ptr<Writer> writer_;
};

struct Saved {
  disk::Key key; // 含时刻 stamp 与模式 test
  std::string dir;
  Summary brief;
};
std::vector<Saved> saved_sessions(const Scope &sc); // 有存档 ∧ 简报读得回的 (读不回的已删)

} // namespace agent::app
