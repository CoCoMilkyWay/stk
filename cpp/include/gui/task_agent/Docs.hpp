#pragma once

// =============================================================================
// Docs — 研报库: doc 组 (reports / factors / read) 共用的库与公共件 (在 Lab worker 内执行, 不卡界面)
// =============================================================================
//   库 = output/data/doc 下的加工结果, 只读:
//     resources-tag/report/<机构>/<系列>/<id>.json        标注索引, 首次调用加载一次
//     resources-tag/tag_stat.md                          阶段 → 流派分面树骨架
//     resources-proc/report/<机构>/<系列>/<id>/report.md  全文 (去图片行); 按篇懒加载并缓存
//   各子工具一个后台入口 (tools/doc/<子操作>.cpp, 说明见 tools/doc/Doc.hpp)
// =============================================================================

#include "gui/task_agent/Tools.hpp"
#include "nlohmann/json.hpp"

#include <array>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Agent {

namespace docs {

inline constexpr size_t kBrief = 90;
inline constexpr size_t kEvidence = 120;
inline constexpr size_t kTop = 12;
inline constexpr size_t kReadTail = 300;

inline constexpr std::array<const char *, 4> kStats = {"IC", "RankIC", "ICIR", "多空年化"};

struct Stage {
  std::string code, cn;
  std::vector<std::string> approaches;
};
struct Factor {
  size_t doc;
  std::string name, family, direction, horizon, formula, evidence;
  std::vector<std::string> period;
  std::array<double, 4> stats;
  std::string hay;
};
struct Doc {
  nlohmann::json tag;
  std::string id, dir, broker, primary, value;
  int year = 0;
  std::vector<std::string> stages, approaches, l1, findings, builds_on, external;
  std::vector<size_t> cited_by, factors;
  std::string hay;
};
struct Text {
  std::string body;
  std::vector<size_t> at;
  size_t end(size_t k) const { return k + 1 < at.size() ? at[k + 1] : body.size(); }
  std::string title(size_t k) const;
};

struct Lib {
  std::vector<Stage> stages;
  std::map<std::string, std::string> cn, stage_of;
  std::vector<Doc> docs;
  std::vector<Factor> factors;
  std::map<std::string, size_t> by_id;
  mutable std::mutex mu;
  mutable std::vector<std::optional<Text>> texts;

  const Text &text_at(size_t i) const;
};
const Lib &lib();

using Count = std::map<std::string, int>;
using Ranks = std::vector<std::pair<std::string, int>>;
Ranks ranked(const Count &c);                        // 计数降序 (同数按键序)
std::string ranked_text(const Ranks &v, size_t top); // "键 数 · …" (超 top 的报另几项)
Choices periods();                                   // 数据周期 / 预测期的取值 (标注里的写法)
size_t period_ix(const std::string &p);              // 在 periods() 里的下标
std::string period_cn(const std::string &p);         // 周期的中文名
std::string value_cn(const std::string &v);          // 价值的中文名 (高 / 中 / 低)
std::string direction_cn(const std::string &d);      // 因子方向的中文名 (正 / 负 / 非单调 / —)
std::string universe_cn(const std::string &u);       // 股票池的中文名
std::string source_cn(const std::string &s);         // 数据来源的中文名
std::string freq_cn(const std::string &f);           // 数据频率的中文名
std::string stats_of(const std::array<double, 4> &s);
int value_rank(const std::string &v);
std::optional<size_t> doc_index(const Lib &L, const std::string &id, std::string &error);

} // namespace docs
} // namespace GUI::Agent
