// FactorsService — 因子的 Search ⇄ Run:
//   计算核 (两核同形: 收计算句柄 Lease, 结局直写 Factor 内存, 不碰盘; 细节另出 SearchTrace ⇄ RunTrace):
//     Search 一个因子 × 一档: 首块定参 → 低差异采样 → 一趟分块评完 → 逐点自动定向 (HoldP::orient) 按中位窗 mono (Stat/Roll.hpp) 打分 → 最高的一个 = 该档权重
//     Run    同评估域的一组因子: 共享森林评全部有效权重档 → 各档 stat (算不出 = fail); 可另出一个持有期的逐日序列
//   作业 Work (唯一入口: Factors 页 / Agent eval_factor / Agent 重算同一份; 一核一个计算句柄, 核间让出计算权; 中断即返回, 已落的留着):
//     带档的逐个 [裁档] → 逐档 Search (搜成即落) → 动过即 Run 它 (落) ⇄ 只 Run 的末了合起来按原序切组 Run (相邻同评估域, 一组至多 kRunFiles 个)
//   薄线程壳 FactorsService (FactorWorker<FactorsService, FactorsRequest>): 一个请求 = 扫描 + 作业表 → Work, 每个单位做完即重发表
#pragma once

#include "factor/Stat/Roll.hpp"
#include "gui/engine/File.hpp"
#include "gui/engine/Table.hpp"
#include "gui/engine/Worker.hpp"
#include "misc/date.hpp"

#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

struct SharedData;

namespace GUI::Engine {

// 本池缺因子 f 所用的特征库 (叶所在库未建, 如池无 Lob 库而模板用 lob 叶): 原因; 齐 / 模板不可解析 / 作用域没建成 → 空
std::string LackOf(const FactorScope &sc, const Factor &f);

// ---- 计算核: Search ⇄ Run ----
// 一个评过的参数点 (统计已按 expr 的方向)
struct SearchCand {
  std::string expr;            // 具体规范串 (含 Search 定的方向: 号为负即加前导 '-')
  std::vector<double> v;       // 各槽参数值 (SearchTrace::slots 同序; 整数槽取整, k / w 为规范串往返值)
  factor::stat::Roll roll;     // 滚动窗统计 (score = 中位窗 mono)
  std::vector<float> line;     // [日] 窗 mono 线 (SearchTrace::dates 同长; 不计入的窗 NaN)
  factor::stat::HoldStat stat; // 全期三级 (mono / 毛多空 / rIC / 两端)
  TurnFlow turn;               // 全期整组多空本流水 (= 两端均; 与方向无关)
};
// Search 的细节: 自由参数 / 评估期 / 全部候选 / 无权重的原因
struct SearchTrace {
  std::vector<std::string> slots; // 自由参数名
  std::vector<misc::Ymd> dates;   // 评估期交易日
  std::vector<SearchCand> cands;  // 评过的点, score 降序 (无窗的在末)
  std::string why;                // 非空 = 无权重的原因 (Ok: 无点算得出窗; Empty / Broken: 放弃原因)
  const SearchCand *best() const { return !cands.empty() && cands.front().roll.ok() ? &cands.front() : nullptr; }
};
// 一个权重在一个持有期上的逐日序列 (已按权重方向): 逐日 rIC + 超额分层 / LS 日净值线 + 各 LS 线年换手
struct DayLine {
  std::vector<float> ric;  // [日] 当日 ok 行 rIC 均值 (无 ok 行 = NaN)
  LedgerLines nav;         // [kNavExcess][日] 日收益 (线序见 Table.hpp kNavExcess)
  float turn[kNavLs] = {}; // LS 线年换手 (倍; 整组 / 尾部各该级两端均)
};
// Run 的细节: day 有 (调用方给) 才出逐日序列
struct RunTrace {
  std::optional<HoldId> day;               // 调用方给: 另出该持有期的逐日序列
  std::vector<misc::Ymd> dates;            // 评估期交易日
  std::vector<std::vector<DayLine>> lines; // [fs 下标][f.holds 下标] (非有效 / 算不出的档空)
};
// Ok = 搜完: holds[hold] 整项换成 {评估期, 最高点 expr (无 = 搜过无权重)}, 其 stat 随之没了; Empty / Broken = 放弃 (因子不动); Cancel / Stale = 中断
Rc Search(const FactorScope &sc, Lease &F, Factor &f, HoldId hold, SearchTrace &tr);
// fs = 同评估域的一组因子: Ok / Empty / Broken = 有效权重档的 stat / fail 整份换; Cancel / Stale = 中断 (不动)
Rc Run(const FactorScope &sc, Lease &F, std::span<Factor *const> fs, RunTrace &tr);

// ---- 作业: Work ----
// 一个文件的作业: 不带档 = 只 Run ⇄ 带档 = 逐档 Search (prune: 先裁到这几档) → 动过即 Run
struct FileJob {
  std::string file;
  Holds search;
  bool prune = false;
};
// 作业的钩子 (都可空): at = 开做一个单位 (做什么 "Search 30m" / "Run", 哪个因子, 同类单位里第 i / 共 n 个);
// 做完一个单位 (中断不回调): searched (Search 一档) ⇄ ran (Run 一组)
struct WorkHooks {
  std::function<void(const std::string &what, const std::string &file, size_t i, size_t n)> at;
  std::function<void(const Factor &, HoldId, Rc, const SearchTrace &)> searched;
  std::function<void(std::span<Factor *const>, Rc, const RunTrace &)> ran;
  std::optional<HoldId> day; // Run 另出该持有期的逐日序列
};
inline constexpr size_t kRunFiles = 16; // 一组 Run 的因子数上限 (各根探针组常驻, 按根数线性涨)
// fs = 底稿 (作业按文件名对上; 对不上 / 不可搜 / 缺库的跳过); save = 落盘 (Search 搜成 / 裁档即落, Run 组 Ok 即落) → Ok 或中断
Rc Work(const FactorScope &sc, const FactorFlow &fl, std::span<Factor> fs, std::span<const FileJob> jobs, bool save, const WorkHooks &h);

// ---- 线程壳 ----
struct FactorsSpec {
  std::vector<FileJob> jobs; // 按序做; 空 = 只扫描
};
using FactorsRequest = Request<FactorsSpec>;
// 作用域建不成 (资产轴 / 标签库) → false, 只扫描 (jobs 空) 不受限
bool MakeFactorsRequest(const SharedData &data, std::shared_ptr<const FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorsSpec spec,
                        FactorsRequest &req);

class FactorsService : public FactorWorker<FactorsService, FactorsRequest> {
  friend Service<FactorsService, FactorsRequest>;

public:
  static constexpr const char *kName = "FactorsWorker";
  FactorsService() : FactorWorker(Prio::Batch) { Start(); }
  ~FactorsService() { Stop(); }

  int broken() const; // BROKEN 行数

  // 以下持 mutex 读
  std::vector<FactorRow> rows;
  FactorsRequest current;
  // 在做的一步 (WorkHooks::at): 做什么 "Search 30m" / "Run" (空 = 无) · 哪个因子 ("文件 (+k)" = 一组) · 第 i / 共 n 个
  std::string step, step_file;
  size_t step_i = 0, step_n = 0;

private:
  static constexpr Phase kStart = Phase::Scanning;
  bool run(FactorsRequest &req);
};

} // namespace GUI::Engine
