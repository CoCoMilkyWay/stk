// FactorsService — 因子表的扫描 / 参数搜索 / 回测:
//   纯计算核 (GUI 与 Agent 共调; Search ⇄ Run 两核同形: 收计算句柄 Lease, 吃扫出的行, 不碰盘, 结局 Rc; 落盘由调用方经 File.hpp 对仗的两个动作):
//     ScanFactors  维护目录 (孤儿权重) + 扫目录 + 缺库 + 跨行查重
//     SearchFactor 模板行 × 一档: 低差异采样 → 一趟分块评完 → 逐点中位窗 mono (Stat/Roll.hpp) 定向打分 → SearchResult (最高的一个 = 该档权重) ⇄ WriteFactorSearch
//     RunFactor    一个文件的行: 共享森林评全部持有期与金额段 → 行的 EvalStat; 可另出一档的逐日序列 DayLines              ⇄ WriteFactorRun
//   薄线程壳: FactorsService (FactorWorker<FactorsService, FactorsRequest>): 一个请求 = 有序的文件作业表, 一个作业 = [裁档] → 逐档 Search → Run
#pragma once

#include "factor/Stat/Roll.hpp"
#include "gui/engine/File.hpp"
#include "gui/engine/Table.hpp"
#include "gui/engine/Worker.hpp"
#include "misc/date.hpp"

#include <map>
#include <memory>
#include <span>
#include <string>
#include <vector>

struct SharedData;

namespace GUI::Engine {

// 一个文件的作业: [prune: 本池权重先裁到 search 这几档] → 逐档 Search 落盘 → 不搜或权重动过则 Run 该文件
struct FileJob {
  std::string file;
  Holds search;       // 要搜的档 (search_hold; 空 = 只 Run)
  bool prune = false; // Search all: 只剩本轮搜的档
};
struct FactorsSpec {
  std::vector<FileJob> jobs; // 按序做; 空 = 只扫描
};
using FactorsRequest = Request<FactorsSpec>;
// 作用域建不成 (资产轴 / 标签库) → false, 只扫描 (jobs 空) 不受限
bool MakeFactorsRequest(const SharedData &data, std::shared_ptr<const FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorsSpec spec,
                        FactorsRequest &req);

// 各池的搜索目标 (人定; output/config/alpha/targets.json {池: {层名: [持有期 token…]}}): 每 (池, 层) 一组持有期 (⊆ 本层可搜档);
//   无该 (池, 层) 项 = 本层全部可搜持有期 (kSearchHolds ∩ 本层). 因子表的 "未搜" = 目标里该基在本池还没搜过的持有期; Search all 只搜目标
struct SearchTargets {
  std::map<std::string, std::map<std::string, std::vector<std::string>>> v; // 池 → 层名 → 持有期 token
  static SearchTargets load();                                              // 无件 / 坏件 = 空 (全取缺省)
  Holds of(const std::string &pool, const FeatureTable &ft) const;
  void set(const std::string &pool, const FeatureTable &ft, Holds hs); // 改了即写
};
// 行 r 所在基在本池目标里还没搜过的持有期 (不可搜的行 = 空)
Holds Unsearched(const FactorRow &r, Holds goal);

// 本池缺所用特征库的行标 lack (叶所在库未建, 如池无 Lob 库而模板用 lob 叶); 作用域没建成则不标
void MarkLack(const FactorScope &sc, std::span<FactorRow> rows);
// 扫因子目录: 先 PruneFactorDir (删本池孤儿权重 / 日志) → 每档权重一行 (文件级问题 hold_src = −1) + 缺库 MarkLack + 跨行查重 dup_of
void ScanFactors(const FactorScope &sc, std::vector<FactorRow> &out);

// 一个评过的参数点 (统计已按 expr 的方向; Search 契约【目标】【方向】)
struct SearchCand {
  std::string expr;            // 具体规范串 (含 Search 定的方向: 正向评出的号为负即加前导 '-')
  std::vector<double> v;       // 各槽参数值 (SearchResult::slots 同序; 整数槽取整, k / w 为规范串往返值)
  factor::stat::Roll roll;     // 滚动窗统计 (score = 中位窗 mono)
  std::vector<float> line;     // [日] 窗 mono 线 (SearchResult::dates 同长; 不计入的窗 NaN)
  factor::stat::HoldStat stat; // 全期三级 (mono / 毛多空 / rIC / 两端)
  TurnFlow turn;               // 全期整组多空本流水 (= 两端均; 账目 / 换手按口径段与 Fee 现算; 与方向无关)
};
struct SearchResult {
  SearchMark mark;                // 该档的搜索结局 (评估期)
  std::vector<std::string> slots; // 自由参数名
  std::vector<misc::Ymd> dates;   // 评估期交易日
  std::vector<SearchCand> cands;  // 评过的点, score 降序 (无窗的在末)
  std::string why;                // 非空 = 无权重的原因 (Ok 时 = 无点算得出窗; Empty / Broken 时 = 放弃原因)
  // 该档的权重 = 首个有窗的点 (无 = nullptr)
  const SearchCand *best() const { return !cands.empty() && cands.front().roll.ok() ? &cands.front() : nullptr; }
};
// Ok = 搜完 (调用方 WriteFactorSearch(mark, best 的 expr 或空)); Empty / Broken = 放弃 (文件不动); Cancel / Stale = 中断
Rc SearchFactor(const FactorScope &sc, Lease &F, const FactorRow &tmpl, HoldId hold, SearchResult &out);

// 一个权重行在一个持有期上的逐日序列 (已按权重方向): 逐日 rIC + 超额分层 / LS 日净值线 + 各 LS 线年换手
struct DayLine {
  std::vector<float> ric;  // [日] 当日 ok 行 rIC 均值 (无 ok 行 = NaN)
  LedgerLines nav;         // [kNavExcess][日] 日收益 (线序见 Table.hpp kNavExcess)
  float turn[kNavLs] = {}; // LS 线年换手 (倍; 整组 / 尾部各该级两端均)
};
struct DayLines {
  HoldId hold = kHoldT1;        // 调用方给: 持有期
  std::vector<misc::Ymd> dates; // 评估期交易日
  std::vector<DayLine> rows;    // 与 rows 同序 (不评 / 算不出的行留空)
};
// rows = 一个文件扫出的全部行: 有效权重行 (inspectable) 合成共享森林评完 → 填 EvalStat 或 error (status = Done), 别的行不动.
// Ok 后调用方 WriteFactorRun 落盘 (Agent 看正式库: 只填进 rows, 不落研究员的文件); day 非空 = 另出 day->hold 上的逐日序列
Rc RunFactor(const FactorScope &sc, Lease &F, std::span<FactorRow> rows, DayLines *day = nullptr);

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
  std::string step; // 在做的一步 "[i/N] 文件 · Search 30m | Run"; 空 = 无

private:
  static constexpr Phase kStart = Phase::Scanning;
  bool run(FactorsRequest &req);
};

} // namespace GUI::Engine
