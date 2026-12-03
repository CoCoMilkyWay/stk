// FactorsService — 因子表的扫描 / 参数搜索 / 回测:
//   纯计算核 (GUI 与 Agent 共调; Search ⇄ Run 两核同形: 须持 Lease, 吃扫出的行, 只经 File.hpp 碰盘, 结局 Rc):
//     ScanFactors  扫目录 + 跨行查重
//     SearchFactor 模板行 × 一个持有期: 低差异采样 → 一趟分块评完 → 逐点中位窗 mono (Stat/Roll.hpp) 定向打分 → 最高的一个落盘 WriteFactorSearch
//     RunFactor    一个文件的行: 共享森林评全部持有期与成本段 → EvalStat → 回写 WriteFactorStats (或只填进行不回写); 可另出一个持有期的逐日序列 DayLines
//   薄线程壳: FactorsService (FactorWorker<FactorsService, FactorsRequest>): 一个请求 = 有序的文件作业表, 一个作业 = 逐档 Search → Run
#pragma once

#include "factor/Stat/Roll.hpp"
#include "gui/engine/File.hpp"
#include "gui/engine/Ledger.hpp"
#include "gui/engine/Table.hpp"
#include "gui/engine/Worker.hpp"
#include "misc/date.hpp"

#include <functional>
#include <memory>
#include <span>
#include <string>
#include <vector>

struct SharedData;

namespace GUI::Engine {

// 一个文件的作业: 逐档 Search (首个落盘的档带 fresh = 先清掉文件全部 weights) → 不搜或有档落盘则 Run 该文件
struct FileJob {
  std::string file;
  std::vector<HoldId> search; // 要搜的档 (search_hold; 空 = 只 Run)
  bool fresh = false;
};
struct FactorsSpec {
  std::vector<FileJob> jobs; // 按序做; 空 = 只扫描
};
using FactorsRequest = Request<FactorsSpec>;
// 作用域建不成 (资产轴 / 标签库) → false, 只扫描 (jobs 空) 不受限
bool MakeFactorsRequest(const SharedData &data, std::shared_ptr<const FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorsSpec spec,
                        FactorsRequest &req);

// 扫因子目录: 每权重一行 (文件级问题 widx = −1) + 跨行查重 dup_of
void ScanFactors(const FactorScope &sc, std::vector<FactorRow> &out);

// 一个评过的参数点 (已按所评方向; Search 契约【目标】【方向】)
struct SearchCand {
  std::string expr;            // 具体规范串 (不含 sign)
  std::vector<double> v;       // 各槽参数值 (SearchResult::slots 同序; 整数槽取整, k / w 为规范串往返值)
  int sign = 1;                // +1 正向 / −1 取反
  factor::stat::Roll roll;     // 滚动窗统计 (score = 中位窗 mono)
  std::vector<float> line;     // [日] 窗 mono 线 (SearchResult::dates 同长; 不计入的窗 NaN)
  factor::stat::HoldStat stat; // 全期三级 (mono / 毛多空 / rIC / 两端)
  factor::stat::Ends turn;     // 全期整组两端流水 (成本 / 净多空 / 换手按口径段与 Fee 现算)
};
struct SearchResult {
  std::vector<std::string> slots; // 自由参数名
  std::vector<misc::Ymd> dates;   // 评估期交易日
  std::vector<SearchCand> cands;  // 评过的点, score 降序 (无窗的在末)
  LobMask lob = 0;                // 可算的盘口段 (Job::lob; 成本口径段不在其中 → 固定段)
  int n_weights = 0;              // 落盘的权重数 (0 = 清掉了该档)
  std::string why;                // 非空 = 没写出权重的原因 (Ok 时 = 无点算得出窗; Empty / Broken 时 = 放弃原因)
};
// Ok = 落盘 (weights 里该档换成最高的一个 / 清掉); Empty / Broken = 放弃 (文件不动); Cancel / Stale = 中断
Rc SearchFactor(const FactorScope &sc, FactorFlow &F, const FactorRow &tmpl, HoldId hold, bool fresh, SearchResult &out);

// 一个权重行在一个持有期上的逐日序列 (已按权重方向): 逐日 rIC + 超额分层 / LS 日净值线 + 各 LS 线年换手
struct DayLine {
  std::vector<float> ric;  // [日] 当日 ok 行 rIC 均值 (无 ok 行 = NaN)
  LedgerLines nav;         // [kNavExcess][日] 日收益 (线序见 Table.hpp kNavExcess)
  float turn[kNavLs] = {}; // LS 线年换手 (倍; 整组 / 尾部各该级两端)
};
struct DayLines {
  HoldId hold = kHoldT1;        // 调用方给: 持有期
  std::vector<misc::Ymd> dates; // 评估期交易日
  std::vector<DayLine> rows;    // 与 rows 同序 (不评 / 算不出的行留空)
};
// rows = 一个文件扫出的全部行: 有效权重行 (inspectable) 合成共享森林评完 → 填 EvalStat 或 error (status = Done), 别的行不动 → Ok 且 write 时回写文件.
// on_row: 逐行收尾时回调 (rows 下标); day 非空 = 另出 day->hold 上的逐日序列; write 假 = 只填进 rows (Agent 看正式库: 按它的评估期重算, 不动研究员的文件)
Rc RunFactor(const FactorScope &sc, FactorFlow &F, std::span<FactorRow> rows, const std::function<void(size_t)> &on_row = {}, DayLines *day = nullptr, bool write = true);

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
