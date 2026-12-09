// FactorsService — 因子的 Search ⇄ Run:
//   纯计算核 (两核同形: 收计算句柄 Lease, 吃 Factor, 不碰盘, 出结局; 结局经 Apply 进 Factor):
//     SearchFactor 一个因子 × 一档: 低差异采样 → 一趟分块评完 → 逐点中位窗 mono (Stat/Roll.hpp) 定向打分 → SearchResult (最高的一个 = 该档权重)
//     RunFactors   同评估域的一组因子: 共享森林评全部有效权重档 → RunResult (各档 EvalStat; 可另出一档的逐日序列)
//   作业 (Factors 页 / Agent eval_factor / Agent 重算同一份; 一核一个计算句柄, 核间让出计算权; 中断即返回, 已落的留着):
//     SearchFile   一个因子: [裁档] → 逐档 SearchFactor → Apply → SaveFactor
//     RunFiles     一组因子: 按评估域分组 (一组至多 kRunFiles 个) → RunFactors → Apply → [SaveFactor]
//   薄线程壳: FactorsService (FactorWorker<FactorsService, FactorsRequest>): 一个请求 = 有序的文件作业表:
//     扫描 → 带档的逐个 SearchFile, 动过即单独 RunFiles 它 (结果随即进表) → 不带档的合起来一次 RunFiles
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

// 一个文件的作业: 不带档 = 只 Run ⇄ 带档 = SearchFile (prune: 先裁到这几档) → 动过即 Run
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

// 本池缺因子 f 所用的特征库 (叶所在库未建, 如池无 Lob 库而模板用 lob 叶): 原因; 齐 / 模板不可解析 / 作用域没建成 → 空
std::string LackOf(const FactorScope &sc, const Factor &f);

// ---- Search ----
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
// Ok = 搜完 (→ Apply); Empty / Broken = 放弃 (因子不动); Cancel / Stale = 中断
Rc SearchFactor(const FactorScope &sc, Lease &F, const Factor &f, HoldId hold, SearchResult &out);
// 该档整项换成 {mark, 最高点的 expr (无 = 搜过无权重)}: 其 stat 随之没了
void Apply(Factor &f, const SearchResult &r);

// ---- Run ----
// 一个权重在一个持有期上的逐日序列 (已按权重方向): 逐日 rIC + 超额分层 / LS 日净值线 + 各 LS 线年换手
struct DayLine {
  std::vector<float> ric;  // [日] 当日 ok 行 rIC 均值 (无 ok 行 = NaN)
  LedgerLines nav;         // [kNavExcess][日] 日收益 (线序见 Table.hpp kNavExcess)
  float turn[kNavLs] = {}; // LS 线年换手 (倍; 整组 / 尾部各该级两端均)
};
// 一档的 Run 结局 (只有效权重档有, 别的档空)
struct RunHold {
  std::optional<EvalStat> stat; // 算出的
  std::string why;              // 算不出的原因
  DayLine day;                  // 逐日序列 (要时)
};
struct RunResult {
  std::vector<RunHold> holds;   // [f.holds 下标]
  std::vector<misc::Ymd> dates; // 逐日序列的评估期交易日 (要时)
};
// fs = 同评估域的一组因子 (共享森林评全部有效权重档) → out[i] 对 fs[i]; day = 另出该持有期的逐日序列. Ok / Empty / Broken 都已填 (→ Apply); Cancel / Stale = 中断
Rc RunFactors(const FactorScope &sc, Lease &F, std::span<const Factor *const> fs, std::span<RunResult> out, std::optional<HoldId> day = {});
// 有效权重档的 stat 整份换 (算不出 = error)
void Apply(Factor &f, const RunResult &r);

// ---- 作业: SearchFile ⇄ RunFiles (at = 开做一个单位前, got = 做完 (中断不回调); → Ok 或中断 Cancel / Stale) ----
// 一个因子 (searchable 且不缺库): [prune: 裁到 hs, 随首个落盘一起落] → 逐档 SearchFactor → 搜成即 Apply + SaveFactor; dirty = 因子动过 (随后 RunFiles)
Rc SearchFile(const FactorScope &sc, const FactorFlow &fl, Factor &f, Holds hs, bool prune, bool &dirty, const std::function<void(HoldId)> &at,
              const std::function<void(HoldId, Rc, SearchResult &)> &got);
// 一组因子: 有有效权重且不缺库的按评估域 (所用库) 分组, 一组至多 kRunFiles 个一个作业 → RunFactors → Apply → [save: 组 Ok 即 SaveFactor]; 组 = fs 下标
inline constexpr size_t kRunFiles = 16; // 一个作业的因子数上限 (各根探针组常驻, 按根数线性涨)
Rc RunFiles(const FactorScope &sc, const FactorFlow &fl, std::span<Factor *const> fs, bool save, std::optional<HoldId> day, const std::function<void(std::span<const size_t>)> &at,
            const std::function<void(std::span<const size_t>, Rc, std::span<RunResult>)> &got);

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
  std::string step; // 在做的一步 "[i/N] 文件 · Search 30m" / "Run 文件 (+k)"; 空 = 无

private:
  static constexpr Phase kStart = Phase::Scanning;
  bool run(FactorsRequest &req);
};

} // namespace GUI::Engine
