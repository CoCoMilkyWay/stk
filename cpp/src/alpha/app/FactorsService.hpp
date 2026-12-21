// FactorsService — 因子的 Search ⇄ Run:
//   作业 run_jobs (唯一入口: Factors 页 / Agent eval_factor / Agent 重算同一份; 一核一个计算句柄, 核间让出计算权; 中断即返回, 已落的留着):
//     文件作业 FileJob (算什么: 文件 × Search 力度 × Run 另出逐日的持有期) 按序逐个: 要搜的 → Search 本层全部档 (有档搜成即落) → 动过即 Run (落) ⇄ 不搜的直接 Run (落);
//     做完一核即交钩子 searched(f, SearchTrace) ⇄ ran(f, RunTrace); 一个因子一个作业, 与因子无关的标签平面 / 已装过的叶走 Store 缓存 (同评估域整期一块即命中), 不重读
//   两核同形 (收计算句柄 Lease, 一个作业森林只走一遍、Stat 各档各一份, 结局直写 Factor 内存, 不碰盘; 细节另出 SearchTrace ⇄ RunTrace, 都按档):
//     Search 一个因子 × 本层全部标签档 × 力度 (单槽采样点数, search/Config.hpp): 落 h 后模板相同的档同一个作业 (无自由 h = 全部一个);
//            一个作业 = 首块定参 → 现权重 (本组各档的, 是模板的实例即入) + 低差异采样 → 候选分趟评完 (只要逐日 Sum: 不装冲击平面, 不记流水) →
//            逐点逐档自动定向 (HoldP::orient) 按中位窗 mono (stat/Roll.hpp) 打分 → 各档最高的一个 = 该档权重 (现权重排在前, 同分留它: 重搜不退).
//            候选与档无关 (采样起点按模板散列, 区间按门控的池内有效数), 一档单搜与几档同搜评的是同一组点
//     Run    一个因子 × 全部有效权重档: 共享森林 → 各档 stat (每行一批; 算不出 = fail); 可另出一个持有期的逐日序列 (每行一批);
//            择时口径 (Table.hpp timed) 同一作业第二趟: 各档取 stat 那一趟同根的调仓时刻 (ForestPass::peak) → peak
//   薄线程壳 FactorsService (FactorWorker<FactorsService, FactorsRequest>): 一个请求 = 扫描 + 作业表 → run_jobs, 每个单位做完即重发表;
//     live 档 (Table.hpp【提频】) = 扫描换成搜全的层里过线的权重 (File.hpp scan_levels), 按层各在提频表上 Run, 不落盘 (结果只在本服务的行里)
#pragma once

#include "alpha/app/FactorWorker.hpp"
#include "alpha/factors/File.hpp"
#include "alpha/factors/Table.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/factor/stat/Roll.hpp"

#include <algorithm>
#include <cassert>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}

namespace alpha::app {

// 本池缺因子 f 所用的特征库 (叶所在库未建, 如池无 Lob 库而模板用 lob 叶): 原因; 齐 / 模板不可解析 / 作用域没建成 → 空
std::string lack_of(const factors::FactorScope &sc, const factors::Factor &f);

// ---- 两核的细节: SearchTrace ⇄ RunTrace (评估期 + 按档的结局) ----
// Search 评过的一个参数点 (统计已按 expr 的方向)
struct SearchCand {
  std::string expr;            // 具体规范串 (含 Search 定的方向: 号为负即加前导 '-')
  std::vector<double> v;       // 各槽参数值 (SearchTrace::slots 同序; 整数槽取整, k / w 为规范串往返值)
  factor::stat::Roll roll;     // 滚动窗统计 (score = 中位窗 mono)
  std::vector<float> line;     // [日] 窗 mono 线 (SearchTrace::dates 同长; 不计入的窗 NaN)
  factor::stat::HoldStat stat; // 全期三级 (mono / 毛多空 / rIC / 两端)
};
// Search 一档的结局: Ok = 搜完 (f 的该档整项换成 {评估期, 最高点 expr (无 = 搜过无权重)}, 其 stat 随之没了) ⇄ Empty / Broken = 所在作业放弃 (该档不动)
struct SearchHold {
  rule::HoldId hold{};
  factors::Rc rc = factors::Rc::Cancel;
  std::string why;               // 非空 = 无权重的原因 (Ok: 无点算得出窗; Empty / Broken: 放弃原因)
  std::vector<SearchCand> cands; // 评过的点 (已按本档定向), score 降序 (无窗的在末)
  const SearchCand *best() const { return rc == factors::Rc::Ok && !cands.empty() && cands.front().roll.ok() ? &cands.front() : nullptr; }
};
// Run 一档 (有 stat 的权重) 在 FileJob::day 上的逐日序列 (已按权重方向): 逐日 rIC + 超额分层 / LS 日净值线 + 各 LS 线年换手
struct RunHold {
  rule::HoldId hold{};
  std::vector<float> ric;           // [日] 当日 ok 行 rIC 均值 (无 ok 行 = NaN)
  factors::LedgerLines nav;         // [kNavExcess][日] 日收益 (线序见 Table.hpp kNavExcess)
  float turn[factors::kNavLs] = {}; // LS 线年换手 (倍; 整组 / 尾部各该级两端均)
};
// Search 的细节: 评估期 / 自由参数 / 本层全部档 (档序) 的结局
struct SearchTrace {
  std::vector<base::Ymd> dates;
  std::vector<std::string> slots;
  std::vector<SearchHold> holds;
  const SearchHold &at(rule::HoldId h) const {
    const auto it = std::ranges::find(holds, h, &SearchHold::hold);
    assert(it != holds.end() && "该档不在这次 Search 里");
    return *it;
  }
};
// Run 的细节: 作业结局 (Ok / Empty / Broken; 各档 stat / peak / fail 已整份换进 f) / 评估期 / 有 stat 的档 (档序) 的逐日序列 (FileJob::day 有才出)
struct RunTrace {
  factors::Rc rc = factors::Rc::Cancel;
  std::vector<base::Ymd> dates;
  std::vector<RunHold> holds;
};

// ---- 作业: run_jobs ----
// 一个文件的作业 (算什么): pts = Search 力度 (单槽采样点数, search/Config.hpp; 0 = 不搜, 只 Run) × day = Run 另出该持有期的逐日序列
struct FileJob {
  std::string file;
  int pts = 0;
  std::optional<rule::HoldId> day;
};
// 作业的钩子 (都可空): at = 开做一核 ("Search" / "Run", 哪个因子, 第 i / 共 n 个文件作业); 做完一核 (中断不回调): searched ⇄ ran
struct WorkHooks {
  std::function<void(const std::string &what, const std::string &file, size_t i, size_t n)> at;
  std::function<void(const factors::Factor &, const SearchTrace &)> searched;
  std::function<void(const factors::Factor &, const RunTrace &)> ran;
};
// fs = 底稿 (作业按文件名对上; 对不上 / 不可搜 / 缺库的跳过); save = 落盘 (Search 搜成即落, Run Ok 即落) → Ok 或中断
factors::Rc run_jobs(const factors::FactorScope &sc, const factors::FactorFlow &fl, std::span<factors::Factor> fs, std::span<const FileJob> jobs, bool save, const WorkHooks &h);

// ---- 线程壳 ----
struct FactorsSpec {
  std::vector<FileJob> jobs; // 按序做; 空 = 只扫描
  rule::Fee fee;             // Config 费率 (live 档入选的缓冲本净多头; make_factors_req 填)
};
using FactorsRequest = factors::Request<FactorsSpec>;
// 作用域建不成 (资产轴 / 标签库) → false, 只扫描 (jobs 空) 不受限
bool make_factors_req(const state::SharedData &data, std::shared_ptr<const factors::FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorsSpec spec,
                      FactorsRequest &req);

class FactorsService : public FactorWorker<FactorsService, FactorsRequest> {
  friend base::Service<FactorsService, FactorsRequest>;

public:
  static constexpr const char *kName = "FactorsWorker";
  FactorsService() : FactorWorker(factors::Prio::Batch) { start(); }
  ~FactorsService() { stop(); }

  int broken() const; // BROKEN 行数

  // 以下持 mutex 读
  std::vector<factors::FactorRow> rows;
  FactorsRequest cur;
  // 在做的一步 (WorkHooks::at): 做什么 "Search" / "Run" (空 = 无) · 哪个因子 · 第 i / 共 n 个文件作业
  std::string step, step_file;
  size_t step_i = 0, step_n = 0;

private:
  static constexpr base::Phase kStart = base::Phase::Scanning;
  bool run(FactorsRequest &req);
};

} // namespace alpha::app
