// Jobs — 因子的 Search ⇄ Run:
//   作业 run_jobs (唯一入口: Factors 页 / Agent eval_factor / Agent 重算同一份; 一核一个计算句柄, 核间让出计算权; 中断即返回, 已落的留着):
//     文件作业 FileJob (算什么: 文件 × Search 力度 × Run 另出逐日的持有期) 按序逐个: 要搜的 → Search 本层全部档 → 动过即 Run ⇄ 不搜的直接 Run;
//     两核走同一条: 开做 at(核) → 持计算句柄跑 → 动过 (细节 rc Ok) 即落 → 中断即返回 ⇄ 交钩子 searched(f, SearchTrace) ⇄ ran(f, RunTrace);
//     一个因子一个作业, 与因子无关的标签平面 / 已装过的叶走 Store 缓存 (同评估域整期一块即命中), 不重读
//   两核同形 (收计算句柄 Lease, 一个作业森林只走一遍、Stat 各档各一份, 结局直写 Factor 内存, 不碰盘; 细节同形 Trace<档>: 结局 + 评估期 + 按档):
//     Search 一个因子 × 本层全部标签档 × 力度 (单槽采样点数, search/Config.hpp): 落 h 后模板相同的档同一个作业 (无自由 h = 全部一个);
//            一个作业 = 首块定参 → 现权重 (本组各档的, 是模板的实例即入) + 低差异采样 → 候选分趟评完 (只要逐日 Sum: 不装冲击平面, 不记流水) →
//            逐点逐档自动定向 (HoldP::orient) 按中位窗 mono (stat/Roll.hpp) 打分 → 各档最高的一个 = 该档权重 (现权重排在前, 同分留它: 重搜不退).
//            候选与档无关 (采样起点按模板散列, 区间按门控的池内有效数), 一档单搜与几档同搜评的是同一组点
//     Run    一个因子 × 全部有效权重档: 共享森林 → 各档 stat (每行一批; 算不出 = fail); 可另出一个持有期的逐日序列 (每行一批);
//            择时口径 (Table.hpp timed) 同一作业第二趟: 各档取 stat 那一趟同根的调仓时刻 (ForestPass::peak) → peak
//   采样 sample_factor (因子表 采样: 手动, 不碰盘): 一个因子的权重全在给定段内行调仓, 一趟 = Run 择时那一趟的同形, 只差调仓时刻由人定
#pragma once

#include "alpha/factors/File.hpp"
#include "alpha/factors/Load.hpp"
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
#include <utility>
#include <vector>

namespace alpha::factors {

// 本池缺因子 f 所用的特征库 (叶所在库未建, 如池无 Lob 库而模板用 lob 叶): 原因; 齐 / 模板不可解析 / 作用域没建成 → 空
std::string lack_of(const FactorScope &sc, const Factor &f);

// 两核
enum class Core : uint8_t { Search,
                            Run };
inline const char *core_name(Core c) { return c == Core::Search ? "Search" : "Run"; }

// ---- 两核的细节: SearchTrace ⇄ RunTrace (同形 Trace<档>: 结局 + 评估期 + 按档) ----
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
  Rc rc = Rc::Cancel;
  std::string why;               // 非空 = 无权重的原因 (Ok: 无点算得出窗; Empty / Broken: 放弃原因)
  std::vector<SearchCand> cands; // 评过的点 (已按本档定向), score 降序 (无窗的在末)
  const SearchCand *best() const { return rc == Rc::Ok && !cands.empty() && cands.front().roll.ok() ? &cands.front() : nullptr; }
};
// Run 一档 (有 stat 的权重) 在 FileJob::day 上的逐日序列 (已按权重方向): 逐日 rIC + 超额分层 / LS 日净值线 + 各 LS 线年换手
struct RunHold {
  rule::HoldId hold{};
  std::vector<float> ric;  // [日] 当日 ok 行 rIC 均值 (无 ok 行 = NaN)
  LedgerLines nav;         // [kNavExcess][日] 日收益 (线序见 Table.hpp kNavExcess)
  float turn[kNavLs] = {}; // LS 线年换手 (倍; 整组 / 尾部各该级两端均)
};
// 一核的细节: rc = 结局 (Ok = 动过 f, 作业据它落盘) / 评估期 / 按档 (档序)
template <class H>
struct Trace {
  Rc rc = Rc::Cancel;
  std::vector<base::Ymd> dates;
  std::vector<H> holds;
  const H &at(rule::HoldId h) const {
    const auto it = std::ranges::find(holds, h, &H::hold);
    assert(it != holds.end() && "该档不在这一核里");
    return *it;
  }
  H &at(rule::HoldId h) { return const_cast<H &>(std::as_const(*this).at(h)); }
};
// Search: rc = 有档搜成即 Ok (中断前搜完的作业也算), 否则末个作业的 (Empty / Broken / 中断); 本层全部档的结局 + 自由参数
struct SearchTrace : Trace<SearchHold> {
  std::vector<std::string> slots;
};
// Run: rc = 作业结局 (Ok / Empty / Broken / 中断; 各档 stat / peak / fail 已整份换进 f); 有 stat 的档的逐日序列 (FileJob::day 有才出)
using RunTrace = Trace<RunHold>;

// ---- 作业: run_jobs ----
// 一个文件的作业 (算什么): pts = Search 力度 (单槽采样点数, search/Config.hpp; 0 = 不搜, 只 Run) × day = Run 另出该持有期的逐日序列
struct FileJob {
  std::string file;
  int pts = 0;
  std::optional<rule::HoldId> day;
};
// 作业的钩子 (都可空): at = 开做一核 (哪一核, 哪个因子, 第 i / 共 n 个文件作业); 做完一核 (中断不回调): searched ⇄ ran
struct WorkHooks {
  std::function<void(Core, const std::string &file, size_t i, size_t n)> at;
  std::function<void(const Factor &, const SearchTrace &)> searched;
  std::function<void(const Factor &, const RunTrace &)> ran;
};
// fs = 底稿 (作业按文件名对上; 对不上 / 缺库 / 要搜而不可搜的跳过); save = 落盘 (一核动过即落) → Ok 或中断
Rc run_jobs(const FactorScope &sc, const FactorFlow &fl, std::span<Factor> fs, std::span<const FileJob> jobs, bool save, const WorkHooks &h);

// ---- 采样 (因子表 采样: 手动; 不碰盘): 一个因子的若干权重 refs (择时口径) 全在段内行 row 调仓, 共享森林一趟评完 ----
// 持有期 = 在该行开仓的 (sample_holds, 各钉 row); out[e] = 条目 e 的统计 (算不出 = 空); 返回作业结局 (Ok / Empty / Broken / 中断)
Rc sample_factor(const FactorScope &sc, Lease &F, std::span<const FactorRef> refs, int row, std::vector<std::shared_ptr<const EvalStat>> &out);

} // namespace alpha::factors
