// InspectService — 单因子深度展示:
//   纯计算核: inspect_factor (整期一块: EvalStat + 一级 rIC/秩平面 + 分层/尾部/LS 日净值线 + 池等权年化 + 日内逐时刻 rIC; 择时口径同一作业两趟: 每行一批定调仓时刻, 各项只在该时刻调仓)
//   薄线程壳: InspectService (FactorWorker<InspectService, InspectRequest, Latest<InspectResult>>): 结果 = 不可变快照整件发布 (换因子期间旧的照留); 请求命中现结果 (同 key, 不 reload) 不重评
#pragma once

#include "alpha/app/service/FactorWorker.hpp"
#include "alpha/cost/Model.hpp" // current_gen (结果的身份)
#include "alpha/factors/library/File.hpp"
#include "features/store/read/Request.hpp"
#include "lib/factor/stat/Contract.hpp"
#include "lib/math/distribution/PdfSnap.hpp"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}

namespace alpha::app {

struct InspectSpec {
  factors::FactorRef f;
  std::string row; // 权重行 key (FactorRow::key)
};
using InspectRequest = factors::Request<InspectSpec>;

// 结果的身份: 层 / 权重行 / 表达式 / 收益口径 / 池 / 年数 (样本外 = 截止日 oos, 不看年数) + 成本模型代号 (期限结构净线依它: 重训 / 首次训成即重起算) + 钉住的调仓时刻 (<持有期>@行)
inline std::string inspect_key(factors::FactorLevelId lv, const std::string &pool, int years, base::Ymd oos, const std::string &row, const factors::FactorRef &f) {
  std::string k = std::string(factors::factor_level(lv).name) + "|" + row + "|" + f.expr + "|" + factor::stat::ret_token(f.ret) + "|" + pool + "|" +
                  (oos ? "oos" + std::to_string(oos) : std::to_string(years) + "y") + "|c" + std::to_string(cost::cur_gen());
  for (int h = 0; h < rule::kHoldCount; ++h)
    if (f.at.r[h] >= 0)
      k += "|" + std::string(hold_token(static_cast<rule::HoldId>(h))) + "@" + std::to_string(f.at.r[h]);
  return k;
}
// 样本外截止 (含, 不必是交易日) = 该权重训练期 (所在档 Search 时的评估期) 首日的前一天
inline base::Ymd oos_end(const factors::FactorRow &r) { return factors::search_mark(r).start_date - 1; }
// GUI 的一次起算 (自动 / Recompute): 权重行 + 钉住的调仓时刻 (择时口径; 各持有期 −1 = 取日内 rIC 最高) + 弃缓存重读
// + 样本外 (评估期 = 全期截到 oos_end, 不看年数; 整期一块装不下时起点逐年后移, 留紧挨训练期的一段)
struct InspectAsk {
  factors::FactorRow row;
  rule::HoldRows pin;
  bool reload = false;
  bool oos = false;
};
bool make_inspect_req(const state::SharedData &data, std::shared_ptr<const factors::FeatureTable> ft, const std::string &pool, int years, const InspectAsk &ask, bool gpu,
                      InspectRequest &req);

// 一次评估的不可变快照 (worker 整体建好发布, UI 持 shared_ptr 无锁读); error 非空 = 算不了, 只有 key / row / lv / frame
struct InspectResult : factors::EvalStat {
  uint64_t gen = 0;            // 发布序号 (UI 派生缓存的键)
  std::string key, row, error; // inspect_key / 权重行 key / 算不了的原因
  base::Ymd oos = 0;           // 样本外截止 (oos_end); 0 = 页顶近 N 年
  factors::FactorLevelId lv = 0;
  factor::stat::Frame frame = factor::stat::Frame::Cs;
  features::store::ReadScope read_scope;               // 读主池 (K 线)
  std::vector<base::Ymd> dates;                        // [days] 评估期交易日
  std::vector<float> ric;                              // [H][T] 逐行 rIC (无 ok = NaN; 择时口径只调仓时刻那行有)
  std::vector<float> tod_ic;                           // [H][S] 日内逐时刻 rIC (全部开仓行, 择时据它定调仓时刻 = HoldStat::row; 无样本 NaN)
  std::vector<uint16_t> rx, rx_all;                    // [T][A] 池内已定向秩 / 不看池的秩 (kRankNone = 无)
  factors::LedgerLines nav;                            // [H · kNavLines][days] 分层 / 尾部 / LS 日收益 (线序 Result.hpp kNavLines)
  float pool_ann[rule::kHoldCount] = {};               // [H] 池等权做多算术年化 (池基准批收益经与分层同一净值引擎)
  math::distribution::AggPdf ic_agg[rule::kHoldCount]; // [H] 逐行 rIC (ok 行) 分布
  factors::AlphaDist alpha_dist;                       // alpha 分布 (与持有期无关)

  const float *ric_at(int hi) const { return ric.data() + static_cast<size_t>(hi) * scope.T; }
  const float *tod_at(int hi) const { return tod_ic.data() + static_cast<size_t>(hi) * factors::factor_level(lv).seg; }
  const float *nav_at(int hi, int line) const { return nav.at(hi * factors::kNavLines + line); }
};

// 单因子评估纯计算核: 整期一块 → out; 未中断的 Rc ≠ Ok → out.error
factors::Rc inspect_factor(const InspectRequest &req, factors::Lease &F, InspectResult &out);

class InspectService : public FactorWorker<InspectService, InspectRequest, base::Latest<InspectResult>> {
  friend base::Service<InspectService, InspectRequest>;

public:
  static constexpr const char *kName = "InspectWorker";
  InspectService() : FactorWorker(factors::Prio::Interactive) { start(); }
  ~InspectService() { stop(); }

private:
  static constexpr base::Phase kStart = base::Phase::Loading;
  bool run(InspectRequest &req);

  uint64_t gen_ = 0;
};

} // namespace alpha::app
