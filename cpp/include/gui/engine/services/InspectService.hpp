// InspectService — 单因子深度展示与导出:
//   纯计算核: InspectFactor (整期一块: EvalStat + 一级 rIC/秩平面 + 分层/尾部/LS 日净值线 + 池等权线 + 日内逐时刻 rIC; 择时口径的根块内先定调仓时刻, 各项只在该时刻调仓)
//     ⇄ ExportTop (现结果的已定向秩 → 做多端前 N 只的段 → CSV)
//   薄线程壳: InspectService (FactorWorker<InspectService, InspectRequest>): 结果 = 不可变快照 shared_ptr (发布即换指针); 请求命中现结果 (同 key, 不 reload) 不重评, 只导出
#pragma once

#include "cost/Model.hpp" // current_gen (结果的身份)
#include "factor/Stat/Contract.hpp"
#include "gui/engine/File.hpp"
#include "gui/engine/Worker.hpp"
#include "math/distribution/PdfSnap.hpp"
#include "shared/ReadRequest.hpp"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

struct SharedData;

namespace GUI::Engine {

// 导出: 进出 = 全部段, 名单 = 期末未平的段 (按名次); 两者同列
enum class InspectExport : uint8_t { None,
                                     Log,
                                     Snap };
struct InspectSpec {
  FactorRef f;
  std::string row; // 权重行 key (FactorRow::key)
  InspectExport ex = InspectExport::None;
  int top_n = 0;                // 做多端前 N 只 (ex ≠ None)
  std::string csv;              // 导出文件
  std::vector<std::string> who; // [全局 id] "代码,名称" (CSV 行头)
};
using InspectRequest = Request<InspectSpec>;

// 结果的身份: 层 / 权重行 / 表达式 / 收益口径 / 池 / 年数 + 成本模型代号 (期限结构净线依它: 重训 / 首次训成即重起算)
inline std::string inspect_key(FactorLevelId lv, const std::string &pool, int years, const std::string &row, const FactorRef &f) {
  return std::string(factor_level(lv).name) + "|" + row + "|" + f.expr + "|" + factor::stat::ret_token(f.ret) + "|" + pool + "|" + std::to_string(years) + "y|c" +
         std::to_string(cost::current_gen());
}
// GUI 的一次起算 (自动 / Recompute / 导出): 权重行 + 弃缓存重读 + 导出
struct InspectAsk {
  FactorRow row;
  bool reload = false;
  InspectExport ex = InspectExport::None;
  int top_n = 0;
};
bool MakeInspectRequest(const SharedData &data, std::shared_ptr<const FeatureTable> ft, const std::string &pool, int years, const InspectAsk &ask, bool gpu,
                        InspectRequest &req);

// 一次评估的不可变快照 (worker 整体建好发布, UI 持 shared_ptr 无锁读); error 非空 = 算不了, 只有 key / row / lv / frame
struct InspectResult : EvalStat {
  uint64_t gen = 0;            // 发布序号 (UI 派生缓存的键)
  std::string key, row, error; // inspect_key / 权重行 key / 算不了的原因
  FactorLevelId lv = 0;
  factor::stat::Frame frame = factor::stat::Frame::CS;
  reader::ReadScope read_scope;     // 读主池 (K 线 / 导出读价)
  std::vector<Day> days;            // [days] 评估期日轴 (当日 + 承接日; 导出读价)
  std::vector<misc::Ymd> dates;     // [days] = days[].date
  std::vector<float> ric;           // [H][T] 逐行 rIC (无 ok = NaN; 择时口径只调仓时刻那行有)
  std::vector<float> tod_ic;        // [H][S] 日内逐时刻 rIC (全部开仓行, 择时据它定调仓时刻 = HoldStat::row; 无样本 NaN)
  std::vector<uint16_t> rx, rx_all; // [T][A] 池内已定向秩 / 不看池的秩 (kRankNone = 无)
  LedgerLines nav;                  // [H · kNavLines][days] 分层 / 尾部 / LS 日收益 (线序 Table.hpp kNavLines)
  LedgerLines pool_line;            // [H][T] 池等权逐行收益 (与分层同一净值引擎)
  float pool_ann[kHoldCount] = {};  // [H] 池等权做多算术年化
  AggPdf ic_agg[kHoldCount];        // [H] 逐行 rIC (ok 行) 分布
  AlphaDist alpha_dist;             // alpha 分布 (与持有期无关)

  const float *ric_at(int hi) const { return ric.data() + static_cast<size_t>(hi) * scope.T; }
  const float *tod_at(int hi) const { return tod_ic.data() + static_cast<size_t>(hi) * factor_level(lv).seg; }
  const float *nav_at(int hi, int line) const { return nav.at(hi * kNavLines + line); }
};

// 单因子评估纯计算核: 整期一块 → out; 未中断的 Rc ≠ Ok → out.error
Rc InspectFactor(const InspectRequest &req, Lease &F, InspectResult &out);
// 导出: res 的已定向秩 → 做多端前 sp.top_n 只的段 (进 ⇄ 出) + 两端读价 → sp.csv; msg = 一行说明
Rc ExportTop(const InspectSpec &sp, const FeatureTable &ft, const InspectResult &res, Lease &F, std::string &msg);

class InspectService : public FactorWorker<InspectService, InspectRequest> {
  friend Service<InspectService, InspectRequest>;

public:
  static constexpr const char *kName = "InspectWorker";
  InspectService() : FactorWorker(Prio::Interactive) { Start(); }
  ~InspectService() { Stop(); }

  std::shared_ptr<const InspectResult> result; // 现结果 (UI 经 latest() 持锁拷指针); 换因子期间旧的照留, 新的到了整体换

private:
  static constexpr Phase kStart = Phase::Loading;
  bool run(InspectRequest &req);

  uint64_t gen_ = 0;
};

} // namespace GUI::Engine
