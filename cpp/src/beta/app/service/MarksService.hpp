// MarksService — 风控标志的日结 (RiskHub 持有, 流程就绪即后台默认跑): 盘上的风控模型 (beta/risk/Model.hpp cur) × 近期事件 → 当日警示表 (beta/risk/Marks.hpp MarkList, 落盘 marks.json)
//   无模型 → 不出表 (等训练); 指纹 (库末日 × 公告 × 个股事件 × 条件表 × 模型的挂法) 与盘上那份 / 上次发布的相同 → 不算, 直接发布;
//   否则只扫近期的公告月件 (since = 库末前 horizon 个交易日起) + 只读近期的 all.bar 行 (since 前再回看 kLookback 行, 首次 / 窗类判据的前史),
//   原料带与 Risk 页共用一份 (features/pool/Select.hpp strip, 每进程代一份, 新日增量补)
//   进度: Loading = 原料带行 / 收盘带行 / 公告月件
// 线程模型 (lib/base/thread/Service.hpp, 随对象): 整件发布 Latest<MarkList> (RiskHub 经 latest)
#pragma once

#include "beta/risk/Fact.hpp"
#include "beta/risk/Marks.hpp"
#include "lib/base/thread/Progress.hpp"
#include "lib/base/thread/Service.hpp"

#include <cstdint>
#include <memory>

namespace beta::app {

struct MarksRequest {
  uint32_t gen = 0;
  uint32_t round = 0;                       // 第几次日结 (同一份个股事件也要再跑: 库可能落了新日)
  uint64_t model = 0;                       // 风控模型的代号 (risk::cur_gen; 重训即重算)
  std::shared_ptr<const risk::Facts> facts; // 个股历史事件的快照 (数据条件的源)
  bool operator==(const MarksRequest &) const = default;
};

class MarksService : public base::Service<MarksService, MarksRequest>, public base::Latest<risk::MarkList> {
  friend base::Service<MarksService, MarksRequest>;

public:
  static constexpr const char *kName = "MarksWorker";
  static constexpr int kLookback = 2 * risk::kFresh; // since 前回看的 all.bar 行
  MarksService() { start(); }
  ~MarksService() { stop(); }

private:
  static constexpr base::Phase kStart = base::Phase::Loading;
  Progress &board() { return *this; }
  bool run(MarksRequest &req);

  uint64_t fp_ = 0; // 上次发布的指纹 (0 = 未发)
};

} // namespace beta::app
