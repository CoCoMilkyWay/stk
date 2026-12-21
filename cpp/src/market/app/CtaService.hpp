// CtaService — Market→CTA 页的单 worker: 选中的一个标的 (篮子线 / 个股) 的 1 分钟后复权价 → 单资产 band + 减仓 + 跟随 模型的滚动调参全期轨迹 (market/cta/Trace.hpp)
//   价格源 = 价格库发布的 PriceView (MarketHub 的): 请求带该份的日脊 + 标的的分钟价 (不可变, 只拷指针) + 戳;
//     有效根序列按 (标的, 戳) 留最近 kKeep 个 (只改设定不重算)
//   请求 = 标的 + cta::Spec + 价 + 估值线 (band 宽度随估值); 新请求覆盖旧的 (换标的 / 改设定 / 库变 / 估值线变即重算). 进度: Running = 选参日数
// 线程模型 (lib/base/thread/Service.hpp, 随对象): 整件发布 Latest<CtaResult> (UI 经 latest)
#pragma once

#include "lib/base/container/Lru.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/base/thread/Progress.hpp"
#include "lib/base/thread/Service.hpp"
#include "market/cta/Trace.hpp"
#include "market/quote/core/Quote.hpp" // Ref / PriceStamp

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace market::app {

using namespace quote;

struct CtaRequest {
  uint32_t gen = 0;
  quote::Ref ref;                                      // 标的
  cta::Spec spec;                                      // 模型与回测设定 (UI 编辑)
  rule::Fee rates;                                     // 成本率 = 系统配置 (Config::fee)
  quote::PriceStamp stamp;                             // 价格库发布的戳
  std::shared_ptr<const std::vector<base::Ymd>> dates; // 该戳的日脊
  std::shared_ptr<const quote::Series> series;         // 标的在该戳的全史 (连分钟)
  std::shared_ptr<const std::vector<float>> up, dn;    // [日脊] 估值贵线 / 便宜线对当日收盘的倍数 (空 / NaN = 无估值, band 不随估值)
  bool operator==(const CtaRequest &) const = default;
};

struct CtaResult {
  uint32_t gen = 0; // = 请求的
  quote::Ref ref;
  cta::Spec spec;
  std::string lack;                      // 算不了的原因 (空 = 有轨迹)
  std::vector<base::Ymd> dates;          // 日轴: 有效根的日下标 = t / kSlots
  std::shared_ptr<const cta::Series> se; // 有效根
  std::shared_ptr<const cta::Track> tr;  // [有效根] 轨迹 (策略 / 持有两本账)
};

class CtaService : public base::Service<CtaService, CtaRequest>, public base::Latest<CtaResult> {
  friend base::Service<CtaService, CtaRequest>;

public:
  static constexpr const char *kName = "CtaWorker";
  CtaService() { start(); }
  ~CtaService() { stop(); }

private:
  static constexpr base::Phase kStart = base::Phase::Running;
  static constexpr size_t kKeep = 4; // 留在内存的标的序列数
  static constexpr int kThreads = 8; // 网格线程 (一个配置一个任务)
  Progress &board() { return *this; }
  bool run(CtaRequest &req);
  bool reply(const CtaRequest &req, std::string lack, std::shared_ptr<CtaResult> out = nullptr); // 盖上请求的身份 + 原因 → post

  base::exec::ForkJoin pool_{base::exec::fit(kThreads)};
  quote::PriceStamp stamp_;
  base::Lru<quote::Ref, cta::Series> kept_;
};

} // namespace market::app