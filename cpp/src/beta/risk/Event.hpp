// Event — 巨潮 announcement 各月分片 (data/fund/Spec.hpp, 只读) → 命中条件表 (beta/risk/Cond.hpp) 的公告 Doc → 按 (资产, 条件) 去重并成的事件 Event
//   挂股: secCode 里首个 A 股 6 位码 → 轴码 → 全局 A 轴 id (轴上没有的不收); 投资者关系栏不收
//   去重: 同资产同条件按发布时刻排, 只记首次触发: 落在首篇起 kDedupDays 个交易日内 (交易日历 all_trading_days; 非交易日按其后首个交易日) 的并进该事件,
//     之后的再起一件; 事件日 = 首篇的发布日
//   源指纹 = 各分片 (月 / 字节数 / mtime): 同则沿用 (服务按它判要不要重扫)
#pragma once

#include "beta/risk/Cond.hpp"
#include "features/pool/Select.hpp" // Cancel / Tick
#include "lib/base/container/Csr.hpp"
#include "lib/base/time/Date.hpp"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace data::fund {
class Catalog;
}
namespace beta::risk {

inline constexpr const char *kAdjunctHost = "http://static.cninfo.com.cn/"; // 附件地址 = 它 + Doc::url
inline constexpr int kDedupDays = 20;                                       // 同资产同条件: 首篇起这么多个交易日内只记首次

struct Doc {
  uint32_t id = 0; // 全局 A 轴 id
  base::Ymd d = 0; // 发布日 (北京时间)
  int minute = 0;  // 发布时刻 hh·60 + mm (历史多为 0 点)
  CondMask conds = 0;
  std::string title;
  std::string url; // 附件路径 (空 = 无附件)
};

struct Event {
  uint32_t id = 0;  // 全局 A 轴 id
  uint8_t cond = 0; // kConds 下标
  base::Ymd d = 0;  // 事件日 = 首篇发布日
};

struct Events {
  uint64_t fp = 0;               // 源指纹
  std::vector<Doc> docs;         // 发布时刻升序
  std::vector<Event> events;     // (条件, 事件日, id) 升序
  base::Csr<uint32_t> of;        // [事件] → 所并的 docs 下标 (发布时刻升序; 首个 = 首篇)
  uint32_t lo[kCondCount + 1]{}; // 条件 c 的事件 = events[lo[c], lo[c + 1])
};

uint64_t source_fp(const data::fund::Catalog &cat);
// 全部分片并行扫 (进度: 分片数); 取消 → nullptr
std::shared_ptr<const Events> scan(const data::fund::Catalog &cat, const features::pool::Cancel *cancel, const features::pool::Tick &tick);

} // namespace beta::risk
