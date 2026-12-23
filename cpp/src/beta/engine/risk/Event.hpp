// Event — 公告按股月件 (data/engine/asset/Notice.hpp 整月读, 只读) → 命中 / 被挡标题条件 (beta/engine/risk/Cond.hpp) 的公告 Doc + 数据条件的合成篇 (beta/engine/risk/Fact.hpp)
//   → 按 (资产, 条件) 去重并成的事件 Event + 各条件的审阅清单
//   挂股: 月件的轴码 → 全局 A 轴 id (轴上没有的不收); 调研类 (投资者关系栏等) 不收
//   去重: 同资产同条件按发布时刻排, 只记首次触发: 落在首篇起 min(kDedupDays, 条件的标记日数 hold) 个交易日内 (联合条件固定 kDedupDays; 非交易日按其后首个交易日) 的并进该事件,
//     之后的再起一件; 事件日 = 首篇的发布日
//   审阅 (调关键词用): 各条件的 命中 ⇄ 被挡 (排除词或联合条件未过) ⇄ 同组他中 (同组别的条件命中而本条件未中) 的公告
//   源指纹 = 公告月件的指纹 (data::asset::notices_fp) ⊕ 数据源 (研究页用构建代, 日结用盘上可复核的指纹)
#pragma once

#include "beta/engine/risk/Cond.hpp"
#include "lib/base/container/Csr.hpp"
#include "lib/base/thread/Progress.hpp"
#include "lib/base/time/Date.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace data::fund {
class Catalog;
}
namespace beta::risk {

struct Tape;

inline constexpr int kDedupDays = 20; // 同资产同条件: 首篇起这么多个交易日内只记首次

struct Doc {
  uint32_t id = 0;             // 全局 A 轴 id
  base::Ymd d = 0;             // 发布日 (北京时间)
  int minute = 0;              // 发布时刻 hh·60 + mm (历史多为 0 点)
  std::vector<CondId> conds;   // 命中的条件 (升序)
  std::vector<CondId> blocked; // 被挡的条件 (升序)
  std::string title;
  std::string url; // 附件完整地址 (空 = 无附件)
};

struct Event {
  uint32_t id = 0; // 全局 A 轴 id
  CondId cond = 0;
  base::Ymd d = 0; // 事件日 = 首篇发布日
  int minute = 0;  // 联合条件从首篇的反应日起算挂牌日龄
};

enum Review : int { kReviewHit,     // 命中
                    kReviewBlocked, // 被挡
                    kReviewPeer,    // 同组他中
                    kReviews };

struct Events {
  uint64_t fp = 0;                      // 源指纹
  std::vector<Doc> docs;                // 发布时刻升序
  std::vector<Event> events;            // (条件, 事件日, id) 升序
  base::Csr<uint32_t> of;               // [事件] → 所并的 docs 下标 (发布时刻升序; 首个 = 首篇)
  uint32_t lo[kCondCount + 1]{};        // 条件 c 的事件 = events[lo[c], lo[c + 1])
  base::Csr<uint32_t> review[kReviews]; // [条件] → docs 下标 (发布时刻升序)
};

uint64_t source_fp(uint64_t facts);
// 本地巨潮公告 (announcement 分片 + 按股月件) 缺 → 原因, 齐 → 空 (Risk 页 / 日结同一判据)
std::string notices_lack(const data::fund::Catalog &cat);
// 研究: 全期公告 + 合成篇, 保留原文与审阅清单
std::shared_ptr<const Events> scan(std::span<const base::Ymd> trade, const Tape &tp, std::vector<Doc> facts, uint64_t fp, const std::atomic<bool> &cancel, base::Progress &prog);
// 日结: 各条件的最早事件日 (0 = 不挂); 公告与数据命中一起按首篇去重
using CondDates = std::array<base::Ymd, kCondCount>;
bool scan_hits(std::span<const base::Ymd> trade, const Tape *tp, const CondDates &since, std::vector<Event> &hits, const std::atomic<bool> &cancel, base::Progress &prog);

} // namespace beta::risk
