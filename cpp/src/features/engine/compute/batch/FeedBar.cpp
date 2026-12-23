// Bar 档管线 (bar1m + 基本面): 档的源 TierFeed<bar::Tier> + 档入口表 bar_ops.
// 本 TU precise-math (cmake/Math.cmake MATH_PRECISE 表): Fund 缺失值 / cs_valid 依赖 NaN 比较语义.
#include "features/engine/compute/batch/Pipeline.hpp"

#include "data/engine/asset/Info.hpp"
#include "data/engine/fund/Axis.hpp"
#include "data/engine/fund/Scan.hpp"
#include "features/engine/tier/bar/core/Core.hpp"
#include "features/engine/tier/bar/minute/Bar1mDay.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace features::compute {

// 硬源: 预取线程把日 d 的 bar1m 分片解码进源格 cells[store.feed_cell(d)], TS 等 pf_ready(d) 后读.
//   源格随源格环定址 (见 store::Ring): 日 d 恒占格 d % F, 交给日 d + F 时 d 已全员计满 (再无读者); 各格首次备源时才建.
//   日期轴不越过末个 bar1m 日 (src_dates), 轴内每日都须有分片, 构造时断言.
template <>
struct TierFeed<bar::Tier> {
  using Core = bar::Core;
  static constexpr bool kHardFeed = true;
  static constexpr const char *kUnit = "bar";
  static constexpr size_t kGroup = bar::Core::kGroup;

  // 源日历: 交易日 [fund::kSyncStart, min(asset_info.bar1m_end, asset_info.pit_end)] —— 分钟线与基本面 (行 D 所需的
  //   D 盘后 / D+1 盘前表, 见 fund::last_day) 都齐的日才进库
  static std::vector<base::Ymd> src_dates(const SourceCtx &src) {
    const std::vector<data::asset::CalendarDay> &days = src.asset_info.days;
    assert(!days.empty() && "交易日历未就绪");
    const base::Ymd end = std::min(src.asset_info.bar1m_end, src.asset_info.pit_end);
    std::vector<base::Ymd> dates;
    for (const data::asset::CalendarDay &day : days)
      if (day.trading && day.date >= data::fund::kSyncStart && day.date <= end)
        dates.push_back(day.date);
    return dates;
  }

  const data::fund::PoolAxis &axis;
  const pool::Panel &members;
  std::span<const base::Ymd> dates;
  const data::fund::Catalog catalog;
  data::fund::Ids ids;                               // A 轴码表 (id = sub; 子池 = 子集, 不查漏收); 构造后只读, 多预取核并发 find
  const store::Ring *store = nullptr;                // bind 后: 日 → 源格号
  std::vector<std::unique_ptr<bar::Bar1mDay>> cells; // [源格数 F] 当日分片 (预取线程建 / 写, TS 经 pf_close / pf_ready 的 release/acquire 读)

  static size_t cell_bytes(size_t n_assets) { return n_assets * (kTradeMinutesPerDay * sizeof(bar::Bar1m) + 1); }

  explicit TierFeed(const PipelineArgs &args)
      : axis(args.libs[TierId::Bar].axis), members(args.members), dates(args.dates),
        ids(args.libs[TierId::Bar].pool() == kAllPool ? data::fund::Ids::Cover::Full : data::fund::Ids::Cover::Part) {
    for (size_t sub = 0; sub < axis.size(); ++sub)
      ids.add(data::fund::asset_axis().code(axis.global(sub)));
    assert(std::ranges::all_of(dates, [this](base::Ymd d) { return catalog.find("bar1m", d) != nullptr; }) &&
           "bar1m: 日期轴内缺日 (同步漏日)");
  }

  void bind(const store::Ring &s) {
    store = &s;
    cells.resize(s.feed_size());
  }

  size_t weight(size_t sub, size_t d) const { return members.in_pool_at(sub, d) ? 3 : 1; }

  // 解码暂存 (整张分片表) 每预取线程一份, 不随源格: 源格只留稠密分钟 K
  size_t prefetch(size_t d) {
    thread_local data::fund::Scratch scratch;
    std::unique_ptr<bar::Bar1mDay> &c = cells[store->feed_cell(d)];
    if (!c)
      c = std::make_unique<bar::Bar1mDay>();
    c->load(catalog, ids, scratch, dates[d]);
    return c->rows.size() * sizeof(bar::Bar1m);
  }

  // 源格 = 本资产当日 255 根 bar1m 的首根 (nullptr = 无 bar)
  const bar::Bar1m *cell(size_t sub, size_t d) const {
    const bar::Bar1mDay &b = *cells[store->feed_cell(d)];
    assert(b.date == dates[d] && "源格不是日 d (pf_ready 流控 / 源窗定址不符)");
    return b.asset(sub);
  }

  // 无工作区
  class Runner {
  public:
    Runner(TierFeed &f, int) : feed_(f) {}

    // 组内各资产源格的整日 255 根进各自 core (bar::Core::feed, 实盘同一核), 返回 bar 数; 缺源 = 零事件日 (与收盘 end_day 一次补齐逐分钟结算同序同值)
    size_t feed(std::span<bar::Core *const> cores, std::span<const size_t> subs, size_t d) {
      assert(cores.size() == subs.size() && cores.size() <= kGroup);
      std::array<const bar::Bar1m *, kGroup> bars;
      size_t fed = 0;
      for (size_t i = 0; i < subs.size(); ++i) {
        bars[i] = feed_.cell(subs[i], d);
        fed += bars[i] != nullptr;
      }
      bar::Core::feed(cores, std::span<const bar::Bar1m *const>(bars.data(), cores.size()), 0, kTradeMinutesPerDay);
      return fed * kTradeMinutesPerDay;
    }

    void release() {}

    std::string day_log() { return {}; }

  private:
    const TierFeed &feed_;
  };
};

const TierOps bar_ops = tier_ops_of<bar::Tier>();

} // namespace features::compute
