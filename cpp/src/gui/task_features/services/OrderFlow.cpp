// OrderFlow Implementation — 查询 (三路发布物) + GUI 派生的 build
#include "gui/task_features/services/OrderFlow.hpp"
#include "gui/util/Board.hpp" // GetBoardType (板块口径与 ASSET 同源)
#include "misc/profiler.hpp"
#include "shared/Asset.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <limits>
#include <numeric>
#include <utility>

namespace GUI::Features {

// ============================================================================
// OrderFlow::Overlay (worker)
// ============================================================================

void OrderFlow::Overlay::begin(std::vector<ColRef> cols) {
  assert(cols.size() <= OrderFlowConst::MAX_LINES);
  for (Line &l : line) {
    l.n.store(0, std::memory_order_release);
    l.pub_lo.store(0.0f, std::memory_order_relaxed);
    l.pub_hi.store(0.0f, std::memory_order_relaxed);
    l.x.clear();
    l.y.clear();
    l.lo = (std::numeric_limits<float>::max)();
    l.hi = std::numeric_limits<float>::lowest();
  }
  refs = std::move(cols);
}

// 同 X 覆盖 = 留末个 (细于网格的列每格取末值)
void OrderFlow::Overlay::put(size_t i, double x, float v) {
  Line &l = line[i];
  if (!l.x.empty() && l.x.back() == x) {
    l.y.back() = static_cast<double>(v);
  } else {
    l.x.push_back(x);
    l.y.push_back(static_cast<double>(v));
  }
  l.lo = std::min(l.lo, v);
  l.hi = std::max(l.hi, v);
}

// 先值域后点数 (release): GUI acquire 读到点数即见同批值域
void OrderFlow::Overlay::publish() {
  for (size_t i = 0; i < size(); ++i) {
    Line &l = line[i];
    l.pub_lo.store(l.lo, std::memory_order_relaxed);
    l.pub_hi.store(l.hi, std::memory_order_relaxed);
    l.n.store(l.x.size(), std::memory_order_release);
  }
}

// ============================================================================
// OrderFlow::Sec 查询
// ============================================================================

const OrderFlow::Sec::Heat::Rect *OrderFlow::Sec::Heat::Level::at(size_t t) const {
  auto it = std::upper_bound(rects.begin(), rects.end(), t, [](size_t v, const Rect &r) { return v < r.t0; });
  if (it == rects.begin())
    return nullptr;
  --it;
  return t < it->t1 ? &*it : nullptr;
}

std::pair<size_t, size_t> OrderFlow::Sec::Heat::span(double lo, double hi) const {
  const auto first = std::lower_bound(levels.begin(), levels.end(), lo, [](const Level &l, double v) { return l.price < v; });
  const auto last = std::upper_bound(first, levels.end(), hi, [](double v, const Level &l) { return v < l.price; });
  return {static_cast<size_t>(first - levels.begin()), static_cast<size_t>(last - levels.begin())};
}

size_t OrderFlow::Sec::row_at(double gx) const {
  if (x.empty())
    return SIZE_MAX;
  const auto it = std::lower_bound(x.begin(), x.end(), std::floor(std::max(0.0, gx)));
  return it == x.end() ? x.size() - 1 : static_cast<size_t>(it - x.begin());
}

// ============================================================================
// OrderFlow::HeatColor (GUI)
// ============================================================================

// 日内时段 → 色系 (用户可一眼分辨三段): 0 = 集合竞价 (开盘/收盘, 蓝/品红),
// 1 = 盘前5分钟 (单色灰, 不分买卖), 2 = 连续竞价 (绿/红, 原色系)
static int tick_segment(size_t t) {
  if (t < OrderFlowConst::SEG_AUCTION_OPEN_END || t >= OrderFlowConst::SEG_AUCTION_CLOSE_BEGIN)
    return 0;
  return t < OrderFlowConst::SEG_PREOPEN_END ? 1 : 2;
}

// Signed amount → RGBA (ABGR packed), 按时段换色系; log10(|额|) ∈ [阈值, HEATMAP_LOG_THR_MAX] → 浓度 [0, 1], 阈值下透明
static uint32_t amount_to_color(int32_t amount_rmb, float log_threshold, int segment) {
  const float a = std::abs(static_cast<float>(amount_rmb));
  if (a < std::pow(10.0f, log_threshold))
    return 0;
  const float intensity = std::clamp((std::log10(a) - log_threshold) / (OrderFlowConst::HEATMAP_LOG_THR_MAX - log_threshold), 0.0f, 1.0f);

  const uint8_t alpha = static_cast<uint8_t>(intensity * 200 + 55); // [55, 255]
  auto pack = [alpha](uint8_t r, uint8_t g, uint8_t b) {
    return static_cast<uint32_t>(alpha) << 24 | static_cast<uint32_t>(b) << 16 |
           static_cast<uint32_t>(g) << 8 | static_cast<uint32_t>(r);
  };

  if (segment == 1) { // 盘前5分钟: 单色灰 (簿冻结, 无方向语义)
    const uint8_t v = static_cast<uint8_t>(110 + intensity * 110);
    return pack(v, v, v);
  }
  if (segment == 0) { // 集合竞价: bid = 蓝, ask = 品红
    if (amount_rmb > 0)
      return pack(0, static_cast<uint8_t>(60 + intensity * 60), static_cast<uint8_t>(150 + intensity * 105));
    const uint8_t v = static_cast<uint8_t>(150 + intensity * 105);
    return pack(v, 0, v);
  }
  // 连续竞价: bid = 绿, ask = 红
  if (amount_rmb > 0) {
    const uint8_t g = static_cast<uint8_t>(100 + intensity * 155);
    return pack(0, g, static_cast<uint8_t>(intensity * 100));
  }
  return pack(static_cast<uint8_t>(150 + intensity * 105), static_cast<uint8_t>(intensity * 50), 0);
}

// 矩形已在 worker 按时段边界断开 (不跨段) → 一矩形一色, 无分配
void OrderFlow::HeatColor::build(const Sec &src, float log_threshold) {
  Trace;
  color.resize(src.heat.rect_count);
  for (const Sec::Heat::Level &l : src.heat.levels)
    for (size_t k = 0; k < l.rects.size(); ++k)
      color[l.off + k] = amount_to_color(l.rects[k].amount, log_threshold, tick_segment(l.rects[k].t0));
}

// ============================================================================
// OrderFlow::Profile (GUI)
// ============================================================================

void OrderFlow::Profile::build(const Sec &src, size_t t) {
  Trace;
  price.clear();
  amount.clear();
  for (Curve &c : cum) {
    c.x.clear();
    c.y.clear();
  }
  edge = {0.0, 0.0};

  // 锚点秒全簿截面: 价位已价升序, 每价位二分找覆盖秒的矩形
  for (const Sec::Heat::Level &l : src.heat.levels) {
    if (const Sec::Heat::Rect *r = l.at(t)) {
      price.push_back(static_cast<double>(l.price));
      amount.push_back(static_cast<double>(r->amount));
    }
  }
  const size_t n = price.size();
  for (size_t k = 0; k < n; ++k) {
    if (amount[k] > 0)
      edge[Bid] = price[k]; // 价升序: 末个买价位 = 最高买价
    else if (edge[Ask] == 0)
      edge[Ask] = price[k]; // 首个卖价位 = 最低卖价
  }

  // 累计曲线 (万元): 自内沿向外 —— Bid 价降序, Ask 价升序
  constexpr double TO_WAN = 1e-4;
  PerSide<double> sum{0.0, 0.0};
  const auto add = [&](Side s, size_t k) {
    if ((amount[k] > 0) != (s == Bid))
      return;
    sum[s] += std::abs(amount[k]) * TO_WAN;
    cum[s].x.push_back(sum[s]);
    cum[s].y.push_back(price[k]);
  };
  for (size_t k = n; k-- > 0;)
    add(Bid, k);
  for (size_t k = 0; k < n; ++k)
    add(Ask, k);
  cum_max = std::max(sum[Bid], sum[Ask]);
}

// ============================================================================
// OrderFlow::EventMarks (GUI)
// ============================================================================

void OrderFlow::EventMarks::build(const std::vector<misc::Ymd> &dates, std::span<const AssetEvent> evs) {
  for (auto &l : lane)
    l.clear();
  events = evs;
  if (dates.empty())
    return;
  for (size_t i = 0; i < evs.size(); ++i) {
    const AssetEvent &e = evs[i];
    const bool point = event_def(e.kind).shape == EventShape::Point;
    // 首日 = d0 起首个日轴日 (单点早于轴首丢; 区间早于轴首的部分裁掉), 末日 = d1 及之前末个日轴日
    if (point && e.d0 < dates.front())
      continue;
    const size_t i0 = static_cast<size_t>(std::lower_bound(dates.begin(), dates.end(), e.d0) - dates.begin());
    const size_t i1 = point ? i0 : static_cast<size_t>(std::upper_bound(dates.begin(), dates.end(), e.d1) - dates.begin()) - 1;
    if (i0 >= dates.size() || i1 == SIZE_MAX || i1 < i0)
      continue;
    lane[static_cast<size_t>(event_def(e.kind).group)].push_back({Min::day_x(i0), Min::day_x(i1 + 1), static_cast<uint32_t>(i)});
  }
  for (const auto &l : lane)
    assert(std::is_sorted(l.begin(), l.end(), [](const Mark &a, const Mark &b) { return a.x0 < b.x0; }) &&
           "事件须 d0 升序 (AssetEvents::of 契约)");
}

// ============================================================================
// OrderFlow::MissingDays (GUI)
// ============================================================================

// 每日二分判定有无 K 线点 (x 升序)
void OrderFlow::MissingDays::build(const Min &src, const PrefixPub::Prefix &pre) {
  days.clear();
  const auto end = src.x.begin() + static_cast<long>(pre.points);
  for (size_t d = 0; d < pre.days; ++d) {
    const auto it = std::lower_bound(src.x.begin(), end, Min::day_x(d));
    if (it == end || *it >= Min::day_x(d + 1))
      days.push_back(d);
  }
}

// ============================================================================
// OrderFlow::Filter / Roster / Candidates (GUI)
// ============================================================================

bool OrderFlow::Filter::passes(const Pick::Meta &m, int b) const {
  const auto admits = [](const std::set<int> &s, int v) { return s.empty() || s.contains(v); };
  return m.has_data && admits(st, m.risk_warn) && admits(listed, m.listing) && admits(board, b) && admits(industry, m.industry_l1);
}

void OrderFlow::Roster::build(const std::vector<AssetItem> &items) {
  order.resize(items.size());
  std::iota(order.begin(), order.end(), size_t{0});
  std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    return std::tie(items[a].exchange, items[a].asset_code) < std::tie(items[b].exchange, items[b].asset_code);
  });
  board.resize(items.size());
  for (size_t i = 0; i < items.size(); ++i)
    board[i] = static_cast<int>(GetBoardType(items[i].asset_code));
}

// 按 Roster 序遍历 → 候选天然保持 市场 → 代码 序
void OrderFlow::Candidates::build(const Pick &src, const Roster &roster, const Filter &filter) {
  assert(src.meta.size() == roster.board.size() && "Pick 与资产表不同长");
  idx.clear();
  for (const size_t a : roster.order)
    if (filter.passes(src.meta[a], roster.board[a]))
      idx.push_back(a);
}

} // namespace GUI::Features
