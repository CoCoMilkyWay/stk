// fund — 日频 PIT 基本面实现: 面板 Panel (build / 切片) + 流 Stream; 内部件见 Data.hpp
//
// 结构: 源    (Scan.cpp) 静态档案 + 网格表 + 事件表 登记进同一个 fundamental::Scan (列裁剪 + 字典键 + 跨表重段先跑):
//               网格表 → 全 D 轴网格 (kGridCols / kByteCols 一表声明: 表.列 → 列, cutoff, 清洗, ffill, 直出口)
//               事件表 → per-A 事件链 Chains (v 升序; 三表 = StmtEv 同形)
//       派生  (Hist.cpp / Market.cpp) 全史网格上一遍, 只留切片窗口 [首回测日 − 15, 末]: build_hist (逐资产状态机: 资产态 + 行业 + 估值史)
//             → build_market (长窗时序 + 全市场 / 行业截面 + 股本同比); 之后网格切片, 其余历史只在事件链上
//       State (State.hpp) per-A 沿 D 轴逐日推进的状态机 (估值分母 / 因子 raw / filter), 与按事件批量前扫逐日等价:
//               事件链一律经 Feed 游标吸收; ttm/balance 取 latest (上市前事件丢弃), 分红按报告期年份归会计年度 (最新年报年度起近 3 年 + 同口径 TTM),
//               预亏/营收区间 = Until (区间并集的流式形式), 行业 replay, trading_st 连续计数,
//               解禁 = 相邻股本变更的限售减 ∧ 流通增, 业绩预告 / 业绩快报 / 股东户数 / 龙虎榜取 latest (同 ttm), 预约披露 / 股东户数按报告期 / 截止日取最新 (同 mrq), 龙虎榜近 20 日窗,
//               送转 / 配股 按除权日对本行日 (已公告未到 → 距除权, 已到 → 最近一次的比例 + 距今), 年报 {营收, EPS, 归母净利} 按会计年度 (5 年增长 / 分红预警)
//             每日产出 node::Fund::kCount 列 (缺失 = NaN, fp16 存不下的极值也归 NaN).
//
// 注意: 本文件依赖 NaN 语义, 必须在 CMake MATH_PRECISE 列表里 (-fno-fast-math).
#include "features/fund/Panel.hpp"

#include "features/fund/State.hpp"

namespace features::fund {

namespace {

// 行 D (= D+1 盘前态) 要各表本地齐到的数据日: 静态档案 / CUTOFF=-1 网格 = D (盘后); CUTOFF=0 网格 = D+1 (盘前可知; live = 放宽到 D);
//   事件 = D+1 前一日历日 (Floor 到交易日, 停市日可见的事件落 D+1 之前的行). dense 见 fundamental::covered
Ymd end_of(const data::fundamental::Catalog &cat, std::span<const Ymd> cal, bool live) {
  enum class Need : std::uint8_t { Day,
                                   Eve,
                                   Next };
  struct Source {
    std::string_view table;
    bool dense;
    Need need;
  };
  std::vector<Source> src{{kMetaTable, false, Need::Day}};
  for (const auto &[t, cutoff] : grid_tables())
    src.push_back({t, true, cutoff == 0 && !live ? Need::Next : Need::Day});
  for (const std::string_view t : kEventTables)
    src.push_back({t, false, Need::Eve});
  std::vector<Ymd> cov;
  for (const Source &s : src)
    cov.push_back(data::fundamental::covered(data::fundamental::spec(s.table), cat, s.dense));
  for (std::size_t i = cal.size(); i-- > 1;) {
    const Ymd d = cal[i - 1], next = cal[i], eve = base::add_days(next, -1);
    bool ok = true;
    for (std::size_t k = 0; k < src.size(); ++k)
      ok = ok && cov[k] >= (src[k].need == Need::Day ? d : src[k].need == Need::Eve ? eve
                                                                                    : next);
    if (ok)
      return d;
  }
  return 0;
}

// 网格切片起点 (交易日历 cal 的下标): 首个库日前留 15 日 (trading_st 连续 15 日计数); 库日须全部命中交易日历
int slice_at(std::span<const Ymd> cal, std::span<const Ymd> dates) {
  int first = static_cast<int>(cal.size());
  for (const Ymd s : dates) {
    const std::size_t i = base::index(cal, s);
    assert(i < cal.size() && "回测日不在交易日历里");
    first = std::min(first, static_cast<int>(i));
  }
  return std::max(0, first - 15);
}

} // namespace

Ymd last_day(const data::fundamental::Catalog &cat, std::span<const Ymd> cal) { return end_of(cat, cal, false); }
Ymd live_day(const data::fundamental::Catalog &cat, std::span<const Ymd> cal) { return end_of(cat, cal, true); }

// ============================================================================
// Panel
// ============================================================================
Panel::Panel() = default;
Panel::~Panel() = default;

Ymd Panel::origin(std::span<const Ymd> dates) {
  const std::vector<Ymd> cal = data::fundamental::calendar(data::fundamental::Catalog{}, base::today_ymd());
  return cal[sz(slice_at(cal, dates))];
}
Ymd Panel::origin() const { return data().axes.dates[sz(data().f.g0)]; }

int Panel::date_index(Ymd d) const { return data().axes.exact(d); }

void Panel::live(Ymd d, std::span<std::uint8_t> out) const {
  const Data &D = data();
  assert(out.size() == sz(D.axes.n_a) && "活跃位: 输出须覆盖全局 A 轴");
  const int di = D.axes.exact(d);
  assert(di >= 0 && "活跃位: 不是交易日");
  for (int a = 0; a < D.axes.n_a; ++a)
    out[sz(a)] = D.u(u_live, a, di);
}

void Panel::build(const std::vector<Ymd> &dates) { build_(dates, false); }
void Panel::build_live(const std::vector<Ymd> &dates) { build_(dates, true); }

void Panel::build_(const std::vector<Ymd> &dates, bool live) {
  const data::fundamental::AssetAxis &table = data::fundamental::asset_axis();
  assert(!table.empty() && "AssetAxis 为空");
  assert(!dates.empty() && "回测日为空");

  const auto t0 = std::chrono::steady_clock::now();
  auto t_lap = t0;
  const auto lap = [&t_lap] {
    const auto t = std::chrono::steady_clock::now();
    const double s = std::chrono::duration<double>(t - t_lap).count();
    t_lap = t;
    return s;
  };
  auto data = std::make_unique<Data>();
  Data &D = *data;
  Axes &axes = D.axes;
  Meta &meta = D.meta;

  const data::fundamental::Catalog cat;

  // ---- D 轴: all_trading_days (market_code='CN', 截到 today; 同步只拉到 today, 无未来日) ----
  axes.dates = data::fundamental::calendar(cat, base::today_ymd());
  axes.days.reserve(axes.dates.size());
  for (const Ymd d : axes.dates)
    axes.days.push_back(base::to_days(d));
  axes.warm3y = axes.year0(year_of(axes.dates[0]) + 3);

  // ---- A 轴: asset_axis 全轴 ("000001.SZ", 下标 = 全局 id); 月度表里轴外的代码 → kNone 跳过 ----
  data::fundamental::Ids ids(data::fundamental::Ids::Cover::Full);
  for (std::size_t g = 0; g < table.size(); ++g)
    ids.add(table.code(g));
  axes.n_a = static_cast<int>(ids.size());
  const int n_a = axes.n_a;
  const int n_d = axes.n_d();

  // ---- 回测日必须全部命中交易日历, 且不晚于基本面齐备的末日 (含次日在轴内; 实盘 = 临时末日); 首回测日决定网格切片起点 ----
  [[maybe_unused]] const Ymd end = live ? live_day(cat, axes.dates) : last_day(cat, axes.dates);
  assert(std::ranges::all_of(dates, [&](Ymd s) { return s <= end; }) && "库日晚于基本面齐备的末日 (L_1day 行所需的 D 盘后 / D+1 盘前表未入盘)");
  const int g0 = slice_at(axes.dates, dates);

  // ---- 静态 meta: 板块按代码判定; 上市 / 退市 / 主板 ← 静态档案, 随下面同一次 Scan ----
  meta.list.assign(sz(n_a), 0);
  meta.delist.assign(sz(n_a), 0);
  meta.main_board.assign(sz(n_a), 0);
  meta.board.resize(sz(n_a));
  for (int a = 0; a < n_a; ++a)
    meta.board[sz(a)] = rule::board_of(table.code(sz(a)));

  // ---- 源: 静态档案 + 网格表 + 事件表一次 Scan → 全 D 轴网格 + 事件链 ----
  const double s_axes = lap();
  base::exec::ForkJoin pool(base::exec::hw());
  double s_scan = 0.0;
  {
    data::fundamental::Scan scan(cat, ids, sz(base::exec::hw()));
    Part<Sink> meta_p;
    scan.add(meta_p, data::fundamental::spec(kMetaTable), {"list_date", "delist_date", "list_sector"}, Sink{},
             [&meta](const Rows &r, Sink &) {
               const pq::Col ld = r.col("list_date"), dd = r.col("delist_date"), ls = r.col("list_sector");
               r.each([&](std::int64_t i, std::uint32_t a, Ymd) {
                 meta.list[a] = std::max(ld.yyyymmdd(i), 0);
                 meta.delist[a] = std::max(dd.yyyymmdd(i), 0);
                 meta.main_board[a] = (ls.i32(i, 0) == 1) ? 1 : 0;
               });
             });
    GridScan grids;
    EventScan events;
    grids.add(scan, D);
    events.add(scan, axes);
    std::atomic<std::size_t> done{0};
    scan.run(done);
    s_scan = lap();
    grids.finish(pool, D);
    if (live)
      fill_live(pool, cat, D);
    D.ev = std::move(events).finish(pool, n_a);
  }

  // ---- 分红: 每股现金 × 公告日股本 (需全史网格, 在切片之前) → 总额 ----
  pool.rows(n_a, [&](int a0, int a1, int) {
    for (int a = a0; a < a1; ++a)
      for (DividendEv &e : D.ev.dividend[a]) {
        const float sh = D.f(f_shares, a, e.v);
        e.pre = (std::isfinite(e.pre) && e.pre > 0.0f && std::isfinite(sh)) ? e.pre * sh : 0.0f;
      }
  });

  // ---- 派生 (须在切片前): 资产态 + 估值史 → 行情派生 (截面取活跃) ----
  const double s_chain = lap();
  build_hist(pool, D, g0);
  const double s_hist = lap();
  build_market(pool, D, g0);
  std::vector<float>().swap(D.f.g[f_volume]); // 只供行情派生
  const double s_market = lap();

  // ---- 网格切片: 其余历史只在事件链上 ----
  D.f.slice(n_a, g0);
  D.u.slice(n_a, g0);

  d_ = std::move(data);
  pq::release_unused_mem();
  const double s_slice = lap();

  const double sec = std::chrono::duration<double>(t_lap - t0).count();
  std::printf("[fund::Panel] %dx%d grid[%d,%d) %.1fs = 轴%.1f 扫表%.1f 链%.1f 历史%.1f 行情%.1f 切片%.1f\n",
              n_a, n_d, D.f.g0, D.f.g0 + D.f.n_g, sec, s_axes, s_scan, s_chain, s_hist, s_market, s_slice);
}

Stream::Stream(const Panel &panel, std::size_t asset_id)
    : s_(std::make_unique<State>(panel.data(), static_cast<int>(asset_id))) {
  assert(static_cast<int>(asset_id) < panel.data().axes.n_a && "asset_id 越界 (AssetAxis)");
}
Stream::~Stream() = default;

void Stream::advance_to(int d, float *out) {
  assert(d >= 0 && d < s_->D.axes.n_d() && "D 轴越界");
  assert(d >= s_->cur_d && "advance_to 必须单调不减");
  for (int k = s_->cur_d + 1; k <= d; ++k)
    s_->step(k);
  s_->emit(d, out);
}

} // namespace features::fund
