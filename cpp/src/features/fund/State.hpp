// fund — per-A 日频状态机 State (Stream 逐日推进 ⇄ build_hist 全史走一遍, 同一份) + 状态机件
#pragma once

#include "features/fund/Data.hpp"

namespace features::fund {

namespace detail {

// ============================================================================
// 状态机件
// ============================================================================
// 事件链游标: to(d, fn) 依次交出 v ≤ d 的新事件; 返回有无新事件
template <class Ev>
struct Feed {
  std::span<const Ev> ev;
  std::size_t p = 0;
  template <class Fn>
  bool to(int d, Fn &&fn) {
    const std::size_t p0 = p;
    for (; p < ev.size() && ev[p].v <= d; ++p)
      fn(ev[p]);
    return p != p0;
  }
};

// 区间并集 ∪ [on, off) 的流式判定 (区间按 on 升序): in(d) ⇔ d < max{off : on ≤ d}
struct Until {
  std::vector<std::pair<int, int>> iv;
  std::size_t p = 0;
  int until = 0;
  void to(int d) {
    for (; p < iv.size() && iv[p].first <= d; ++p)
      until = std::max(until, iv[p].second);
  }
  bool in(int d) const { return d < until; }
};

// 报告期季序 1..4; 非标准季末 → 0
inline int quarter_of(std::int32_t rd) {
  switch (rd % 10000) {
  case 331:
    return 1;
  case 630:
    return 2;
  case 930:
    return 3;
  case 1231:
    return 4;
  default:
    return 0;
  }
}
// 季序号 (年 × 4 + 季 − 1; 相邻季末差 1) ↔ 报告期
inline int quarter_seq(std::int32_t rd) { return year_of(rd) * 4 + quarter_of(rd) - 1; }
inline std::int32_t quarter_end(int s) {
  constexpr std::int32_t kMd[4] = {331, 630, 930, 1231};
  return s / 4 * 10000 + kMd[s % 4];
}
// 上一个季末; 非标准季末 → 0
inline std::int32_t prev_quarter_end(std::int32_t rd) { return quarter_of(rd) ? quarter_end(quarter_seq(rd) - 1) : 0; }

// YTD 链 → 三口径 (差分口径为标准定义):
//   Q   = YTD(R) − YTD(上季末 R)            (Q1 即 YTD)
//   TTM = YTD(R) + YTD(上年年报) − YTD(去年同期 R)  (年报即 YTD)
//   LYR = YTD(≤ R 的最近年报)
// R = 各表各自的最新报告期; 任一所需报告期缺失 → NaN.
// 上市前的披露 (招股书 / 上市前定期报告) 同样入链 ⇒ 次新的上年年报 / 去年同期齐备.
// 每资产只记 R 起往前 kSlots 个季末的 YTD (槽 k = R 前 k 季), 各槽取最新披露:
//   后到行 (源空值行 / 更正 / 下期报告附带的上年同期重述) 逐项覆盖, NaN 不盖有效值
//   ⇒ 去年同期取本期报告里追溯重述后的值 (同一控制下合并 / 反向收购后与本期同口径; 与 ttm_shift 同).
//   各项各口径在 R 上算不出 (该项缺于 R 或所需同期) → 退回 R 的上一季末 (只退一季, 再旧即陈旧 → NaN).
//   单季同比 / SUE 只在 R 上算 (不退季): 槽 k 的单季 = 槽 k 减槽 k + 1 (Q1 即槽 k); 同比 = (Q_0 − Q_4) / |Q_4|,
//   SUE = (Q_0 − Q_4) / 近 kSue 个同比差 Q_k − Q_{k+4} (k < kSue) 的样本标准差; 任一所需单季缺失 → NaN.
template <std::size_t N>
struct YtdState {
  static constexpr int kSue = 8;
  static constexpr int kSlots = kSue + 5; // SUE 末个同比差的去年同季 = R 前 kSue + 3 季, 其单季再减上一季 (退一季后的去年同期 = R 前 5 季亦在内)
  struct Slot {
    bool has = false;
    float x[N];
  };
  Slot slot[kSlots];
  int top = -1;    // R 的季序号 (−1 = 无)
  int last_v = -1; // 上市后最近一个新报告期的首见 row (旧期的重发 / 更正不算)

  void absorb(const StmtEv<N> &e, int list_d) {
    assert(quarter_of(e.report_date) && "利润表 / 现金流量表报告期须为季末");
    const int s = quarter_seq(e.report_date);
    if (s > top) {
      if (e.v >= list_d)
        last_v = e.v;
      const int n = top < 0 ? kSlots : s - top;
      for (int k = kSlots - 1; k >= 0; --k)
        slot[k] = k >= n ? slot[k - n] : Slot{};
      top = s;
    }
    const int k = top - s;
    if (k >= kSlots)
      return;
    Slot &o = slot[k];
    if (!o.has) {
      o.has = true;
      std::copy(std::begin(e.x), std::end(e.x), o.x);
    } else
      for (std::size_t i = 0; i < N; ++i)
        if (std::isfinite(e.x[i]))
          o.x[i] = e.x[i];
  }

  const float *at(int k) const { return k < kSlots && slot[k].has ? slot[k].x : nullptr; }

  // 槽 k 的单季值 (项 i); 缺 → NaN
  float q_at(int k, std::size_t i) const {
    const float *cur = top >= 0 ? at(k) : nullptr;
    if (!cur)
      return kNaNF;
    if ((top - k) % 4 == 0)
      return cur[i];
    const float *prev = at(k + 1);
    return prev ? cur[i] - prev[i] : kNaNF;
  }
  // 项 i 的单季同比
  float q_yoy(std::size_t i) const {
    const float q0 = q_at(0, i), q4 = q_at(4, i);
    return q4 != 0.0f ? (q0 - q4) / std::fabs(q4) : kNaNF;
  }
  // 项 i 的单季 SUE
  float q_sue(std::size_t i) const {
    double d[kSue], m = 0.0;
    for (int k = 0; k < kSue; ++k) {
      d[k] = static_cast<double>(q_at(k, i)) - static_cast<double>(q_at(k + 4, i));
      m += d[k] / kSue;
    }
    double v = 0.0;
    for (const double x : d)
      v += (x - m) * (x - m) / (kSue - 1);
    return v > 0.0 ? static_cast<float>(d[0] / std::sqrt(v)) : kNaNF;
  }

  // 以槽 k 为报告期的差分所需行 (缺 → nullptr)
  struct At {
    std::int32_t R;
    int qi;
    const float *cur, *prev_q, *ly_ann, *ly_same, *lyr_row;
  };
  At base(int k) const {
    const int s = top - k, qi = s % 4 + 1;
    const float *cur = at(k), *ly_ann = at(k + qi);
    // LYR: ≤ R 的最近年报 (R 本身为年报时即 R)
    return {quarter_end(s), qi, cur, (qi == 1) ? nullptr : at(k + 1), ly_ann, at(k + 4), (qi == 4) ? cur : ly_ann};
  }

  // 三口径 → o[3i + {Q, TTM, LYR}] = sat(值 × 单位) (亿元; 项 keep 不换单位); 各项 TTM 原值与其报告期 R 另交出 (rd = 0: 无)
  void put(float *o, std::size_t keep, float (&ttm)[N], std::int32_t (&rd)[N]) const {
    float q[N], lyr[N];
    for (std::size_t i = 0; i < N; ++i)
      q[i] = ttm[i] = lyr[i] = kNaNF, rd[i] = 0;
    if (top >= 0) {
      const At a0 = base(0);
      const At a1 = slot[1].has ? base(1) : a0;
      for (std::size_t i = 0; i < N; ++i)
        for (const At *a : {&a0, &a1}) {
          if (!std::isfinite(q[i])) {
            if (a->qi == 1)
              q[i] = a->cur[i];
            else if (a->prev_q)
              q[i] = a->cur[i] - a->prev_q[i];
          }
          if (!std::isfinite(ttm[i])) {
            if (a->qi == 4)
              ttm[i] = a->cur[i];
            else if (a->ly_ann && a->ly_same)
              ttm[i] = a->cur[i] + a->ly_ann[i] - a->ly_same[i];
            rd[i] = std::isfinite(ttm[i]) ? a->R : 0;
          }
          if (!std::isfinite(lyr[i]) && a->lyr_row)
            lyr[i] = a->lyr_row[i];
        }
    }
    for (std::size_t i = 0; i < N; ++i) {
      const float u = i == keep ? 1.0f : 1e-8f;
      o[3 * i] = sat(q[i] * u);
      o[3 * i + 1] = sat(ttm[i] * u);
      o[3 * i + 2] = sat(lyr[i] * u);
    }
  }
};

// 资产负债表各报告期的最新披露 (报告期 → 事件)
using Mrq = std::map<std::int32_t, const BalanceEv *>;

// TTM 窗口 5 点平均 (anchor + 前 4 季末; 任一缺失 → NaN)
inline float ttm_window_mean(std::int32_t anchor, const Mrq &mrq, std::size_t k) {
  double sum = 0.0;
  for (std::int32_t rd = anchor, i = 0; i < 5; ++i, rd = prev_quarter_end(rd)) {
    const auto it = mrq.find(rd);
    if (it == mrq.end() || !std::isfinite(it->second->x[k]))
      return kNaNF;
    sum += static_cast<double>(it->second->x[k]);
  }
  return static_cast<float>(sum / 5.0);
}

} // namespace detail

// ============================================================================
// State / Stream: per-A 日频状态机 (批量前扫的逐日形式; 状态只依赖 ≤ d 的事件)
// ============================================================================
constexpr int kLhbWin = 20; // 龙虎榜上榜日数窗 [交易日]

struct State {
  enum FyItem : std::size_t { fy_rev, // 营业总收入
                              fy_eps, // 基本 EPS
                              fy_np,  // 归母净利
                              kFyCount };

  const Data &D;
  const int a;
  int list_d;                                     // 上市日 D 轴 lower_bound; 无 → n_d
  bool mb;                                        // 主板
  float mc_thr;                                   // 低市值阈值 [元]
  int warmup_d;                                   // dividend_st 生效起点 = max(轴起点+3y, 上市+3y)
  float adj0;                                     // 复权比锚 = 网格切片内首个有效 adj_factor (无 → NaN)
  std::chrono::sys_days list_day{}, delist_day{}; // 仅 meta 非 0 时有效
  int cur_d = -1;

  // 事件链游标 (与 Events 同名同序)
  Feed<FinancialTtmEv> ttm;
  Feed<BalanceEv> balance;
  Feed<IncomeEv> income;
  Feed<CashflowEv> cashflow;
  Feed<NonrecurEv> nonrecur;
  Feed<DividendEv> dividend;
  Feed<CapitalEv> capital;
  Feed<ForecastEv> forecast;
  Feed<DisclosureEv> disclosure;
  Feed<IndustryEv> industry;
  Feed<HolderEv> holder;
  Feed<LhbEv> lhb;
  Feed<ExpressEv> express;
  Feed<AllotEv> allot;

  // ttm / nonrecur: latest (上市前事件丢弃); balance: 各报告期最新 (同)
  const FinancialTtmEv *last_ttm = nullptr;
  const NonrecurEv *last_nr = nullptr;
  Mrq mrq;
  // 利润表 / 现金流量表 YTD 链 (三口径 raw)
  YtdState<kIncomeCount> ytd_inc;
  YtdState<kCashflowCount> ytd_cf;
  int ann_y = 0; // 最新已披露年报的会计年度 (0 = 无)
  // 会计年度 → 年报项 FyItem (按报告期归年, 与公告先后无关; 同年后到行 (更正 / 重述 / 重发) 逐项覆盖, NaN 不盖有效值)
  std::map<int, std::array<float, kFyCount>> fy;
  // 股本结构: 最新一次变更的境外上市股 (无变更记录 → NaN); 限售 / 流通齐全的最新变更 last_cap; 最近一次解禁 = 相邻变更对 unlock_from → unlock_to (限售减 ∧ A 股流通增)
  float foreign = kNaNF;
  const CapitalEv *last_cap = nullptr, *unlock_from = nullptr, *unlock_to = nullptr;
  // 业绩预告 / 股东户数 / 龙虎榜: latest (同 ttm); 预约披露 / 股东户数: 各报告期 / 截止日最新 (同 mrq); 龙虎榜近 kLhbWin 日窗 = lhb.ev[lhb_lo, lhb.p)
  const ForecastEv *last_fc = nullptr;
  const ExpressEv *last_ex = nullptr;
  const HolderEv *last_holder = nullptr;
  const LhbEv *last_lhb = nullptr;
  std::map<std::int32_t, const DisclosureEv *> schedule;
  std::map<std::int32_t, const HolderEv *> holders;
  std::size_t lhb_lo = 0;
  // 分红 (按报告期归会计年度): 最新年报年度起近 3 个会计年度 (flt_div / dividend_st) + dy 的分子 (同口径 TTM)
  float div_year[3] = {}; // 年 k = 会计年度 ann_y − k 的税前分红总额
  float dy_div = 0.0f;    // data::fundamental::div_ttm (锚 ann_y)
  // 预亏 / 营收预警 (营收阈值 1 亿 / 3 亿各一)
  Until profit, rev1, rev3;
  // 行业 replay
  std::uint8_t ind = 0;
  // trading_st: 连续 (低价 ∨ 低市值) 日数
  int run = 0;

  State(const Data &data, int asset) : D(data), a(asset) {
    const Axes &axes = D.axes;
    const Ymd list = D.meta.list[sz(a)], delist = D.meta.delist[sz(a)];
    const int n_d = axes.n_d();
    list_d = list ? axes.lower(list) : n_d;
    mb = D.meta.main_board[sz(a)] != 0;
    mc_thr = mb ? 5e8f : 3e8f;
    warmup_d = std::max(axes.warm3y, list ? axes.year0(year_of(list) + 3) : n_d);
    if (list)
      list_day = base::to_days(list);
    if (delist)
      delist_day = base::to_days(delist);

    adj0 = kNaNF;
    for (int d = D.f.g0; d < D.f.g0 + D.f.n_g; ++d)
      if (const float x = D.f(f_adj, a, d); std::isfinite(x) && x > 0.0f) {
        adj0 = x;
        break;
      }

    ttm.ev = D.ev.ttm[a];
    balance.ev = D.ev.balance[a];
    income.ev = D.ev.income[a];
    cashflow.ev = D.ev.cashflow[a];
    nonrecur.ev = D.ev.nonrecur[a];
    dividend.ev = D.ev.dividend[a];
    capital.ev = D.ev.capital[a];
    forecast.ev = D.ev.forecast[a];
    disclosure.ev = D.ev.disclosure[a];
    industry.ev = D.ev.industry[a];
    holder.ev = D.ev.holder[a];
    lhb.ev = D.ev.lhb[a];
    express.ev = D.ev.express[a];
    allot.ev = D.ev.allot[a];

    // 年报预亏区间 [公告行, 终止) (forecast v 升序 → on 升序; 只取年报报告期的首亏 / 续亏); 终止 = min(对应报告期正式年报 PIT 首见 row, 次年 4/30)
    for (const ForecastEv &e : forecast.ev) {
      if (!e.loss || month_of(e.end_date) != 12)
        continue;
      const int end_y = year_of(e.end_date);
      int off = axes.lower((end_y + 1) * 10000 + 430);
      for (const IncomeEv &r : income.ev)
        if (r.report_date == e.end_date) {
          off = std::min(off, r.v);
          break;
        }
      // profit_st: ∧ 上年归母净利 < 0
      if (std::isfinite(e.last_parent_net) && e.last_parent_net < 0.0f)
        profit.iv.push_back({e.v, off});
      // revenue_st: 主板 ∧ 2021 新规后 (报告期年 ≥ 2021, ann_date ≥ 20210101: e.v 是 row D, e.v-1 是 visible_d); 阈值 2024 起 3 亿, 之前 1 亿
      if (mb && end_y >= 2021 && axes.dates[sz(e.v - 1)] >= 20210101)
        (end_y >= 2024 ? rev3 : rev1).iv.push_back({e.v, off});
    }
  }

  // 上市前 0 哨兵
  float close_raw(int d) const { return d < list_d ? 0.0f : D.f(f_close, a, d); }
  // 收盘市值: close / 收盘口股本同为 cutoff −1 (行 d = 前一交易日收盘时点)
  float mcap_raw(int d) const {
    if (d < list_d)
      return 0.0f;
    const float c = D.f(f_close, a, d), s = D.f(f_close_shares, a, d);
    return (std::isfinite(c) && std::isfinite(s)) ? c * s : kNaNF;
  }

  // 年报 → 会计年度表 (5 年增长 / 分红预警)
  void ann(const IncomeEv &e) {
    ann_y = std::max(ann_y, year_of(e.report_date));
    std::array<float, kFyCount> &g = fy.try_emplace(year_of(e.report_date), std::array<float, kFyCount>{kNaNF, kNaNF, kNaNF}).first->second;
    g[fy_rev] = first_finite(e.x[inc_rev], g[fy_rev]);
    g[fy_eps] = first_finite(e.x[inc_eps], g[fy_eps]);
    g[fy_np] = first_finite(e.x[inc_np_parent], g[fy_np]);
  }
  // 会计年度 ann_y − k 的年报项 i (缺 → NaN)
  float fy_at(int k, std::size_t i) const {
    const auto it = fy.find(ann_y - k);
    return it != fy.end() ? it->second[i] : kNaNF;
  }

  // 公告入列 / 年报换年 → 重算. 一笔分红归其报告期所在会计年度 (中期 / 季度 / 年末同归一年, 每笔恰计一次); 锚 = 最新已披露年报年度 ann_y (无 → 全 0)
  void dividends() {
    const std::span<const DividendEv> evs = dividend.ev.first(dividend.p);
    std::fill(std::begin(div_year), std::end(div_year), 0.0f);
    for (const DividendEv &e : evs)
      if (const int k = ann_y - year_of(e.report_date); k >= 0 && k < 3)
        div_year[k] += e.pre;
    dy_div = static_cast<float>(data::fundamental::div_ttm(ann_y, [&](const auto &f) {
      for (const DividendEv &e : evs)
        f(e.report_date, static_cast<double>(e.pre));
    }));
  }

  // 推进一日: 吸收 v ≤ d 的事件, 更新连续计数
  void step(int d) {
    ttm.to(d, [&](const FinancialTtmEv &e) {
      if (e.v >= list_d)
        last_ttm = &e;
    });
    balance.to(d, [&](const BalanceEv &e) {
      if (e.v >= list_d)
        mrq[e.report_date] = &e;
    });
    const int ann_y0 = ann_y;
    income.to(d, [&](const IncomeEv &e) {
      if (e.report_date % 10000 == 1231)
        ann(e);
      ytd_inc.absorb(e, list_d);
    });
    cashflow.to(d, [&](const CashflowEv &e) { ytd_cf.absorb(e, list_d); });
    nonrecur.to(d, [&](const NonrecurEv &e) {
      if (e.v >= list_d)
        last_nr = &e;
    });
    capital.to(d, [&](const CapitalEv &e) {
      if (std::isfinite(e.foreign))
        foreign = e.foreign;
      if (!std::isfinite(e.rest) || !std::isfinite(e.float_a))
        return;
      if (last_cap && e.rest < last_cap->rest && e.float_a > last_cap->float_a)
        unlock_from = last_cap, unlock_to = &e;
      last_cap = &e;
    });
    forecast.to(d, [&](const ForecastEv &e) { last_fc = &e; });
    express.to(d, [&](const ExpressEv &e) { last_ex = &e; });
    allot.to(d, [](const AllotEv &) {});
    disclosure.to(d, [&](const DisclosureEv &e) { schedule[e.end_date] = &e; });
    industry.to(d, [&](const IndustryEv &e) { ind = e.l1; });
    holder.to(d, [&](const HolderEv &e) {
      last_holder = &e;
      holders[e.end_date] = &e;
    });
    lhb.to(d, [&](const LhbEv &e) { last_lhb = &e; });
    while (lhb_lo < lhb.p && lhb.ev[lhb_lo].v <= d - kLhbWin)
      ++lhb_lo;
    if (dividend.to(d, [](const DividendEv &) {}) || ann_y != ann_y0)
      dividends();
    profit.to(d);
    rev1.to(d);
    rev3.to(d);
    // trading_st: 网格切片起点 = 首回测日 − 15, 切片外的 warmup 日不计 (首回测日时已满 15 日)
    if (d >= D.f.g0) {
      const float c = close_raw(d), m = mcap_raw(d);
      const bool lp = std::isfinite(c) && c > 0.0f && c < 1.0f;
      const bool lmc = std::isfinite(m) && m > 0.0f && m < mc_thr;
      run = (lp || lmc) ? run + 1 : 0;
    }
    cur_d = d;
  }

  // 上市龄 / 退市龄 (日历日; 未上市 / 未退市 = NaN)
  float age(Ymd since, std::chrono::sys_days at, int d) const {
    const float x = static_cast<float>((D.axes.days[sz(d)] - at).count());
    return since && x >= 0.0f ? x : kNaNF;
  }
  float list_age(int d) const { return age(D.meta.list[sz(a)], list_day, d); }
  float delist_age(int d) const { return age(D.meta.delist[sz(a)], delist_day, d); }
  // 活跃 = 已上市 ∧ 未退市 ∧ 非停牌 ∧ 申万一级行业已知 (北交所 / 次新照进: 剔不剔归子池板块 / 过滤维)
  bool live(int d) const { return list_age(d) >= 0.0f && !(delist_age(d) >= 0.0f) && D.u(u_susp, a, d) == 0 && ind > 0; }

  // 营收 TTM: 负营收是源脏值: ≤0 → NaN
  float rev_ttm() const {
    const float r = last_ttm ? last_ttm->total_operating_revenue_ttm : kNaNF;
    return (std::isfinite(r) && r > 0.0f) ? r : kNaNF;
  }
  // 分红预警 (主板, 上市规则): 最近一个会计年度归母净利 > 0 ∧ 近 3 个会计年度税前现金分红合计 < 3 年年均归母净利 × 30% ∧ < 5000 万
  //   (三年同 div_year 的锚 ann_y; 任一年归母净利缺 → 不判)
  bool dividend_warn() const {
    const float np0 = fy_at(0, fy_np), np_mean = (np0 + fy_at(1, fy_np) + fy_at(2, fy_np)) / 3.0f;
    const float div = div_year[0] + div_year[1] + div_year[2];
    return np0 > 0.0f && div < 0.30f * np_mean && div < 5e7f;
  }

  // 收盘市值 + 估值分母 + 质量口 raw (emit 与估值史 build_hist 共用; 金额 [元], roe / roa [%], dy [ratio]; 缺失 = NaN)
  struct Base {
    float m, np, eq, rev, cf, roe, roa, dy;
  };
  Base base(int d) const {
    const auto nz = [](float x) { return (std::isfinite(x) && x != 0.0f) ? x : kNaNF; };
    const float m = mcap_raw(d);
    Base b{m, kNaNF, kNaNF, rev_ttm(), kNaNF, kNaNF, kNaNF, kNaNF};
    if (last_ttm) {
      b.np = nz(last_ttm->net_profit_to_parent_shareholders_ttm);
      b.cf = nz(last_ttm->net_cffoa_ttm);
    }
    // -- 权益 MRQ / roe / roa (avg5 分母) --
    if (!mrq.empty()) {
      b.eq = nz(mrq.rbegin()->second->x[bs_eq]);
      if (last_ttm) {
        const float n = last_ttm->net_profit_to_parent_shareholders_ttm, e5 = ttm_window_mean(last_ttm->report_date, mrq, bs_eq);
        b.roe = (std::isfinite(n) && std::isfinite(e5) && e5 > 0.0f) ? (n / e5) * 100.0f : kNaNF;
        const float na = last_ttm->net_profit_ttm, a5 = ttm_window_mean(last_ttm->report_date, mrq, bs_ta);
        b.roa = (std::isfinite(na) && std::isfinite(a5) && a5 > 0.0f) ? (na / a5) * 100.0f : kNaNF;
      }
    }
    // -- dy: 税前分红 TTM (data::fundamental::div_ttm) / 收盘市值 --
    b.dy = (std::isfinite(m) && m > 0.0f) ? std::max(dy_div / m, 0.0f) : kNaNF;
    return b;
  }

  // 当日行 (布局 node::Fund::Out; 亿单位; fp16 饱和: 极值 / +inf 违约束标记 → NaN)
  void emit(int d, float *out) const {
    const Axes &axes = D.axes;
    const auto day = axes.days[sz(d)];

    // ---- 网格直出口 ----
    for (std::size_t c = 0; c < kFCount; ++c)
      if (const GridCol &g = kGridCols[c]; g.out < node::Fund::kCount) {
        const float x = D.f(c, a, d);
        out[g.out] = g.clean == Clean::Pos ? pos(x) * g.unit : sat(x * g.unit);
      }
    for (std::size_t c = 0; c < kUCount; ++c)
      out[kByteCols[c].out] = static_cast<float>(D.u(c, a, d));
    out[node::Fund::adj_ratio] = out[node::Fund::adj_factor] / adj0; // 锚 = 过去的固定日, PIT
    // A+B 股本 = 总股本 − 境外上市股; 无股本结构记录 (多年无变更, A 股早已全流通) → A 股流通股本
    out[node::Fund::ab_shares] = pos(std::isfinite(foreign) ? D.f(f_shares, a, d) - foreign : D.f(f_float, a, d)) * 1e-8f;

    // ---- 资产态口 / 四项预警 / 过滤表 (1 = 滤掉) ----
    const Base b = base(d);
    const float lage = list_age(d);
    const bool profit_st = profit.in(d);
    const bool revenue_st = mb && std::isfinite(b.rev) && ((rev1.in(d) && b.rev < 1e8f) || (rev3.in(d) && b.rev < 3e8f));
    const bool dividend_st = mb && d >= warmup_d && dividend_warn();
    const bool trading_st = run >= 15;
    out[node::Fund::list_age] = lage;
    out[node::Fund::delist_age] = delist_age(d);
    out[node::Fund::board] = static_cast<float>(D.meta.board[sz(a)]);
    out[node::Fund::st_profit] = bit(profit_st);
    out[node::Fund::st_revenue] = bit(revenue_st);
    out[node::Fund::st_dividend] = bit(dividend_st);
    out[node::Fund::st_trading] = bit(trading_st);
    out[node::Fund::flt_new] = bit(lage < kNewListDays);
    out[node::Fund::flt_noind] = bit(ind == 0);
    out[node::Fund::flt_warn] = bit(profit_st || revenue_st || dividend_st || trading_st);
    // 分红不稳: 数据轴满 3 年起才判 (之前分红史不全, 不剔)
    const float lo = std::min({div_year[0], div_year[1], div_year[2]}), hi = std::max({div_year[0], div_year[1], div_year[2]});
    out[node::Fund::flt_div] = bit(d >= axes.warm3y && !(lo > 0.0f && lo >= hi * kDivStable));

    // ---- 估值分母 / 日频因子 raw ----
    float cf_chg = kNaNF, cf_yoy = kNaNF;
    if (last_ttm) {
      const float c0 = last_ttm->net_cffoa_ttm, c4 = last_ttm->net_cffoa_ttm_ly;
      cf_chg = (std::isfinite(b.m) && b.m > 0.0f && std::isfinite(c0) && std::isfinite(c4)) ? std::tanh((c0 - c4) / b.m) : kNaNF;
      cf_yoy = (std::isfinite(c0) && std::isfinite(c4) && c4 != 0.0f) ? (c0 - c4) / std::fabs(c4) : kNaNF;
    }
    out[node::Fund::net_profit_ttm] = sat(b.np * 1e-8f);
    out[node::Fund::equity_mrq] = sat(b.eq * 1e-8f);
    out[node::Fund::revenue_ttm] = sat(b.rev * 1e-8f);
    out[node::Fund::cffoa_ttm] = sat(b.cf * 1e-8f);
    out[node::Fund::roe_ttm] = sat(b.roe);
    out[node::Fund::roa_ttm] = sat(b.roa);
    out[node::Fund::dy_ttm] = sat(b.dy);
    out[node::Fund::cf_ocf_ttm_chg] = sat(cf_chg);
    out[node::Fund::cf_ocf_ttm_yoy] = sat(cf_yoy);
    // 距事件日 [日历日] (事件 row v = 事件可见日 + 1; 无 → NaN): 财报 (利润表链 last_v) / 解禁 / 业绩预告 / 股东户数 / 龙虎榜
    const auto since = [&](int v) { return v >= 1 ? static_cast<float>((day - axes.days[sz(v - 1)]).count()) : kNaNF; };
    const auto v_of = [](const auto *e) { return e ? e->v : -1; };
    out[node::Fund::days_since_report] = since(ytd_inc.last_v);
    // 距下一份未披露定期报告的预约日: 预约表里报告期晚于利润表链最新报告期的最早一期
    const auto due = schedule.upper_bound(ytd_inc.top >= 0 ? quarter_end(ytd_inc.top) : 0);
    out[node::Fund::days_to_report] = due != schedule.end() ? static_cast<float>((base::to_days(due->second->pre_date) - day).count()) : kNaNF;

    // ---- 事件派生 (源表序) ----
    // 股本变更: 限售占比 / 最近一次解禁股数占比 (同以变更后总股本为分母)
    out[node::Fund::rest_ratio] = last_cap ? sat(last_cap->rest / last_cap->total) : kNaNF;
    out[node::Fund::unlock_ratio] = unlock_to ? sat((unlock_from->rest - unlock_to->rest) / unlock_to->total) : kNaNF;
    out[node::Fund::days_since_unlock] = since(v_of(unlock_to));
    // 业绩预告 / 业绩快报
    out[node::Fund::forecast_dir] = last_fc ? static_cast<float>(last_fc->dir) : kNaNF;
    out[node::Fund::forecast_yoy] = last_fc ? sat(last_fc->yoy) : kNaNF;
    out[node::Fund::forecast_np] = last_fc ? sat(last_fc->np * 1e-8f) : kNaNF;
    out[node::Fund::days_since_forecast] = since(v_of(last_fc));
    out[node::Fund::express_yoy] = last_ex ? sat(last_ex->yoy) : kNaNF;
    out[node::Fund::express_np] = last_ex ? sat(last_ex->np * 1e-8f) : kNaNF;
    out[node::Fund::express_roe] = last_ex ? sat(last_ex->roe) : kNaNF;
    out[node::Fund::days_since_express] = since(v_of(last_ex));
    // 股东户数: 最近一期对上一期 (环比) / 对截止日一年前处的最近一期 (同比; 一年前 = 报告期 − 10000, 同 bs_ta_yoy)
    float hn = kNaNF, hc = kNaNF, hy = kNaNF;
    if (!holders.empty()) {
      const HolderEv &h = *holders.rbegin()->second;
      hn = h.n * 1e-4f;
      if (holders.size() >= 2)
        hc = h.n / std::prev(holders.end(), 2)->second->n - 1.0f;
      if (const auto ago = holders.upper_bound(h.end_date - 10000); ago != holders.begin())
        hy = h.n / std::prev(ago)->second->n - 1.0f;
    }
    out[node::Fund::holder_n] = sat(hn);
    out[node::Fund::holder_chg] = sat(hc);
    out[node::Fund::holder_yoy] = sat(hy);
    out[node::Fund::days_since_holder] = since(v_of(last_holder));
    // 龙虎榜: 窗内上榜日数 / 最近一次上榜的席位占比
    out[node::Fund::lhb_n_20d] = static_cast<float>(lhb.p - lhb_lo);
    out[node::Fund::lhb_net_ratio] = last_lhb ? sat(last_lhb->net_ratio) : kNaNF;
    out[node::Fund::lhb_deal_ratio] = last_lhb ? sat(last_lhb->deal_ratio) : kNaNF;
    out[node::Fund::days_since_lhb] = since(v_of(last_lhb));
    // 分红送转 / 配股: 已公告事件按除权日 (日历日) 对本行日 — 未到 (≥ 当日) 的最早一个 / 已到 (≤ 当日) 的最近一个 → 距除权除息; 已到的最近一次送转 / 配股 → 比例 + 距今
    const Ymd today = axes.dates[sz(d)];
    Ymd ex_next = 0, ex_last = 0, bonus_ex = 0, allot_ex = 0;
    float bonus_r = kNaNF, allot_r = kNaNF;
    for (const DividendEv &e : dividend.ev.first(dividend.p)) {
      if (!e.ex)
        continue;
      if (e.ex >= today && (!ex_next || e.ex < ex_next))
        ex_next = e.ex;
      if (e.ex <= today)
        ex_last = std::max(ex_last, e.ex);
      if (e.ex <= today && e.bonus > 0.0f && e.ex >= bonus_ex)
        bonus_ex = e.ex, bonus_r = e.bonus;
    }
    for (const AllotEv &e : allot.ev.first(allot.p))
      if (e.ex && e.ex <= today && e.ex >= allot_ex)
        allot_ex = e.ex, allot_r = e.ratio;
    const auto days_from = [&](Ymd x) { return static_cast<float>((day - base::to_days(x)).count()); };
    out[node::Fund::days_to_exdiv] = ex_next ? static_cast<float>((base::to_days(ex_next) - day).count()) : kNaNF;
    out[node::Fund::days_since_exdiv] = ex_last ? days_from(ex_last) : kNaNF;
    out[node::Fund::bonus_ratio] = bonus_ex ? sat(bonus_r) : kNaNF;
    out[node::Fund::days_since_bonus] = bonus_ex ? days_from(bonus_ex) : kNaNF;
    out[node::Fund::allot_ratio] = allot_ex ? sat(allot_r) : kNaNF;
    out[node::Fund::days_since_allot] = allot_ex ? days_from(allot_ex) : kNaNF;

    // ---- 资产负债表 MRQ (亿元) + 总资产同比 (最近报告期 R 对 R − 1 年, 两端 > 0) + EV 的市值外部分 ----
    const BalanceEv *bs = mrq.empty() ? nullptr : mrq.rbegin()->second;
    for (std::size_t k = 0; k < kBalanceCount; ++k)
      out[node::Fund::bs_ta + k] = bs ? sat(bs->x[k] * 1e-8f) : kNaNF;
    out[node::Fund::net_debt] = bs ? sat(sum_nan0({bs->x[bs_ibd], bs->x[bs_minority], -bs->x[bs_cash]}) * 1e-8f) : kNaNF;
    float ta_y = kNaNF;
    if (bs)
      if (const auto ago = mrq.find(mrq.rbegin()->first - 10000); ago != mrq.end() && bs->x[bs_ta] > 0.0f && ago->second->x[bs_ta] > 0.0f)
        ta_y = bs->x[bs_ta] / ago->second->x[bs_ta] - 1.0f;
    out[node::Fund::bs_ta_yoy] = sat(ta_y);

    // ---- 利润表 / 现金流量表 三口径 (亿元; eps 元) ----
    float ttm_i[kIncomeCount], ttm_c[kCashflowCount];
    std::int32_t rd_i[kIncomeCount], rd_c[kCashflowCount];
    ytd_inc.put(out + node::Fund::pl_rev_q, inc_eps, ttm_i, rd_i);
    ytd_cf.put(out + node::Fund::cf_ocf_q, kCashflowCount, ttm_c, rd_c);
    // 扣非归母 = 归母 (差分口径) − 非经常性损益 (notes 表 latest); 报告期不一致 → NaN:
    //   TTM 对归母 TTM 实际所取的报告期; 单季 / 上年 只在利润表链最新报告期 R 上 (不退季; 上年 = ≤ R 的最近年报, 同 LYR)
    const bool same = last_nr && rd_i[inc_np_parent] != 0 && last_nr->report_date == rd_i[inc_np_parent];
    out[node::Fund::pl_npd_ttm] = sat((same ? ttm_i[inc_np_parent] - last_nr->nonrecurring_ttm : kNaNF) * 1e-8f);
    float npd_q = kNaNF, npd_lyr = kNaNF;
    if (last_nr && ytd_inc.top >= 0 && last_nr->report_date == quarter_end(ytd_inc.top)) {
      npd_q = ytd_inc.q_at(0, inc_np_parent) - last_nr->nonrecurring_q;
      if (const float *lyr = ytd_inc.base(0).lyr_row)
        npd_lyr = lyr[inc_np_parent] - last_nr->nonrecurring_lyr;
    }
    out[node::Fund::pl_npd_q] = sat(npd_q * 1e-8f);
    out[node::Fund::pl_npd_lyr] = sat(npd_lyr * 1e-8f);
    // 单季同比 / SUE (kQInc / kQCf 序, 每项一对)
    for (std::size_t k = 0; k < std::size(kQInc); ++k) {
      out[node::Fund::pl_rev_q_yoy + 2 * k] = sat(ytd_inc.q_yoy(kQInc[k]));
      out[node::Fund::pl_rev_q_yoy + 2 * k + 1] = sat(ytd_inc.q_sue(kQInc[k]));
    }
    for (std::size_t k = 0; k < std::size(kQCf); ++k) {
      out[node::Fund::cf_ocf_q_yoy + 2 * k] = sat(ytd_cf.q_yoy(kQCf[k]));
      out[node::Fund::cf_ocf_q_yoy + 2 * k + 1] = sat(ytd_cf.q_sue(kQCf[k]));
    }
    // 5 年增长: 会计年度 ann_y − 4 .. ann_y 的年报值对 t = 0..4 的 OLS 斜率 / 年报值绝对值均值 (≥ 4 年有值)
    for (const std::size_t k : {fy_rev, fy_eps}) {
      double n = 0.0, st = 0.0, sv = 0.0, stt = 0.0, stv = 0.0, sa = 0.0;
      for (int t = 0; t < 5; ++t)
        if (const double v = fy_at(4 - t, k); std::isfinite(v))
          n += 1.0, st += t, sv += v, stt += t * t, stv += t * v, sa += std::fabs(v);
      const double var = n >= 4.0 ? stt - st * st / n : 0.0, ma = n >= 4.0 ? sa / n : 0.0;
      out[node::Fund::pl_rev_g5y + k] = var > 0.0 && ma > 0.0 ? sat(static_cast<float>((stv - st * sv / n) / var / ma)) : kNaNF;
    }

    // ---- 派生网格: 行情派生 + 股本同比 (全市场预计算) / 估值史 (逐资产全史预计算) ----
    for (std::size_t c = 0; c <= mk_ind_ret_250d; ++c)
      out[node::Fund::ret_12_1 + c] = sat(D.market(c, a, d));
    out[node::Fund::shares_yoy] = sat(D.market(mk_shares_yoy, a, d));
    for (std::size_t c = 0; c < 2 * kHvCount; ++c)
      out[node::Fund::pe_pct5y + c] = static_cast<float>(D.hist(c, a, d));
  }
};

} // namespace features::fund
