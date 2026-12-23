// Fund — 日频 PIT 基本面 (日频节点: compute=flush=onSettle, 每个交易日收盘后发布一次; 输出口跨天保留)
//        持一个 fund::Stream (per-资产日频状态机), 收盘后沿 D 轴推进到次日 (d+1) 算出全部口 (估值分母 / 因子 raw / filter):
//        L_1day 行 D = 次日盘前态; 下游 (Valuation / Depth / Flow / Book / Auction / Kline / LabelBar) 按口引用,
//        盘中读到的 = 前一交易日 L_1day 行 = 当日适用值; 落盘列直接 TS(Fund, 口). 方法见 fund/Panel.hpp
//        两档共用类; 节点实例 / 落盘列见 {bar,lob}/node/ts/fund/Fund.hpp
//   输出口 = 当日行布局 fund::Row (fund/Row.hpp, 一处定义; fund::Stream 按 Row::<口> 写, 本类继承即 Fund::<口>). 缺失 = NaN.
//   单位: 股本 [亿股], 金额 [亿元], 价格 [元] — 与 L_1min 特征输出单位直接对齐 (mcap = close × total_shares 即为亿元).
//   涨跌停比较容差统一用 kPriceEps (features/engine/schema/Input.hpp).
//
//   逐表对齐 (源表 date = T 的行; Stream 网格行 row = idx − cutoff, 见 fund/Scan.cpp RowOf; L_1day 行 D = Stream 状态 d+1):
//     表 (字段)                                              更新时点               cutoff   L_1day 行 D 含
//     real_bar1d.close                                       T 盘后                 −1       T ≤ D
//     real_bar1d.pre_close / adjust_factor                   T 盘前 (交易所公布)     0       T ≤ D+1 (次日前收 / 除权)
//     shares (total / a_float)                               T 盘前 (生效日记账)     0       T ≤ D+1
//     shares.total 收盘口 (收盘市值分母: dy / 低市值 / cf_ocf_ttm_chg)  T 收盘                 −1       T ≤ D
//     real_bar1d.upper_limit / lower_limit                   T 盘前 (由前收推出)     0       T ≤ D+1 (次日适用涨跌停)
//     status (st / risk_warning / suspended)                 T 盘前                  0       T ≤ D+1 (次日 ST / 停牌)
//     margin_trading_detail (余额 / 流量 / 两融标的)         T 盘后, T+1 盘前公布   −1       T ≤ D
//     financial ttm / balance / income / cashflow / notes    公告日 T 盘后          −1       公告日 ≤ D
//     real_bar1d.deal_number (日成交笔数)                    T 盘后                 −1       T ≤ D
//     dividend / allotment / forecast / express              公告日 T 盘后          −1       公告日 ≤ D
//     capital (股本结构: 境外上市股 / 限售 / 解禁)            max(公告日, 变更日) T  −1       T ≤ D
//     industry component / change                            T 盘后                 −1       T ≤ D
//     shareholder (股东户数) / disclosure (预约披露日)         公告日 T 盘后          −1       公告日 ≤ D
//     dragon_list (龙虎榜)                                   T 盘后                 −1       T ≤ D
//     日历派生 (list_age / delist_age / flt_new / days_since_* / days_to_* / shares_yoy 回看)   按 D+1 的日历日计
//     行情派生 (ret_12_1 / ret_* / turn / ivol / resvol / beta / trend / ind_ret_*; 全市场预计算, 见 fund/Panel.hpp)   T 收盘后  −1   T ≤ D
//     估值史 (<口>_pct5y / <口>_lo_curv; 逐资产全史预计算, 见 fund/Panel.hpp)                              T 收盘后  −1   T ≤ D
//   盘前态全部在 D 收盘后至 D+1 开盘前可知 → L_1day 行 D 在 D+1 全天可 act on (实盘: D+1 盘前表本地未到, 行 D 由临时整日承接补, 见 fund/Panel.hpp build_live).
//   库末日 ≤ fund::last_day: 上表各源本地已齐到行 D 所需的数据日 (D 盘后 / D+1 盘前), D+1 在 D 轴内
//   (Bar 源日历截到此日, fund::Panel::build 断言). 源缺尾日则库停在源齐处, 数据入盘后再追加.
//
// 【fast-math 契约】本文件不做 isnan/isfinite (状态机在 precise-math TU 里), y 只被下游算术消费, NaN 硬件透传.
#pragma once

#include "features/engine/fund/Panel.hpp"
#include "features/engine/fund/Row.hpp"
#include <cassert>
#include <cstddef>

namespace features::node {

class Fund : public fund::Row {
public:
  float y[kCount] = {};

  // global_id = 全局 A 轴下标 (fund::Panel 的行)
  Fund(const fund::Panel &panel, size_t global_id, const base::Ymd &date)
      : panel_(panel), date_(date), stream_(panel, global_id) {}

  // 资产态 (fund::Panel 全史判定一次, 判据见 fund/State.hpp State::live; 行情派生截面 / all 池成员 (Panel::live) / 选股表切片全读这一份)
  //   活跃 = 在市 (已上市 ∧ 未退市 ∧ 非停牌) ∧ 申万一级行业已知 (含北交所 / 次新)

  // onSettle (收盘后): 状态机推进到次日 d+1, 写 y → 发布 = L_1day 行 D
  void compute() {
    const int d = today();
    stream_.advance_to(d + 1, y);
    at_ = d + 1;
  }

  // 盘前承接: 输出口须是当日盘前态 (状态 d). 前一回测日已推到 d → 无事; 区间首日 / 日期轴跳日 → 推进到 d 补发布一次
  void carry() {
    const int d = today();
    if (at_ == d)
      return;
    stream_.advance_to(d, y);
    at_ = d;
  }

  // 续算点: 只存 at_ (y / 输出口由 Node 存, 次日 carry 照旧无事); stream_ 不存 —— advance_to 按 D 轴日逐步推进, 只依赖日下标,
  // 读回后下一次推进从头重推, 与逐日推进同值
  template <class Ar>
  void snap(Ar &ar) { ar(at_); }

private:
  int today() const {
    const int d = panel_.date_index(date_);
    assert(d >= 0 && "回测日不在基本面交易日历里");
    return d;
  }

  const fund::Panel &panel_; // DAG_Root::fund_panel (只读共享数据源)
  const base::Ymd &date_;    // DAG_Root::date_ (begin_day 设置)
  fund::Stream stream_;      // 本资产的日频状态机
  int at_ = -1;              // y / 输出口对应的 D 轴日
};

} // namespace features::node
