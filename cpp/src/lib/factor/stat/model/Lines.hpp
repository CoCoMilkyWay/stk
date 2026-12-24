//   【净值 Realize】统计协议表 2【净值】【记日】: 每批资金 1/h̄, 逐行账线 ⇄ 逐日净值;
//     实现行 = 平仓行 Hold::exit (收益, 钱按平仓日) | 建仓行 (成本, 即付). 日净值 LS / 账线 / 选池账 / 净值探针同一份.
//     一期只收一个交易日开的批 (开仓行恒有 平仓日 = 建仓日 + hold_days) ⇒ 按日切线程直落期线无竞争; 按日的线直接平移 (ls_days)
//   【期线】LedgerLines [线][期]; 一组账线 BookLines 逐批收 BookRow = 收益 + 流水, 净 = 毛 − Fee::cost
#pragma once

#include "lib/rule/Fee.hpp"
#include "lib/rule/Label.hpp"
#include <cassert>
#include <memory>
#include <span>
#include <vector>

namespace factor::stat {

// ---- 净值记日 (统计协议表 2【净值】【记日】唯一实现) ----
// 评估期行 u 的收益在平仓行实现, 越过末行的不计; 流水恒在 u 即付。
struct Realize {
  rule::Hold hd;
  double span = 1.0; // h̄
  int T = 0;
  Realize() = default;
  Realize(const rule::Hold &h, int rows) : hd(h), span(hd.span()), T(rows) { assert(T % hd.g.S == 0); }
  int exit(int u) const {
    const int v = hd.exit(u);
    return v < T ? v : -1;
  }
};
// ---- 期线 (钱的唯一载体: 因子组合账 / 篮子账 / 个股账 / Beta 选池账 / 净值探针 / 因子账集流水同一份) ----
// 分段账: 一行 [字段][段内日]。开库时把日与逻辑行解到段内, 读点不查文件。
struct LedgerPages {
  struct Day {
    const float *const *rows;
    size_t width, offset;
  };
  std::vector<std::shared_ptr<const void>> hold;
  std::vector<std::vector<const float *>> rows;
  std::vector<Day> days;
};
struct LedgerColumn {
  const float *flat = nullptr;
  const LedgerPages *pages = nullptr;
  size_t row = 0, field = 0;
  explicit operator bool() const { return flat || pages; }
  float operator[](size_t i) const {
    if (!pages)
      return flat[i];
    const auto &d = pages->days[i];
    return d.rows[row][field * d.width + d.offset];
  }
};

// 期收益 / 序列矩阵 [n][P], 线 i 点 p
struct LedgerLines {
  int n = 0, P = 0;
  std::vector<float> v;
  std::shared_ptr<const LedgerPages> mapped;
  size_t field = 0;
  void reset(int n_, int P_, float fill = 0.f);
  float *at(int i) {
    assert(!mapped);
    return v.data() + static_cast<size_t>(i) * static_cast<size_t>(P);
  }
  const float *at(int i) const {
    assert(!mapped);
    return v.data() + static_cast<size_t>(i) * static_cast<size_t>(P);
  }
  LedgerColumn column(size_t i) const {
    assert(i < static_cast<size_t>(n));
    return {mapped ? nullptr : at(static_cast<int>(i)), mapped.get(), i, field};
  }
};

// 一本一批, 未按资金口径折算
struct BookRow {
  double ret = 0.0;
  rule::TurnFlow flow;
};

// 一组账线 (每本一条): 收益线 ret (平仓行实现) | 流水 TurnFlow 各字段线 flow (lib/rule/Fee.hpp 字段表, 建仓行即付; 没装的字段空 n = 0);
//   净 = 毛 − Fee::cost(该期流水, 口径段) (费率现乘, 唯一一式)
struct BookLines {
  LedgerLines ret;
  LedgerLines flow[rule::kFlowFields];
  void reset(int n, int periods, bool imp);
  void add(const Realize &z, int u, std::span<const BookRow> batch);
  rule::TurnFlow flow_at(int i, int p) const {
    rule::TurnFlow o;
    for (int f = 0; f < rule::kFlowFields; ++f)
      o[f] = flow[f].n ? flow[f].column(i)[p] : 0.0;
    return o;
  }
  double net(int i, int p, const rule::Fee &fee, rule::AmountId a) const { return ret.column(i)[p] - fee.cost(flow_at(i, p), a); }
  size_t bytes() const;
};

} // namespace factor::stat
