//   【净值】统计协议表 2【净值】【记日】: 每批资金 1/h̄, 逐行账线 ⇄ 逐日净值;
//     实现行 = 平仓行 Hold::exit (收益, 钱按平仓日) | 建仓行 (成本, 即付). 日净值 LS / 账线 / 选池账 / 净值探针同一份.
//     一期只收一个交易日开的批 (开仓行恒有 平仓日 = 建仓日 + hold_days) ⇒ 按日切线程直落期线无竞争; 按日的线直接平移 (ls_days)
//   【期线】LedgerLines [线][期]; 一组账线 BookLines 逐批收 BookRow = 收益 + 流水, 净 = 毛 − Fee::cost
#pragma once

#include "lib/rule/Fee.hpp"
#include "lib/rule/Label.hpp"
#include <cassert>
#include <memory>
#include <vector>

namespace factor::stat {

// 每批资金 1/span, 流水记建仓行 u, 收益记平仓行 v。越过末行只记流水。
struct Realize {
  int u, v;
  double span;
  Realize(const rule::Hold &hd, int entry) : u(entry), v(hd.exit(entry)), span(hd.span()) {}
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
  void add(const Realize &at, int i, const BookRow &x) {
    assert(i >= 0 && i < ret.n && at.u >= 0 && at.u < ret.P);
    if (at.v < ret.P && x.ret != 0.0)
      ret.at(i)[at.v] += static_cast<float>(x.ret / at.span);
    const int nf = rule::flow_fields(flow[rule::kFlowImp].n != 0);
    for (int f = 0; f < nf; ++f)
      if (x.flow[f] != 0.0)
        flow[f].at(i)[at.u] += static_cast<float>(x.flow[f] / at.span);
  }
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
