// 篮子合成核 Fold (历史逐日 / 当日增量同一份): 成员表 (lib/rule/Members.hpp) 带日内路径的合 (收盘一格即 Members::scatter 的 收 / 基准)
//   比 = Σ w · 价 / 基准 / Σ w (前日 = 1); 开 / 高 / 低 / 收各自如此
//   (高 / 低 = 成员高低的加权, 是真实路径的外包); 额 = 成员之和.
//   点位 = 比接到前日点位上 (rebase); 日间接续只此一步 ⇒ 各日的合成互不相干.
//   净流入 (只合成分钟的日) = 成员各自分钟涨跌法之和 (Bars.hpp; 不加权); 逐根记 (Bars::net), 日摘要随日根 (Candle::flow).
//   基准 = 成员当日前收 (历史 = D−1 行 pre_close, 当日 = 新浪昨收; 同一个交易所前收), 无基准的成员不计;
//   当日无成交的成员比 1; 分钟缺根沿用其上根收盘, 首根前 = 基准; 成员的缺口带估值 (Bars::guess) 按估价计 (不计额 / 净流入),
//     计入的成员有一只在某根是估值 → 篮子该根是估值; 有一只是无估值的缺口 → 篮子该根是无估值的缺口.
//   竞价的日 (Day::call, 无额) 的成员照计; 有日根的成员都无额 → 篮子也是竞价的日.
//   逐资产一遍 (资产主序): 一只的分钟根只读一次, 比 × 权散进所属各篮子.
//   整表并行: 篮子按权数切段, 各线程扫全部成员、只累加本段的篮子 ⇒ 各篮子的累加序同逐只 (篮子段的累加格常驻本核缓存).
//   历史一日 (day): 槽按块合, 块宽使全部篮子该块的累加格合计 ≈ kCache (常驻本核缓存), 每块扫一遍成员 (各只的接续同冻结线, 逐块推进);
//     逐格的累加序同逐只一遍.
// 当日增量 (逐成员冻结线): 各量对资产线性可加 ⇒ 每只各有冻结线 Carry::at, 其前的槽已并入冻结累加 (跨轮保留);
//   每轮各只只合日根与 [at, slots) 的槽: [at, freeze) 并入冻结累加 (本只冻结线推进到 freeze), [freeze, slots) 与日根进活跃累加 (每轮清零).
//   冻结线由调用方逐只给 (该只之后不会再改写的槽), 不随别只的待补而退 ⇒ 每轮的活只是各只末几槽.
#pragma once

#include "lib/base/thread/Exec.hpp"
#include "lib/rule/Members.hpp"
#include "market/quote/base/Bars.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <span>
#include <vector>

namespace market::quote {

// 合成的一日 (前日 = 1, candle.date ≠ 0) 接到前日点位 level 上: 各根价 × level, ref = level
void rebase(Day &y, double level);

// 一只一日 (合成的输入), 各源各自填
struct Leg {
  float base = 0;             // 基准 (当日前收); 0 = 不计
  const Cell *day = nullptr;  // 日根; nullptr = 当日无成交
  MinuteView bars;            // 历史读紧凑根, 当日读发布的根
};

class Fold {
public:
  // 一只的冻结段: 槽 [0, at) 已并入冻结累加; 其后接着合所需的接续
  struct Carry {
    float base = 0;          // 冻结段所用的基准 (0 = 该只不计)
    int at = 0;              // 冻结线
    int dir = 0;             // 冻结段末个有成交根的涨跌方向
    double c = 1, price = 0; // 冻结段末根的比 (之前无根 = 1) / 末根收盘 (之前无根 = 基准)
  };

  explicit Fold(size_t baskets);

  // 新一轮: slots = 合成前几槽的分钟 (0 = 只合日根); 活跃累加清零, 冻结累加保留
  void open(int slots);
  // 冻结累加清零 (各只的 Carry 须一并回 {})
  void reset();
  // 历史一日: legs 与成员表同行, 逐块读各行的分钟根
  void day(const rule::Members &m, std::span<const Leg> legs, base::Ymd d, std::span<Day> out);
  // 当日整表并行: 同一份交接内, 各行按所属篮子分段; 首键所在段写该行的接续
  template <class LegOf, class FreezeOf>
  void add(base::exec::ForkJoin &ex, const rule::Members &m, LegOf &&leg, FreezeOf &&freeze, std::span<const Carry> was, std::span<Carry> now);
  // 交易日 d 的各篮子: 无成员 / 无成交的 out[b].candle.date = 0; bars.net = 各根净流入 (只合日根 = 0)
  void finish(base::Ymd d, std::span<Day> out);

private:
  // 一格 = 开 高 低 收 (比 × 权) / 额 / 净流入 / 无估值的缺口成员数 / 估值成员数; 格 0 = 日根 (第 6 量 = 有日根的成员数), 格 1 + s = 槽 s
  static constexpr size_t kQ = 8, kCells = 1 + kSlots;
  static constexpr size_t kCache = size_t{256} << 10; // day 一块的累加格 [字节]
  // 一只按 ws 散进篮子: [k.at, freeze) 进冻结, 日根与 [freeze, slots_) 进活跃; k 推进到 freeze
  void scatter(const Leg &g, std::span<const rule::Members::Weight> ws, bool daily, int freeze, Carry &k, int &end, int &fend);
  int slots_ = 0;
  int touch_ = 0;             // 本轮活跃累加写过的槽 [touch_, slots_) (+ 日根): 下次 open 只清它们
  int end_ = -1, fend_ = -1;  // 有根的末槽: 全部 / 冻结累加
  std::vector<double> sw_;    // [篮子] Σ w (本轮)
  std::vector<double> froze_; // [篮子][kCells][kQ] 冻结累加
  std::vector<double> live_;  // [篮子][kCells][kQ] 活跃累加
  std::vector<Carry> carry_;  // 历史: [成员表行] 逐块的接续
  std::vector<uint32_t> cut_; // 当日: 各线程的篮子分界
  void split(const rule::Members &m, size_t threads);
};

template <class LegOf, class FreezeOf>
void Fold::add(base::exec::ForkJoin &ex, const rule::Members &m, LegOf &&leg, FreezeOf &&freeze, std::span<const Carry> was, std::span<Carry> now) {
  assert(was.size() == m.size() && now.size() == m.size());
  const size_t T = static_cast<size_t>(ex.threads());
  if (cut_.empty())
    split(m, T);
  assert(cut_.size() == T + 1);
  std::vector<int> end(T, end_), fend(T, fend_), touch(T, touch_);
  ex.tasks(static_cast<int>(T), [&](int ti, int) {
    const size_t t = static_cast<size_t>(ti);
    for (size_t k = 0; k < m.size(); ++k) {
      const std::span<const rule::Members::Weight> ws = m.of(k);
      const auto lo = std::ranges::lower_bound(ws, cut_[t], {}, &rule::Members::Weight::key);
      const auto hi = std::ranges::lower_bound(lo, ws.end(), cut_[t + 1], {}, &rule::Members::Weight::key);
      if (lo == hi)
        continue;
      const Leg g = leg(k);
      const int fz = freeze(k);
      Carry c = was[k];
      if (g.base > 0) {
        touch[t] = std::min(touch[t], fz);
        scatter(g, {lo, hi}, true, fz, c, end[t], fend[t]);
      } else
        c = {};
      if (lo == ws.begin())
        now[k] = c;
    }
  });
  end_ = *std::ranges::max_element(end), fend_ = *std::ranges::max_element(fend), touch_ = *std::ranges::min_element(touch);
}

// 当日合成的交接 (篮子一侧; ⇄ 外盘 ForeignHandoff, Foreign.hpp): 末个历史日之后那个交易日的成员表 (全局 id) + 各篮子末日点位
//   PriceLib 定下即交 StockRoute::bind, 当日一路按它增量合成
struct BasketHandoff {
  rule::Members mem;
  std::vector<double> level; // [篮子]
};

} // namespace market::quote
