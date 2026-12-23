#pragma once

#include "alpha/engine/factors/evaluate/Probe.hpp"
#include "alpha/engine/factors/load/Flow.hpp"
#include "alpha/engine/factors/load/Job.hpp"
#include "alpha/engine/factors/load/Load.hpp"
#include "lib/base/thread/Progress.hpp"
#include "lib/factor/stat/rank/Row.hpp"
#include "lib/factor/stat/reduce/Cpu.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace alpha::factors {

// 按原块保留含带 r16, 不拼接重叠区。一次文件作业内复用, 不持有 X / Y 或设备槽。
struct RankTapeP : ProbeBase {
  static constexpr uint8_t need(bool) { return kNeedRx; }
  bool record = false;
  std::vector<std::vector<uint16_t>> blocks;
  void close(const Ctx &c, const RootView &v) {
    if (record) {
      assert(blocks.size() == c.b.k && v.rx);
      blocks.emplace_back(v.rx, v.rx + c.b.s.n());
    }
  }
};

// 固定式在定向前收两侧的 alpha 分布。分布只看有秩格, 与分组无关。
struct ReverseAlphaP : AlphaP {
  void close(const Ctx &c, const RootView &v) {
    Ctx rev = c;
    rev.m.d = factor::stat::kRev;
    AlphaP::close(rev, v);
  }
};
using SignalProbes = Probes<HoldP, CoverP, AlphaP, ReverseAlphaP, IcPdfP, RankTapeP>;
using RecordedProbes = EvalProbes<RankTapeP>;

// 预算同时容纳留秩、逐日结果、回放暂存和最宽块的标签。装不下就走森林逐趟求值。
inline bool reserve_tape(Job &j, size_t roots, bool fixed = false) {
  assert(roots && (!fixed || roots == 1));
  const int H = j.hd().n;
  const size_t directed = fixed ? std::min(2, H) : roots;
  const double tape = static_cast<double>(j.P.cells) * sizeof(uint16_t) * roots;
  const double daily = (HoldP::bytes(H) + TurnP::bytes(H)).at(dom_shape(j.dm, j.seg())) * directed * (fixed ? 2 : 1);
  const double labels = 2 + 7 * H + sizeof(uint16_t) * rule::kAmtCount * rule::kSideCount;
  const Bytes scratch{.cell = static_cast<double>(sizeof(uint16_t) * (fixed ? 2 : 1)),
                      .row = static_cast<double>(sizeof(int) + directed * H * sizeof(float))};
  double work = 0.0, block = 0.0;
  for (const Chunk &k : j.P.chunks) {
    const Span s{k.days() * j.seg(), k.width(j.A()), factor::geo_of(j.seg())};
    work = std::max(work, scratch.at(s));
    block = std::max(block, labels * s.n() + 2 * sizeof(float) * H * s.T);
  }
  block = std::max(block + work, j.P.peak_bytes);
  if (tape + daily + block > j.P.host)
    return false;
  j.P.peak_work = std::max(j.P.peak_work, work);
  j.P.fixed += tape + daily;
  j.P.host -= tape + daily;
  return true;
}

struct ReplayRoot {
  std::string expr;
  const RankTapeP &tape;
  const HoldP &base;
  const IcPdfP &ic;
  const CoverP &cover;
  const AlphaP &alpha;
  factor::stat::Mode mode;
  bool flip;
  double ms;
  RunProbes out;
};

// 正向直接取 Search 的日和与 rIC, 反向必须在 r16 上翻转后精确分组。
// 择时只排各档调仓行的秩序, 持仓、换手和冲击仍由完整账核按原块顺序推进。
struct ReplayPass {
  bool peak;
  std::vector<ReplayRoot> roots;
  factor::stat::cpu::Workspace work;
  factor::stat::RankOrder order;
  std::vector<uint16_t> reversed;

  Rc init(Lease &, const Job &j) {
    for (ReplayRoot &r : roots) {
      assert(r.tape.blocks.size() == j.P.chunks.size());
      r.out.init(j);
      r.out.at<CoverP>() = r.cover;
      r.out.at<AlphaP>().d.pdf = r.alpha.d.pdf;
      if (!peak && !r.flip)
        r.out.at<HoldP>().days = r.base.days;
    }
    return Rc::Ok;
  }
  Rc block(Lease &F, const Block &b) {
    namespace st = factor::stat;
    const Span &s = b.s;
    const st::Labels lab = labels_of(b.y);
    F.progress.begin(base::Phase::Running, roots.size());
    for (ReplayRoot &r : roots) {
      if (F.cancel.load(std::memory_order_relaxed))
        return Rc::Cancel;
      const Ctx c{F.S.ex, b, lab, work, r.mode};
      const auto &src = r.tape.blocks[b.k];
      assert(src.size() == s.n());
      const uint16_t *rx = src.data();
      {
        const Measure elapsed{b.ms.eval.rank};
        if (r.flip) {
          reversed.resize(s.n());
          rx = reversed.data();
        }
        order.reset(s, rx, {});
        std::vector<uint8_t> selected(static_cast<size_t>(s.g.S));
        for (int hi = 0; hi < lab.hd.n; ++hi) {
          const int row = c.hd(hi).row;
          if (row < 0) {
            std::ranges::fill(selected, 1);
            break;
          }
          selected[row] = 1;
        }
        c.ex.rows(s.T, [&](int lo, int hi, int) {
          for (int t = lo; t < hi; ++t) {
            if (!selected[t % s.g.S])
              continue;
            const size_t start = static_cast<size_t>(t) * s.A;
            if (r.flip)
              for (int a = 0; a < s.A; ++a)
                reversed[start + a] = st::oriented(src[start + a], st::kRev);
            order.count[t] = st::cpu::order_row(rx + start, s.A, order.dest(t));
          }
        });
      }
      const RootView v{.rx = rx, .order = &order};
      if (peak || r.flip) {
        const Measure elapsed{b.ms.eval.stat};
        const auto out = r.out.open(c);
        const size_t d = static_cast<size_t>(b.u_lo() / s.g.S);
        st::cpu::replay(c.ex, s, lab, c.m, rx, r.base.days.data() + d, out, work);
        r.out.at<IcPdfP>().close(c, v);
      }
      r.out.at<TurnP>().close(c, v);
      r.out.at<BufGridP>().close(c, v);
      F.progress.publish(1);
    }
    return Rc::Ok;
  }
  void finish(const Job &j) {
    order = {};
    std::vector<uint16_t>().swap(reversed);
    for (ReplayRoot &r : roots) {
      r.out.finish(j);
      if (!peak && !r.flip) {
        auto &ic = r.out.at<IcPdfP>();
        ic.tod = r.ic.tod;
        for (int hi = 0; hi < j.hd().n; ++hi)
          ic.pdf[hi] = r.ic.pdf[hi];
      }
    }
  }
};

} // namespace alpha::factors
