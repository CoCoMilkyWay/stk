// PriceLib — 个股类 —— 库段 (all.bar 日行 + 分钟根, 篮子同趟合成) / 补段 (基本面 → 新浪归档)
#include "market/quote/price/price_lib/Common.hpp"

#include "data/fund/Axis.hpp"
#include "data/fund/Scan.hpp"
#include "data/fund/Store.hpp"
#include "features/bar/minute/Bar1mDay.hpp"
#include "features/pool/Basket.hpp"
#include "features/pool/Select.hpp"
#include "features/store/Day.hpp"
#include "features/store/Lib.hpp"
#include "features/store/Reader.hpp"
#include "market/quote/price/BasketRow.hpp"
#include "market/quote/route/StockRoute.hpp"

namespace market::quote {

namespace {

// 篮子的源 = 个股类一日的件 (库段同趟, 内存里, keep; 与落盘后的 SegDay 同值: 分钟根 = 件里留的还原, 不逐块再解)
struct BuildDay {
  base::Ymd date;
  const DayBuild &b;
  size_t size() const { return b.keys.size(); }
  uint32_t id(size_t r) const { return b.keys[r]; }
  Leg leg(size_t r, Cell &c, Bars &, int, int) const {
    static const Bars kNone{};
    assert(b.keep);
    const DayRec &d = b.recs[r];
    c = cell(d.open, d.high, d.low, d.close, d.amount);
    return {d.ref, &c, b.at[r] >= 0 ? &b.full[static_cast<size_t>(b.at[r])] : &kNone};
  }
};

// 库段一趟的一件 (每线程一份, 逐日复用): 日根行 / 分钟的读 (+ 按组读的分钟根) + 个股一日的件 + 篮子合成件 (同趟时)
struct LibWork {
  LibWork(size_t A, size_t baskets) : lane(baskets) {
    row_bind(dc, A);
    minute_bind(mc, A);
    b.keep = baskets > 0;
  }
  features::store::Reader::DayColumns dc, mc;
  MinuteBlock mb;
  DayBuild b;
  rule::Members mem;
  Lane lane;
};

// 库段一块的件 (两批轮用: 上一批各块的收尾与本批各块的合成并行): 块首日 + 日根行 [块内日 + 1] (首项 = 块首日的前一日) + 篮子件 [块内日];
//   整块另有 段头 / 行表 / 带分钟根 [日][行] + 个股块的文件映像 (各日的日根 / 分钟根直接进格) 与其直写;
//   收尾分片落盘: 头片 [0, head) = 段头 + 行表 + 日根 (过链后) 连分钟根打头不足 4K 的, 其后分钟根每 kChunk 一片
struct LibBlock {
  size_t i0 = 0;
  std::vector<Row> rws = std::vector<Row>(kB + 1);
  std::vector<DayBuild> bb;
  SegHead h{};
  std::vector<RowAt> rs;
  std::vector<uint8_t> has;
  Aligned img;
  std::optional<SegDirect> out;
  size_t bytes() const { return seg_bytes(h); }
  size_t at_rec() const { return sizeof(SegHead) + rs.size() * sizeof(RowAt); }
  size_t at_min() const { return at_rec() + h.recs * sizeof(DayRec); }
  DayRec *recs() const { return reinterpret_cast<DayRec *>(img.data() + at_rec()); }
  Packed *mins() const { return reinterpret_cast<Packed *>(img.data() + at_min()); }
  size_t head() const { return SegDirect::span(at_min()); }
  size_t pieces() const { return (SegDirect::span(bytes()) - head() + SegDirect::kChunk - 1) / SegDirect::kChunk; } // 分钟根的片数
};

// 个股补段一日的件 (逐批复用): 源的读 (基本面段 = bar1m, 新浪段 = 归档的日根 / 分钟根 [全局 id]) + 一日的件
struct TailWork {
  features::bar::Bar1mDay bd;
  data::fund::Scratch xs;
  std::vector<Candle> spx;
  std::vector<Bars> sbars;
  DayBuild b;
};

} // namespace

bool PriceLib::lib_pass(const features::store::Lib &lib, const std::vector<base::Ymd> &dates, const features::pool::Picks *pk) {
  features::store::Reader rd(lib, &quit_);
  const data::fund::PoolAxis &ax = lib.axis;
  const size_t A = ax.size(), N = dates.size(), T = static_cast<size_t>(pool_.threads()), NB = pk ? rows(kBasket) : 0;
  assert(lib_days_ >= 1 && dates_.size() == lib_days_ && (!pk || bdays_ == lib_days_));
  std::vector<std::unique_ptr<LibWork>> works;
  for (size_t t = 0; t < T; ++t)
    works.push_back(std::make_unique<LibWork>(A, NB));
  std::vector<DayBuild> sb(T); // [批内日] 个股件 (单日段)
  for (DayBuild &b : sb)
    b.keep = pk != nullptr;
  // 一批的整块数 G: 核多于一块的日数时多块同批 (各日任务够分给全部线程); 两批的块件至多占此刻可用内存的一半 (映像按行表满估, 连篮子件)
  const size_t G = [&] {
    const base::MemUsage mu = base::mem_usage();
    const size_t est = kB * (A + NB) * (sizeof(DayRec) + sizeof(Packed));
    return std::clamp<size_t>((T + kB - 1) / kB, 1, std::max<size_t>(1, (mu.total_bytes - mu.used_bytes) / 4 / est));
  }();
  std::vector<LibBlock> blk(2 * G); // 两批轮用
  for (LibBlock &x : blk)
    x.bb.resize(pk ? kB : 0);
  std::vector<uint32_t> bkeys(NB); // 篮子块的行 = 全部篮子
  std::iota(bkeys.begin(), bkeys.end(), 0u);
  // 块 x 内第 k 日 (线程 t): 读分钟 → 个股件 b; 同趟 → 篮子件 x.bb[k]
  const auto day = [&](LibBlock &x, size_t k, int t, DayBuild &b) {
    LibWork &w = *works[static_cast<size_t>(t)];
    const base::Ymd d = dates[x.i0 + k];
    rd.read(d, w.mc);
    b.clear();
    b.put_stocks(LibDay{d, ax, x.rws[k], x.rws[k + 1], w.mc, w.mb});
    if (pk) {
      members(*pk, d, w.mem, true);
      w.lane.run(w.mem, BuildDay{d, b});
      x.bb[k].clear();
      x.bb[k].put_baskets(w.lane.day);
    }
    publish(pk ? 2 : 1);
  };
  const auto block_path = [&](Kind s, const LibBlock &x) { return disk::path(kBlockFile[s], at_day(lib_, dates[x.i0])); };
  // 整块 x 备件: 行表 = 库轴行 (全局 id 升序) 在块内有日根的日 (判据同 LibDay) ⇒ 各行的格先定, 映像定长;
  //   映像的各格恰由其日填一次 (合成时断言行表与当日的根相符), 尾补零到 4K
  const auto prepare = [&](LibBlock &x) {
    x.rs.clear();
    uint64_t R = 0;
    for (size_t a = 0; a < A; ++a) {
      uint64_t m = 0;
      for (size_t j = 0; j < kB; ++j)
        m |= uint64_t{traded_row(x.rws[j + 1], a)} << j;
      if (m)
        x.rs.push_back({ax.global(a), static_cast<uint32_t>(R), m, 0}), R += static_cast<uint64_t>(std::popcount(m));
    }
    x.h = {kSegMagic, 0, static_cast<uint32_t>(kB), static_cast<uint32_t>(x.rs.size()), R};
    x.has.assign(kB * x.rs.size(), 0);
    x.img.reserve(SegDirect::span(x.bytes()));
    std::memset(x.img.data() + x.bytes(), 0, SegDirect::span(x.bytes()) - x.bytes());
    x.out.emplace(block_path(kStock, x), x.bytes());
  };
  // 一批各块 xs 的收尾 (过链按块序, 各串成一件): 个股逐行过链 (行内即日序)、补分钟位图, 段头 + 行表进映像, 落头片
  const auto heads = [&](std::span<LibBlock> xs) {
    for (size_t d = 0; d < xs.size(); ++d) {
      LibBlock &x = xs[d];
      assert((sealed_[kStock] + d) * kB == x.i0);
      DayRec *rec = x.recs();
      for (size_t r = 0; r < x.rs.size(); ++r) {
        RowAt &y = x.rs[r];
        bits(y.day, [&](size_t i) {
          DayRec &e = rec[slot(y, i)];
          e.f = step(link_[kStock][y.key], e.ref, e.close, origin<kStock>());
          y.min |= uint64_t{x.has[i * x.rs.size() + r]} << i;
        });
      }
      std::memcpy(x.img.data(), &x.h, sizeof(x.h));
      std::memcpy(x.img.data() + sizeof(x.h), x.rs.data(), x.rs.size() * sizeof(RowAt));
      x.out->put(x.img.data(), 0, x.head());
    }
  };
  //   同趟 → 篮子件按日序过链, 直写成块
  const auto baskets = [&](std::span<LibBlock> xs) {
    for (size_t d = 0; d < xs.size(); ++d) {
      LibBlock &x = xs[d];
      assert(bdays_ + d * kB == x.i0 && (sealed_[kBasket] + d) * kB == x.i0);
      for (DayBuild &b : x.bb)
        chain<kBasket>(b, link_[kBasket]);
      write_seg(
          block_path(kBasket, x), table_, kB, bkeys, kShapeA, [&](size_t q, size_t i) { return x.bb[i].rec(static_cast<uint32_t>(q)); },
          [&](size_t q, size_t i) { return x.bb[i].min(static_cast<uint32_t>(q)); });
    }
  };
  //   分钟根第 c 片落盘 (映像在合成时已齐, 各片与上面两件并发)
  const auto piece = [&](LibBlock &x, size_t c) {
    const size_t off = x.head() + c * SegDirect::kChunk;
    x.out->put(x.img.data(), off, std::min(SegDirect::kChunk, SegDirect::span(x.bytes()) - off));
  };
  // 收尾件都落了: 换上两类的块, 推进日脊, 落头
  const auto adopt = [&](LibBlock &x) {
    x.out->done();
    store_->kind[kStock].push_back({x.i0, std::make_shared<const Seg>(block_path(kStock, x))});
    dates_.insert(dates_.end(), dates.begin() + static_cast<ptrdiff_t>(x.i0), dates.begin() + static_cast<ptrdiff_t>(x.i0 + kB));
    ++sealed_[kStock];
    if (pk) {
      store_->kind[kBasket].push_back({x.i0, std::make_shared<const Seg>(block_path(kBasket, x))});
      bdays_ += kB, ++sealed_[kBasket];
    }
    lib_days_ = dates_.size();
    save_head();
  };
  const auto stale = [&] {
    if (rd.stale()) // 库在重算: 下次从头核对
      head_ = {};
    return rd.stale();
  };
  // 一趟的一件: 本批第 b 块第 k 日 / 下一批各日的预读 / 上一批各块的过链 + 头片 / 上一批各块的篮子块 / 上一批第 b 块分钟根第 k 片
  struct Job {
    enum Kind : uint8_t { kDay,
                          kAhead,
                          kHeads,
                          kBaskets,
                          kPiece } kind;
    size_t b = 0, k = 0;
  };
  std::span<LibBlock> cur, done;         // 本批 / 上一批合成完、待收尾的各块 (随本批的合成一并收尾)
  size_t ahead0 = 0, ahead1 = 0;         // 预读的日 [ahead0, ahead1)
  features::store::DayFile::Scratch pre; // 预读件 (只用其目录)
  std::vector<Job> seq, pcs;             // 一趟的件序 / 待插的分钟根各片
  const auto exec = [&](const Job &jb, int t) {
    switch (jb.kind) {
    case Job::kAhead:
      for (size_t i = ahead0; i < ahead1; ++i)
        for (const features::store::Reader::DayColumns *c : {&works[static_cast<size_t>(t)]->dc, &works[static_cast<size_t>(t)]->mc})
          rd.prefetch(dates[i], *c, pre);
      return;
    case Job::kHeads:
      return heads(done);
    case Job::kBaskets:
      return baskets(done);
    case Job::kPiece:
      return piece(done[jb.b], jb.k);
    case Job::kDay:
      break;
    }
    // 个股件的行 = 行表里该日有根的行 (同序) → 日根 / 分钟根进格
    LibBlock &x = cur[jb.b];
    const size_t k = jb.k;
    DayBuild &b = works[static_cast<size_t>(t)]->b;
    day(x, k, t, b);
    DayRec *rec = x.recs();
    Packed *mn = x.mins();
    size_t r = 0;
    for (size_t q = 0; q < b.keys.size(); ++q, ++r) {
      while (r < x.rs.size() && !(x.rs[r].day >> k & 1))
        ++r;
      assert(r < x.rs.size() && x.rs[r].key == b.keys[q] && "库段整块: 当日的根与行表不符");
      const size_t s = slot(x.rs[r], k);
      const Slot *m = b.minute(q);
      std::copy_n(m ? m : void_slots(), kSlots, mn[s].s);
      rec[s] = b.recs[q], x.has[k * x.rs.size() + r] = m != nullptr;
    }
    assert(std::ranges::count_if(x.rs, [&](const RowAt &y) { return y.day >> k & 1; }) == static_cast<ptrdiff_t>(b.keys.size()) && "库段整块: 当日的根与行表不符");
  };
  // 上一批收尾的件: 排头 (过链 / 篮子块) 进 seq, 分钟根各片进 pcs
  const auto finishing = [&] {
    pcs.clear();
    if (done.empty())
      return;
    seq.push_back({Job::kHeads});
    if (pk)
      seq.push_back({Job::kBaskets});
    for (size_t d = 0; d < done.size(); ++d)
      for (size_t c = 0; c < done[d].pieces(); ++c)
        pcs.push_back({Job::kPiece, d, c});
  };
  const auto run = [&] { pool_.tasks(static_cast<int>(seq.size()), [&](int i, int t) { exec(seq[static_cast<size_t>(i)], t); }); };
  const auto flush = [&] { // 上一批单独收尾 (其后没有整块可并)
    seq.clear();
    finishing();
    seq.insert(seq.end(), pcs.begin(), pcs.end());
    run();
    for (LibBlock &x : done)
      adopt(x);
    done = {};
  };
  for (size_t i0 = lib_days_; i0 < N;) {
    if (quit_.load(std::memory_order_relaxed))
      return false;
    if (i0 % kB != 0 || N - i0 < kB) { // 块界前 / 不足一块: 单日段
      if (!done.empty())
        flush();
      const size_t n = std::min({T, N - i0, kB - i0 % kB});
      LibBlock &x = blk[0];
      x.i0 = i0;
      pool_.tasks(static_cast<int>(n + 1), [&](int k, int t) {
        read_row(rd, dates[i0 - 1 + static_cast<size_t>(k)], works[static_cast<size_t>(t)]->dc, x.rws[static_cast<size_t>(k)]);
      });
      if (stale())
        return false;
      pool_.tasks(static_cast<int>(n), [&](int k, int t) { day(x, static_cast<size_t>(k), t, sb[static_cast<size_t>(k)]); });
      if (stale())
        return false;
      for (size_t k = 0; k < n; ++k)
        commit<kStock>(dates[i0 + k], sb[k], link_[kStock]);
      for (size_t k = 0; pk && k < n; ++k)
        commit<kBasket>(dates[i0 + k], x.bb[k], link_[kBasket]);
      lib_days_ = dates_.size();
      seal<kStock>();
      if (pk)
        seal<kBasket>();
      save_head();
      i0 += n;
      continue;
    }
    // 整块一批 g 块 (直写成块, 不经单日段): 读各块的日根行 → 各块备件 → 各日并行合成, 上一批的收尾件同趟
    const size_t g = std::min(G, (N - i0) / kB), D = g * kB;
    cur = std::span<LibBlock>(blk.data() + (done.data() == blk.data() ? G : 0), g);
    for (size_t b = 0; b < g; ++b)
      cur[b].i0 = i0 + b * kB;
    pool_.tasks(static_cast<int>(g * (kB + 1)), [&](int kk, int t) {
      const size_t b = static_cast<size_t>(kk) / (kB + 1), k = static_cast<size_t>(kk) % (kB + 1);
      read_row(rd, dates[cur[b].i0 - 1 + k], works[static_cast<size_t>(t)]->dc, cur[b].rws[k]);
    });
    if (stale())
      return false;
    pool_.tasks(static_cast<int>(g), [&](int b, int) { prepare(cur[static_cast<size_t>(b)]); });
    // 件序: 排头 = 下一批各日的预读 (读盘与本批合成重叠) + 上一批收尾的排头;
    //   分钟根各片 (等盘) 匀插在各日之间 ⇒ 核少 / 盘慢时等盘的件不扎堆, 写盘与合成重叠
    ahead0 = i0 + D, ahead1 = std::min(N, i0 + 2 * D);
    seq.clear();
    seq.push_back({Job::kAhead});
    finishing();
    for (size_t i = 0, c = 0; i < D; ++i) {
      seq.push_back({Job::kDay, i / kB, i % kB});
      for (; c < pcs.size() && c * D < (i + 1) * pcs.size(); ++c)
        seq.push_back(pcs[c]);
    }
    run();
    for (LibBlock &x : done)
      adopt(x);
    if (stale())
      return false;
    done = cur;
    i0 += D;
  }
  if (!done.empty())
    flush();
  return true;
}

bool PriceLib::fill(const data::fund::Catalog &cat, const std::vector<base::Ymd> &tail, size_t F, size_t keep) {
  const size_t N = rows(kStock), T = tail.size(), L = lib_days_;
  assert(F <= T && keep <= T && dates_.size() == L + keep);
  std::vector<Link> z = link_[kStock];
  for (size_t i = L; i < L + keep; ++i) // 留着的日: 链照盘上的根重放
    rechain<kStock>(*store_, i, z);
  if (keep < T) {
    data::fund::Ids ids(data::fund::Ids::Cover::Part); // 资产轴前 N 条, 下标 = 全局 id
    for (size_t a = 0; a < N; ++a)
      ids.add(data::fund::asset_axis().code(a));
    // 基本面段要算的日的日根: bar1d 行 [日 − keep][全局 id] (无行 → 收 0)
    std::vector<Candle> price(F > keep ? (F - keep) * N : 0);
    if (F > keep) {
      data::fund::Scratch xs;
      const std::span<const base::Ymd> fs = std::span(tail).subspan(keep, F - keep);
      for (const data::fund::Shard &sh : cat.shards(kBar1d)) {
        if (sh.ym() < base::ym_of(fs.front()) || sh.ym() > base::ym_of(fs.back()))
          continue;
        each_daily(xs, sh, ids, [&](uint32_t a, const Candle &c) {
          if (const size_t k = base::index(fs, c.date); k < fs.size())
            price[k * N + a] = c;
        });
      }
    }
    const size_t W = std::min(static_cast<size_t>(pool_.threads()), T - keep);
    std::vector<std::unique_ptr<TailWork>> works;
    for (size_t j = 0; j < W; ++j)
      works.push_back(std::make_unique<TailWork>());
    // 每批 W 日: 并行读源合成 → 串行过链落盘
    for (size_t k0 = keep; k0 < T; k0 += W) {
      if (quit_.load(std::memory_order_relaxed))
        return false;
      const size_t n = std::min(W, T - k0);
      pool_.tasks(static_cast<int>(n), [&](int j, int) {
        const size_t k = k0 + static_cast<size_t>(j);
        TailWork &w = *works[static_cast<size_t>(j)];
        if (k < F) {
          w.bd.load(cat, ids, w.xs, tail[k]);
          w.b.put_stocks(FundDay{tail[k], std::span<const Candle>(price.data() + (k - keep) * N, N), w.bd});
        } else {
          archived_day(tail[k], N, w.spx, w.sbars);
          w.b.put_stocks(SinaDay{tail[k], w.spx, w.sbars});
        }
      });
      for (size_t j = 0; j < n; ++j) {
        commit<kStock>(tail[k0 + j], works[j]->b, z);
        publish(1);
      }
    }
    fund_days_ = F;
    save_head();
  }
  return true;
}

} // namespace market::quote
