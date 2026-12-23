#include "data/tape.hpp"
#include "signal/flow.hpp"
#include "features/lob/book/LimitOrderBook.hpp"
#include "data/daily.hpp"
#include <algorithm>
#include <atomic>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <unordered_map>
#include <vector>
#include <zstd.h>

using namespace data::orders;

struct Member {
  float cap, pre, shares, lower, upper;
  uint32_t id;
  rule::Exch exch;
};
std::vector<Member> select_pool(const Schema &schema, const fs::path &path) {
  Daily col(schema,path);
  auto close = col("close_day"), ab = col("ab_shares"), total = col("total_shares"), pre = col("pre_close");
  auto board = col("board"), st = col("st_level"), warn = col("flt_warn"), suspended = col("flt_susp");
  auto age = col("list_age"), delist = col("delist_age"), ind = col("ind_l1");
  auto lower = col("lim_dn"), upper = col("lim_up");
  std::vector<Member> pool;
  for (size_t i = 0; i < close.size(); ++i) {
    if (!(board[i] >= 1 && board[i] <= 4 && st[i] == 0 && age[i] >= 0 && ind[i] >= 1 && ind[i] <= 31 && close[i] > 0 &&
          ab[i] > 0 && total[i] > 0) ||
        delist[i] >= 0 || suspended[i] > .5 || warn[i] > .5)
      continue;
    pool.push_back({close[i] * ab[i], pre[i], total[i] * 1e8f, lower[i], upper[i], schema.ids[i],
                    schema.codes[i].ends_with(".SH") ? rule::kExchSh : rule::kExchSz});
  }
  assert(pool.size() >= N);
  std::partial_sort(pool.begin(), pool.begin() + N, pool.end(),
                    [](auto &a, auto &b) { return a.cap == b.cap ? a.id < b.id : a.cap < b.cap; });
  pool.resize(N);
  return pool;
}

struct Ref {
  uint64_t offset;
  uint32_t id, bytes;
  FrameHead head;
};
static_assert(sizeof(Ref) == 24);

struct Worker {
  features::lob::LimitOrderBook book{65536};
  features::lob::TickData sink{};
  std::vector<char> compressed;
  std::vector<Order> orders;
  ZSTD_DCtx *ctx = ZSTD_createDCtx();
  ~Worker() { ZSTD_freeDCtx(ctx); }

  void replay(std::ifstream &file, Ref ref, const Member &a, Stock &s, flow::Day *flowDay) {
    compressed.resize(ref.bytes);
    orders.resize(ref.head.count);
    read_at(file, ref.offset, compressed.data(), ref.bytes);
    size_t size = orders.size() * sizeof(Order);
    size_t got = ZSTD_decompressDCtx(ctx, orders.data(), size, compressed.data(), ref.bytes);
    assert(got == size);
    book.bind(&sink, a.id, a.exch);
    book.begin_frame({orders.data(), ref.head});
    size_t k = 0;
    float last = 0;
    flow::Bid priorBook;
    flow::Bucket priorFlow;
    for (int m = 0; m < M; ++m) {
      auto &x = s.bars[m];
      int end = clock_min(m) * 60;
      if (m == 0 || m == 120) {
        priorBook = {};
        priorFlow = {};
      }
      for (int slot = flowDay ? 0 : 11; slot < 12; ++slot) {
        flow::Bucket bucket;
        while (k < orders.size() && tick_clock(orders[k].tick) < end - 55 + slot * 5) {
          const auto &o = orders[k++];
          book.process(o);
          bool bid = o.order_dir == kBid;
          float price = o.price * .01f;
          bool continuous = tick_clock(o.tick) >= end - 60;
          if (o.order_type == kTaker && price > 0) {
            last = price;
            if (continuous)
              (bid ? x.buy : x.sell) += price * o.volume;
            else if (m == 0)
              s.auction += price * o.volume;
            if (flowDay && continuous && !bid) {
              double amount = double(price) * o.volume;
              bucket.sell += amount;
              bucket.prints++;
              bucket.largest = std::max(bucket.largest, amount);
              if (price < priorBook.bottom - .001)
                bucket.below += amount;
            }
          } else if (continuous && o.order_type == kMaker) {
            (bid ? x.addB : x.addA) += price * o.volume;
            if (flowDay && bid && priorBook.contains(price))
              bucket.add += double(price) * o.volume;
          } else if (continuous && o.order_type == kCancel) {
            (bid ? x.pullB : x.pullA) += sink.lob.ord_price[o.order_dir] * o.volume;
            double canceled = sink.lob.ord_price[o.order_dir];
            if (flowDay && bid && priorBook.contains(canceled))
              bucket.pull += canceled * o.volume;
          }
        }
        flow::Bid current;
        int n[2]{};
        float best[2]{};
        book.walk_sides([&](int side, float p, int q) {
          if (slot != 11 && side)
            return false;
          // Exclude out-of-band placeholder orders even on a locked book.
          if (p < a.lower * .999f || p > a.upper * 1.001f)
            return true;
          if (!side && flowDay)
            current.add(p, double(p) * q);
          if (slot == 11 && !n[side]) {
            best[side] = p;
            (side ? x.ask1 : x.bid1) = p * q;
          }
          if (slot == 11) {
            (side ? x.ask : x.bid) += p * q;
            (side ? x.askQty : x.bidQty) += q;
          }
          return ++n[side] < 5;
        });
        if (flowDay) {
          if (slot || (m != 0 && m != 120))
            flowDay->row[m].update(priorBook, current, bucket, priorFlow, slot);
          priorBook = current;
          priorFlow = bucket;
        }
        if (slot != 11)
          continue;
        x.last = last;
        x.mark = last > 0 ? last : a.pre;
        if (best[0] > 0 && best[1] > best[0]) {
          x.mark = (best[0] + best[1]) * .5f;
          x.spread = (best[1] - best[0]) / x.mark * 1e4f;
        }
      }
    }
    book.unbind();
  }
};

fs::path dated(fs::path root, int date) {
  std::string d = std::to_string(date);
  return root / d.substr(0, 4) / d.substr(4, 2);
}

void extract(Worker &worker, const Schema &schema, int i, const fs::path &bar, const fs::path &root, bool flows) {
  int date = schema.days[i], prev = schema.days[i - 1];
  auto day = dated(bar, prev) / std::to_string(prev).substr(6) / "features_L_1day.bin";
  auto path = dated(root, date) / (std::to_string(date) + ".bin");
  Stamp stamp{date, prev, fs::last_write_time(path).time_since_epoch().count(),
              fs::last_write_time(day).time_since_epoch().count(), schema.axis};
  auto dst = flows ? flow::path(date) : cache(date);
  if (fs::exists(dst) && fs::file_size(dst) == (flows ? sizeof(flow::Day) : sizeof(Tape))) {
    std::ifstream in(dst, std::ios::binary);
    Stamp old;
    read_at(in, 0, &old, sizeof old);
    if (old == stamp)
      return;
  }
  auto pool = select_pool(schema, day);
  std::ifstream file(path, std::ios::binary);
  uint32_t header[3];
  read_at(file, 0, header, sizeof header);
  assert(header[0] == 0x544F324C && header[1] == 88 && header[2] < 20000);
  std::vector<Ref> refs(header[2]);
  auto dir = fs::file_size(path) - sizeof(Ref) * refs.size();
  read_at(file, dir, refs.data(), sizeof(Ref) * refs.size());
  assert(std::ranges::is_sorted(refs, {}, &Ref::id));
  auto tape = std::make_unique<Tape>();
  tape->stamp = stamp;
  auto detail = flows ? std::make_unique<flow::Day>() : nullptr;
  if (flows)
    detail->stamp = stamp;
  int frames = 0, quoted = 0;
  for (int j = 0; j < N; ++j) {
    const auto &a = pool[j];
    auto &s = tape->stocks[j];
    assert(a.pre > 0 && a.shares > 0);
    s.id = a.id;
    s.pre = a.pre;
    s.shares = a.shares;
    auto r = std::ranges::lower_bound(refs, a.id, {}, &Ref::id);
    if (r == refs.end() || r->id != a.id || !r->bytes) {
      for (auto &x : s.bars)
        x.mark = a.pre;
      continue;
    }
    assert(r->head.count && r->offset + r->bytes <= dir);
    worker.replay(file, *r, a, s, detail.get());
    ++frames;
    for (auto &x : s.bars)
      quoted += x.quoted();
  }
  auto tmp = dst.string() + ".tmp";
  std::ofstream out(tmp, std::ios::binary);
  if (flows) {
    auto saved = std::make_unique<Tape>();
    std::ifstream input(cache(date), std::ios::binary);
    read_at(input, 0, saved.get(), sizeof(Tape));
    assert(saved->stamp == stamp && saved->stocks.size() == tape->stocks.size());
    for (int j = 0; j < N; ++j) {
      assert(saved->stocks[j].id == tape->stocks[j].id);
      for (int m = 0; m < M; ++m) {
        auto &a = saved->stocks[j].bars[m], &b = tape->stocks[j].bars[m];
        assert(a.bid == b.bid && a.sell == b.sell && a.mark == b.mark);
      }
    }
    out.write(reinterpret_cast<const char *>(detail.get()), sizeof(flow::Day));
  } else
    out.write(reinterpret_cast<const char *>(tape.get()), sizeof(Tape));
  out.close();
  assert(out.good());
  fs::rename(tmp, dst);
  std::printf("%d frames=%d quoted=%.2f%% cap=%.2f..%.2f\n", date, frames, quoted * 100. / (N * M), pool.front().cap,
              pool.back().cap);
}

int main(int argc, char **argv) {
  assert((argc == 6 || (argc == 7 && std::string_view(argv[6]) == "flow")) &&
         "extract ORDERS ALL_BAR ASSET_AXIS FIRST LAST [flow]");
  fs::path root = argv[1], bar = argv[2];
  Schema schema(bar, argv[3]);
  int first = std::stoi(argv[4]), last = std::stoi(argv[5]);
  int lo = std::ranges::lower_bound(schema.days, first) - schema.days.begin();
  int hi = std::ranges::upper_bound(schema.days, last) - schema.days.begin();
  assert(lo > 0 && lo < hi);
  fs::create_directories("cache");
  if (argc == 7)
    fs::create_directories("cache/flow");
  std::atomic<int> done{};
  auto start = std::chrono::steady_clock::now();
#pragma omp parallel
  {
    auto worker = std::make_unique<Worker>();
#pragma omp for schedule(dynamic)
    for (int i = lo; i < hi; ++i) {
      extract(*worker, schema, i, bar, root, argc == 7);
      int n = ++done;
      if (n % 50 == 0 || n == hi - lo)
        std::fprintf(stderr, "%d/%d %.1fs\n", n, hi - lo,
                     std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count());
    }
  }
}
