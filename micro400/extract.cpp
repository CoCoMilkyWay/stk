#include "tape.hpp"
#include "features/lob/book/LimitOrderBook.hpp"
#include "features/store/SparseCodec.hpp"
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

// The manifests contain flat arrays of ASCII codes, column names and dates.
std::string text(const fs::path &path) {
  std::ifstream in(path);
  assert(in.good());
  return {std::istreambuf_iterator<char>(in), {}};
}
std::string field(const std::string &s, const std::string &key) {
  auto i = s.find("\"" + key + "\"");
  assert(i != s.npos);
  auto p = s.find(':', i);
  assert(p != s.npos);
  return s.substr(p + 1);
}
template<class T>
std::vector<T> array(const std::string &s, const std::string &key) {
  std::istringstream in(field(s, key));
  char c;
  in >> c;
  assert(c == '[');
  std::vector<T> out;
  do {
    T v;
    if constexpr (std::is_same_v<T, std::string>) in >> std::quoted(v);
    else in >> v;
    in >> c;
    assert(in.good() && (c == ',' || c == ']'));
    out.push_back(v);
  } while (c == ',');
  return out;
}

uint64_t chain(const std::vector<std::string> &codes) {
  uint64_t h = 1469598103934665603ULL;
  for (const auto &code : codes)
    for (size_t i = 0; i <= code.size(); ++i)
      h = (h ^ code[i]) * 0x100000001b3ULL;
  return h;
}

struct Schema {
  std::vector<int> days;
  std::vector<std::string> codes, cols;
  std::vector<uint32_t> ids;
  uint64_t axis, fingerprint;
  Schema(const fs::path &bar, const fs::path &axis_file) {
    auto lib = text(bar / "lib.json"), registry = text(axis_file);
    auto daily = field(lib, "L_1day");
    days = array<int>(lib, "dates");
    codes = array<std::string>(lib, "codes");
    cols = array<std::string>(daily, "cols");
    axis = chain(codes);
    fingerprint = std::stoull(field(daily, "fingerprint"));
    auto assets = array<std::string>(registry, "assets");
    assert(chain(assets) == std::stoull(field(registry, "hash")));
    std::unordered_map<std::string, uint32_t> map;
    for (size_t i = 0; i < assets.size(); ++i) map.emplace(assets[i], i);
    for (auto &code : codes) {
      assert(map.contains(code));
      ids.push_back(map.at(code));
    }
    assert(std::ranges::is_sorted(ids) && std::ranges::is_sorted(days));
  }
};

struct Daily {
  uint64_t magic, rows, cols, width, axis, fingerprint;
};
struct Span {
  uint64_t offset;
  uint32_t bytes, delta;
};
struct Member {
  float cap, pre, shares, lower, upper;
  uint32_t id;
  rule::Exch exch;
};
std::vector<Member> select_pool(const Schema &schema, const fs::path &path) {
  std::ifstream file(path, std::ios::binary);
  Daily h;
  read_at(file, 0, &h, sizeof h);
  assert(h.magic == 0x325941445446 && h.rows == 2 && h.cols == schema.cols.size());
  assert(h.width == schema.codes.size() && h.axis == schema.axis && h.fingerprint == schema.fingerprint);
  std::vector<Span> dir(h.cols);
  read_at(file, sizeof h, dir.data(), h.cols * sizeof(Span));
  std::vector<uint16_t> raw(h.width * h.rows);
  std::vector<uint64_t> buf((features::store::SparseCodec::bound(raw.size()) + 7) / 8);
  auto col = [&](const char *name) {
    auto it = std::ranges::find(schema.cols, name);
    assert(it != schema.cols.end());
    auto s = dir[it - schema.cols.begin()];
    assert(s.bytes <= buf.size() * 8);
    read_at(file, s.offset, buf.data(), s.bytes);
    features::store::SparseCodec::decode(buf.data(), s.bytes, raw.data(), h.rows, h.width, s.delta);
    std::vector<float> out(h.width);
    for (size_t i = 0; i < h.width; ++i) out[i] = std::bit_cast<_Float16>(raw[i]);
    return out;
  };
  auto close = col("close_day"), ab = col("ab_shares"), total = col("total_shares"), pre = col("pre_close");
  auto board = col("board"), st = col("st_level"), warn = col("flt_warn"), suspended = col("flt_susp");
  auto age = col("list_age"), delist = col("delist_age"), ind = col("ind_l1");
  auto lower = col("lim_dn"), upper = col("lim_up");
  std::vector<Member> pool;
  for (size_t i = 0; i < h.width; ++i) {
    if (!(board[i] >= 1 && board[i] <= 4 && st[i] == 0 && age[i] >= 0 && ind[i] >= 1 && ind[i] <= 31 &&
          close[i] > 0 && ab[i] > 0 && total[i] > 0) || delist[i] >= 0 || suspended[i] > .5 || warn[i] > .5) continue;
    pool.push_back({close[i] * ab[i], pre[i], total[i] * 1e8f, lower[i], upper[i], schema.ids[i],
                    schema.codes[i].ends_with(".SH") ? rule::kExchSh : rule::kExchSz});
  }
  assert(pool.size() >= N);
  std::partial_sort(pool.begin(), pool.begin() + N, pool.end(), [](auto &a, auto &b) {
    return a.cap == b.cap ? a.id < b.id : a.cap < b.cap;
  });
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

  void replay(std::ifstream &file, Ref ref, const Member &a, Stock &s) {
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
    for (int m = 0; m < M; ++m) {
      auto &x = s.bars[m];
      int end = clock_min(m) * 60;
      while (k < orders.size() && tick_clock(orders[k].tick) < end) {
        const auto &o = orders[k++];
        book.process(o);
        bool bid = o.order_dir == kBid;
        float price = o.price * .01f;
        bool continuous = tick_clock(o.tick) >= end - 60;
        if (o.order_type == kTaker && price > 0) {
          last = price;
          if (continuous) (bid ? x.buy : x.sell) += price * o.volume;
          else if (m == 0) s.auction += price * o.volume;
        } else if (continuous && o.order_type == kMaker) {
          (bid ? x.addB : x.addA) += price * o.volume;
        } else if (continuous && o.order_type == kCancel) {
          (bid ? x.pullB : x.pullA) += sink.lob.ord_price[o.order_dir] * o.volume;
        }
      }
      int n[2]{};
      float best[2]{};
      book.walk_sides([&](int side, float p, int q) {
        // Exclude out-of-band placeholder orders even on a locked book.
        if (p < a.lower * .999f || p > a.upper * 1.001f) return true;
        if (!n[side]) {
          best[side] = p;
          (side ? x.ask1 : x.bid1) = p * q;
        }
        (side ? x.ask : x.bid) += p * q;
        (side ? x.askQty : x.bidQty) += q;
        return ++n[side] < 5;
      });
      x.last = last;
      x.mark = last > 0 ? last : a.pre;
      if (best[0] > 0 && best[1] > best[0]) {
        x.mark = (best[0] + best[1]) * .5f;
        x.spread = (best[1] - best[0]) / x.mark * 1e4f;
      }
    }
    book.unbind();
  }
};

fs::path dated(fs::path root, int date) {
  std::string d = std::to_string(date);
  return root / d.substr(0,4) / d.substr(4,2);
}

void extract(Worker &worker, const Schema &schema, int i, const fs::path &bar, const fs::path &root) {
  int date = schema.days[i], prev = schema.days[i-1];
  auto day = dated(bar, prev) / std::to_string(prev).substr(6) / "features_L_1day.bin";
  auto path = dated(root, date) / (std::to_string(date) + ".bin");
  Stamp stamp{date, prev, fs::last_write_time(path).time_since_epoch().count(),
              fs::last_write_time(day).time_since_epoch().count(), schema.axis};
  auto dst = cache(date);
  if (fs::exists(dst) && fs::file_size(dst) == sizeof(Tape)) {
    std::ifstream in(dst, std::ios::binary);
    Stamp old;
    read_at(in, 0, &old, sizeof old);
    if (old == stamp) return;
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
      for (auto &x : s.bars) x.mark = a.pre;
      continue;
    }
    assert(r->head.count && r->offset + r->bytes <= dir);
    worker.replay(file, *r, a, s);
    ++frames;
    for (auto &x : s.bars) quoted += x.quoted();
  }
  auto tmp = dst.string() + ".tmp";
  std::ofstream out(tmp, std::ios::binary);
  out.write(reinterpret_cast<const char *>(tape.get()), sizeof(Tape));
  out.close();
  assert(out.good());
  fs::rename(tmp, dst);
  std::printf("%d frames=%d quoted=%.2f%% cap=%.2f..%.2f\n", date, frames, quoted*100./(N*M), pool.front().cap, pool.back().cap);
}

int main(int argc, char **argv) {
  assert(argc == 6 && "extract ORDERS ALL_BAR ASSET_AXIS FIRST LAST");
  fs::path root = argv[1], bar = argv[2];
  Schema schema(bar, argv[3]);
  int first = std::stoi(argv[4]), last = std::stoi(argv[5]);
  int lo = std::ranges::lower_bound(schema.days, first) - schema.days.begin();
  int hi = std::ranges::upper_bound(schema.days, last) - schema.days.begin();
  assert(lo > 0 && lo < hi);
  fs::create_directories("cache");
  std::atomic<int> done{};
  auto start = std::chrono::steady_clock::now();
  #pragma omp parallel
  {
    auto worker = std::make_unique<Worker>();
    #pragma omp for schedule(dynamic)
    for (int i = lo; i < hi; ++i) {
      extract(*worker, schema, i, bar, root);
      int n = ++done;
      if (n % 50 == 0 || n == hi-lo)
        std::fprintf(stderr, "%d/%d %.1fs\n", n, hi-lo, std::chrono::duration<double>(std::chrono::steady_clock::now()-start).count());
    }
  }
}
