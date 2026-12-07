// cost_sample — 成本模型的盘口样本 (字段见 Record.hpp): 随机交易日 × 当日随机个股 × 连续竞价时刻网格, 逐笔还原订单簿取样
//   用法 (仓库内任意目录): cost/build/cost_sample [days=30] [stocks=200] [step=60] [seed=1] [from=20230101] [to=20991231] [threads=16]
//   日   = [from, to] 内有日文件的交易日按 seed 洗牌取前 days 个 (同 seed 加大 days = 续采; 已落盘的日跳过)
//   个股 = 当日有帧的资产按 (seed, 日) 洗牌取前 stocks 只
//   时刻 = 连续竞价 [09:30, 11:30) ∪ [13:00, 14:57) 每 step 秒一点, 起点相位按 (seed, 日, 资产) 随机
//   落盘 cost/data/samples/YYYYMMDD.bin (写 .tmp 再 rename)

#include "Day.hpp"
#include "Record.hpp"
#include "define/Sweep.hpp"
#include "features/OrderBook/LimitOrderBook.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <limits>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

namespace {

constexpr float kNaN = std::numeric_limits<float>::quiet_NaN();

// ---- 时钟: 自零点的秒 ⇄ 连续竞价秒轴 ts (上午 [0, 7200) + 下午 [7200, 14220), 午休不计) ----
constexpr int32_t kAmOpen = 9 * 3600 + 30 * 60, kAmClose = 11 * 3600 + 30 * 60, kPmOpen = 13 * 3600, kCloseCall = 14 * 3600 + 57 * 60;
constexpr int32_t kAmSecs = kAmClose - kAmOpen;
constexpr int32_t kTs = kAmSecs + (kCloseCall - kPmOpen);
constexpr bool continuous(int32_t c) { return (c >= kAmOpen && c < kAmClose) || (c >= kPmOpen && c < kCloseCall); }
constexpr int32_t ts_of(int32_t c) { return c >= kAmOpen && c < kAmClose ? c - kAmOpen : c >= kPmOpen && c < kCloseCall ? kAmSecs + c - kPmOpen : -1; }
int32_t clock_of(uint32_t tick) { return L2::tick_hour(tick) * 3600 + L2::tick_minute(tick) * 60 + L2::tick_second(tick); }

uint64_t mix(uint64_t a, uint64_t b) { // splitmix64 合两键
  uint64_t z = a * 0x9E3779B97F4A7C15ull + b + 0x632BE59BD9B4E019ull;
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
  return z ^ (z >> 31);
}

struct Args {
  int days = 30, stocks = 200, step = 60, threads = static_cast<int>(std::min(16u, std::max(1u, std::thread::hardware_concurrency())));
  uint64_t seed = 1;
  int32_t from = 20230101, to = 20991231;
};

Args parse(int argc, char **argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    const std::string s = argv[i];
    const size_t eq = s.find('=');
    assert(eq != std::string::npos && "参数写法: key=value");
    const std::string k = s.substr(0, eq);
    const long long v = std::stoll(s.substr(eq + 1));
    if (k == "days")
      a.days = static_cast<int>(v);
    else if (k == "stocks")
      a.stocks = static_cast<int>(v);
    else if (k == "step")
      a.step = static_cast<int>(v);
    else if (k == "threads")
      a.threads = static_cast<int>(v);
    else if (k == "seed")
      a.seed = static_cast<uint64_t>(v);
    else if (k == "from")
      a.from = static_cast<int32_t>(v);
    else if (k == "to")
      a.to = static_cast<int32_t>(v);
    else
      assert(false && "未知参数 (days / stocks / step / seed / from / to / threads)");
  }
  assert(a.days > 0 && a.stocks > 0 && a.step > 0 && a.step <= 3600 && a.threads > 0 && a.from <= a.to);
  return a;
}

// 每线程常驻的工作区: 解码器 + 订单簿 + 一只个股一天的秒轴累加格
struct Lane {
  L2::FrameDecoder dec;
  LimitOrderBook lob{L2::LOB_ORDER_CAPACITY};
  TickData sink;
  std::vector<float> lpx[2], lq[2]; // 一次快照的整侧价位 (由近及远)
  std::vector<int32_t> grid;
  std::vector<double> sb, ss, sn; // 秒轴前缀和: 主动买额 / 主动卖额 / 笔数 (下标 ts+1)
  std::vector<float> mid;         // 秒轴: ts 秒末的中间价 (前向填充)
  std::vector<float> thi, tlo;    // 秒轴: ts 秒内成交价的最高 / 最低 (无成交 = 0)
  std::vector<Record> out;
  size_t frames = 0;
  Lane() : sb(kTs + 1), ss(kTs + 1), sn(kTs + 1), mid(kTs), thi(kTs), tlo(kTs) {}
};

// 此刻 (两笔逐笔之间) 的簿 → 一条记录的盘口段; 成交 / 中间价段留到当日回放完再填
void snapshot(Lane &L, int32_t date, uint32_t asset, int32_t T, float last) {
  Record r{};
  r.date = date;
  r.asset = asset;
  r.clock = T;
  r.last = last;
  for (int s = 0; s < 2; ++s)
    L.lpx[s].clear(), L.lq[s].clear();
  if (L.lob.walk_book([&](int s, float p, int32_t q) {
        L.lpx[s].push_back(p);
        L.lq[s].push_back(static_cast<float>(q));
        return true;
      }))
    r.flags = (L.lpx[0].empty() ? 0u : kHasBid) | (L.lpx[1].empty() ? 0u : kHasAsk);
  const bool b = r.flags & kHasBid, a = r.flags & kHasAsk;
  r.mid = b && a ? 0.5f * (L.lpx[0][0] + L.lpx[1][0]) : b ? L.lpx[0][0]
                                                     : a ? L.lpx[1][0]
                                                         : kNaN;
  for (int s = 0; s < 2 && r.flags; ++s) {
    const std::vector<float> &px = L.lpx[s], &q = L.lq[s];
    const int n = static_cast<int>(px.size());
    double amt = 0.0;
    for (int i = 0; i < n; ++i) {
      if (i < kLevels)
        r.px[s][i] = px[i], r.qty[s][i] = q[i];
      amt += static_cast<double>(px[i]) * q[i];
    }
    r.side_amt[s] = static_cast<float>(amt);
    for (int k = 0; k < kAmts; ++k) {
      const Swept<double> w = sweep<double>(n, [&](int i, double &p, double &v) { p = px[i], v = q[i]; }, kWan[k] * 1e4, 0.0);
      r.vwap[s][k] = static_cast<float>(w.px);
      r.left[s][k] = static_cast<float>(w.left);
    }
  }
  if (r.flags)
    L.mid[ts_of(T)] = r.mid;
  L.out.push_back(r);
}

// 此刻两侧一档 → 秒轴 ts 的中间价 (一侧空 = 另一侧一档)
void touch(Lane &L, int32_t ts) {
  float p[2] = {0.0f, 0.0f};
  if (!L.lob.walk_book([&](int s, float px, int32_t) {
        p[s] = px;
        return false;
      }))
    return;
  if (p[0] > 0.0f || p[1] > 0.0f)
    L.mid[ts] = p[0] > 0.0f && p[1] > 0.0f ? 0.5f * (p[0] + p[1]) : std::max(p[0], p[1]);
}

// 一只个股一天: 回放全部逐笔, 网格点上取样; 收盘后按秒轴填各记录的成交 / 中间价段
void replay(Lane &L, const Day &day, const FrameRef &ref, L2::ExchangeType ex, uint64_t seed, int step) {
  const L2::FrameView v = day.get(ref, L.dec);
  std::mt19937_64 rng(mix(mix(seed, static_cast<uint64_t>(day.ymd())), ref.asset_id));
  const int32_t phase = static_cast<int32_t>(rng() % static_cast<uint64_t>(step));
  L.grid.clear();
  for (int32_t c = kAmOpen + phase; c < kAmClose; c += step)
    L.grid.push_back(c);
  for (int32_t c = kPmOpen + phase; c < kCloseCall; c += step)
    L.grid.push_back(c);
  std::fill(L.sb.begin(), L.sb.end(), 0.0);
  std::fill(L.ss.begin(), L.ss.end(), 0.0);
  std::fill(L.sn.begin(), L.sn.end(), 0.0);
  std::fill(L.mid.begin(), L.mid.end(), kNaN);
  std::fill(L.thi.begin(), L.thi.end(), 0.0f);
  std::fill(L.tlo.begin(), L.tlo.end(), 0.0f);
  double open_amt = 0.0, close_amt = 0.0;
  float last = 0.0f;
  const size_t base = L.out.size();

  L.lob.bind(&L.sink, ref.asset_id, ex);
  L.lob.begin_frame(v);
  size_t k = 0;
  int32_t prev = -1;
  const auto settle = [&](int32_t upto) { // 网格点 T < upto: 时刻 ≤ T 的逐笔已全部处理
    for (; k < L.grid.size() && L.grid[k] < upto; ++k)
      snapshot(L, day.ymd(), ref.asset_id, L.grid[k], last);
  };
  for (size_t i = 0; i < v.head.count; ++i) {
    const L2::Order &o = v.orders[i];
    const int32_t c = clock_of(o.tick);
    if (c != prev) {
      assert(c > prev && "帧内逐笔须按时刻升序");
      settle(c);
      if (prev >= 0 && continuous(prev))
        touch(L, ts_of(prev));
      prev = c;
    }
    L.lob.process(o);
    if (o.order_type != L2::OrderType::TAKER || o.price == 0)
      continue;
    const double amt = o.price * 0.01 * o.volume;
    last = static_cast<float>(o.price * 0.01);
    if (c < kAmOpen) {
      open_amt += amt;
      continue;
    }
    if (c >= kCloseCall) {
      close_amt += amt;
      continue;
    }
    const int32_t ts = continuous(c) ? ts_of(c) : kAmSecs - 1; // 午休时戳 (11:30:00 尾笔) 记上午末秒
    (o.order_dir == L2::OrderDirection::BID ? L.sb : L.ss)[ts + 1] += amt;
    L.sn[ts + 1] += 1.0;
    L.thi[ts] = std::max(L.thi[ts], last);
    L.tlo[ts] = L.tlo[ts] > 0.0f ? std::min(L.tlo[ts], last) : last;
  }
  settle(std::numeric_limits<int32_t>::max());
  if (prev >= 0 && continuous(prev))
    touch(L, ts_of(prev));
  L.lob.unbind();

  for (int32_t t = 0; t < kTs; ++t) {
    L.sb[t + 1] += L.sb[t], L.ss[t + 1] += L.ss[t], L.sn[t + 1] += L.sn[t];
    if (t > 0 && std::isnan(L.mid[t]))
      L.mid[t] = L.mid[t - 1];
  }
  const auto tot = [&](int32_t t) { return L.sb[t] + L.ss[t]; }; // 秒轴 [0, t) 的成交额
  const auto mid_at = [&](int32_t t) { return t >= 0 && t < kTs ? L.mid[t] : kNaN; };
  for (size_t j = base; j < L.out.size(); ++j) {
    Record &r = L.out[j];
    const int32_t t = ts_of(r.clock), lo60 = std::max(0, t - 59), lo300 = std::max(0, t - 299);
    r.amt_b60 = static_cast<float>(L.sb[t + 1] - L.sb[lo60]);
    r.amt_s60 = static_cast<float>(L.ss[t + 1] - L.ss[lo60]);
    r.amt_300 = static_cast<float>(tot(t + 1) - tot(lo300));
    r.n_300 = static_cast<float>(L.sn[t + 1] - L.sn[lo300]);
    r.amt_fwd300 = static_cast<float>(tot(std::min(kTs, t + 301)) - tot(t + 1));
    r.amt_sofar = static_cast<float>(open_amt + tot(t + 1));
    r.amt_day = static_cast<float>(open_amt + tot(kTs) + close_amt);
    r.mid_m60 = mid_at(t - 60), r.mid_m300 = mid_at(t - 300);
    r.mid_p60 = mid_at(t + 60), r.mid_p300 = mid_at(t + 300);
    double sq = 0.0;
    int n = 0;
    for (int m = 1; m <= 30 && t - 60 * m >= 0; ++m) {
      const float a = L.mid[t - 60 * (m - 1)], b = L.mid[t - 60 * m];
      if (a > 0.0f && b > 0.0f) {
        const double x = std::log(static_cast<double>(a) / b);
        sq += x * x, ++n;
      }
    }
    r.rv1m = n >= 10 ? static_cast<float>(std::sqrt(sq / n)) : kNaN;
    double hl = 0.0;
    int win = 0, traded = 0;
    for (int m = 0; m < 30 && t - 60 * m - 59 >= 0; ++m, ++win) {
      float hi = 0.0f, lo = 0.0f;
      for (int32_t u = t - 60 * m - 59; u <= t - 60 * m; ++u)
        if (L.thi[u] > 0.0f)
          hi = std::max(hi, L.thi[u]), lo = lo > 0.0f ? std::min(lo, L.tlo[u]) : L.tlo[u];
      if (hi > 0.0f)
        hl += std::log(static_cast<double>(hi) / lo), ++traded;
    }
    r.hl1m = traded > 0 ? static_cast<float>(hl / traded) : kNaN;
    r.trd1m = win > 0 ? static_cast<float>(traded) / static_cast<float>(win) : kNaN;
  }
  ++L.frames;
}

void write_day(const fs::path &path, const std::vector<Record> &recs) {
  const fs::path tmp = path.string() + ".tmp";
  std::FILE *f = std::fopen(tmp.c_str(), "wb");
  assert(f && "样本文件建不出来");
  std::vector<uint32_t> head = {kSampleMagic, static_cast<uint32_t>(sizeof(Record)), static_cast<uint32_t>(kLevels), static_cast<uint32_t>(kAmts)};
  for (const int w : kWan)
    head.push_back(static_cast<uint32_t>(w));
  head.push_back(static_cast<uint32_t>(recs.size()));
  [[maybe_unused]] const size_t h = std::fwrite(head.data(), sizeof(uint32_t), head.size(), f);
  [[maybe_unused]] const size_t n = std::fwrite(recs.data(), sizeof(Record), recs.size(), f);
  assert(h == head.size() && n == recs.size() && "样本文件写入失败 (磁盘满?)");
  [[maybe_unused]] const int rc = std::fclose(f);
  assert(rc == 0);
  fs::rename(tmp, path);
}

} // namespace

int main(int argc, char **argv) {
  const Args a = parse(argc, argv);
  const fs::path root = repo_root();
  const std::vector<std::string> codes = asset_axis(root);
  std::vector<L2::ExchangeType> ex(codes.size());
  for (size_t i = 0; i < codes.size(); ++i)
    ex[i] = L2::infer_exchange_type(codes[i]);

  std::vector<int32_t> days;
  for (const int32_t d : orders_days(root))
    if (d >= a.from && d <= a.to)
      days.push_back(d);
  assert(!days.empty() && "区间内没有逐笔日文件");
  std::shuffle(days.begin(), days.end(), std::mt19937_64(a.seed));
  days.resize(std::min(days.size(), static_cast<size_t>(a.days)));
  std::sort(days.begin(), days.end());

  const fs::path dir = root / "cost/data/samples";
  fs::create_directories(dir);
  std::printf("%zu 天 (%d ~ %d 内), 每天 %d 只, 每 %d 秒, seed %llu, %d 线程 → %s\n", days.size(), a.from, a.to, a.stocks, a.step,
              static_cast<unsigned long long>(a.seed), a.threads, dir.c_str());

  std::vector<std::unique_ptr<Lane>> lanes;
  for (int i = 0; i < a.threads; ++i)
    lanes.push_back(std::make_unique<Lane>());

  for (const int32_t d : days) {
    char name[32];
    std::snprintf(name, sizeof(name), "%08d.bin", d);
    const fs::path path = dir / name;
    if (fs::exists(path)) {
      std::printf("%08d 已落盘, 跳过\n", d);
      continue;
    }
    const auto t0 = std::chrono::steady_clock::now();
    const Day day(root, d);
    std::vector<FrameRef> pick;
    for (const FrameRef &r : day.refs()) {
      assert(r.asset_id < codes.size() && "日文件里的 A 轴下标超出 asset_axis.json");
      if (r.size > 0 && ex[r.asset_id] != L2::ExchangeType::UNKNOWN)
        pick.push_back(r);
    }
    std::shuffle(pick.begin(), pick.end(), std::mt19937_64(mix(a.seed, static_cast<uint64_t>(d))));
    pick.resize(std::min(pick.size(), static_cast<size_t>(a.stocks)));
    std::sort(pick.begin(), pick.end(), [](const FrameRef &x, const FrameRef &y) { return x.offset < y.offset; }); // 顺盘读

    std::atomic<size_t> next{0};
    std::vector<std::thread> pool;
    for (const auto &lane : lanes)
      pool.emplace_back([&, l = lane.get()] {
        for (size_t i; (i = next.fetch_add(1)) < pick.size();)
          replay(*l, day, pick[i], ex[pick[i].asset_id], a.seed, a.step);
      });
    for (std::thread &t : pool)
      t.join();

    std::vector<Record> recs;
    for (const auto &lane : lanes) {
      recs.insert(recs.end(), lane->out.begin(), lane->out.end());
      lane->out.clear();
    }
    std::sort(recs.begin(), recs.end(), [](const Record &x, const Record &y) { return x.asset != y.asset ? x.asset < y.asset : x.clock < y.clock; });
    size_t none = 0, one = 0;
    for (const Record &r : recs)
      none += r.flags == 0, one += r.flags == kHasBid || r.flags == kHasAsk;
    write_day(path, recs);
    const double sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    std::printf("%08d: %zu 只, %zu 条 (无盘口 %.2f%%, 单边 %.2f%%), %.1fs\n", d, pick.size(), recs.size(),
                100.0 * static_cast<double>(none) / static_cast<double>(std::max<size_t>(1, recs.size())),
                100.0 * static_cast<double>(one) / static_cast<double>(std::max<size_t>(1, recs.size())), sec);
  }
}
