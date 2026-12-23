#include "data/panel.hpp"
#include <algorithm>
#include <cstdio>
#include <memory>
#include <numeric>
#include <unordered_map>

namespace {
double imb(double b, double a) { return b + a > 0 ? (b - a) / (b + a) : 0; }
double ratio(double a, double b) { return b > 0 ? a / b : 0; }

void label(Label &y, const Stock &s, int entry) {
  auto &a = s.bars[entry], &b = s.bars[entry + hold];
  double bp = (double(b.mark) / a.mark - 1) * 1e4 / N;
  y.target += bp;
  // The denominator stays fixed: no fill leaves that sleeve in cash.
  if (!a.quoted())
    return;
  y.filled += 1. / N;
  y.gross += bp;
  y.stuckLong += (b.bid == 0) / double(N);
  y.stuckShort += (b.ask == 0) / double(N);
}

struct Sum {
  double cap{}, b{}, a{}, bq{}, aq{}, cum{}, turn{}, buy{}, sell{}, addB{}, addA{}, pullB{}, pullA{};
  double depthCap{}, depthTurn{}, spread{}, wide{}, thinB{}, thinA{}, vacuum{}, obi{}, obi1{}, breadth{};
  double front{}, pressure{}, tail{}, wallB{}, wallA{}, locked{}, lockSkew{}, fluxB{}, fluxA{}, refill{};
  double flow{}, fBreadth{}, drainB{}, drainA{}, sweep{}, absorb{}, active{}, cross{}, thinFlow{}, smallLarge{};
  double ret{}, ret2{}, dayRet{}, up{}, vol{};
  double allBid{}, allAsk{}, allCap{}, allTurn{}, allQty{};
  int quotes{};

  void add(const Stock &s, int m, double amount, int rank) {
    const Minute &x = s.bars[m];
    const Minute &p = s.bars[m ? m - 1 : 0];
    double r = 1e4 * (x.mark / double(m ? p.mark : s.pre) - 1);
    ret += r;
    ret2 += r * r;
    up += (r > .01) - (r < -.01);
    vol += std::abs(r);
    dayRet += 1e4 * (x.mark / double(s.pre) - 1);
    allBid += x.bid;
    allAsk += x.ask;
    allCap += double(x.mark) * s.shares;
    allTurn += amount;
    allQty += double(x.bidQty) + x.askQty;
    if (!x.quoted()) {
      locked += (x.bid > 0 || x.ask > 0);
      lockSkew += (x.bid > 0) - (x.ask > 0);
      return;
    }
    ++quotes;
    double depth = x.bid + x.ask, market = double(x.mark) * s.shares;
    cap += market;
    b += x.bid;
    a += x.ask;
    bq += x.bidQty;
    aq += x.askQty;
    cum += amount;
    turn += x.buy + x.sell;
    buy += x.buy;
    sell += x.sell;
    addB += x.addB;
    addA += x.addA;
    pullB += x.pullB;
    pullA += x.pullA;
    depthCap += std::min(50., depth / market * 1e4);
    depthTurn += std::log1p(depth / (amount + 1e4));
    spread += std::min(150.f, x.spread);
    wide += x.spread > 30;
    thinB += x.bid < 1e5;
    thinA += x.ask < 1e5;
    vacuum += depth < 3e5;
    double i = imb(x.bid, x.ask), first = imb(x.bid1, x.ask1), f = imb(x.buy, x.sell);
    obi += i;
    obi1 += first;
    breadth += (i > 0) - (i < 0);
    front += (x.bid1 + x.ask1) / depth;
    pressure += first * std::min(100.f, x.spread);
    tail += (i > .6) - (i < -.6);
    wallB += x.bid > 2e6;
    wallA += x.ask > 2e6;
    if (m && p.quoted()) {
      fluxB += imb(x.bid, p.bid);
      fluxA += imb(x.ask, p.ask);
      refill += imb(x.bid, p.bid) * x.sell / (x.sell + 1e5) - imb(x.ask, p.ask) * x.buy / (x.buy + 1e5);
    }
    flow += f;
    fBreadth += (f > 0) - (f < 0);
    drainB += x.buy / (x.ask + double(x.buy));
    drainA += x.sell / (x.bid + double(x.sell));
    sweep += (x.buy > x.ask) - (x.sell > x.bid);
    absorb += f * (std::abs(r) < 1);
    active += x.buy + x.sell > 0;
    cross += i * std::min(100.f, x.spread);
    thinFlow += f * (depth < 3e5);
    smallLarge += rank < N / 2 ? i : -i;
  }

  void finish(Row &row) const {
    row.quotes = quotes;
    if (!quotes)
      return;
    double n = quotes;
    double v[] = {(b + a) / cap * 1e4,
                  b / cap * 1e4,
                  a / cap * 1e4,
                  ratio(b + a, cum),
                  ratio(b, cum),
                  ratio(a, cum),
                  (b + a) / n,
                  depthCap / n,
                  depthTurn / n,
                  spread / n,
                  wide / n,
                  thinB / n,
                  thinA / n,
                  vacuum / n,
                  obi / n,
                  obi1 / n,
                  (obi - obi1) / n,
                  breadth / n,
                  imb(b, a),
                  front / n,
                  pressure / n,
                  tail / n,
                  wallB / n,
                  wallA / n,
                  locked / N,
                  lockSkew / N,
                  fluxB / n,
                  fluxA / n,
                  refill / n,
                  imb(buy, sell),
                  flow / n,
                  fBreadth / n,
                  imb(addB, addA),
                  imb(pullB, pullA),
                  imb(addB + pullA, addA + pullB),
                  ratio(pullB + pullA, addB + addA),
                  drainB / n,
                  drainA / n,
                  sweep / n,
                  absorb / n,
                  turn / cap * 1e4,
                  cum / cap * 1e4,
                  active / n,
                  cross / n,
                  thinFlow / n,
                  smallLarge / n,
                  std::sqrt(std::max(0., ret2 / N - ret * ret / (N * N))),
                  up / N,
                  ret / N,
                  dayRet / N,
                  vol / N,
                  bq / n,
                  aq / n,
                  (bq + aq) / n,
                  (allBid + allAsk) / allCap * 1e4,
                  ratio(allBid + allAsk, allTurn),
                  allQty,
                  imb(allBid, allAsk)};
    static_assert(std::size(v) == K - 3);
    for (size_t i = 0; i < std::size(v); ++i) {
      assert(std::isfinite(v[i]));
      row.x[i] = v[i];
    }
  }
};

// Compare each stock to its own same-minute mean before aggregating.
struct History {
  double bid{}, ask{};
  int n{};
};
using Slot = std::array<History, M>;
constexpr int lookback = 20;

void update(std::unordered_map<uint32_t, Slot> &hist, const Tape &t, int sign, Day *day) {
  for (auto &s : t.stocks) {
    auto &slot = hist[s.id];
    for (int m = 0; m < M; ++m) {
      auto &x = s.bars[m];
      if (!x.quoted())
        continue;
      auto &h = slot[m];
      double b = x.bidQty, a = x.askQty;
      if (day && h.n >= 5) {
        auto &v = day->row[m].x;
        v[K - 3] += imb(b + a, (h.bid + h.ask) / h.n) / N;
        v[K - 2] += imb(b, h.bid / h.n) / N;
        v[K - 1] += imb(a, h.ask / h.n) / N;
      }
      h.bid += sign * b;
      h.ask += sign * a;
      h.n += sign;
      assert(h.n >= 0);
    }
  }
}

void aggregate(const Tape &t, Day &day) {
  day.date = t.stamp.date;
  day.prev = t.stamp.prev;
  std::array<Sum, M> sums{};
  for (int i = 0; i < N; ++i) {
    auto &s = t.stocks[i];
    double amount = s.auction;
    for (int m = 0; m < M; ++m) {
      auto &x = s.bars[m];
      assert(x.mark > 0 && std::isfinite(x.mark));
      amount += x.buy + x.sell;
      sums[m].add(s, m, amount, i);
      for (int lag : {1, 2})
        if (eligible(m, lag))
          label(day.row[m].y[lag - 1], s, m + lag);
    }
  }
  for (int m = 0; m < M; ++m)
    sums[m].finish(day.row[m]);
}
} // namespace

int main(int argc, char **argv) {
  assert(argc == 2 && "panel LAST");
  int last = std::stoi(argv[1]);
  fs::create_directories("cache/panel");
  std::vector<int> dates;
  for (auto &f : fs::directory_iterator("cache"))
    if (f.path().extension() == ".bin" && std::stoi(f.path().stem()) <= last)
      dates.push_back(std::stoi(f.path().stem()));
  std::ranges::sort(dates);
  assert(!dates.empty());
  std::unordered_map<uint32_t, Slot> hist;
  std::array<std::unique_ptr<Tape>, lookback> ring;
  constexpr int block = 12;
  int valid = 0;
  for (int i = 0; i < int(dates.size()); i += block) {
    int n = std::min(block, int(dates.size()) - i);
    std::vector<std::unique_ptr<Tape>> tapes(n);
    std::vector<Day> days(n);
#pragma omp parallel for num_threads(block)
    for (int j = 0; j < n; ++j) {
      int date = dates[i + j];
      auto path = cache(date);
      assert(fs::file_size(path) == sizeof(Tape));
      std::ifstream in(path, std::ios::binary);
      tapes[j] = std::make_unique<Tape>();
      read_at(in, 0, tapes[j].get(), sizeof(Tape));
      auto stamp = tapes[j]->stamp;
      assert(stamp.date == date && (i + j == 0 || stamp.prev == dates[i + j - 1]));
      aggregate(*tapes[j], days[j]);
    }
    for (int j = 0; j < n; ++j) {
      auto &day = days[j];
      auto &old = ring[(i + j) % lookback];
      update(hist, *tapes[j], 1, &day);
      if (old)
        update(hist, *old, -1, nullptr);
      old = std::move(tapes[j]);
      int good = 0;
      for (int m = 0; m < M; ++m)
        good += eligible(m, 1) && day.row[m].quotes >= min_quotes;
      valid += good > 0;
      std::ofstream out(panel_path(day.date), std::ios::binary);
      out.write(reinterpret_cast<char *>(&day), sizeof day);
      out.close();
      assert(out.good());
    }
  }
  std::printf("%zu days, %d with eligible signals, %d features\n", dates.size(), valid, K);
}
