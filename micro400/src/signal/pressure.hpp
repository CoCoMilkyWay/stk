#pragma once
#include "data/panel.hpp"
#include <algorithm>
#include <memory>
#include <unordered_map>

namespace crisis {
constexpr int lookback = 20;
constexpr int coverage = 380;

// A one-sided book is an observation. An absent frame has neither
// a book nor a last trade; never count it as a vanished bid.
inline bool seen(const Minute &x) { return x.bid > 0 || x.ask > 0 || x.last > 0; }
inline int start(int m) { return m < 120 ? 0 : 120; }
inline int first(int m, int width) { return std::max(start(m), m - width + 1); }
inline double change(double p, double ref) { return (p / ref - 1) * 1e4; }

struct StockRef {
  double bid{}, sell{};
  int n{};
};
struct Prior {
  float bid{}, sell{};
  bool valid{};
};
struct History {
  std::unordered_map<uint32_t, std::array<StockRef, M>> sums;
  using Snapshot = std::unordered_map<uint32_t, std::array<Prior, M>>;
  std::array<Snapshot, lookback> days;
  void expire(int d) {
    auto &day = days[d % lookback];
    for (auto &[id, prev] : day) {
      auto &slots = sums.at(id);
      for (int m = 0; m < M; ++m) {
        auto &s = slots[m];
        s.bid -= prev[m].bid;
        s.sell -= prev[m].sell;
        s.n -= prev[m].valid;
        assert(s.n >= 0);
      }
    }
    day.clear();
  }
};

struct Raw {
  int obs{}, quoted{}, empty{}, matched{}, swept{}, joint{}, falling{}, resilient{};
  double bid{}, bid1{}, cap{}, sell1{}, sell5{}, sell15{}, bidMean{}, bidBefore{}, pulls{};
  double day{}, r1{}, r5{}, r15{}, down{}, variation{}, fraction{}, loss{};
  bool usable() const { return obs >= coverage && matched >= coverage / 2 && bid > 0; }

  void add(const Stock &s, int m, const StockRef &normal, Prior &save) {
    const auto &x = s.bars[m];
    if (!seen(x))
      return;
    ++obs;
    quoted += x.quoted();
    empty += x.bid == 0 && x.ask > 0;
    int j = first(m, 5), k = first(m, 15);
    auto price = [&](int b) { return b == start(m) ? (b == 0 ? s.pre : s.bars[119].mark) : s.bars[b - 1].mark; };
    double v = 0, bsum = 0, fv = 0;
    for (int t = k; t <= m; ++t) {
      const auto &a = s.bars[t];
      sell15 += a.sell;
      if (t >= j) {
        v += a.sell;
        bsum += a.bid;
        pulls += a.pullB;
        fv += std::abs(change(a.mark, price(t)));
      }
    }
    // The first minute of each session has no continuous pre-window quote.
    const double prior = s.bars[j == start(m) ? j : j - 1].bid;
    bidBefore += prior;
    bid += x.bid;
    bid1 += x.bid1;
    bidMean += bsum / (m - j + 1);
    sell1 += x.sell;
    sell5 += v;
    cap += double(s.pre) * s.shares;
    double ret = change(x.mark, price(j));
    day += change(x.mark, s.pre);
    r1 += change(x.mark, price(m));
    r5 += ret;
    r15 += change(x.mark, price(k));
    variation += fv / (m - j + 1);
    down += ret < 0;
    swept += v > prior;
    fraction += v > 0 ? v / (v + x.bid) : 0;
    loss += prior > 0 ? (prior - x.bid) / (prior + x.bid) : 0;
    save = {x.bid, float(v), true};
    if (normal.n >= 5 && normal.bid > 0 && normal.sell > 0) {
      ++matched;
      bool heavy = v * normal.n >= 2 * normal.sell;
      bool thin = x.bid * normal.n < .6 * normal.bid;
      joint += thin && heavy;
      falling += heavy && x.bid < .7 * prior;
      resilient += heavy && x.bid >= prior && x.bid > 0;
    }
  }
};

enum Metric {
  Bid,
  Front,
  Sell,
  Sell5,
  Sell15,
  Stress,
  Through,
  PriorStress,
  BidCap,
  Share,
  Sweep,
  Joint,
  Falling,
  Resilient,
  Empty,
  Pull,
  Loss,
  DayRet,
  Ret1,
  Ret5,
  Ret15,
  Down,
  Vol,
  Count
};
using Values = std::array<double, Count>;
inline Values values(const Raw &s) {
  double n = s.obs;
  return {s.bid / n,
          s.bid1 / n,
          s.sell1 / n,
          s.sell5 / n,
          s.sell15 / n,
          s.sell5 / s.bid,
          s.sell5 / s.bidMean,
          s.sell5 / s.bidBefore,
          s.bid / s.cap * 1e4,
          s.fraction / n,
          s.swept / n,
          s.joint / double(s.matched),
          s.falling / double(s.matched),
          s.resilient / double(s.matched),
          s.empty / n,
          s.pulls / s.bid,
          s.loss / n,
          s.day / n,
          s.r1 / n,
          s.r5 / n,
          s.r15 / n,
          s.down / n,
          s.variation / n};
}

struct Baseline {
  std::array<Values, lookback> hist{};
  int count{};
  Values median() const {
    assert(count >= lookback);
    Values out{};
    for (int k = 0; k < Count; ++k) {
      std::array<double, lookback> a;
      for (int i = 0; i < lookback; ++i)
        a[i] = hist[i][k];
      auto mid = a.begin() + lookback / 2;
      std::nth_element(a.begin(), mid, a.end());
      out[k] = (*mid + *std::max_element(a.begin(), mid)) * .5;
    }
    return out;
  }
};

struct Point {
  int date{}, m{}, obs{}, quoted{}, empty{};
  Values x{}, normal{};
  double bidChange{}, sellChange{}, stressChange{};
  int persistent{};
  Label y[2]{};
  bool valid{}, ready{};
  double rel(Metric k) const {
    assert(normal[k] > 0);
    return x[k] / normal[k];
  }
  bool tradable() const { return ready && eligible(m, 1) && eligible(m, 2); }
};
using Session = std::array<Point, M>;

inline std::vector<Session> load(int last) {
  std::vector<int> dates;
  for (auto &p : fs::directory_iterator("cache"))
    if (p.path().extension() == ".bin" && std::stoi(p.path().stem()) <= last)
      dates.push_back(std::stoi(p.path().stem()));
  std::ranges::sort(dates);
  assert(!dates.empty() && dates.back() == last);
  std::vector<Session> days(dates.size());
  auto tape = std::make_unique<Tape>();
  History history;
  std::array<Baseline, M> base{};
  for (int d = 0; d < int(days.size()); ++d) {
    int date = dates[d];
    Day labels;
    assert(fs::file_size(cache(date)) == sizeof(Tape) && fs::file_size(panel_path(date)) == sizeof(Day));
    assert(fs::last_write_time(panel_path(date)) >= fs::last_write_time(cache(date)));
    std::ifstream t(cache(date), std::ios::binary), p(panel_path(date), std::ios::binary);
    read_at(t, 0, tape.get(), sizeof(Tape));
    read_at(p, 0, &labels, sizeof labels);
    assert(labels.date == date && tape->stamp.date == date && labels.prev == tape->stamp.prev &&
           (!d || labels.prev == dates[d - 1]));
    std::array<Raw, M> raw{};
    History::Snapshot current;
    for (auto &s : tape->stocks) {
      auto &slots = history.sums[s.id];
      auto &save = current[s.id];
      for (int m = 0; m < M; ++m)
        raw[m].add(s, m, slots[m], save[m]);
    }
    history.expire(d);
    for (auto &[id, slots] : current) {
      auto &past = history.sums.at(id);
      for (int m = 0; m < M; ++m) {
        auto &v = slots[m];
        // A stock's own valid quotes remain useful on partial market days.
        if (!v.valid)
          continue;
        auto &h = past[m];
        h.bid += v.bid;
        h.sell += v.sell;
        ++h.n;
      }
    }
    for (int m = 0; m < M; ++m) {
      auto &a = raw[m];
      auto &r = days[d][m];
      auto &b = base[m];
      r.date = date;
      r.m = m;
      r.obs = a.obs;
      r.quoted = a.quoted;
      r.empty = a.empty;
      assert(a.quoted == labels.row[m].quotes);
      r.y[0] = labels.row[m].y[0];
      r.y[1] = labels.row[m].y[1];
      if (a.obs < coverage)
        continue;
      if (!a.usable())
        continue;
      assert(a.bidBefore > 0);
      r.valid = true;
      r.x = values(a);
      if (b.count >= lookback) {
        r.normal = b.median();
        r.ready = true;
        for (int j = first(m, 15); j < m; ++j)
          r.ready &= days[d][j].valid;
        if (r.ready) {
          for (int j = first(m, 5); j <= m; ++j) {
            auto &prev = days[d][j];
            r.persistent += prev.ready && prev.rel(Stress) > 3;
          }
          if (m >= start(m) + 5 && days[d][m - 5].ready) {
            auto &prev = days[d][m - 5];
            auto logChange = [&](Metric k) { return std::log(std::max(.01, r.rel(k)) / std::max(.01, prev.rel(k))); };
            r.bidChange = logChange(Bid);
            r.sellChange = logChange(Sell5);
            r.stressChange = logChange(Stress);
          }
        }
      }
      b.hist[b.count++ % lookback] = r.x;
    }
    history.days[d % lookback] = std::move(current);
  }
  return days;
}
} // namespace crisis
