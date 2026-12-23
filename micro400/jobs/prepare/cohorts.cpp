#include "signal/cohorts.hpp"
#include "data/daily.hpp"
#include "signal/pressure.hpp"
#include <iostream>
#include <numeric>

namespace cohorts {
constexpr int horizon = 120;
struct TradeDay {
  float close, avg, turn, freeTurn, holders, industry;
};
using Prices = std::vector<std::vector<TradeDay>>;

struct Inventory {
  struct Lot {
    float cost, weight, slow, fast, ordinary;
    int age;
  };
  std::array<Lot, horizon> lots;
  int n{}, sector{};
  float avg{}, sd{}, fresh{}, turn{}, retail{}, prev5{}, yesterday{}, baseline{};
  void prepare(const Prices &px, int d, int id, const Stock &s) {
    const auto &prev = px[d - 1][id];
    if (!(prev.close > 0 && prev.industry >= 1 && prev.industry < 128))
      return;
    sector = int(prev.industry);
    retail = std::isfinite(prev.holders) ? std::clamp(prev.holders, -1.f, 1.f) : 0;
    double left = 1, slow = 1, fast = 1, ordinary = 1;
    auto weight = [](double &left, float t) {
      double w = left * (-std::expm1(-std::min(5.f, t)));
      left -= w;
      return float(w);
    };
    // Yesterday's adjusted close and today's ex-right reference put all
    // historical VWAPs in today's price units, without a current-day bar.
    for (int age = 1; age <= horizon; ++age) {
      auto &a = px[d - age][id];
      if (!(a.avg > 0 && a.turn > 0))
        continue;
      float f = a.freeTurn > 0 ? a.freeTurn : a.turn;
      float cost = a.avg / prev.close * s.pre;
      lots[n++] = {cost, weight(left, f), weight(slow, .4f * f), weight(fast, 2 * f), weight(ordinary, a.turn), age};
      if (age <= 5)
        turn += f;
      if (age == 1)
        yesterday = cost;
    }
    if (n < 10 || left > .98 || ordinary > .98) {
      n = 0;
      return;
    }
    for (int i = 0; i < n; ++i) {
      auto &a = lots[i];
      a.weight /= 1 - left;
      a.fast /= 1 - fast;
      a.slow /= 1 - slow;
      a.ordinary /= 1 - ordinary;
      avg += a.cost * a.weight;
      fresh += a.weight * (a.age <= 5);
      baseline += a.weight * (a.cost < s.pre);
    }
    for (int i = 0; i < n; ++i)
      sd += lots[i].weight * std::pow(lots[i].cost / avg - 1, 2);
    sd = std::sqrt(sd);
    prev5 = px[d - 6][id].close > 0 ? prev.close / px[d - 6][id].close - 1 : 0;
    assert(avg > 0 && std::isfinite(sd));
  }
  struct State {
    double profit{}, p3{}, p10{}, loss{}, near{}, recent{}, recentProfit{}, slow{}, fast{}, ordinary{}, above{},
        below{}, old{};
  };
  State value(float mark) const {
    State x{};
    for (int j = 0; j < n; ++j) {
      auto &a = lots[j];
      const float c = a.cost, w = a.weight;
      const bool gain = mark > c;
      x.profit += gain * w;
      x.p3 += (mark > 1.03f * c) * w;
      x.p10 += (mark > 1.1f * c) * w;
      x.loss += (mark < .95f * c) * w;
      x.near += (std::abs(c - mark) < mark * .01f) * w;
      x.recentProfit += (gain && a.age <= 5) * w;
      x.recent += (a.age <= 5) * w;
      x.old += (gain && a.age > 20) * w;
      x.slow += gain * a.slow;
      x.fast += gain * a.fast;
      x.ordinary += gain * a.ordinary;
      x.above += (!gain && c < 1.03f * mark) * w;
      x.below += (gain && c > .97f * mark) * w;
    }
    return x;
  }
};
struct Member {
  Inventory inventory;
  double peak{}, lastSell{}, previousProfit{};
  int run{};
  bool stressed{}, hot{};
};
struct Sum {
  int obs{}, matched{}, priced{};
  double depth{}, sold{}, pulls{}, sales2{}, stress{}, stress2{}, profitSupply{};
  double smallest{}, middle{}, large{}, lagSmall{}, lagRest{}, previous{}, turn{};
  std::array<double, 128> sector{}, count{}, prevSector{};
  std::array<double, D> dist{};
  std::array<double, C> chip{};
  std::array<double, P> flow{};
  void add(Member &member, const Stock &s, int rank, int m, const crisis::StockRef &ref, crisis::Prior &save) {
    auto &x = s.bars[m];
    if (!crisis::seen(x))
      return;
    ++obs;
    int j = crisis::first(m, 5);
    auto &b = s.bars[std::max(crisis::start(m), j - 1)];
    double sell = 0, pull = 0;
    for (int t = j; t <= m; ++t) {
      sell += s.bars[t].sell;
      pull += s.bars[t].pullB;
    }
    save = {x.bid, float(sell), true};
    member.peak = std::max(member.peak, double(x.mark));
    if (m == crisis::start(m)) {
      member.stressed = member.hot = false;
      member.run = 0;
      member.lastSell = 0;
    }
    if (ref.n < 5 || ref.bid <= 0 || ref.sell <= 0)
      return;
    ++matched;
    double bid = x.bid * ref.n / ref.bid, vol = sell * ref.n / ref.sell, ratio = std::min(10., vol / std::max(.1, bid));
    bool thin = bid < .7, hot = vol > 2, weak = ratio > 3 && vol > 1, prev = member.stressed;
    bool fade = x.bid < .7 * b.bid, defend = x.bid >= b.bid && x.bid > 0;
    double r = x.mark / double(b.mark) - 1, day = x.mark / double(s.pre) - 1;
    int k = member.inventory.sector;
    count[k]++;
    sector[k] += weak;
    prevSector[k] += prev;
    previous += prev;
    stress += ratio;
    stress2 += ratio * ratio;
    smallest += rank < 50;
    middle += rank >= 50 && rank < 300;
    large += rank >= 300;
    lagSmall += prev && rank < 50;
    lagRest += prev && rank >= 50;
    member.run = weak ? member.run + 1 : 0;
    auto &a = dist;
    a[0] += bid < .4;
    a[1] += thin;
    a[2] += hot;
    a[3] += vol > 4;
    a[4] += thin && hot;
    a[5] += thin && vol < 1;
    a[6] += weak;
    a[7] += ratio > 6;
    a[8] += weak && !prev;
    a[9] += !weak && prev;
    a[11] += weak && prev;
    a[12] += hot && !member.hot;
    a[13] += !hot && member.hot;
    a[14] += member.run >= 3;
    a[15] += rank < 50 && weak;
    a[16] += rank >= 50 && rank < 300 && weak;
    a[17] += rank >= 300 && weak;
    a[25] += fade && hot;
    a[26] += fade && vol < 1;
    a[27] += prev && defend && vol < 1;
    a[28] += hot && r < -.01;
    a[29] += std::clamp(1 - bid, -1., 1.);
    a[30] += prev && fade && hot;
    a[31] += prev && sell < .5 * member.lastSell;
    a[32] += r < -.005;
    a[33] += x.bid == 0 && x.ask > 0;
    member.stressed = weak;
    member.hot = hot;
    member.lastSell = sell;
    auto &inv = member.inventory;
    if (!inv.n)
      return;
    ++priced;
    auto c = inv.value(x.mark);
    double gain = x.mark / double(inv.avg) - 1, profit = c.profit;
    bool win = profit > .75, lose = profit < .25, draw = x.mark < member.peak * .98, retail = inv.retail > .05;
    double soldNow = std::min(5., vol);
    double cost[] = {profit,
                     c.p3,
                     c.p10,
                     c.loss,
                     c.near,
                     gain,
                     inv.sd,
                     c.recent,
                     c.recentProfit,
                     c.slow,
                     c.fast,
                     c.ordinary,
                     double(retail),
                     double(inv.turn > .5),
                     double(win),
                     double(lose),
                     double(day > .02),
                     double(draw),
                     std::max(0., profit - inv.baseline),
                     std::max(0., inv.baseline - profit),
                     double(inv.yesterday > 0 && x.mark > inv.yesterday),
                     c.above,
                     c.below,
                     c.old};
    static_assert(std::size(cost) == C);
    for (int i = 0; i < C; ++i)
      chip[i] += cost[i];
    sold += sell;
    sales2 += sell * sell;
    pulls += pull;
    depth += x.bid;
    double supply = profit * ref.sell / ref.n;
    profitSupply += supply;
    double v[] = {profit * sell,
                  c.p3 * sell,
                  c.p10 * sell,
                  c.loss * sell,
                  c.near * sell,
                  c.recent * sell,
                  profit * sell,
                  c.loss * sell,
                  double(win && hot),
                  double(lose && hot),
                  profit * (vol < 1),
                  profit * (vol < .5 && defend),
                  profit * thin,
                  c.loss * thin,
                  profit * pull,
                  c.loss * pull,
                  profit * (hot && defend),
                  c.loss * (hot && defend),
                  sell * (day > .02),
                  sell * (day > .02 && draw),
                  sell * c.old,
                  profit * weak,
                  c.loss * weak,
                  sell * retail,
                  sell * (inv.turn > .5),
                  c.recentProfit * sell,
                  c.above * sell,
                  supply,
                  profit * (r < -.005 && hot),
                  profit * (r >= 0 && hot),
                  profit * (x.bid == 0),
                  profit * draw * soldNow,
                  profit * sell,
                  profit * (fade && vol < 1),
                  supply * (vol < 1),
                  sell * (inv.prev5 > .05),
                  sell * (inv.prev5 < -.05),
                  soldNow * std::clamp(gain, 0., .5),
                  soldNow * std::clamp(-gain, 0., .5),
                  sell * profit * (rank < 100)};
    static_assert(std::size(v) == P);
    for (int i = 0; i < P; ++i)
      flow[i] += v[i];
  }
  Features finish() {
    Features out{};
    if (!priced || !matched)
      return out;
    auto div = [](double a, double b) { return b > 0 ? a / b : 0.; };
    auto &a = dist;
    for (double &v : a)
      v /= matched;
    a[10] = a[8] - a[9];
    a[11] = div(a[11] * matched, previous);
    a[15] = div(a[15] * matched, smallest);
    a[16] = div(a[16] * matched, middle);
    a[17] = div(a[17] * matched, large);
    a[18] = a[15] - a[17];
    a[19] = div(lagSmall, smallest) * (a[16] - div(lagRest, middle + large));
    int groups = 0;
    for (int j = 1; j < 128; ++j)
      if (count[j] >= 5) {
        ++groups;
        double hit = sector[j] / count[j];
        a[20] += hit > .2;
        a[21] = std::max(a[21], hit);
        a[22] += hit > .2 && prevSector[j] / count[j] <= .2;
      }
    a[20] = div(a[20], groups);
    a[22] = div(a[22], groups);
    a[23] = std::sqrt(std::max(0., stress2 / matched - std::pow(stress / matched, 2)));
    a[24] = div(sales2, sold * sold);
    for (int i = 0; i < D; ++i)
      out[i] = a[i];
    for (int i = 0; i < C; ++i)
      out[D + i] = chip[i] / priced;
    for (int i = 0; i < P; ++i)
      out[D + C + i] = flow[i] / priced;
    auto p = out.data() + D + C;
    for (int i : {0, 1, 2, 3, 4, 5, 6, 7, 18, 19, 20, 23, 24, 25, 26, 35, 36, 39})
      p[i] = div(flow[i], sold);
    p[6] -= out[D];
    p[7] -= out[D + 3];
    for (int i : {14, 15})
      p[i] = div(flow[i], pulls);
    p[27] = div(profitSupply, depth);
    p[32] = div(flow[32], profitSupply);
    p[34] = div(flow[34], depth);
    for (double v : out)
      assert(std::isfinite(v));
    return out;
  }
};

void build(const Schema &s, const fs::path &bar, int first, int last) {
  int begin = std::ranges::lower_bound(s.days, first) - s.days.begin();
  int end = std::ranges::upper_bound(s.days, last) - s.days.begin();
  assert(begin >= horizon && begin < end && s.days[end - 1] == last);
  Prices price(end);
#pragma omp parallel for schedule(dynamic)
  for (int d = begin - horizon; d < end - 1; ++d) {
    auto date = std::to_string(s.days[d]);
    Daily col(s, bar / date.substr(0, 4) / date.substr(4, 2) / date.substr(6) / "features_L_1day.bin");
    auto close = col("close_adj_day"), vwap = col("vwap_adj_day"), turn = col("turn_day"),
         freeTurn = col("turn_free_day");
    auto holder = col("holder_chg"), ind = col("ind_l1");
    price[d].resize(s.ids.back() + 1);
    for (size_t j = 0; j < s.ids.size(); ++j)
      price[d][s.ids[j]] = {close[j], vwap[j], turn[j], freeTurn[j], holder[j], ind[j]};
  }
  fs::create_directories("cache/cohorts");
  std::ofstream qa("results/cohorts_coverage.csv");
  qa << "date,obs,matched,priced,profit,near,thin,weak,profit_skew,panic_skew\n";
  auto tape = std::make_unique<Tape>();
  crisis::History history;
  for (int d = begin; d < end; ++d) {
    int date = s.days[d];
    std::ifstream file(cache(date), std::ios::binary);
    read_at(file, 0, tape.get(), sizeof(Tape));
    assert(tape->stamp.date == date && tape->stamp.prev == s.days[d - 1] && s.axis == tape->stamp.axis);
    auto frame = std::make_unique<Frame>();
    frame->stamp = tape->stamp;
    crisis::History::Snapshot current;
    std::array<Member, N> members{};
    std::array<const crisis::StockRef *, N> refs;
    std::array<crisis::Prior *, N> saved;
    for (int j = 0; j < N; ++j) {
      auto &a = tape->stocks[j];
      refs[j] = history.sums[a.id].data();
      saved[j] = current[a.id].data();
      members[j].inventory.prepare(price, d, a.id, a);
    }
    // Each worker owns a disjoint set of stocks for the entire day.
    constexpr int chunks = 8;
    auto parts = std::make_unique<std::array<std::array<Sum, M>, chunks>>();
#pragma omp parallel for
    for (int c = 0; c < chunks; ++c)
      for (int j = c * N / chunks; j < (c + 1) * N / chunks; ++j)
        for (int m = 0; m < M; ++m)
          (*parts)[c][m].add(members[j], tape->stocks[j], j, m, refs[j][m], saved[j][m]);
    for (int m = 0; m < M; ++m) {
      auto &a = (*parts)[0][m];
      for (int c = 1; c < chunks; ++c) {
        auto &b = (*parts)[c][m];
        a.obs += b.obs;
        a.matched += b.matched;
        a.priced += b.priced;
        a.depth += b.depth;
        a.sold += b.sold;
        a.pulls += b.pulls;
        a.sales2 += b.sales2;
        a.stress += b.stress;
        a.stress2 += b.stress2;
        a.profitSupply += b.profitSupply;
        a.smallest += b.smallest;
        a.middle += b.middle;
        a.large += b.large;
        a.lagSmall += b.lagSmall;
        a.lagRest += b.lagRest;
        a.previous += b.previous;
        auto merge = [](auto &dst, const auto &src) {
          for (size_t j = 0; j < dst.size(); ++j)
            dst[j] += src[j];
        };
        merge(a.sector, b.sector);
        merge(a.count, b.count);
        merge(a.prevSector, b.prevSector);
        merge(a.dist, b.dist);
        merge(a.chip, b.chip);
        merge(a.flow, b.flow);
      }
      frame->coverage[m] = a.obs;
      frame->matched[m] = a.matched;
      frame->priced[m] = a.priced;
      frame->x[m] = a.finish();
    }
    history.expire(d - begin);
    for (auto &[id, slots] : current)
      for (int m = 0; m < M; ++m)
        if (slots[m].valid) {
          auto &past = history.sums.at(id)[m];
          past.bid += slots[m].bid;
          past.sell += slots[m].sell;
          ++past.n;
        }
    history.days[(d - begin) % crisis::lookback] = std::move(current);
    auto &x = frame->x[29];
    qa << date << ',' << frame->coverage[29] << ',' << frame->matched[29] << ',' << frame->priced[29] << ',' << x[D]
       << ',' << x[D + 4] << ',' << x[1] << ',' << x[6] << ',' << x[D + C + 6] << ',' << x[D + C + 7] << '\n';
    std::ofstream out(path(date), std::ios::binary);
    out.write(reinterpret_cast<char *>(frame.get()), sizeof(Frame));
    out.close();
    assert(out.good());
    if ((d - begin + 1) % 100 == 0)
      std::cerr << date << " ready\n";
  }
  qa.close();
  assert(qa.good());
}
} // namespace cohorts

int main(int argc, char **argv) {
  assert(argc == 5 && "cohorts BAR AXIS FIRST LAST");
  Schema schema(argv[1], argv[2]);
  cohorts::build(schema, argv[1], std::stoi(argv[3]), std::stoi(argv[4]));
}
