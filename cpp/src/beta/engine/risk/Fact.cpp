#include "beta/engine/risk/Fact.hpp"

#include "data/engine/asset/Info.hpp"
#include "data/engine/asset/Notice.hpp"       // kAfterClose
#include "features/engine/schema/MetaCol.hpp" // entry_code / data_valid
#include "features/engine/store/read/Reader.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/base/text/Format.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/factor/stat/model/Mode.hpp" // kEoBuy

#include <algorithm>
#include <atomic>
#include <cassert>
#include <climits>
#include <cmath>
#include <iterator>
#include <string_view>

namespace beta::risk {

namespace {

using data::asset::kAfterClose;

enum TapeCol : size_t { kTTs,
                        kTOpen,
                        kTClose,
                        kTAmount,
                        kTCs,
                        kTEo,
                        kTEq,
                        kTTl,
                        kTTa,
                        kTAr,
                        kTRev,
                        kTNp,
                        kTTurn,
                        kTPre,
                        kTAge,
                        kTSt,
                        kTWarn,
                        kTCols };

std::vector<size_t> tape_cols() {
  const std::vector<size_t> k = features::kline_cols(features::L_1day);
  constexpr features::ColDef kTail[] = {{"cs_valid"}, {"lb_entry_ok"}, {"bs_eq"}, {"bs_tl"}, {"bs_ta"}, {"bs_ar"}, {"pl_rev_ttm"}, {"pl_npp_ttm"},
                                        {"turn_day"}, {"pre_close"}, {"list_age"}, {"st_level"}, {"flt_warn"}};
  std::vector<size_t> c = {k[features::kKTs], k[features::kKOpen], k[features::kKClose], k[features::kKAmount]};
  for (const size_t x : features::level_cols(features::TierId::Bar, features::L_1day, kTail))
    c.push_back(x);
  assert(c.size() == kTCols);
  return c;
}

// 条件表里源为 f 的条件 (恰一个)
constexpr CondId cond_of(Fact f) {
  for (size_t c = 0; c < kCondCount; ++c)
    if (kConds[c].fact == f)
      return static_cast<CondId>(c);
  return static_cast<CondId>(kCondCount);
}
consteval bool facts_unique() {
  for (uint8_t f = 1; f < kFactCount; ++f) {
    size_t n = 0;
    for (size_t c = 0; c < kCondCount; ++c)
      n += kConds[c].fact == static_cast<Fact>(f);
    if (n != 1)
      return false;
  }
  return true;
}
static_assert(facts_unique(), "条件表: 每种数据条件恰一行");

std::string yi(float x) { return base::strf("%.2f 亿", x / 1e8); }

} // namespace

std::shared_ptr<const Tape> tape(const features::store::Lib &lib, std::shared_ptr<const features::pool::Strip> t, const std::atomic<bool> &cancel,
                                 base::Progress &prog) {
  const auto cancelled = [&] { return cancel.load(std::memory_order_relaxed); };
  const size_t R = t->days(), A = t->A();
  auto out = std::make_shared<Tape>();
  out->strip = t;
  out->close.assign(R * A, 0.0f), out->amount.assign(R * A, 0.0f), out->code.assign(R * A, 0);
  out->notice.resize(R * A);
  const features::store::Reader rd(lib);
  const std::vector<size_t> cols = tape_cols();
  base::exec::ForkJoin ex(base::exec::fit(R));
  std::vector<features::store::Reader::DayColumns> dc(static_cast<size_t>(ex.threads()));
  for (features::store::Reader::DayColumns &c : dc)
    c.bind(A, features::L_1day, cols);
  prog.begin(base::Phase::Loading, R);
  ex.tasks(static_cast<int>(R), [&](int i, int tid) {
    if (cancelled())
      return;
    features::store::Reader::DayColumns &c = dc[static_cast<size_t>(tid)];
    const size_t r = static_cast<size_t>(i);
    rd.read(t->dates[r], c);
    for (size_t a = 0; a < A; ++a) {
      out->notice[r * A + a] = {c.get(0, kTTurn, a), c.get(0, kTOpen, a), c.get(0, kTPre, a),
                                c.at(0, kTAge, a) >= 365.0f && c.at(0, kTSt, a) == 0.0f && c.at(0, kTWarn, a) == 0.0f};
      const float cl = c.at(0, kTClose, a);
      if (!features::metacol::data_valid(c.at(0, kTTs, a)) || !(cl > 0.0f))
        continue;
      const bool gate = features::metacol::data_valid(c.at(0, kTCs, a));
      out->close[r * A + a] = cl;
      const uint8_t eo = features::metacol::entry_code(gate, c.get(0, kTEo, a));
      const float eq = c.at(0, kTEq, a), tl = c.at(0, kTTl, a), ta = c.at(0, kTTa, a), ar = c.at(0, kTAr, a), rev = c.at(0, kTRev, a), np = c.at(0, kTNp, a);
      const float lam = c.at(0, kTAmount, a); // 额对数落盘
      out->amount[r * A + a] = std::isfinite(lam) ? std::expm1(lam) : 0.0f;
      out->code[r * A + a] = kTraded | (eo == factor::stat::kEoBuy ? kLimitDown : 0) | (eo == factor::stat::kEoSell ? kLimitUp : 0) | (eq < 0.0f ? kNegEquity : 0) |
                             (ta > 0.0f && tl > kLevMax * ta ? kHighLev : 0) | (np < 0.0f && rev < kRevSmall ? kLossSmall : 0) | (rev > 0.0f && ar > rev ? kArHeavy : 0);
    }
    prog.publish(1);
  });
  if (cancelled() || rd.stale())
    return nullptr;
  return out;
}

std::shared_ptr<const Facts> facts_of(const data::asset::Info &info) {
  auto f = std::make_shared<Facts>();
  f->events = info.events;
  for (const data::asset::StockInfo &x : info.stocks)
    f->names.push_back(x.name);
  for (const data::asset::CalendarDay &x : info.days)
    if (x.trading)
      f->trade.push_back(x.date);
  return f;
}

uint64_t facts_fp(const Facts &f, uint64_t h) {
  using data::asset::EventKind;
  h = base::hash::fnv_bytes(h, f.trade.data(), f.trade.size() * sizeof(base::Ymd));
  for (size_t g = 0; g < f.events.of.size(); ++g)
    for (const data::asset::Event &e : f.events.of[g]) {
      if (e.kind != EventKind::Forecast && e.kind != EventKind::Express && e.kind != EventKind::Holder && e.kind != EventKind::Risk &&
          e.kind != EventKind::Dragon && e.kind != EventKind::Suspend)
        continue;
      h = base::hash::fnv_of(base::hash::fnv_u64(h, g), e.kind);
      h = base::hash::fnv_of(base::hash::fnv_of(h, e.d0), e.d1);
      h = base::hash::fnv_of(base::hash::fnv_of(h, e.ref), e.v);
      h = base::hash::sep(base::hash::fnv(h, f.events.texts[e.text]));
    }
  return h;
}

namespace {

template <class Put>
void each_fact(const Facts &f, const Tape &tp, base::Ymd from, const Put &put) {
  using data::asset::EventKind;
  const features::pool::Strip &t = *tp.strip;
  const size_t R = t.days(), A = t.A();

  // 个股历史事件
  const data::asset::Events &ev = f.events;
  for (size_t g = 0; g < ev.of.size(); ++g) {
    const uint32_t id = static_cast<uint32_t>(g);
    float holders = 0.0f; // 上一期股东户数 (0 = 无)
    int dragon_last = -1; // 上次因换手率上榜的行 (−1 = 无)
    for (const data::asset::Event &e : ev.of[g]) {
      if (e.d1 < from) {
        if (e.kind == EventKind::Holder && e.v[0] > 0.0f)
          holders = e.v[0];
        continue;
      }
      const std::string_view text = ev.texts[e.text];
      switch (e.kind) {
      case EventKind::Forecast: {
        const Fact fc = text == "首亏" ? Fact::FcFirstLoss : text == "续亏" ? Fact::FcLoss
                                                         : text == "预减"   ? Fact::FcCut
                                                         : text == "略减"   ? Fact::FcSlip
                                                                            : Fact::Title;
        if (fc != Fact::Title)
          put(id, fc, e.d0, kAfterClose, [&] { return base::strf("业绩预告 %s · %s 净利变动 %+.0f%% ~ %+.0f%%", std::string(text).c_str(), base::dash(e.ref).c_str(), e.v[0], e.v[1]); });
        break;
      }
      case EventKind::Express: {
        const float rev = e.v[0], ni = e.v[1], last = e.v[2];
        const auto what = [&] { return base::strf("业绩快报 · %s 营收 %s 净利 %s 上年同期 %s", base::dash(e.ref).c_str(), yi(rev).c_str(), yi(ni).c_str(), yi(last).c_str()); };
        if (ni < 0.0f && last > 0.0f)
          put(id, Fact::ExTurnLoss, e.d0, kAfterClose, what);
        if (ni < 0.0f && last <= 0.0f)
          put(id, Fact::ExLoss, e.d0, kAfterClose, what);
        if (ni < 0.0f && e.ref % 10000 == 1231 && rev < 1e8f)
          put(id, Fact::ExSmall1, e.d0, kAfterClose, what);
        if (ni < 0.0f && e.ref % 10000 == 1231 && rev >= 1e8f && rev < 3e8f)
          put(id, Fact::ExSmall3, e.d0, kAfterClose, what);
        break;
      }
      case EventKind::Holder:
        if (holders > 0.0f && e.v[0] >= holders * (1.0f + kHolderUp))
          put(id, Fact::HolderUp, e.d0, kAfterClose, [&] { return base::strf("股东户数 · %s %.0f 户, 较上期 %+.0f%%", base::dash(e.ref).c_str(), e.v[0], 100.0 * (e.v[0] / holders - 1.0f)); });
        if (e.v[0] > 0.0f)
          holders = e.v[0];
        break;
      case EventKind::Risk: {
        const size_t r = base::upper(t.dates, e.d1); // 警示结束后首个交易日行
        const size_t a = t.axis.sub_of(id);
        if (r < R && a < A && (tp.code[r * A + a] & kTraded))
          put(id, Fact::Uncap, t.dates[r], 0, [&] { return base::strf("摘帽: 风险警示 %s ~ %s (%.0f 个交易日) 结束", base::dash(e.d0).c_str(), base::dash(e.d1).c_str(), e.v[0]); });
        break;
      }
      case EventKind::Dragon:
        if (text.find("换手率") != std::string_view::npos) {
          const size_t r = base::lower(t.dates, e.d0);
          if (r < R && (dragon_last < 0 || static_cast<int>(r) - dragon_last > kLimitFresh))
            put(id, Fact::DragonTurn, e.d0, kAfterClose, [&] { return base::strf("龙虎榜: %s · 当日涨跌 %+.1f%%", std::string(text).c_str(), e.v[1]); });
          if (r < R)
            dragon_last = static_cast<int>(r);
        }
        break;
      case EventKind::Suspend: {
        const size_t r = base::upper(t.dates, e.d1); // 复牌日行
        if (r < R && e.v[0] >= kHalt)
          put(id, e.v[0] >= kHaltLong ? Fact::ResumeLong : Fact::Resume, t.dates[r], 0,
              [&] { return base::strf("停牌 %.0f 个交易日后复牌 (%s ~ %s) %s", e.v[0], base::dash(e.d0).c_str(), base::dash(e.d1).c_str(), std::string(text).c_str()); });
        break;
      }
      default:
        break;
      }
    }
  }

  // 行情 / 基本面 (逐资产逐行):
  //   事件型 (跌破面值 / 面值 10 日) = 首次 (此前 kFresh 个交易日内未曾触及; 库首 kFresh 行不知此前, 不判首次)
  //   状态型 (其余) = 状态亮着即每 hold (条件表) 个交易日记一件: 风控按 hold 标记时恰好覆盖状态持续的全程
  for (size_t a = 0; a < A; ++a) {
    const uint32_t id = t.axis.global(a);
    constexpr int kNever = INT_MIN / 2;
    int par_last = -kFresh - 1, run = 0;
    int last[kFactCount];
    std::fill(std::begin(last), std::end(last), kNever);
    const auto state = [&](Fact f, int ri, size_t r, bool on, const auto &title) {
      int &l = last[static_cast<size_t>(f)];
      if (on && ri - l >= kConds[cond_of(f)].hold)
        put(id, f, t.dates[r], kAfterClose, title), l = ri;
    };
    double amt_short = 0.0, amt_long = 0.0, amt_mid = 0.0; // 近 kAmtShort / kAmtLong / kAmtMid 行的成交额和 (停牌计 0)
    for (size_t r = 0; r < R; ++r) {
      const int ri = static_cast<int>(r);
      const size_t i = r * A + a;
      const uint8_t code = tp.code[i];
      const auto amt_at = [&](size_t q) { return static_cast<double>(tp.amount[q * A + a]); };
      amt_short += amt_at(r) - (r >= static_cast<size_t>(kAmtShort) ? amt_at(r - kAmtShort) : 0.0);
      amt_long += amt_at(r) - (r >= static_cast<size_t>(kAmtLong) ? amt_at(r - kAmtLong) : 0.0);
      amt_mid += amt_at(r) - (r >= static_cast<size_t>(kAmtMid) ? amt_at(r - kAmtMid) : 0.0);
      state(Fact::NegEquity, ri, r, code & kNegEquity, [] { return std::string("归母普通股权益为负 (MRQ)"); });
      state(Fact::HighLeverage, ri, r, code & kHighLev, [] { return std::string("资产负债率超过 90% (MRQ)"); });
      state(Fact::LossSmallRev, ri, r, code & kLossSmall, [] { return std::string("归母净利 TTM 为负且营收 TTM 不足 1 亿"); });
      state(Fact::ArHeavy, ri, r, code & kArHeavy, [] { return std::string("应收账款超过营收 TTM"); });
      if (code & kTraded) {
        const float cl = tp.close[i];
        const double s5 = amt_short / kAmtShort, s60 = amt_long / kAmtLong, s20 = amt_mid / kAmtMid;
        state(Fact::AmountSurge, ri, r, ri >= kAmtLong && s60 > 0.0 && s5 > kAmtSurge * s60,
              [&] { return base::strf("近 %d 日均额 %.0f 万, 为近 %d 日均额的 %.1f 倍", kAmtShort, s5 / 1e4, kAmtLong, s5 / s60); });
        state(Fact::Illiquid, ri, r, ri >= kAmtLong && s20 < kAmtDry, [&] { return base::strf("近 %d 日均额 %.0f 万, 不足 %.0f 万", kAmtMid, s20 / 1e4, kAmtDry / 1e4); });
        state(Fact::Price2, ri, r, cl < 2.0f, [&] { return base::strf("收盘 %.2f 元, 低于 2 元", cl); });
        state(Fact::LimitDown, ri, r, code & kLimitDown, [&] { return base::strf("收盘封跌停 %.2f 元", cl); });
        int ups = 0;
        for (size_t k = r + 1 > static_cast<size_t>(kUpWin) ? r + 1 - kUpWin : 0; k <= r; ++k)
          ups += (tp.code[k * A + a] & kLimitUp) != 0;
        state(Fact::LimitUpRun, ri, r, ups >= kUpRun, [&] { return base::strf("近 %d 个交易日收盘涨停 %d 次", kUpWin, ups); });
        if (cl < 1.0f) {
          if (ri >= kFresh && ri - par_last > kFresh)
            put(id, Fact::ParBreak, t.dates[r], kAfterClose, [&] { return base::strf("收盘 %.2f 元, 首次低于 1 元", cl); });
          par_last = ri;
          if (++run == kParRun)
            put(id, Fact::ParRun, t.dates[r], kAfterClose, [&] { return base::strf("收盘 %.2f 元, 连续第 %d 个交易日低于 1 元", cl, kParRun); });
        } else
          run = 0;
      }
      const float cap = t.mcap[i];
      if (t.cls[i] == features::pool::kOut || !(cap > 0.0f))
        continue;
      state(Fact::Cap5, ri, r, cap < 5.0f, [&] { return base::strf("总市值 %.2f 亿, 低于 5 亿", cap); }); // 原料带市值 [亿元]
      state(Fact::Cap3, ri, r, cap < 3.0f, [&] { return base::strf("总市值 %.2f 亿, 低于 3 亿", cap); });
    }
  }
}

} // namespace

std::vector<Doc> fact_docs(const Facts &f, const Tape &tp) {
  std::vector<Doc> out;
  each_fact(f, tp, 0, [&](uint32_t id, Fact fc, base::Ymd d, int minute, const auto &title) {
    out.push_back({id, d, minute, {cond_of(fc)}, {}, title(), {}});
  });
  return out;
}

void fact_hits(const Facts &f, const Tape &tp, const CondDates &since, std::vector<Event> &out) {
  each_fact(f, tp, tp.strip->dates.front(), [&](uint32_t id, Fact fc, base::Ymd d, int minute, const auto &) {
    if (const CondId c = cond_of(fc); since[c] && d >= since[c])
      out.push_back({id, c, d, minute});
  });
}

} // namespace beta::risk
