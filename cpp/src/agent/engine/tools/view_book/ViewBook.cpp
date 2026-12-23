// view_book — 看盘口: code / date / time → 逐笔重放 → 概况 (当日 · 窗口 · 火花线) / 逐时 / 大单 / 全簿 → 版式; 展示的图见 agent/gui/widget/tool_result/ViewBook.cpp
#include "agent/engine/tools/view_book/ViewBook.hpp"
#include "agent/engine/base/Config.hpp"
#include "agent/engine/lab/Lab.hpp"
#include "agent/engine/rig/Feed.hpp"
#include "agent/engine/rig/Observe.hpp"

#include "alpha/engine/factors/load/Flow.hpp"
#include "features/engine/schema/TimeIndex.hpp"
#include "features/engine/tier/lob/book/Replay.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/math/stat/Stat.hpp"

#include <limits>

namespace agent {

using namespace stream;
using json = nlohmann::ordered_json;

namespace {

constexpr int kTradeSecs = static_cast<int>(features::kTradeSecsPerDay);
constexpr float kBigQuantile = 0.995f;
constexpr int kTimeRows = 10; // 逐时表行数 (每行 = 窗口 / 10, 取整到秒)
constexpr size_t kDepthLevels = 5;
constexpr size_t kCheckEvery = 1 << 16;
constexpr size_t kProfile = 8;
enum BookKind : uint8_t { kBookNew,
                          kBookCancel,
                          kBookFilled,
                          kBookSweep,
                          kBookKindCount };
static_assert(std::size(kBookKinds) == kBookKindCount);

// 时刻 → L_sec 坐标 (收盘集合竞价段照走, 不塌到盘后哨兵) ⇄ L_sec_to_clock
constexpr int trade_sec(int clock) { return std::min(rule::aclock::fold(clock, rule::aclock::kOpenCall), kTradeSecs - 1); }
constexpr int trade_clock(int sec) { return features::L_sec_to_clock(static_cast<size_t>(sec)); }

int parse_clock(const std::string &s) {
  if (!hm_shape(s) || !(s.size() == 5 || (s.size() == 8 && s[5] == ':' && std::isdigit(static_cast<unsigned char>(s[6])) && std::isdigit(static_cast<unsigned char>(s[7])))))
    return -1;
  const int h = std::stoi(s.substr(0, 2)), m = std::stoi(s.substr(3, 2)), x = s.size() == 8 ? std::stoi(s.substr(6, 2)) : 0;
  return h < 24 && m < 60 && x < 60 ? h * 3600 + m * 60 + x : -1;
}
std::string w4(double yuan) {
  const double v = yuan / 1e4;
  return v == 0.0 ? "0" : std::fabs(v) < 10.0 ? fmt("%.1f", v)
                                              : base::thou(v);
}
std::string px2(double p) { return p > 0.0 ? fmt("%.2f", p) : "—"; }

int tick_cs(uint32_t tick) { return data::orders::tick_millisecond(tick); }
int tick_sec(uint32_t tick) { return trade_sec(data::orders::tick_clock(tick)); }
float life_of(uint32_t a, uint32_t b) { return std::max(0.f, static_cast<float>(tick_sec(b) - tick_sec(a)) + 0.01f * static_cast<float>(tick_cs(b) - tick_cs(a))); }
bool continuous(data::orders::MarketState s) { return s == data::orders::kContinuousTradingMorning || s == data::orders::kContinuousTradingAfternoon; }

// 大单门槛: 当日新挂单额的 q 分位; 无新挂单 → 无穷 (无大单)
float big_of(const data::orders::FrameView &v, double q) {
  std::vector<double> amount;
  for (size_t i = 0; i < v.head.count; ++i)
    if (const data::orders::Order &o = v.orders[i]; o.order_type == data::orders::kMaker && o.price > 0)
      amount.push_back(static_cast<double>(o.price) * 0.01 * static_cast<double>(o.volume));
  return amount.empty() ? std::numeric_limits<float>::max() : static_cast<float>(math::quantile(amount, q));
}

constexpr size_t kTopEvents = 6; // 额最大的列几起

std::string side_cn(int s) { return s == 0 ? "买" : "卖"; }
std::string ticks(long n) { return n == 0 ? std::string("0") : fmt("%+ld", n); } // 距盘口几跳: 0 在盘口, 带号

} // namespace

void BookRes::build() {
  const bool call = mode == Mode::BookAuction;
  const std::string hms0 = base::hms(rows.empty() ? 0 : rows.front().clock);
  brief();
  pg.tensor("重放范围", {{"秒", static_cast<double>(secs), date + " " + hms0 + " ~ " + base::hms(at + 1) + (call ? " (含集合竞价段)" : "") + ", 逐时表每行 " + std::to_string(step) + " 秒"},
                         {"只", 1, code + "; 当日逐笔 " + base::thou(static_cast<double>(orders)) + " 条"}});
  pg.h3("概况").h4("当日");
  pg.table({{"开", "高", "低", "收", "成交额 万", "大单门槛 万"},
            {{traded ? px2(open) : "—", traded ? px2(high) : "—", traded ? px2(low) : "—", traded ? px2(close) : "—", w4(amt),
              w4(big) + " (当日新挂单额 " + fmt("%.1f", kBigQuantile * 100.0) + " 分位)"}}});
  pg.h4("窗口").bullets({how_of({call ? "主买 / 主卖 = 连续竞价的主动成交额 (竞价撮合没有主动方, 不记)" : "主买 / 主卖 = 主动成交额", "挂 / 撤 = 新挂 / 撤单额"})});
  pg.table({{"主买", "主卖", "挂买", "挂卖", "撤买", "撤卖", "成交价", "平均价差"},
            {{w4(taker[0]), w4(taker[1]), w4(maker[0]), w4(maker[1]), w4(cancel[0]), w4(cancel[1]), last > 0.0 ? px2(first) + " → " + px2(last) : "无成交",
              std::isfinite(spread) ? fmt("%.1f", spread) + " 跳" : "—"}}});
  const bool any = last > 0.0;
  pg.h4("火花线").table({{"线", "火花线", "[最低, 最高]"},
                         {any ? spark_row("逐秒成交价", price, text::f1) : std::vector<Cell>{"逐秒成交价", "— (无成交)", "—"},
                          any ? spark_row("累计主动买 − 主动卖", net, base::thou) : std::vector<Cell>{"累计主动买 − 主动卖", "— (无成交)", "—"}}});
  pg.plot(0);

  Tab t{{"起", "末价", "买一", "卖一", "价差", "主买", "主卖", "挂买", "挂卖", "撤买", "撤卖", "买五档", "卖五档"}, {}};
  if (call)
    t.head.insert(t.head.end(), {"参考价", "匹配", "未匹配"});
  for (const Row &z : rows) {
    const bool book = z.bid > 0.0 && z.ask > z.bid, cross = z.bid > 0.0 && z.ask > 0.0 && !book;
    std::vector<Cell> row{base::hms(z.clock), std::isfinite(z.last) ? px2(z.last) : "—", cross ? "—" : px2(z.bid), cross ? "—" : px2(z.ask), book ? fmt("%.0f", std::round((z.ask - z.bid) * 100.0)) : "—",
                          w4(z.taker[0]), w4(z.taker[1]), w4(z.maker[0]), w4(z.maker[1]), w4(z.cancel[0]), w4(z.cancel[1]), book ? w4(z.depth[0]) : "—", book ? w4(z.depth[1]) : "—"};
    if (call)
      row.emplace_back(px2(z.ref)), row.emplace_back(w4(z.matched)), row.emplace_back(z.imbalance == 0.0 ? std::string("0") : (z.imbalance > 0 ? "+" : "-") + w4(std::fabs(z.imbalance)), z.imbalance);
    t.rows.push_back(std::move(row));
  }
  std::vector<Item> rows_how{"每行 = 窗口 / " + std::to_string(kTimeRows) + " (取整到秒)", "末价 / 买一 / 卖一 = 行末; 五档 = 行末前 5 价位挂单额"};
  if (call)
    rows_how.emplace_back("竞价段多三列: 参考价 = 预撮合价, 匹配 = 可成交额, 未匹配 = + 买剩 / − 卖剩; 竞价段买卖挂单交叉时没有盘口, 买一 / 卖一 / 价差 / 五档写 —");
  pg.h3("逐时").h4("逐时表").bullets({how_of(std::move(rows_how)), "每行 " + std::to_string(step) + " 秒"}).table(std::move(t));

  Tab k{{"事件", "买 起", "买 额", "卖 起", "卖 额", "备注"}, {}};
  for (size_t i = 0; i < 4; ++i) {
    std::string note;
    if (i == kBookSweep && count[i][0] + count[i][1] > 0)
      note = "平均吃 买 " + (count[i][0] ? fmt("%.1f", levels[0] / count[i][0]) : std::string("—")) + " / 卖 " + (count[i][1] ? fmt("%.1f", levels[1] / count[i][1]) : std::string("—")) + " 价位";
    if (i == kBookCancel && (std::isfinite(life[0]) || std::isfinite(life[1])))
      note = "寿命中位 买 " + (std::isfinite(life[0]) ? fmt("%.1f", life[0]) : std::string("—")) + " / 卖 " + (std::isfinite(life[1]) ? fmt("%.1f", life[1]) : std::string("—")) + " 秒";
    k.rows.push_back({kBookKinds[i], std::to_string(count[i][0]), w4(amount[i][0]), std::to_string(count[i][1]), w4(amount[i][1]), note});
  }
  pg.h3("大单").h4("计数").bullets({how_of({"大单 = 额 ≥ 门槛 (当日新挂单额 " + fmt("%.1f", kBigQuantile * 100.0) + " 分位) 的新挂 / 撤单 / 被吃完, 及一个主动单连吃多个价位的扫单"}),
                                    "门槛 " + w4(big) + " 万; 窗口内共 " + std::to_string(events) + " 起"})
      .table(std::move(k));
  pg.h4("额最大");
  if (top.empty()) {
    pg.bullets({"窗口里没有 ≥ 门槛的事件"});
  } else {
    Tab m{{"时刻", "事件", "侧", "价", "距盘口", "额", "寿命 秒"}, {}};
    for (const Event &a : top) {
      const bool sweep = a.kind == kBookSweep;
      const std::string dist = sweep        ? "吃 " + std::to_string(a.levels) + " 价位"
                               : a.best > 0 ? ticks(std::lround((a.side == 0 ? a.best - a.price : a.price - a.best) * 100.0))
                                            : std::string("—");
      const int csec = a.cs / 10; // 毫秒 → 百分秒
      m.rows.push_back({base::hms(a.clock) + (csec < 10 ? ".0" : ".") + std::to_string(csec), kBookKinds[a.kind], side_cn(a.side), sweep ? px2(a.first) + " → " + px2(a.price) : px2(a.price), dist, w4(a.amount),
                        a.life >= 0.0 ? fmt("%.1f", a.life) : "—"});
    }
    pg.bullets({how_of({"额最大的至多 " + std::to_string(kTopEvents) + " 起, 按时序", "侧 = 委托所在侧, 扫单的侧 = 主动方",
                        std::string("距盘口 = 与该委托到达前同侧最优价差几跳 (0 在盘口, + 在盘口后方, − 越过盘口); ") + (call ? "竞价段与盘口交叉时没有盘口, 写 —" : "盘口交叉时写 —"),
                        "寿命 = 挂出到撤 / 吃完的交易秒"})})
        .table(std::move(m));
  }
  pg.h3("全簿").h4("剖面");
  if (profile.empty()) {
    pg.bullets({base::hms(at + 1) + " 秒末簿空" + (call ? " (竞价撮合后到连续竞价前), 换 time 到 09:30 之后再看" : std::string())});
    return;
  }
  double mx = 0.0;
  for (const Level &l : profile)
    mx = std::max(mx, l.amount);
  Tab p{{"档", "价", "额", "柱"}, {}};
  for (const Level &l : profile) {
    std::string bar;
    for (long q = std::max(1L, std::lround(l.amount / mx * 8)); q > 0; --q)
      bar += "█";
    p.rows.push_back({std::string(l.bid ? "买" : "卖") + std::to_string(l.rank), px2(l.price), w4(l.amount), bar});
  }
  pg.bullets({how_of({"窗口末那一秒的秒末", "盘口两侧各至多 " + std::to_string(kProfile) + " 价位"}), base::hms(at + 1) + " 秒末; 全簿挂单额 买 " + w4(book_bid) + " / 卖 " + w4(book_ask) + " 万"})
      .table(std::move(p))
      .plot(1);
}

void BookRes::brief() {
  title = code + " · " + date + " · " + window + " · " + (traded ? "收 " + px2(close) : std::string("无成交")) + " · 窗口主动买 " + w4(taker[0]) + " / 卖 " + w4(taker[1]);
  if (mode == Mode::BookAuction && !rows.empty()) {
    const Event *quit = nullptr; // 额最大的一起有寿命的撤单 (挂多久撤)
    for (const Event &e : top)
      if (e.kind == kBookCancel && e.life >= 0.0 && (!quit || e.amount > quit->amount))
        quit = &e;
    const Row &a = rows.front(), &b = rows.back();
    const auto imb = [](double x) { return (x >= 0 ? "+" : "-") + w4(std::fabs(x)); };
    keys = {"竞价: 参考价 " + px2(a.ref) + " → " + px2(b.ref) + ", 未匹配由 " + imb(a.imbalance) + " 转 " + imb(b.imbalance) + " 万" + (b.imbalance < 0 ? " (卖剩)" : " (买剩)") +
            (quit ? " · " + side_cn(quit->side) + "方大单 " + px2(quit->price) + " 挂 " + fmt("%.1f", quit->life) + " 秒后撤" : std::string())};
    return;
  }
  const int hot = taker[1] > taker[0] ? 1 : 0, cut = cancel[1] > cancel[0] ? 1 : 0;
  std::string big_line = "大单: " + std::to_string(events) + " 起";
  if (const int sw = count[kBookSweep][1] > count[kBookSweep][0] ? 1 : 0; count[kBookSweep][sw] > 0)
    big_line += "; " + side_cn(sw) + "方扫单 " + std::to_string(count[kBookSweep][sw]) + " 起 (平均吃 " + fmt("%.1f", levels[sw] / count[kBookSweep][sw]) + " 价位)";
  if (const int k = count[kBookCancel][1] > count[kBookCancel][0] ? 1 : 0; std::isfinite(life[k]))
    big_line += "; " + side_cn(k) + "方大单撤单寿命中位 " + fmt("%.1f", life[k]) + " 秒";
  keys = {"窗口: 主" + side_cn(hot) + " " + w4(taker[hot]) + (taker[0] == taker[1] ? " = " : " > ") + "主" + side_cn(1 - hot) + " " + w4(taker[1 - hot]) + " 万" +
              (last > 0.0 ? " · 成交价 " + px2(first) + " → " + px2(last) : std::string(" · 无成交")) + " · 撤" + side_cn(cut) + " " + w4(cancel[cut]) + " 万",
          big_line};
}

ResPtr run_view_book(const Call &c, Bay &bay) {
  TRACE_N("AgentBookReplay");
  const ViewEnv &env = bay.env;
  alpha::factors::FactorFlow &F = bay.flow;
  thread_local features::lob::Replay R; // 每个 Lab worker 线程一份, 首次 view_book 时建
  std::string err, code;
  uint32_t asset_id = 0;
  if (!resolve_code(c.str("code"), env, code, asset_id, err))
    return fail(err, "code " + c.str("code") + " 不在池轴里");
  const int date = base::parse_ymd(c.str("date"));
  if (date == 0)
    return fail("date: 日期写成 YYYY-MM-DD", "date 写法不对");
  const std::string w = c.str("time");
  const size_t dash = w.find('-');
  const int from = dash == std::string::npos ? -1 : parse_clock(w.substr(0, dash));
  const int to = dash == std::string::npos ? -1 : parse_clock(w.substr(dash + 1));
  if (from < 0 || to < 0)
    return fail("time: 写成 HH:MM-HH:MM (如 10:00-10:05)", "time 写法不对");
  if (from >= to || !rule::aclock::trading(from) || !rule::aclock::trading(to - 1))
    return fail("time: " + w + " 须起 < 止, 两端在 09:15–11:30 / 13:00–15:00 内 (止是开区间, 可写 11:30 / 15:00)", "time 不在交易时段");
  const int n_secs = trade_sec(to - 1) + 1 - trade_sec(from);
  if (n_secs > kBookMins * 60)
    return fail("time: " + w + " 有 " + std::to_string((n_secs + 59) / 60) + " 分钟交易时间, 至多 " + std::to_string(kBookMins) + " 分钟; 收窄窗口", "窗口超过 " + std::to_string(kBookMins) + " 分钟");
  const int at_clock = to - 1;

  assert(env.ctx->orders && "逐笔帧目录未扫描");
  const auto &orders = *env.ctx->orders;
  const size_t didx = orders.day_idx(date);
  const std::vector<base::Ymd> &ds = orders.days;
  if (didx == ds.size()) {
    const size_t k = base::lower(ds, date);
    static constexpr const char *kWeekend[] = {"周六", "周日"};
    const int wd = base::weekday_of(date);
    const std::string near = (k > 0 ? base::dash(ds[k - 1]) : std::string("—")) + " / " + (k < ds.size() ? base::dash(ds[k]) : std::string("—"));
    const std::string span = ds.empty() ? std::string("本机没有逐笔数据") : "逐笔覆盖 " + base::dash(ds.front()) + " ~ " + base::dash(ds.back()) + ", 其间缺的是非交易日或未编码";
    return fail("date: " + base::dash(date) + (wd >= 5 ? " 不是交易日 (" + std::string(kWeekend[wd - 5]) + ")" : std::string(" 没有逐笔数据")) + " (" + span + "); 前后最近有逐笔的日子 " + near,
                base::dash(date) + " 没有逐笔数据");
  }
  const data::orders::FrameRef &ref = orders.at(didx, asset_id);
  data::orders::FrameView view;
  if (!ref.empty()) {
    data::orders::DayReader rd(date);
    view = R.frame(rd, ref);
  }
  if (view.head.count == 0) {
    const std::string why = ref.tombstone() ? "当日该股逐笔为空 (停牌或没有委托)" : "当日日文件里没有该股 (未上市 / 已退市, 或未编码)";
    return fail("code: " + code + " 在 " + base::dash(date) + " " + why, why);
  }

  const int s0 = trade_sec(from), s1 = trade_sec(to - 1) + 1, at_s = trade_sec(at_clock);
  const size_t n_ord = view.head.count;
  F.progress.begin(base::Phase::Running, n_ord);
  const float big = big_of(view, kBigQuantile);

  struct BookSec {
    int clock = 0;
    float bid = 0, ask = 0, depth[2] = {}, ref = 0, matched = 0, imbalance = 0;
    float taker[2] = {}, maker[2] = {}, cancel[2] = {}, last = 0;
  };
  struct BookEvent {
    int clock = 0, cs = 0;
    BookKind kind = kBookNew;
    int side = 0, levels = 0;
    float price = 0, first = 0, amount = 0, life = -1, best = 0; // best = 委托到达前同侧最优价 (0 = 竞价段或盘口交叉, 无盘口)
  };

  float day_open = 0, day_high = 0, day_low = 0, day_close = 0;
  double day_amount = 0;
  std::vector<BookSec> secs(static_cast<size_t>(s1 - s0));
  for (int t = s0; t < s1; ++t)
    secs[static_cast<size_t>(t - s0)].clock = trade_clock(t);
  std::vector<BookEvent> events;
  std::vector<std::pair<float, float>> profile;

  const features::lob::LobFeature &lf = R.book();
  const auto sec_at = [&](int t) -> BookSec & { return secs[static_cast<size_t>(t - s0)]; };

  BookSec cur;
  int settled = s0;
  bool booked = false;
  const auto settle_until = [&](int t) {
    if (!booked && t > at_s) {
      R.lob.walk_levels([&](float price, int32_t net_qty) {
        if (net_qty != 0)
          profile.emplace_back(price, price * static_cast<float>(net_qty));
      });
      booked = true;
    }
    for (; settled < std::min(t, s1); ++settled) {
      BookSec &x = sec_at(settled);
      x.bid = cur.bid, x.ask = cur.ask, x.depth[0] = cur.depth[0], x.depth[1] = cur.depth[1];
      x.ref = cur.ref, x.matched = cur.matched, x.imbalance = cur.imbalance;
    }
  };
  const auto refresh = [&] {
    cur.bid = lf.quote_price(0, 0), cur.ask = lf.quote_price(1, 0);
    for (int sd = 0; sd < 2; ++sd) {
      cur.depth[sd] = 0.f;
      for (size_t i = 0; i < kDepthLevels; ++i)
        cur.depth[sd] += lf.quote_amount(sd, i);
    }
    cur.ref = lf.auction_ref_price;
    cur.matched = cur.ref * static_cast<float>(lf.auction_matched_qty);
    cur.imbalance = cur.ref * static_cast<float>(lf.auction_imbalance);
  };
  const auto in_win = [&](int t) { return t >= s0 && t < s1; };
  float tob[2] = {}; // 本笔委托到达前的买一 / 卖一 (连续竞价且盘口不交叉, 否则 0)
  const auto push_ev = [&](uint32_t tick, BookKind k, int side, int levels, float price, float first, float amount, float life) {
    events.push_back({data::orders::tick_clock(tick), tick_cs(tick), k, side, levels, price, first, amount, life, tob[side]});
  };
  struct Sweep {
    bool on = false;
    uint32_t id = 0, tick = 0;
    int side = 0, levels = 0;
    float first = 0.f, last = 0.f;
    double amount = 0.0;
  } sw;
  const auto close_sweep = [&] {
    if (sw.on && in_win(tick_sec(sw.tick)) && (sw.levels >= 2 || sw.amount >= big))
      push_ev(sw.tick, kBookSweep, sw.side, sw.levels, sw.last, sw.first, static_cast<float>(sw.amount), -1.f);
    sw.on = false;
  };

  size_t seen = 0;
  int t = 0; // 本笔所在交易秒
  const auto upto = [&](int clock) {
    if (clock == features::lob::Replay::kEnd) {
      close_sweep();
      settle_until(s1);
      return true;
    }
    if (seen > 0 && seen % kCheckEvery == 0) {
      if (F.cancel.load(std::memory_order_relaxed))
        return false;
      F.progress.publish(kCheckEvery);
    }
    ++seen;
    t = trade_sec(clock);
    settle_until(t);
    const bool quoted = continuous(lf.market_state) && cur.bid > 0.f && cur.ask > cur.bid;
    tob[0] = quoted ? cur.bid : 0.f, tob[1] = quoted ? cur.ask : 0.f;
    return true;
  };
  const auto took = [&](const data::orders::Order &o) {
    if (lf.depth_updated)
      refresh();
    const bool win = in_win(t);
    const uint8_t sd = static_cast<uint8_t>(o.order_dir);
    const float price = static_cast<float>(o.price) * 0.01f, volume = static_cast<float>(o.volume);
    BookSec *x = win ? &sec_at(t) : nullptr;
    switch (o.order_type) {
    case data::orders::kMaker:
      close_sweep();
      if (win) {
        x->maker[sd] += price * volume;
        if (price > 0.f && price * volume >= big)
          push_ev(o.tick, kBookNew, sd, 0, price, price, price * volume, -1.f);
      }
      break;
    case data::orders::kCancel: {
      close_sweep();
      if (!win)
        break;
      const float p = price > 0.f ? price : lf.ord_price[sd];
      x->cancel[sd] += p * volume;
      if (p > 0.f && p * volume >= big)
        push_ev(o.tick, kBookCancel, sd, 0, p, p, p * volume, features::lob::ord_reliable(lf, sd) ? life_of(lf.ord_tick[sd], o.tick) : -1.f);
      break;
    }
    case data::orders::kTaker: {
      day_open = day_open > 0.f ? day_open : price;
      day_high = std::max(day_high, price);
      day_low = day_low > 0.f ? std::min(day_low, price) : price;
      day_close = price;
      day_amount += static_cast<double>(price) * volume;
      const uint8_t p = static_cast<uint8_t>(1 - sd);
      if (win) {
        x->last = price;
        if (continuous(lf.market_state))
          x->taker[sd] += price * volume;
        if (features::lob::ord_reliable(lf, p) && lf.ord_rest[p] <= o.volume)
          if (const float a = lf.ord_price[p] * static_cast<float>(lf.ord_orig[p]); a >= big)
            push_ev(o.tick, kBookFilled, p, 0, lf.ord_price[p], lf.ord_price[p], a, life_of(lf.ord_tick[p], o.tick));
      }
      const uint32_t aid = sd == 0 ? o.bid_order_id : o.ask_order_id;
      if (sw.on && sw.id != aid)
        close_sweep();
      if (aid == 0 || !continuous(lf.market_state))
        break;
      if (!sw.on)
        sw = {true, aid, o.tick, sd, 1, price, price, 0.0};
      else if (price != sw.last)
        ++sw.levels, sw.last = price;
      sw.amount += static_cast<double>(price) * volume;
      break;
    }
    default:
      break;
    }
  };
  if (!R.replay(view, asset_id, rule::exch_of(code), upto, took))
    return {};
  std::stable_sort(events.begin(), events.end(), [](const BookEvent &a, const BookEvent &b) { return std::pair(a.clock, a.cs) < std::pair(b.clock, b.cs); });

  // ---- 汇总 ----
  auto res = std::make_shared<BookRes>();
  BookRes &B = *res;
  const int n = static_cast<int>(secs.size()), sp = std::max(1, (n + kTimeRows - 1) / kTimeRows), R_rows = (n + sp - 1) / sp;
  B.code = code, B.date = base::dash(date), B.window = w, B.orders = n_ord, B.secs = n;
  B.traded = day_close > 0, B.open = day_open, B.high = day_high, B.low = day_low, B.close = day_close, B.amt = day_amount;
  B.big = big;
  B.step = sp, B.mode = from < rule::aclock::kOpenMatch || to > rule::aclock::kCloseCall ? Mode::BookAuction : Mode::BookContinuous;

  double spread = 0.0, cum = 0.0;
  int nsp = 0;
  float first = 0.f, carry = 0.f;
  B.price.assign(static_cast<size_t>(n), kNaN), B.net.assign(static_cast<size_t>(n), 0.0);
  for (int i = 0; i < n; ++i) {
    const BookSec &x = secs[static_cast<size_t>(i)];
    for (int e = 0; e < 2; ++e)
      B.taker[e] += x.taker[e], B.maker[e] += x.maker[e], B.cancel[e] += x.cancel[e];
    if (x.last > 0.f)
      first = first > 0.f ? first : x.last, carry = x.last;
    B.price[static_cast<size_t>(i)] = carry > 0.f ? carry : kNaN;
    cum += x.taker[0] - x.taker[1], B.net[static_cast<size_t>(i)] = cum / 1e4;
    if (x.bid > 0.f && x.ask > x.bid)
      spread += (x.ask - x.bid) * 100.0, ++nsp;
  }
  B.first = first, B.last = carry, B.spread = nsp ? spread / nsp : kNaN;

  for (int r = 0; r < R_rows; ++r) {
    const int i0 = r * sp, i1 = std::min(n, i0 + sp);
    BookRes::Row &row = B.rows.emplace_back();
    for (int i = i0; i < i1; ++i)
      for (int e = 0; e < 2; ++e) {
        const BookSec &x = secs[static_cast<size_t>(i)];
        row.taker[e] += x.taker[e], row.maker[e] += x.maker[e], row.cancel[e] += x.cancel[e];
      }
    const BookSec &z = secs[static_cast<size_t>(i1 - 1)];
    row.clock = secs[static_cast<size_t>(i0)].clock, row.last = B.price[static_cast<size_t>(i1 - 1)], row.bid = z.bid, row.ask = z.ask;
    row.depth[0] = z.depth[0], row.depth[1] = z.depth[1], row.ref = z.ref, row.matched = z.matched, row.imbalance = z.imbalance;
  }

  std::vector<double> life[2];
  for (const BookEvent &e : events) {
    ++B.count[e.kind][e.side], B.amount[e.kind][e.side] += e.amount;
    if (e.kind == kBookSweep)
      B.levels[e.side] += e.levels;
    if (e.kind == kBookCancel && e.life >= 0.f)
      life[e.side].push_back(e.life);
  }
  for (int e = 0; e < 2; ++e)
    B.life[e] = math::median(life[e]);
  B.events = events.size();

  std::vector<size_t> order(events.size());
  std::iota(order.begin(), order.end(), size_t{0});
  const size_t m = std::min(order.size(), kTopEvents);
  std::partial_sort(order.begin(), order.begin() + static_cast<std::ptrdiff_t>(m), order.end(), [&](size_t x, size_t y) { return events[x].amount > events[y].amount; });
  order.resize(m);
  std::sort(order.begin(), order.end());
  for (const size_t i : order) {
    const BookEvent &e = events[i];
    B.top.push_back({e.clock, e.cs, e.kind, e.side, e.levels, e.price, e.first, e.amount, e.life, e.best});
  }

  std::vector<std::pair<float, float>> bids, asks;
  B.at = at_clock;
  for (const auto &[p, a] : profile)
    if (a > 0.f)
      bids.emplace_back(p, a), B.book_bid += a;
    else
      asks.emplace_back(p, -a), B.book_ask -= a;
  std::reverse(bids.begin(), bids.end());
  bids.resize(std::min(bids.size(), kProfile)), asks.resize(std::min(asks.size(), kProfile));
  for (size_t i = asks.size(); i-- > 0;)
    B.profile.push_back({false, static_cast<int>(i) + 1, asks[i].first, asks[i].second});
  for (size_t i = 0; i < bids.size(); ++i)
    B.profile.push_back({true, static_cast<int>(i) + 1, bids[i].first, bids[i].second});
  B.build();
  return res;
}

// 连续竞价: 5 分钟窗口, 罩住那天某一行的行末时刻 (没有则随机), 整分起止, 不碰竞价段
template <>
Draw sample<Mode::BookContinuous>(Feed &p) {
  const Spot s = p.spot(true);
  const int len = 5 * 60, lo = trade_sec(rule::aclock::kAmOpen);
  const int mid = s.clock.empty() ? lo + p.below(kTradeSecs - lo) : trade_sec(parse_clock(s.clock));
  const int s0 = std::clamp(mid - len / 2, lo, kTradeSecs - len - 3 * 60) / 60 * 60;
  const std::string win = base::hm(trade_clock(s0) / 60) + "-" + base::hm((trade_clock(s0 + len - 1) + 1) / 60);
  return {.tool = Tool::ViewBook, .args = {{"code", s.code}, {"date", s.day}, {"time", win}}};
}

template <>
Draw sample<Mode::BookAuction>(Feed &p) {
  const Spot s = p.spot(true);
  return {.tool = Tool::ViewBook, .args = {{"code", s.code}, {"date", s.day}, {"time", "09:15-09:25"}}};
}

template <>
Draw sample<Mode::BookFail>(Feed &p) {
  const Spot s = p.spot(true);
  return {.tool = Tool::ViewBook, .args = {{"code", s.code}, {"date", s.day.empty() ? std::string("2026-03-14") : p.weekend(s.day)}, {"time", "09:45-09:50"}}};
}

} // namespace agent
