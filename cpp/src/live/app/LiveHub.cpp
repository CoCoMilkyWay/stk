#include "live/app/LiveHub.hpp"

#include "alpha/engine/File.hpp"  // load_factor (年换手 / 中文名 / 说明)
#include "alpha/engine/Table.hpp" // factor_dir_of / table_of
#include "base/Detach.hpp"
#include "data/asset/Info.hpp"
#include "disk/Json.hpp"
#include "features/store/Lib.hpp"
#include "live/Attrib.hpp"
#include "live/Flows.hpp"
#include "live/app/QuoteFeed.hpp"
#include "market/app/MarketHub.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <filesystem>
#include <functional>
#include <iterator>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <tuple>
#include <unordered_set>

namespace live::app {

using base::strf;

struct LiveHub::Core {
  std::unique_ptr<live::Broker> broker; // connect 时建一次, 之后只读
  std::vector<std::string> steps;       // 下单各步: 「行情」+ broker 的各步, 同 broker 建一次; 只有末步报出委托
  live::trace::Track track;             // 事务线程此刻在哪

  // mu: 三份快照 (改 = 抄一份改了换上)
  std::mutex mu;
  std::shared_ptr<const Inputs> in;
  std::shared_ptr<const Task> task;
  std::shared_ptr<const std::vector<OrderJob>> jobs = std::make_shared<const std::vector<OrderJob>>();
};

namespace {

using Core = LiveHub::Core;
using Lock = std::lock_guard<std::mutex>;

double mono() { return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count(); }

// 改核心的一份快照 m: 抄一份, f 改了换上
template <class T, class F>
void edit(Core &c, std::shared_ptr<const T> Core::*m, F &&f) {
  Lock lk(c.mu);
  auto x = std::make_shared<T>(*(c.*m));
  f(*x);
  c.*m = std::move(x);
}

// 改正下着的那单 (最近几单之首, 在跑): 同 edit → 改后的本单; 不在下单即不动 → 空
template <class F>
std::optional<OrderJob> ordering(Core &c, F &&f) {
  Lock lk(c.mu);
  if (c.jobs->empty() || c.jobs->front().st != JobSt::Run)
    return std::nullopt;
  auto v = std::make_shared<std::vector<OrderJob>>(*c.jobs);
  f(v->front());
  c.jobs = std::move(v);
  return c.jobs->front();
}

std::shared_ptr<const Inputs> inputs(Core &c) {
  Lock lk(c.mu);
  return c.in;
}

// 视图 (BoardView / PlanView) 换上重算的 next: 只是在等且已有上一份即留着上一份照显、只换 wait, 否则整份换
template <class V>
void settle(V &cur, V next) {
  if (next.wait.empty() || !cur.ready())
    cur = std::move(next);
  else
    cur.wait = std::move(next.wait);
}

// 显示名 (见 LiveHub::name_of): 本地库 l 有的个股 (交易所 + 代码对得上) 取本地简称, 否则 fallback
const std::string &local_name(const live::terms::Local &l, const std::string &code, const std::string &fallback) {
  const auto i = l.find(code);
  return i != l.end() && i->second.exch == rule::exch_of(code) && !i->second.name.empty() ? i->second.name : fallback;
}

// 名单的派生: 其中可买的 (随条款)
void derive_list(Inputs &x) { x.list.buy = x.terms.merged ? live::rebal::buyable(x.list.codes, *x.terms.merged) : std::vector<live::Sec>{}; }
// 两组的派生: 条款 = 券商的合本地库; 名单
void derive(Inputs &x) {
  x.terms.merged = x.terms.raw ? std::make_shared<const live::Terms>(live::terms::merged(x.terms.raw->terms, *x.terms.local)) : nullptr;
  derive_list(x);
}

// ---------- 资金 ----------

std::vector<std::string> strat_names(const Fund &f) {
  std::vector<std::string> out;
  for (const Fund::Pool &p : f.pools)
    for (const Fund::Strat &s : p.strats)
      out.push_back(s.name);
  return out;
}

// 落盘的两本账 (对仗): 池的 (持有 / 现金; 池占比派生不落) ⇄ 因子的 (理论持股 / 等成交的买入 / 上次调仓)
struct PoolBook {
  live::rebal::Bal held;
  double cash = 0;
};
struct FactorBook {
  live::rebal::Bal theo, due;
  std::string last;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(PoolBook, held, cash)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(FactorBook, theo, due, last)

// 资金里沿用的: 池的账 (池名) / 份额 (组合名) / 因子的账 (因子键) + due 记于哪天
struct Saved {
  std::map<std::string, PoolBook> pool;
  std::map<std::string, double> strat;
  std::map<std::string, FactorBook> fac;
  base::Ymd due_on = 0;
};
Saved saved_of(const Fund &f) {
  Saved s{.due_on = f.due_on};
  for (const Fund::Pool &p : f.pools) {
    s.pool[p.name] = {p.held, p.cash};
    for (const Fund::Strat &st : p.strats) {
      s.strat[st.name] = st.e;
      for (const Fund::Factor &x : st.facs)
        s.fac[x.key] = {x.theo, x.due, x.last};
    }
  }
  return s;
}
template <class M, class V>
V saved_at(const M &m, const std::string &k, V dflt) {
  const auto i = m.find(k);
  return i == m.end() ? dflt : i->second;
}
// 按策略序读组合文件成资金: 池 = 条目所在的池 (空组合 = 空名), 序 = 首次出现; 池的账 / 份额 / 因子的账按名 / 键取 s, 没有的为空 / 0
Fund build(const std::vector<std::string> &order, const Saved &s) {
  Fund f{.due_on = s.due_on};
  for (const std::string &name : order) {
    const std::vector<alpha::engine::PortfolioEntry> es = alpha::engine::load_portfolio(name);
    Fund::Strat st{.name = name, .e = saved_at(s.strat, name, 0.0), .why = alpha::engine::live_why(es)};
    for (const alpha::engine::PortfolioEntry &e : es) {
      const std::string key = name + "|" + e.key();
      const FactorBook b = saved_at(s.fac, key, FactorBook{});
      st.facs.push_back({.e = e, .key = key, .theo = b.theo, .due = b.due, .last = b.last});
    }
    const std::string pool = es.empty() ? std::string{} : es.front().pool;
    auto p = std::ranges::find(f.pools, pool, &Fund::Pool::name);
    if (p == f.pools.end()) {
      const PoolBook b = saved_at(s.pool, pool, PoolBook{});
      p = f.pools.insert(f.pools.end(), Fund::Pool{.name = pool, .held = b.held, .cash = b.cash});
    }
    p->strats.push_back(std::move(st));
  }
  for (Fund::Pool &p : f.pools)
    p.normalize();
  return f;
}

// attrib.json (程序记, disk/Json.hpp): 池的账 {池名: …} · 因子的账 {因子键: …} (空的都不记) · 锁仓 · due 记于哪天
struct AttribFile {
  std::map<std::string, PoolBook> pools;
  std::map<std::string, FactorBook> facs;
  std::set<std::string> lock;
  base::Ymd due_on = 0;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(AttribFile, pools, facs, lock, due_on)
void save_attrib(const Fund &f, const std::set<std::string> &lock) {
  AttribFile o{.lock = lock, .due_on = f.due_on};
  for (const Fund::Pool &p : f.pools)
    if (!p.held.empty() || p.cash != 0)
      o.pools[p.name] = {p.held, p.cash};
  for (const FactorAt &a : flat(f))
    if (!a.factor->theo.empty() || !a.factor->due.empty() || !a.factor->last.empty())
      o.facs[a.factor->key] = {a.factor->theo, a.factor->due, a.factor->last};
  disk::write_json(disk::LiveAttribFile, {}, o);
}

// 池外未分配 code 对账时进的池: 资金里先含它的池 (按池序, 池的成分); 都不含 = kNoPool
size_t home_of(const Inputs &in, const std::string &code) {
  for (size_t k = 0; k < in.fund->pools.size(); ++k)
    if (const std::set<std::string> *m = in.pool(in.fund->pools[k].name); m && m->contains(code))
      return k;
  return live::attrib::kNoPool;
}

// 各池占总资产 (池序; Fund::Pool::e) 按快照 s 的现价: (Σ 持有 × 现价 + 现金) / 总资产
std::vector<double> shares_of(const Fund &f, const live::Snapshot &s) {
  const double assets = live::rebal::now_of(s).assets;
  std::vector<double> o;
  for (const Fund::Pool &p : f.pools) {
    double v = p.cash;
    for (const auto &[c, n] : p.held)
      if (const live::Position *h = s.positions.find(c))
        v += static_cast<double>(n) * h->price;
    o.push_back(assets > 0 ? v / assets : 0);
  }
  return o;
}

// 打分 s 里摊平的因子 a 那一腿: 整组合可实时、腿实时 (有根) 且对得上条目 → s; 否则空
const alpha::engine::LiveScore *scored(const alpha::engine::LiveScore *s, const FactorAt &a) {
  return s && s->why.empty() && a.leg < s->legs.size() && s->legs[a.leg].root >= 0 && s->legs[a.leg].it.e.key() == a.factor->e.key() ? s : nullptr;
}

// 试算的池 (池的账: 现金 / 持有) 与因子 (见 live/Rebal.hpp; 占池 = 策略份额 / 因子数) + 范围另限的代码, 随选中 (因子 = 调仓范围 in_scope Rebal):
//   一只 = 只这只; 一份未分配 / 锁仓 = 空 (调仓本就不动它们); 其余不限
struct Trial {
  std::vector<live::rebal::Pool> pools;
  std::vector<std::string> keys; // [因子] 键
  std::vector<live::rebal::Factor> facs;
  std::optional<std::set<std::string>> codes;
};
Trial trial_of(const Inputs &in) {
  using K = Focus::Kind;
  const Focus &f = in.focus;
  Trial t;
  for (const Fund::Pool &p : in.fund->pools)
    t.pools.push_back({p.cash, p.held});
  for (const FactorAt &a : flat(*in.fund)) {
    const Fund::Factor &x = *a.factor;
    live::rebal::Factor r{.weight = a.strat->e / static_cast<double>(a.strat->facs.size()), .theo = x.theo, .on = in_scope(f, Focus::Use::Rebal, a), .pool = static_cast<size_t>(a.pool - in.fund->pools.data())};
    if (const Inputs::Book *b = in.book(x.key))
      r.cap = b->cap, r.members = b->members;
    t.keys.push_back(x.key);
    t.facs.push_back(std::move(r));
  }
  if (f.kind == K::Stock || f.kind == K::Free || f.kind == K::Lock)
    t.codes = f.kind == K::Stock ? std::set<std::string>{f.id} : std::set<std::string>{};
  return t;
}

std::optional<live::rebal::Plan> plan_of(const Inputs &in, const live::Snapshot &s, const Trial &t) {
  return live::rebal::plan(s, *in.price.px0, *in.price.quotes, *in.terms.merged, t.pools, t.facs, t.codes, in.cfg);
}

// ---------- 行情 ----------

// 持仓、今日成交、负债、各因子的成员与理论持股、名单里可买的, 按代码去重 (因子的取本地库的市场)
std::vector<live::Sec> watch_set(const live::Snapshot *snap, const Inputs &in) {
  std::vector<live::Sec> v;
  std::unordered_set<std::string> seen;
  const auto add = [&](const live::Sec &s) {
    if (seen.insert(s.code).second)
      v.push_back(s);
  };
  if (snap) {
    for (const live::Sec *s : live::held(*snap))
      add(*s);
    for (const live::Traded &f : snap->fills.by_code.list)
      add(f);
  }
  const auto add_code = [&](const std::string &c) { add({c, local_name(*in.terms.local, c, c), rule::exch_of(c)}); };
  for (const Fund::Pool &p : in.fund->pools) // 池持有 ⊇ 本池各因子的理论持股
    for (const auto &[c, n] : p.held)
      add_code(c);
  for (const FactorAt &a : flat(*in.fund)) {
    if (const Inputs::Book *b = in.book(a.factor->key))
      for (const std::string &c : b->members)
        add_code(c);
  }
  for (const live::Sec &s : in.list.buy)
    add(s);
  return v;
}

// code 的成交价 (池的账用): 快照 s 里当日 side 方向的成交均价 › s 的持仓现价 › 行情现价; 都没有 → 空
std::optional<double> trade_px(const live::Snapshot &s, const Inputs &in, const std::string &code, int side) {
  if (const live::Traded *f = s.fills.by_code.find(code); f && f->qty[side] > 0)
    return f->amount[side] / static_cast<double>(f->qty[side]);
  if (const live::Position *h = s.positions.find(code); h && h->price > 0)
    return h->price;
  if (in.price.quotes)
    if (const auto i = in.price.quotes->find(code); i != in.price.quotes->end() && i->second.price > 0)
      return i->second.price;
  return std::nullopt;
}

// 账户里各只 (live::held) 在 q 里的现价; 缺一只 → 空
std::shared_ptr<const live::rebal::Prices> prices_of(const live::Snapshot &s, const live::Quotes &q) {
  auto price = std::make_shared<live::rebal::Prices>();
  for (const live::Sec *x : live::held(s)) {
    const auto i = q.find(x->code);
    if (i == q.end())
      return nullptr;
    (*price)[x->code] = i->second.price;
  }
  return price;
}

// 行情 q 整份换上; 快照是新读到的且其各只都有了即记作读时现价
void take(Core &c, const std::shared_ptr<const live::Snapshot> &snap, std::shared_ptr<const live::Quotes> q) {
  int sec = -1;
  for (const auto &[code, x] : *q)
    sec = std::max(sec, x.sec);
  std::shared_ptr<const live::rebal::Prices> price = snap ? prices_of(*snap, *q) : nullptr;
  edit(c, &Core::in, [&](Inputs &x) {
    x.price.quotes = std::move(q);
    x.price.sec = sec;
    if (price && snap != x.price.snap) {
      x.price.snap = snap;
      x.price.px0 = std::move(price);
    }
  });
}

// 现取 secs 的行情 (事务要此刻的价, 不等订阅那一路) 换上; 取不到 → Fail (一试, 不卡在半路)
void fetch(Core &c, data::api::sina::Client &cl, const std::shared_ptr<const live::Snapshot> &snap, const std::vector<live::Sec> &secs) {
  std::optional<live::Quotes> q = quotes_of(cl, secs);
  live::need(q.has_value(), "新浪取不到行情 (%zu 只)", secs.size());
  take(c, snap, std::make_shared<const live::Quotes>(std::move(*q)));
}

// ---------- 事务 ----------

live::trace::Kw quote_json(const live::Quote &q) {
  const auto book = [](const std::vector<live::Level> &side) {
    nlohmann::json v = nlohmann::json::array();
    for (const live::Level &l : side)
      v.push_back({l.price, l.volume});
    return v;
  };
  return {{"at", base::hms(q.sec)}, {"price", q.price}, {"last_close", q.last_close}, {"auction", live::auction(q)}, {"ask", book(q.book[live::kBuy])}, {"bid", book(q.book[live::kSell])}};
}

std::string quote_text(const live::Quote &q) {
  const auto top = [](const std::vector<live::Level> &side) { return side.empty() ? std::string("-") : strf("%.3f", side[0].price); };
  return strf("行情 %s 现价 %.3f 昨收 %.3f · 卖一 %s 买一 %s%s", base::hms(q.sec).c_str(), q.price, q.last_close,
              top(q.book[live::kBuy]).c_str(), top(q.book[live::kSell]).c_str(), live::auction(q) ? " · 竞价中" : "");
}

// 走到哪一步 (事务的第二级标签; 批量下单时即本单在批里的位置, 如「卖出 2/5」)
void stage(Core &c, std::string s) {
  edit(c, &Core::task, [&](Task &x) { x.step = std::move(s); });
}

// 事务里下一单: 「行情」从 feed 取盘口记一条、按 mode 定委托价 (yuan > 0 = 按额: 额定价、按委托价折股; 否则按 o.qty 股), 再交 broker 下.
// 本单进最近几单之首, 其各步 (段名即步名) 与实时一行经事务线程的 Hooks 同步进本单; 请求与结局各记一条.
// 成败看 st, 不抛: 本单出的任何错 (含应答畸形抛的) 都收在本单, 批量下单接着下后面的.
// 名称换成显示名 (本地库简称): 券商表给的可能是全称, 客户端切图表按标题里的简称认
OrderJob exec(Core &c, QuoteFeed &feed, live::OrderReq o, double yuan, live::PriceMode mode, const std::string &at) {
  o.name = local_name(*inputs(c)->terms.local, o.code, o.name);
  const char *price_name = live::kPriceModeNames[static_cast<int>(mode)];
  std::string label = yuan > 0 ? strf("%gW", yuan / 1e4) : strf("%lld股", static_cast<long long>(o.qty));
  live::trace::note("order", strf("%s %s %s %s %s · %s", live::side_name(o.side), live::credit_name(o.credit), o.code.c_str(), o.name.c_str(), label.c_str(), price_name),
                    {{"order", live::to_json(o)}, {"yuan", yuan}, {"mode", price_name}});
  stage(c, at);

  OrderJob j;
  j.sec = live::sec_now();
  j.o = o;
  j.label = std::move(label);
  edit(c, &Core::jobs, [&](std::vector<OrderJob> &v) {
    v.insert(v.begin(), std::move(j));
    if (v.size() > kOrderCap)
      v.pop_back();
  });

  live::Placed p;
  const std::string err = live::guard([&] {
    const std::string q = live::quiet(live::sec_now());
    live::need(q.empty(), q);
    {
      live::trace::Span sp("行情");
      const QuoteFeed::Snap b = feed.get(o);
      const live::Quote &q = b.q;
      live::trace::note("quote", quote_text(q) + (b.fed ? strf(" · 流 %.1fs 前", b.age) : " · 现取"),
                        {{"quote", quote_json(q)}, {"fed", b.fed}, {"age", std::round(b.age * 100) / 100}});
      const std::optional<double> ref = live::ref(q);
      live::need(ref.has_value(), "无参考价");
      const std::optional<double> price = live::order_price(q, o.side, mode, yuan > 0 ? yuan : static_cast<double>(o.qty) * *ref);
      live::need(price.has_value(), "盘口为空 (竞价还没撮合出价 / 停牌), 定不了委托价");
      o.price = *price;
      if (yuan > 0)
        o.qty = live::shares_of(o.code, o.side, yuan, o.price);
      ordering(c, [&](OrderJob &y) { y.o = o; });
    }
    p = c.broker->place(o);
  });
  const std::optional<OrderJob> got = ordering(c, [&](OrderJob &y) {
    y.st = err.empty() ? JobSt::Ok : JobSt::Err;
    y.got = p;
    y.msg = err.empty() ? p.msg : err;
  });
  assert(got && "本单在跑");
  const OrderJob &out = *got;
  live::trace::note("job", strf("%s %s %s", job_name(out.st), out.live.c_str(), out.msg.c_str()),
                    {{"job", {{"state", job_name(out.st)}, {"live", out.live}, {"msg", out.msg}, {"qty", out.got.qty}, {"price", out.got.price}}}});
  return out;
}

std::string failed(const OrderJob &j) { return strf("%s %s 下单失败: %s", j.o.code.c_str(), j.o.name.c_str(), j.msg.c_str()); }

// 批里一单下完, 末了要不要重下一次 (空 = 不): 停在报出委托之前的原样重下 (客户端一时没跟上 / 钱券那时还没到账; 每次至多费几秒);
// 买单被最大可买封顶少买的重下余量 (够起买量): 前面的卖单陆续成交, 回款与腾出的保证金随之到账
std::optional<live::OrderReq> redo(const Core &c, const OrderJob &j) {
  if (j.st == JobSt::Err)
    return j.at + 1 < c.steps.size() ? std::optional<live::OrderReq>(j.o) : std::nullopt;
  const int64_t rest = j.o.qty - j.got.qty;
  if (j.o.side != live::kBuy || rest < rule::kBoardDefs[rule::board_of(j.o.code)].lot.first)
    return std::nullopt;
  live::OrderReq o = j.o;
  o.qty = rest;
  return o;
}

// 两样拉取 (同形, 下标 kPulls 序): miss = 拉过之后、快照 s 读到后另该拉的情形 (PullSpec::also; 空 = 无); run = 拉 → 存, 换上 → 拉于
bool terms_miss(Core &c, const live::Snapshot &s) {
  const std::shared_ptr<const Inputs> in = inputs(c);
  assert(in->terms.raw && "拉过才核缺");
  std::vector<std::string> codes;
  for (const live::Sec &x : watch_set(&s, *in))
    codes.push_back(x.code);
  return live::terms::missing(in->terms.raw->terms, *in->terms.local, codes);
}

base::Ymd terms_run(Core &c) {
  auto x = std::make_shared<const live::terms::Cache>(live::terms::pull(*c.broker));
  const base::Ymd d = x->pulled;
  edit(c, &Core::in, [&](Inputs &in) {
    in.terms.raw = std::move(x);
    derive(in);
  });
  return d;
}
base::Ymd flows_run(Core &c) { return live::flows::pull(*c.broker).pulled; }

struct PullDef : PullSpec {
  bool (*miss)(Core &, const live::Snapshot &);
  base::Ymd (*run)(Core &);
};
constexpr PullDef kPullDefs[] = {
    {{"更新两融名单", 7,
      "客户端重查融资标的与担保品两张全表 (慢, 期间独占客户端界面), 整份换掉缓存 output/live/terms.csv; 平时只用缓存\n"
      "个股的名称、融资标的、担保品另经本地库核 (Database 同步的两融明细 / 在市)",
      "持仓 / 负债 / 各因子 / 名单里有缓存没有的代码", "两融条款缓存拉于哪天 · 只数"},
     terms_miss,
     terms_run},
    {{"更新资金流水", 1,
      "客户端重查账本末日起的资金流水与历史成交 (慢, 一窗 30 天), 并入账本; 历史成交逐日逐只对上流水的买卖, 再刷新一轮核对 (流水累计的持仓 + 今日成交 = 券商持仓)\n"
      "才落 output/live/flows.csv · deals.csv; 账户净值 (Market 自选首行「账户」) 随账本重放, 历史成交另给日内回推与成交点",
      "", "资金流水账本拉于哪天 (账本截至其前一日)"},
     nullptr,
     flows_run},
};
static_assert(std::size(kPullDefs) == std::size(kPulls));

const PullDef &def(Pull p) { return kPullDefs[static_cast<int>(p)]; }

// p 该拉了 (今天 d, 快照 s 读到后): 还没拉过、拉过满 age 天, 或另该拉
bool due(Core &c, Pull p, const live::Snapshot &s, base::Ymd d) {
  const base::Ymd at = inputs(c)->pulled[static_cast<int>(p)];
  return !at || base::add_days(at, def(p).age) <= d || (def(p).miss && def(p).miss(c, s));
}

// 拉 p (事务里), 记下拉于
void pull_run(Core &c, Pull p) {
  const base::Ymd d = def(p).run(c);
  edit(c, &Core::in, [&](Inputs &x) { x.pulled[static_cast<int>(p)] = d; });
}

// 刷新一轮 (成交、持仓、挂单、信用账户), 记下账户
std::shared_ptr<const live::Snapshot> sync(Core &c) {
  live::trace::Span sp("刷新");
  c.broker->sync();
  auto snap = c.broker->snapshot();
  assert(snap);
  const live::Account &a = snap->account;
  nlohmann::json debts = nlohmann::json::object();
  for (const live::Debt &d : snap->debts.list)
    debts[d.code] = {d.qty, d.amount};
  live::trace::note("account", strf("账户: 现金 %s · 可用保证金 %s · 负债 %s", wan(a.cash).c_str(), wan(a.avail).c_str(), wan(a.debt).c_str()),
                    {{"account", {{"at", base::hms(snap->at)}, {"assets", a.assets}, {"debt", a.debt}, {"net", a.net}, {"avail", a.avail}, {"cash", a.cash}, {"debts", debts}}}});
  return snap;
}

// 现做的一份试算 (连同其因子, 回写用)
struct Done {
  Trial t;
  live::rebal::Plan p;
};
Done plan_now(Core &c, data::api::sina::Client &cl, const live::Snapshot &snap, const std::shared_ptr<const live::Snapshot> &ptr) {
  live::trace::Span sp("试算");
  fetch(c, cl, ptr, watch_set(&snap, *inputs(c)));
  const std::shared_ptr<const Inputs> in = inputs(c);
  live::need(in->terms.err.empty(), "%s", in->terms.err.c_str());
  live::need(in->terms.merged != nullptr, "两融条款还没拉过");
  live::need(in->price.snap == ptr, "账户各只的行情没取齐");
  Trial t = trial_of(*in);
  const std::optional<live::rebal::Plan> p = plan_of(*in, snap, t);
  live::need(p.has_value(), "新浪没给齐要的行情");
  nlohmann::json factors = nlohmann::json::array();
  for (size_t k = 0; k < t.facs.size(); ++k)
    factors.push_back({{"key", t.keys[k]}, {"weight", t.facs[k].weight}, {"on", t.facs[k].on}, {"theo", t.facs[k].theo}, {"tgt", p->tgt[k]}});
  live::trace::note("plan", strf("试算: 买入 %s · 补齐 %.0f%% · %zu 单 · 成本 %.0f", wan(p->use).c_str(), p->alpha * 100, p->orders.size(), p->cost),
                    {{"cfg", live::rebal::to_json(in->cfg)}, {"facs", factors}, {"codes", t.codes ? nlohmann::json(*t.codes) : nlohmann::json()}, {"plan", live::rebal::to_json(*p)}});
  return {std::move(t), *p};
}

// 按成交回写 (live/Attrib.hpp): 动的各只 bal0 → bal1 的变动分给范围内的因子 (按键找; 其间资金改了结构, 找不到的不计), 各池随后跟上本池理论
//   (成交价见 trade_px; 取不到 → Fail, 由调用方收进结局); 买单没成的余量按序记给仍有缺口 (目标 − 理论) 的范围内因子 (due 整份换, 记于今日);
//   不限代码即记上次调仓; 随即落盘
void write_back(Core &c, const Done &d, const live::Snapshot &s0, const live::Snapshot &s1) {
  const auto bal = [](const live::Snapshot &s, const std::string &code) {
    const live::Position *h = s.positions.find(code);
    return h ? h->balance : int64_t{0};
  };
  const std::string stamp = strf("%s %s", base::dash(base::today_ymd()).substr(5).c_str(), base::hm(live::sec_now() / 60).c_str());
  edit(c, &Core::in, [&](Inputs &x) {
    auto f = std::make_shared<Fund>(*x.fund);
    std::map<std::string, Fund::Factor *> by;
    each(*f, [&](Fund::Pool &, Fund::Strat &, Fund::Factor &a) { by[a.key] = &a; });
    std::vector<live::rebal::Bal *> theo, due;
    std::vector<const live::rebal::Bal *> tgt;
    for (size_t k = 0; k < d.t.facs.size(); ++k)
      if (const auto i = by.find(d.t.keys[k]); d.t.facs[k].on && i != by.end()) {
        theo.push_back(&i->second->theo);
        due.push_back(&i->second->due);
        tgt.push_back(&d.p.tgt[k]);
        if (!d.t.codes)
          i->second->last = stamp;
      }
    std::vector<live::rebal::Bal> was;
    for (const live::attrib::PoolRef &p : books(std::as_const(*f)))
      was.push_back(live::attrib::theo_of(p));
    live::rebal::Prices px;
    std::map<std::string, int> traded;
    for (const auto &[code, w] : d.p.want) {
      const int64_t e = bal(s1, code) - bal(s0, code);
      live::attrib::write_back(theo, tgt, code, e);
      traded[code] = e > 0 ? live::kBuy : e < 0 ? live::kSell
                                                : 0;
      const std::optional<double> p = trade_px(s1, x, code, e >= 0 ? live::kBuy : live::kSell);
      live::need(p.has_value(), "%s 取不到成交价, 池的账没回写", code.c_str());
      px[code] = *p;
    }
    const std::vector<live::attrib::PoolMut> bs = books(*f);
    for (size_t k = 0; k < bs.size(); ++k)
      live::attrib::follow(bs[k], was[k], px, traded, x.cfg.fee);
    each(*f, [](Fund::Pool &, Fund::Strat &, Fund::Factor &a) { a.due.clear(); });
    f->due_on = base::today_ymd();
    const auto at = [](const live::rebal::Bal &b, const std::string &c) { const auto i = b.find(c); return i == b.end() ? int64_t{0} : i->second; };
    for (const live::rebal::Order &o : d.p.orders)
      if (o.side == live::kBuy) {
        int64_t left = o.qty - std::max<int64_t>(0, bal(s1, o.code) - bal(s0, o.code));
        for (size_t j = 0; j < theo.size() && left > 0; ++j)
          if (const int64_t n = std::min(left, at(*tgt[j], o.code) - at(*theo[j], o.code)); n > 0)
            (*due[j])[o.code] += n, left -= n;
      }
    x.fund = f;
    save_attrib(*f, x.cfg.lock);
  });
}

// 执行调仓. 要紧处:
//   · 只收单不撮合的静默段 (live::quiet) 不起: 盘口不作数; 各单下前另核一次 (批跨进静默段即其后各单失败)
//   · 试算现做一遍 (刷新后的账户 + 此刻行情), 页面上的那份只作预览; 各单的股数照它, 委托价下单时按新取的盘口再定
//   · 一口气下完, 不等成交: 卖出回款 / 腾出的保证金在卖单成交前还没到账, 紧跟着的融资买单由下单页的最大可买封顶 (少买的余量批末重下);
//     不等是有意的 —— 等成交会在半路卡住 (卖了一半没买), 留下方向与价格敞口
//   · 一单失败 (含任何意外) 只记下、接着下后面的; 批末把没报出就停下的与封顶少买的余量按原序重下一轮 (redo, 只一轮),
//     仍没下成的末了一并报失败 (该补哪几单); 取行情、等界面一律有界, 不会卡在某一单
//   · 下完即清掉卖出设置 (先于末了的刷新: 刷新失败也不留着): 再点执行不会重复卖
//   · 末了刷新一轮, 按其前后的持仓变动回写范围内各因子的理论持股 (那时还没成交的部分不计: 后成交的买入落未分配, 卖出由对账让);
//     刷新失败只记进结局 (不回写, 由对账收), 不盖掉各单的结局
void rebal_task(Core &c) {
  const std::string q = live::quiet(live::sec_now());
  live::need(q.empty(), q);
  data::api::sina::Client cl(data::api::sina::kQuoteHost, market::quote::ip_pool().relay());
  if (!inputs(c)->terms.raw)
    pull_run(c, Pull::Terms);
  const auto snap = sync(c);
  const std::string doubt = live::attrib::whole(*snap);
  live::need(doubt.empty(), "持仓不全, 不调仓 (免得按读漏的持仓买回): %s", doubt.c_str());
  if (!snap->pendings.list.empty()) {
    std::string s;
    for (const live::Pending &r : snap->pendings.list)
      s += strf("%s%s %s %lld股", s.empty() ? "" : "、", r.code.c_str(), r.name.c_str(), static_cast<long long>(r.qty - r.filled));
    live::fail(strf("还有 %zu 笔未成交委托 (%s), 撤掉或等成交后再调仓", snap->pendings.list.size(), s.c_str()));
  }
  const live::PriceMode mode = inputs(c)->cfg.price;
  const Done done = plan_now(c, cl, *snap, snap);
  const live::rebal::Plan &p = done.p;
  std::vector<std::string> fails; // 没下成的单: 记下接着下后面的, 末了一并报
  c.broker->batch([&] {
    QuoteFeed feed(std::vector<live::Sec>(p.orders.begin(), p.orders.end()));
    std::vector<live::OrderReq> again; // 末了重下的 (见 redo), 原序
    for (size_t i = 0; i < p.orders.size(); ++i) {
      const live::rebal::Order &o = p.orders[i];
      const OrderJob j = exec(c, feed, o, 0, mode, strf("%s %zu/%zu", live::side_name(o.side), i + 1, p.orders.size()));
      if (std::optional<live::OrderReq> r = redo(c, j))
        again.push_back(std::move(*r));
      else if (j.st != JobSt::Ok)
        fails.push_back(failed(j));
    }
    for (size_t i = 0; i < again.size(); ++i) {
      const OrderJob j = exec(c, feed, again[i], 0, mode, strf("重下 %zu/%zu", i + 1, again.size()));
      if (j.st != JobSt::Ok)
        fails.push_back(failed(j));
    }
  });
  edit(c, &Core::in, [](Inputs &x) { x.cfg.sells.clear(); });
  stage(c, "");
  const std::string after = live::guard([&] { write_back(c, done, *snap, *sync(c)); });
  if (!fails.empty()) {
    std::string s;
    for (const std::string &f : fails)
      s += (s.empty() ? "" : "; ") + f;
    live::fail(strf("%zu 单没下成, 其余照下: %s%s", fails.size(), s.c_str(), after.empty() ? "" : ("; 末了刷新失败: " + after).c_str()));
  }
  live::need(after.empty(), "各单已下, 末了刷新失败: %s", after.c_str());
}

// 现金还款: 刷新后的已清仓仍负债各只 (欠款少的先还), 共至多 cap 元 (∞ = 全部还清; 客户端另以可用金额封顶); 各笔 broker 各记一条; 末了的刷新失败只记进结局
void repay_task(Core &c, double cap) {
  const auto snap = sync(c);
  std::vector<std::string> codes;
  double owe = 0;
  for (const live::Debt *d : live::orphans(*snap))
    codes.push_back(d->code), owe += d->amount;
  live::need(!codes.empty(), "没有已清仓仍负债的");
  live::need(snap->account.cash >= 0.01, "现金 %s, 还不了", wan(snap->account.cash).c_str());
  const bool full = std::isinf(cap);
  live::trace::note("repay", strf("已清仓仍负债 %zu 只共 %s, 现金还%s", codes.size(), wan(owe).c_str(), full ? "清" : ("至多 " + wan(cap)).c_str()),
                    {{"codes", codes}, {"owe", owe}, {"full", full}});
  const std::vector<live::Repaid> r = c.broker->repay({codes, cap});
  double sum = 0;
  for (const live::Repaid &x : r)
    sum += x.amount;
  live::trace::note("repay", strf("已还 %zu 笔共 %s", r.size(), wan(sum).c_str()), {{"n", r.size()}, {"sum", sum}});
  const std::string after = live::guard([&] { sync(c); });
  live::need(after.empty(), "已还 %zu 笔共 %s, 末了刷新失败: %s", r.size(), wan(sum).c_str(), after.c_str());
}

// 策略 names 所用各池的 Bar 库轴 (全局 id 升序): 补分钟 K 插队的码; 不可实时的组合 / 池不计 (同 LiveFactorService 的判据)
std::vector<uint32_t> pool_members(const std::vector<std::string> &names) {
  std::vector<uint32_t> ids;
  for (const std::string &n : names) {
    const std::vector<alpha::engine::PortfolioEntry> es = alpha::engine::load_portfolio(n);
    if (!alpha::engine::live_why(es).empty() || std::ranges::none_of(features::store::feature_pools(), [&](const features::store::PoolDef &p) { return p.name == es.front().pool; }))
      continue;
    const features::store::Lib lib = features::store::load_lib(features::lib_id(features::store::pool_id(es.front().pool), features::TierId::Bar));
    ids.insert(ids.end(), lib.axis.ids.begin(), lib.axis.ids.end());
  }
  std::ranges::sort(ids);
  ids.erase(std::ranges::unique(ids).begin(), ids.end());
  return ids;
}

// 后台起一件事务; 已有事务在跑 → 不收, false.
//   事务线程挂 Watch + Hooks: 段 / 实时一行 / 记一条照常经 live::trace 落交互日志, Hooks 另把记的各条落本件事务的日志文件
//   (output/run/live/task/<时刻>.jsonl, 留最近 kTaskKeep 个: 下单留底比交互日志留得久) 并留尾巴给页面, 正下着的那单同步其各步与实时一行.
//   事务的段在 Watch 之外 (进度只列其下的段, 名字已在事务名上)
bool start(const std::shared_ptr<Core> &c, const char *name, std::function<void(Core &)> fn) {
  const std::string stamp = disk::stamp_now();
  const double t0 = mono();
  {
    Lock lk(c->mu);
    if (c->task && c->task->st == JobSt::Run)
      return false;
    auto t = std::make_shared<Task>();
    t->sec = live::sec_now();
    t->name = name;
    t->file = disk::path(disk::RunLiveTaskLog, {.stamp = stamp}).string();
    c->task = std::move(t);
  }
  const std::vector<disk::Key> old = disk::list(disk::RunLiveTaskLog);
  for (size_t i = 0; i + kTaskKeep <= old.size(); ++i)
    disk::remove(disk::RunLiveTaskLog, old[i]);
  base::detach(c, [name = std::string(name), fn = std::move(fn), stamp, t0](Core &c) {
    const live::trace::Hooks hooks{
        .on_note = [&](const char *kind, std::string text, const live::trace::Kw &kw) {
          const double t = mono() - t0;
          live::trace::Kw line = {{"t", std::round(t * 100) / 100}, {"kind", kind}};
          for (const auto &e : kw.items())
            line[e.key()] = e.value();
          disk::append(disk::RunLiveTaskLog, {.stamp = stamp}, line.dump(-1, ' ', false, live::trace::Kw::error_handler_t::replace));
          edit(c, &Core::task, [&](Task &x) {
            x.log.push_back({t, kind, std::move(text)});
            if (x.log.size() > kLogTail)
              x.log.pop_front();
          }); },
        .on_span = [&](std::string_view s) {
          const std::vector<std::string> &n = c.steps;
          if (const auto it = std::find(n.begin(), n.end(), s); it != n.end())
            ordering(c, [&](OrderJob &j) { j.at = static_cast<size_t>(it - n.begin()); }); },
        .on_live = [&](std::string line) {
          ordering(c, [&](OrderJob &j) { j.live = line; });
          edit(c, &Core::task, [&](Task &x) { x.live = std::move(line); }); },
    };
    std::string msg;
    {
      live::trace::Span sp(name);
      const live::trace::Watch watch(c.track, &hooks);
      msg = live::guard([&] { fn(c); });
      if (msg.empty())
        live::trace::note("ok", "");
      else
        live::trace::note("err", msg, {{"err", msg}});
    }
    edit(c, &Core::task, [&](Task &t) {
      t.st = msg.empty() ? JobSt::Ok : JobSt::Err;
      t.msg = std::move(msg);
      t.step.clear();
    });
  });
  return true;
}

} // namespace

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(UiFile::Strat, name, e)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(UiFile, priv, cap, strats)

const PullSpec &spec(Pull p) { return def(p); }

void Fund::Pool::normalize() {
  double sum = 0;
  for (const Strat &s : strats)
    sum += s.e;
  for (Strat &s : strats)
    s.e = sum > 0 ? s.e / sum : 1.0 / static_cast<double>(strats.size());
}

void Fund::Pool::set(size_t j, double v) {
  assert(j < strats.size() && v >= 0 && v <= 1);
  if (strats.size() == 1)
    return;
  double rest = 0;
  for (size_t i = 0; i < strats.size(); ++i)
    rest += i == j ? 0 : strats[i].e;
  for (size_t i = 0; i < strats.size(); ++i)
    strats[i].e = i == j ? v : rest > 0 ? strats[i].e * (1 - v) / rest
                                        : (1 - v) / static_cast<double>(strats.size() - 1);
}

bool in_scope(const Focus &f, Focus::Use u, const Fund::Pool &p, const Fund::Strat &s, const Fund::Factor &a) {
  using K = Focus::Kind;
  switch (f.kind) {
  case K::Account:
    return true;
  case K::Pool:
    return p.name == f.id;
  case K::Strat:
    return s.name == f.id;
  case K::Factor:
    return a.key == f.id;
  case K::Stock:
    return u == Focus::Use::Rebal;
  case K::Free:
    return u == Focus::Use::Attrib && !f.id.empty() && p.name == f.id;
  case K::Lock:
    return false;
  }
  return false;
}

Path path_of(const Fund &fund, const Focus &f) {
  using K = Focus::Kind;
  for (const Fund::Pool &p : fund.pools) {
    if ((f.kind == K::Pool || (f.kind == K::Free && !f.id.empty())) && p.name == f.id)
      return {&p};
    for (const Fund::Strat &s : p.strats) {
      if (f.kind == K::Strat && s.name == f.id)
        return {&p, &s};
      for (const Fund::Factor &a : s.facs)
        if (f.kind == K::Factor && a.key == f.id)
          return {&p, &s, &a};
    }
  }
  return {};
}

std::vector<FactorAt> flat(const Fund &f) {
  std::vector<FactorAt> out;
  size_t k = 0;
  for (const Fund::Pool &p : f.pools)
    for (const Fund::Strat &s : p.strats) {
      for (size_t j = 0; j < s.facs.size(); ++j)
        out.push_back({{&p, &s, &s.facs[j]}, k, j});
      ++k;
    }
  return out;
}

// ui.json (UiFile) + attrib.json (AttribFile) 读回: 份额 / 池的账 / 理论持股 / 上次调仓按名 / 键沿用
LiveHub::LiveHub() : c_(std::make_shared<Core>()) {
  auto in = std::make_shared<Inputs>();
  if (live::terms::Cache x = live::terms::load(); x.pulled)
    in->terms.raw = std::make_shared<const live::terms::Cache>(std::move(x));
  in->terms.local = std::make_shared<const live::terms::Local>();
  derive(*in);
  in->pulled = {in->terms.raw ? in->terms.raw->pulled : 0, live::flows::load().pulled};
  in->fund = std::make_shared<const Fund>();
  Saved saved;
  if (UiFile u{.cap = in->cfg.cap}; disk::load_json(disk::LiveUiFile, u)) {
    ui_saved_ = u;
    priv_ = u.priv;
    in->cfg.cap = u.cap;
    for (const UiFile::Strat &s : u.strats) {
      strats_.push_back(s.name);
      saved.strat[s.name] = s.e;
    }
  }
  if (disk::exists(disk::LiveAttribFile)) {
    AttribFile a = disk::read_json<AttribFile>(disk::LiveAttribFile);
    saved.pool = std::move(a.pools);
    saved.fac = std::move(a.facs);
    saved.due_on = a.due_on;
    in->cfg.lock = std::move(a.lock);
  }
  c_->in = std::move(in);
  if (const std::vector<std::string> names = live::rebal::lists(); !names.empty())
    set_list(names[0]);
  const std::vector<std::string> have = alpha::engine::list_portfolios();
  std::erase_if(strats_, [&](const std::string &n) { return std::ranges::find(have, n) == have.end(); });
  edit(*c_, &Core::in, [&](Inputs &x) { x.fund = std::make_shared<const Fund>(build(strats_, saved)); });
  peek();
}

// 存的是核心里最新的一份 (改动不等下一帧取快照)
void LiveHub::save_ui() const {
  const std::shared_ptr<const Inputs> in = inputs(*c_);
  const Saved s = saved_of(*in->fund);
  UiFile u{.priv = priv_, .cap = in->cfg.cap};
  for (const std::string &name : strats_)
    u.strats.push_back({name, s.strat.at(name)});
  disk::save_json(disk::LiveUiFile, u, ui_saved_);
}

// 改动只进核心, in_ 下一帧取快照才换 (本帧页面手里的引用不失效)
void LiveHub::edit_fund(const std::function<void(Fund &)> &f) {
  edit(*c_, &Core::in, [&](Inputs &x) {
    auto y = std::make_shared<Fund>(*x.fund);
    f(*y);
    x.fund = y;
    save_attrib(*y, x.cfg.lock);
  });
}

// 让出 / 补成的各只先备价 (trade_px; 缺一只即这次不对: 记进 doubt, 返回 false 下一帧再试); 一次要清掉 kWipe 只以上的全部归属 (且没确认过) 即只记下待确认, 一样不动;
//   否则对上, 锁仓里已不在持仓的一并清掉
bool LiveHub::reconcile(const std::shared_ptr<const live::Snapshot> &s, bool force) {
  live::rebal::Bal bal;
  for (const live::Position &h : s->positions.list)
    if (h.balance > 0)
      bal[h.code] = h.balance;
  const std::vector<live::attrib::PoolRef> bs = books(*in_->fund);
  live::rebal::Prices sell, buy;
  for (const auto &[want, side, px] : {std::tuple{live::attrib::sold(bs, bal), live::kSell, &sell}, std::tuple{live::attrib::filled(bs, bal, in_->cfg.lock), live::kBuy, &buy}})
    for (const auto &[c, n] : want) {
      const std::optional<double> p = trade_px(*s, *in_, c, side);
      if (!p) {
        doubt_ = strf("%s 要%s却取不到%s价 (等行情)", c.c_str(), side < 0 ? "让出" : "补成", live::side_name(side));
        return false;
      }
      (*px)[c] = *p;
    }
  auto f = std::make_shared<Fund>(*in_->fund);
  std::vector<std::string> cleared;
  const bool changed = live::attrib::reconcile(books(*f), bal, in_->cfg.lock, sell, buy, in_->cfg.fee, [&](const std::string &c) { return home_of(*in_, c); }, &cleared);
  if (!force && cleared.size() >= live::attrib::kWipe) {
    wipe_ = std::move(cleared);
    wipe_snap_ = s;
    return true;
  }
  wipe_.clear();
  wipe_snap_.reset();
  const bool stale = std::ranges::any_of(in_->cfg.lock, [&](const std::string &c) { return !bal.contains(c); });
  if (changed || stale)
    edit(*c_, &Core::in, [&](Inputs &x) {
      if (changed)
        x.fund = f;
      std::erase_if(x.cfg.lock, [&](const std::string &c) { return !bal.contains(c); });
      save_attrib(*x.fund, x.cfg.lock);
    });
  return true;
}

void LiveHub::settle_wipe(bool apply) {
  assert(!wipe_.empty() && wipe_snap_);
  if (apply)
    reconcile(wipe_snap_, true);
  else
    wipe_.clear(), wipe_snap_.reset();
}

void LiveHub::rebuild() {
  const std::vector<std::string> have = alpha::engine::list_portfolios();
  std::erase_if(strats_, [&](const std::string &n) { return std::ranges::find(have, n) == have.end(); });
  edit_fund([&](Fund &f) { f = build(strats_, saved_of(f)); });
  save_ui();
}

LiveHub::~LiveHub() = default;

void LiveHub::connect(size_t client) {
  assert(!connected() && client < live::clients().size());
  client_ = &live::clients()[client];
  c_->broker = std::make_unique<live::Broker>(client_->make());
  c_->steps = c_->broker->steps();
  c_->steps.insert(c_->steps.begin(), "行情");
  peek();
}

const std::vector<std::string> &LiveHub::steps() const {
  assert(connected());
  return c_->steps;
}

const live::Client &LiveHub::client() const {
  assert(connected());
  return *client_;
}

void LiveHub::set_priv(bool on) {
  priv_ = on;
  save_ui();
}

void LiveHub::peek() {
  {
    Lock lk(c_->mu);
    in_ = c_->in;
    task_ = c_->task;
    jobs_ = c_->jobs;
  }
  task_at_ = c_->track.now();
  if (c_->broker) {
    snap_ = c_->broker->snapshot();
    progress_ = c_->broker->refresh();
  }
}

void LiveHub::update(const data::asset::Info &info) {
  info_st_.update({info.pit_end, info.bar1m_end, static_cast<int64_t>(info.codes.size())}, [&](int &) {
    live::terms::Local l;
    std::string err = live::guard([&] { l = live::terms::local(info); });
    auto lp = std::make_shared<const live::terms::Local>(std::move(l));
    edit(*c_, &Core::in, [&](Inputs &x) {
      x.terms.local = std::move(lp);
      x.terms.err = std::move(err);
      derive(x);
    });
    in_ = inputs(*c_);
  });
  peek();
  if (!connected() || !snap_)
    return;
  // 隔日: 各因子等成交的买入作废 (当日委托收盘即撤)
  if (const base::Ymd d = base::today_ymd(); in_->fund->due_on != d && in_->fund->due_on) {
    edit_fund([&](Fund &f) {
      each(f, [](Fund::Pool &, Fund::Strat &, Fund::Factor &a) { a.due.clear(); });
      f.due_on = 0;
    });
    in_ = inputs(*c_);
  }
  // 新快照齐了即对账 (缺价的下一帧再试, 对上了才算看过); 有事务在跑不对: 执行调仓末了自己回写, 先对会让错因子
  if (snap_ != seen_snap_ && !busy()) {
    doubt_ = live::attrib::whole(*snap_);
    if (!doubt_.empty() || reconcile(snap_, false))
      seen_snap_ = snap_;
    in_ = inputs(*c_);
  }
  // 池占比随快照现价 / 池的账: 变了才换 (派生, 不落盘)
  if (std::vector<double> es = shares_of(*in_->fund, *snap_); !std::ranges::equal(es, in_->fund->pools, {}, {}, &Fund::Pool::e)) {
    edit(*c_, &Core::in, [&](Inputs &x) {
      auto f = std::make_shared<Fund>(*x.fund);
      for (size_t k = 0; k < es.size() && k < f->pools.size(); ++k)
        f->pools[k].e = es[k];
      x.fund = f;
    });
    in_ = inputs(*c_);
  }
  const base::Ymd d = base::today_ymd();
  for (const Pull p : kPulls) {
    base::Ymd &tried = tried_[static_cast<int>(p)];
    if (tried < d && due(*c_, p, *snap_, d)) {
      if (start(c_, spec(p).name, [p](Core &c) { pull_run(c, p); }))
        tried = d;
      return;
    }
  }
}

void LiveHub::factors(const features::Feature &feature, market::app::MarketHub &quote, uint64_t data) {
  std::vector<std::string> names = strat_names(*in_->fund);
  if (prefer_.update(names, [&](std::vector<uint32_t> &ids) { ids = pool_members(names); }))
    quote.prefer(prefer_.val);
  const std::shared_ptr<const market::quote::Today> &y = quote.now().live;
  if (!names.empty() && y && y->date && y->prev) {
    if (!factors_)
      factors_ = std::make_unique<LiveFactorService>();
    factor_sent_.send(*factors_, LiveFactorRequest{.names = std::move(names), .live = y, .feature = &feature, .data = data});
  }
  if (factors_)
    if (std::shared_ptr<const LiveFactorResult> o = base::latest(*factors_); o != factor_out_) {
      factor_out_ = std::move(o);
      rebuild();
    }
  // 各因子文件: 中文名 / 说明 / 条目缓冲本的年换手 (Run 的统计 buf: 持有期 e.hold 下 (m, n) 那本的买量年化)
  const std::vector<FactorAt> fs = flat(*in_->fund);
  std::vector<std::string> sig;
  for (const FactorAt &a : fs)
    sig.push_back(strf("%s|%d|%d", a.factor->key.c_str(), a.factor->e.m, a.factor->e.n));
  info_.update({sig, data}, [&](std::map<std::string, FactorInfo> &m) {
    m.clear();
    for (const FactorAt &a : fs) {
      const alpha::engine::PortfolioEntry &e = a.factor->e;
      FactorInfo x{.name = std::filesystem::path(e.file).stem().string()};
      const alpha::engine::FactorDir dir = alpha::engine::factor_dir_of(e.pool, e.lv);
      if (std::filesystem::is_regular_file(dir.path(e.file))) {
        const alpha::engine::Factor f = alpha::engine::load_factor(dir, e.file, *alpha::engine::table_of(feature, e.lv));
        if (!f.name_cn.empty())
          x.name = f.name_cn;
        x.note = f.note;
        for (const alpha::engine::FactorHold &h : f.holds)
          if (h.weighted() && h.expr == e.expr && h.stat)
            if (const factor::stat::HoldStat *hs = h.stat->find_hold(e.hold))
              x.turn = factor::stat::turn_ann(*hs, h.stat->buf_of(*hs).flow[e.m][e.n]);
      }
      m.emplace(a.factor->key, std::move(x));
    }
  });
}

const std::string &LiveHub::name_of(const std::string &code, const std::string &fallback) const { return local_name(*in_->terms.local, code, fallback); }

void LiveHub::tick(market::app::MarketHub &quote) {
  Core &c = *c_;
  if (!c.broker) {
    board_.val = BoardView{.wait = "未连接"};
    plan_.val = PlanView{.wait = "未连接"};
    return;
  }
  c.broker->touch();
  if (quote.started()) {
    std::vector<std::string> syms;
    for (const live::Sec &s : watch_set(snap_.get(), *in_))
      syms.push_back(sina_sym(s.code, s.exch));
    if (syms != watch_)
      quote.watch(watch_ = std::move(syms));
    if (const std::shared_ptr<const market::quote::Today> &y = quote.now().live; y && y->watch && y->watch != seen_) {
      seen_ = y->watch;
      auto q = std::make_shared<live::Quotes>();
      merge(*q, *y->watch);
      take(c, snap_, std::move(q));
      in_ = inputs(c);
    }
  }
  // 打分与摊平的策略对齐 (名对得上的那份) → 各因子的缓冲本 (前一批 = 理论持股; 腿须对得上条目) + 池的成分
  factor_.update({factor_out_.get(), in_->fund.get()}, [&](std::vector<const alpha::engine::LiveScore *> &scores) {
    const std::vector<std::string> names = strat_names(*in_->fund);
    scores.assign(names.size(), nullptr);
    for (size_t k = 0; factor_out_ && k < std::min(names.size(), factor_out_->scores.size()); ++k)
      if (factor_out_->scores[k]->name == names[k])
        scores[k] = factor_out_->scores[k].get();
    std::map<std::string, Inputs::Book> books;
    std::map<std::string, std::set<std::string>> pools;
    for (const FactorAt &a : flat(*in_->fund)) {
      const alpha::engine::LiveScore *s = scored(scores[a.k], a);
      if (!s)
        continue;
      const int cap = alpha::engine::live_cap(*s, a.leg, a.factor->e.m);
      if (cap <= 0)
        continue;
      std::vector<uint8_t> held(s->A(), 0);
      for (const auto &[code, n] : a.factor->theo)
        if (const size_t i = index_of(*s, code); i < s->A())
          held[i] = 1;
      const std::vector<uint8_t> in = alpha::engine::live_book(*s, a.leg, a.factor->e.m, a.factor->e.n, held);
      Inputs::Book b{.cap = cap};
      for (size_t i = 0; i < s->A(); ++i)
        if (in[i])
          b.members.push_back(code_of(*s, i));
      books.emplace(a.factor->key, std::move(b));
    }
    for (const alpha::engine::LiveScore *s : scores)
      if (s && s->why.empty())
        if (std::set<std::string> &p = pools[s->pool]; p.empty())
          for (size_t i = 0; i < s->A(); ++i)
            p.insert(code_of(*s, i));
    if (books != in_->books || pools != in_->pools) {
      if (pools != in_->pools)
        seen_snap_.reset(); // 池成分变了: 池外未分配进池的判据跟着变, 下一帧重对
      edit(c, &Core::in, [&](Inputs &x) {
        x.books = std::move(books);
        x.pools = std::move(pools);
      });
      in_ = inputs(c);
    }
  });
  const Inputs &in = *in_;

  board_.update({snap_.get(), in.price.quotes.get(), in.terms.local.get()}, [&](BoardView &cur) {
    BoardView b{.snap = snap_, .quotes = in.price.quotes};
    b.err = live::guard([&] {
      if (!snap_)
        b.wait = "还没读到持仓与成交 (等刷新)";
      else if (!in.price.quotes || !(b.frame = live::board::view(*snap_, *in.price.quotes)))
        b.wait = "等行情";
    });
    if (b.frame)
      for (live::board::Row &r : b.frame->rows)
        r.name = name_of(r.code, r.name);
    settle(cur, std::move(b));
  });

  plan_.update({snap_.get(), in_.get()}, [&](PlanView &cur) {
    PlanView p;
    if (!in.terms.err.empty())
      p.err = in.terms.err;
    else if (!in.terms.merged)
      p.wait = strf("两融条款还没拉过 (%s)", spec(Pull::Terms).name);
    else if (!snap_)
      p.wait = "还没读到信用账户 (等刷新)";
    else if (in.price.snap != snap_ || !in.price.quotes)
      p.wait = "等账户各只的行情";
    else
      p.err = live::guard([&] {
        if (!(p.plan = plan_of(in, *snap_, trial_of(in))))
          p.wait = "等行情";
      });
    if (p.plan)
      p.now = p.plan->now;
    else if (snap_)
      p.now = live::rebal::now_of(*snap_);
    settle(cur, std::move(p));
  });
}

void LiveHub::req() {
  assert(connected());
  c_->broker->req();
}

void LiveHub::every(double s) {
  assert(connected());
  c_->broker->every(s);
}

std::unique_ptr<live::Mirror> LiveHub::mirror() const {
  assert(connected());
  return c_->broker->mirror();
}

std::vector<std::string> LiveHub::lists() const { return live::rebal::lists(); }

void LiveHub::set_list(const std::string &name) {
  std::vector<std::string> codes;
  std::string err = name.empty() ? std::string{} : live::guard([&] { codes = live::rebal::read_list(name); });
  edit(*c_, &Core::in, [&](Inputs &x) {
    x.list.name = name;
    x.list.codes = std::move(codes);
    x.list.err = std::move(err);
    derive_list(x);
  });
}

void LiveHub::edit_cfg(const std::function<void(live::rebal::Cfg &)> &f) {
  bool cap = false;
  edit(*c_, &Core::in, [&](Inputs &x) {
    const double was = x.cfg.cap;
    f(x.cfg);
    assert(x.cfg.unit >= 0 && x.cfg.pct >= 0 && x.cfg.pct <= 100 && x.cfg.cap > 0 && x.cfg.cap <= 1);
    cap = x.cfg.cap != was;
  });
  if (cap)
    save_ui();
}

void LiveHub::set_focus(Focus f) {
  edit(*c_, &Core::in, [&](Inputs &x) { x.focus = std::move(f); });
}

void LiveHub::set_share(const std::string &strat, double v) {
  assert(v >= 0 && v <= 1);
  edit_fund([&](Fund &x) {
    for (Fund::Pool &p : x.pools)
      if (const auto s = std::ranges::find(p.strats, strat, &Fund::Strat::name); s != p.strats.end())
        p.set(static_cast<size_t>(s - p.strats.begin()), v);
  });
  save_ui();
}

void LiveHub::set_cash(const std::string &pool, double v) {
  assert(v >= 0);
  edit_fund([&](Fund &x) {
    const auto p = std::ranges::find(x.pools, pool, &Fund::Pool::name);
    assert(p != x.pools.end());
    p->cash = v;
  });
}

void LiveHub::add_strat(const std::string &name) {
  assert(std::ranges::find(strats_, name) == strats_.end());
  strats_.push_back(name);
  rebuild();
  edit_fund([&](Fund &x) { // 新加的与同池原有的等分 (原有的按比例让)
    for (Fund::Pool &p : x.pools)
      if (const auto s = std::ranges::find(p.strats, name, &Fund::Strat::name); s != p.strats.end())
        p.set(static_cast<size_t>(s - p.strats.begin()), 1.0 / static_cast<double>(p.strats.size()));
  });
  save_ui();
  seen_snap_.reset(); // 池可能新出: 下一帧重对 (池外未分配进池)
}

void LiveHub::drop_strat(const std::string &name) {
  assert(std::ranges::find(strats_, name) != strats_.end());
  std::erase(strats_, name);
  rebuild();
  seen_snap_.reset();
}

// 范围内的因子 (见 in_scope) 逐池认领本池未分配 (归属的一帧 live::attrib::split 的本池那份); 候选 = 缓冲带内的, 秩降序; 没打分的不认.
//   总资产 / 价按持仓表的现价 (认领只要槽位的股数, 不必此刻行情); 认领到了才改
void LiveHub::attribute(const Focus &f) {
  assert(can_attribute());
  const Inputs &in = *in_;
  const std::vector<FactorAt> fs = flat(*in.fund);
  const live::attrib::Split sp = live::attrib::split(*snap_, books(*in.fund), in.cfg.lock);
  const double assets = sp.account.assets;
  std::vector<std::pair<std::string, live::attrib::Claim>> got; // (因子键, 认领)
  for (const Fund::Pool &p : in.fund->pools) {
    live::rebal::Bal free = sp.free_in(p.name);
    if (free.empty())
      continue;
    std::vector<live::attrib::Want> wants;
    std::vector<const live::rebal::Bal *> theo;
    std::vector<std::string> keys;
    for (const FactorAt &a : fs) {
      if (a.pool != &p || !in_scope(f, Focus::Use::Attrib, a))
        continue;
      live::attrib::Want w;
      const Inputs::Book *b = in.book(a.factor->key);
      if (const alpha::engine::LiveScore *sc = score(a); b && sc) {
        const std::vector<uint16_t> &rank = sc->at->r16[static_cast<size_t>(sc->legs[a.leg].root)];
        std::vector<std::pair<uint16_t, std::string>> v;
        for (size_t i = 0; i < sc->A(); ++i)
          if (a.factor->band(rank[i]) != Fund::kOut)
            v.emplace_back(rank[i], code_of(*sc, i));
        std::ranges::sort(v, std::greater{});
        for (auto &[r, c] : v)
          w.cands.push_back(std::move(c));
        w.cap = b->cap;
        w.per = a.share() * assets / w.cap;
      }
      wants.push_back(std::move(w));
      theo.push_back(&a.factor->theo);
      keys.push_back(a.factor->key);
    }
    for (live::attrib::Claim &g : live::attrib::claim(wants, theo, std::move(free), sp.prices))
      got.emplace_back(keys[g.factor], std::move(g));
  }
  if (got.empty())
    return;
  edit_fund([&](Fund &x) {
    each(x, [&](Fund::Pool &, Fund::Strat &, Fund::Factor &a) {
      for (const auto &[key, g] : got)
        if (key == a.key)
          a.theo[g.code] += g.qty;
    });
  });
}

void LiveHub::release(const Focus &f) {
  assert(can_attribute());
  edit_fund([&](Fund &x) {
    each(x, [&](Fund::Pool &p, Fund::Strat &s, Fund::Factor &a) {
      if (in_scope(f, Focus::Use::Attrib, p, s, a))
        a.theo.clear(), a.due.clear();
    });
  });
}

const LiveFactorService *LiveHub::factor_service() const { return factors_.get(); }

bool LiveHub::can_attribute() const { return snap_ && snap_ == seen_snap_ && doubt_.empty() && wipe_.empty() && !busy(); }

void LiveHub::set_lock(const std::string &code, bool on) {
  assert(snap_ && snap_->positions.find(code));
  edit(*c_, &Core::in, [&](Inputs &x) {
    if (on) { // 退出归属: 出各池的持有与理论持股 (池资金随之少了这份市值)
      auto f = std::make_shared<Fund>(*x.fund);
      for (Fund::Pool &p : f->pools)
        p.held.erase(code);
      each(*f, [&](Fund::Pool &, Fund::Strat &, Fund::Factor &a) { a.theo.erase(code), a.due.erase(code); });
      x.fund = f;
      x.cfg.lock.insert(code);
    } else {
      x.cfg.lock.erase(code);
    }
    save_attrib(*x.fund, x.cfg.lock);
  });
  seen_snap_.reset(); // 解锁即回池外未分配: 下一帧重对 (在某池成分里即进池)
}

const alpha::engine::LiveScore *LiveHub::score(const FactorAt &a) const { return scored(a.k < factor_.val.size() ? factor_.val[a.k] : nullptr, a); }

std::optional<float> LiveHub::pct(const FactorAt &a, const std::string &code) const {
  const alpha::engine::LiveScore *s = score(a);
  if (!s)
    return std::nullopt;
  const size_t i = index_of(*s, code);
  const float p = i < s->A() ? s->part(a.leg, i) : NAN;
  return std::isnan(p) ? std::nullopt : std::optional<float>(p);
}

LiveHub::FactorInfo LiveHub::info(const Fund::Factor &f) const {
  const auto i = info_.val.find(f.key);
  return i != info_.val.end() ? i->second : FactorInfo{.name = std::filesystem::path(f.e.file).stem().string()};
}

void LiveHub::submit(const std::string &code, int side, double size, live::Credit credit) {
  assert(size > 0);
  const live::Sec *sec = snap_ ? snap_->positions.find(code) : nullptr;
  if (!sec && snap_)
    sec = snap_->fills.by_code.find(code);
  live::Sec buy;
  if (!sec) {
    assert(in_->terms.merged);
    const std::vector<live::Sec> b = live::rebal::buyable({code}, *in_->terms.merged);
    assert(b.size() == 1 && side == live::kBuy);
    buy = b[0];
    buy.name = name_of(code, buy.name);
    sec = &buy;
  }
  const live::OrderReq o{*sec, side, credit};
  start(c_, "下单", [o, size, mode = in_->cfg.price](Core &c) {
    QuoteFeed feed(std::vector<live::Sec>{});
    const OrderJob j = exec(c, feed, o, size, mode, "");
    live::need(j.st == JobSt::Ok, failed(j));
  });
}

void LiveHub::pull(Pull p) {
  assert(connected());
  start(c_, spec(p).name, [p](Core &c) { pull_run(c, p); });
}

void LiveHub::run() {
  assert(connected() && doubt_.empty() && wipe_.empty());
  start(c_, "执行调仓", rebal_task);
}

void LiveHub::repay(double cap) {
  assert(connected() && cap > 0);
  start(c_, "现金还款", [cap](Core &c) { repay_task(c, cap); });
}

} // namespace live::app
