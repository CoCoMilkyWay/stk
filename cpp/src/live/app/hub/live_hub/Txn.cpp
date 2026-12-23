// LiveHub — 事务 —— 下单 / 两样拉取 / 执行调仓 / 现金还款 / 后台起事务
#include "live/app/hub/live_hub/Common.hpp"

#include "lib/base/thread/Detach.hpp"
#include "lib/disk/Disk.hpp"
#include "live/app/service/QuoteFeed.hpp"
#include "live/engine/broker/Base.hpp"
#include "live/engine/broker/Trace.hpp"
#include "live/engine/pull/Ledger.hpp"
#include "market/engine/quote/route/IpPool.hpp"

#include <span>

namespace live::app {

using namespace detail;

namespace detail {

// ---- 事务 ----

live::trace::Kw quote_json(const live::Quote &q) {
  const auto book = [](std::span<const live::Level> side) {
    nlohmann::json v = nlohmann::json::array();
    for (const live::Level &l : side)
      v.push_back({l.price, l.volume});
    return v;
  };
  return {{"at", base::hms(q.sec)}, {"price", q.price}, {"last_close", q.last_close}, {"auction", live::auction(q)}, {"ask", book(q.book(live::kBuy))}, {"bid", book(q.book(live::kSell))}};
}

std::string quote_text(const live::Quote &q) {
  const auto top = [](std::span<const live::Level> side) { return side.empty() ? std::string("-") : strf("%.3f", side[0].price); };
  return strf("行情 %s 现价 %.3f 昨收 %.3f · 卖一 %s 买一 %s%s", base::hms(q.sec).c_str(), q.price, q.last_close,
              top(q.book(live::kBuy)).c_str(), top(q.book(live::kSell)).c_str(), live::auction(q) ? " · 竞价中" : "");
}

// 持 mu: 只有 GUI 仍在读时才复制, 同帧的进度与日志直接续在本份
template <class T>
T &writing(std::shared_ptr<T> &x) {
  if (x.use_count() != 1)
    x = std::make_shared<T>(*x);
  return *x;
}

OrderJob *ordering(Core &c) {
  if (c.jobs->empty() || c.jobs->front().st != JobSt::Run)
    return nullptr;
  return &writing(c.jobs).front();
}

// 事务里下一单: 「行情」从 feed 取盘口记一条、按 mode 定委托价 (yuan > 0 = 按额: 额定价、按委托价折股; 否则按 o.qty 股), 再交 broker 下.
// 本单进最近几单之首, 其各步 (段名即步名) 与实时一行经事务线程的 Hooks 同步进本单; 请求与结局各记一条.
// 成败看 st, 不抛: 本单出的任何错 (含应答畸形抛的) 都收在本单, 批量下单接着下后面的.
// 名称换成显示名 (本地库简称): 券商表给的可能是全称, 客户端切图表按标题里的简称认
OrderJob exec(Core &c, const Inputs &in, QuoteFeed &feed, live::OrderReq o, double yuan, const std::string &at) {
  const auto mode = in.cfg.price;
  o.name = local_name(*in.terms.local, o.code, o.name);
  const char *price_name = live::kPriceModeNames[static_cast<int>(mode)];
  std::string label = yuan > 0 ? strf("%gW", yuan / 1e4) : strf("%lld股", static_cast<long long>(o.qty));
  live::trace::note("order", strf("%s %s %s %s %s · %s", live::side_name(o.side), live::credit_name(o.credit), o.code.c_str(), o.name.c_str(), label.c_str(), price_name),
                    {{"order", live::to_json(o)}, {"yuan", yuan}, {"mode", price_name}});
  OrderJob j;
  j.sec = live::sec_now();
  j.o = o;
  j.label = std::move(label);
  {
    Lock lk(c.mu);
    writing(c.task).step = at;
    auto &v = writing(c.jobs);
    v.insert(v.begin(), std::move(j));
    if (v.size() > kOrderCap)
      v.pop_back();
  }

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
      Lock lk(c.mu);
      writing(c.jobs).front().o = o;
    }
    p = c.broker->place(o);
  });
  OrderJob out;
  {
    Lock lk(c.mu);
    OrderJob &y = writing(c.jobs).front();
    assert(y.st == JobSt::Run);
    y.st = err.empty() ? JobSt::Ok : JobSt::Err;
    y.msg = err.empty() ? p.msg : err;
    y.got = std::move(p);
    out = y;
  }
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

// 两样拉取 (下标 kPulls 序): 拉 → 存 → 发布
void terms_run(Core &c) {
  auto x = std::make_shared<const live::terms::Cache>(live::terms::pull(*c.broker));
  edit_inputs(c, [&](Inputs &in) {
    in.terms.raw = std::move(x);
    derive(in);
  });
}
void ledger_run(Core &c) {
  const auto d = live::ledger::pull(*c.broker).pulled;
  Lock lk(c.mu);
  c.ledger = d;
}

struct PullDef : PullSpec {
  void (*run)(Core &);
};
constexpr PullDef kPullDefs[] = {
    {{"更新两融名单", 7,
      "客户端重查融资标的与担保品两张全表 (慢, 期间独占客户端界面), 整份换掉缓存 output/live/terms.csv; 平时只用缓存\n"
      "个股的名称、融资标的、担保品另经本地库核 (Data 同步的两融明细 / 在市)",
      "持仓 / 负债 / 各因子 / 名单里有缓存没有的代码", "两融条款缓存拉于哪天 · 只数"},
     terms_run},
    {{"更新资金流水", 1,
      "客户端重查账本末日起的资金流水与历史成交 (慢, 一窗 30 天), 并入账本; 历史成交逐日逐只对上流水的买卖, 再刷新一轮核对 (流水累计的持仓 + 今日成交 = 券商持仓)\n"
      "才落 output/live/ledger/flows.csv · deals.csv; 账户净值 (Market 自选首行「账户」) 随账本重放, 历史成交另给日内回推与成交点",
      "", "资金流水账本拉于哪天 (账本截至其前一日)"},
     ledger_run},
};
static_assert(std::size(kPullDefs) == std::size(kPulls));

const PullDef &def(Pull p) { return kPullDefs[static_cast<int>(p)]; }

void pull_run(Core &c, Pull p) { def(p).run(c); }

// 刷新一轮 (成交、持仓、挂单、信用账户), 记下账户
std::shared_ptr<const live::Snapshot> sync(Core &c) {
  live::trace::Span sp("刷新");
  auto snap = c.broker->sync();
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
  std::shared_ptr<const Inputs> in; // t 借用的资金与缓冲本
  live::Quotes quotes;
  live::rebal::Trial t;
  live::rebal::Plan p;
};
Done plan_now(Core &c, const live::Snapshot &snap) {
  live::trace::Span sp("试算");
  const std::shared_ptr<const Inputs> in = inputs(c);
  live::need(in->terms.err.empty(), "%s", in->terms.err.c_str());
  live::need(in->terms.merged != nullptr, "两融条款还没拉过");
  data::api::sina::Client cl(data::api::sina::kQuoteHost, market::quote::ip_pool().relay());
  const auto secs = quote_set(&snap, *in, nullptr);
  auto q = quotes_of(cl, secs);
  live::need(q.has_value(), "新浪取不到行情 (%zu 只)", secs.size());
  auto t = trial_of(*in);
  auto p = live::rebal::plan(snap, *q, *q, t);
  live::need(p.has_value(), "新浪没给齐要的行情");
  nlohmann::json factors = nlohmann::json::array();
  for (const auto &a : t.factors)
    factors.push_back({{"key", a.key}, {"weight", a.weight}, {"on", a.on}, {"theo", a.theo}, {"tgt", nlohmann::json::object()}});
  for (const auto &[code, xs] : p->by_code)
    for (const auto &x : xs)
      if (x.tgt)
        factors[x.factor]["tgt"][code] = x.tgt;
  live::trace::note("plan", strf("试算: 买入 %s · 补齐 %.0f%% · %zu 单 · 成本 %.0f", wan(p->use).c_str(), p->alpha * 100, p->orders.size(), p->cost),
                    {{"cfg", live::rebal::to_json(in->cfg)}, {"facs", factors}, {"codes", t.codes ? nlohmann::json(*t.codes) : nlohmann::json()}, {"plan", live::rebal::to_json(*p)}});
  return {in, std::move(*q), std::move(t), std::move(*p)};
}

// 按成交回写 (live/engine/trade/Attrib.hpp): 动的各只 bal0 → bal1 的变动分给范围内的因子 (按键找; 其间资金改了结构, 找不到的不计), 各池随后跟上本池理论
//   (成交价见 trade_px; 取不到 → Fail, 由调用方收进结局); 买单没成的余量按序记给仍有缺口 (目标 − 理论) 的范围内因子 (due 整份换, 记于今日);
//   不限代码即记上次调仓; 随即落盘
void write_back(Core &c, const Done &d, const live::Snapshot &s0, const live::Snapshot &s1) {
  const auto delta = [&](const std::string &code) { return s1.balance(code) - s0.balance(code); };
  const std::string stamp = strf("%s %s", base::dash(base::today_ymd()).substr(5).c_str(), base::hm(live::sec_now() / 60).c_str());
  edit_inputs(c, [&](Inputs &x) {
    auto f = std::make_shared<Fund>(*x.fund);
    std::map<std::string, Fund::Factor *> by;
    each(*f, [&](Fund::Pool &, Fund::Strat &, Fund::Factor &a) { by[a.key] = &a; });
    std::vector<live::rebal::Bal *> theo(d.t.factors.size()), due(d.t.factors.size());
    for (size_t k = 0; k < d.t.factors.size(); ++k)
      if (const auto i = by.find(d.t.factors[k].key); d.t.factors[k].on && i != by.end()) {
        theo[k] = &i->second->theo;
        due[k] = &i->second->due;
        if (!d.t.codes)
          i->second->last = stamp;
      }
    std::vector<live::rebal::Bal> was;
    for (const live::attrib::PoolRef &p : books(std::as_const(*f)))
      was.push_back(live::attrib::theo_of(p));
    live::rebal::Prices px;
    std::map<std::string, int> traded;
    for (const auto &[code, w] : d.p.want) {
      const int64_t e = delta(code);
      live::attrib::write_back(theo, d.p.by_code.at(code), code, e);
      traded[code] = e > 0 ? live::kBuy : e < 0 ? live::kSell
                                                : 0;
      const std::optional<double> p = trade_px(s1, d.quotes, code, e >= 0 ? live::kBuy : live::kSell);
      live::need(p.has_value(), "%s 取不到成交价, 池的账没回写", code.c_str());
      px[code] = *p;
    }
    const std::vector<live::attrib::PoolMut> bs = books(*f);
    for (size_t k = 0; k < bs.size(); ++k)
      live::attrib::follow(bs[k], was[k], px, traded, d.in->cfg.fee);
    each(*f, [](Fund::Pool &, Fund::Strat &, Fund::Factor &a) { a.due.clear(); });
    f->due_on = base::today_ymd();
    using live::rebal::at;
    for (const live::rebal::Order &o : d.p.orders)
      if (o.side == live::kBuy) {
        int64_t left = o.qty - std::max<int64_t>(0, delta(o.code));
        for (const auto &a : d.p.by_code.at(o.code)) {
          if (left <= 0)
            break;
          const size_t j = a.factor;
          if (!theo[j])
            continue;
          if (const int64_t n = std::min(left, a.tgt - at(*theo[j], o.code)); n > 0)
            (*due[j])[o.code] += n, left -= n;
        }
      }
    x.fund = f;
    save_attrib(*f, x.cfg.lock);
  });
}

// 执行调仓. 要紧处:
//   · 只收单不撮合的静默段 (live::quiet) 不起: 盘口不作数; 各单下前另核一次 (批跨进静默段即其后各单失败)
//   · 试算现做一遍 (刷新后的账户 + 此刻行情), 页面上的那份只作预览; 各单的股数照它, 委托价下单时按新取的盘口再定
//   · 一口气下完, 不等成交: 卖单成交前回款还没到账, 紧跟着的现金买单由下单页的最大可买封顶 (少买的余量批末重下);
//     不等是有意的 —— 等成交会在半路卡住 (卖了一半没买), 留下方向与价格敞口
//   · 一单失败 (含任何意外) 只记下、接着下后面的; 批末把没报出就停下的与封顶少买的余量按原序重下一轮 (redo, 只一轮),
//     仍没下成的末了一并报失败 (该补哪几单); 取行情、等界面一律有界, 不会卡在某一单
//   · 下完即清掉卖出设置 (先于末了的刷新: 刷新失败也不留着): 再点执行不会重复卖
//   · 末了刷新一轮, 按其前后的持仓变动回写范围内各因子的理论持股 (迟到的买入由对账按 due 补, 卖出由对账让);
//     刷新失败只记进结局 (不回写, 由对账收), 不盖掉各单的结局
void rebal_task(Core &c) {
  const std::string q = live::quiet(live::sec_now());
  live::need(q.empty(), q);
  if (!inputs(c)->terms.raw)
    pull_run(c, Pull::Terms);
  const auto snap = sync(c);
  const std::string doubt = live::attrib::whole(*snap);
  live::need(doubt.empty(), "持仓不全, 不调仓 (免得按读漏的持仓买回): %s", doubt.c_str());
  if (!snap->pendings.empty()) {
    std::string s;
    for (const live::Pending &r : snap->pendings)
      s += strf("%s%s %s %lld股", s.empty() ? "" : "、", r.code.c_str(), r.name.c_str(), static_cast<long long>(r.left()));
    live::fail(strf("还有 %zu 笔未成交委托 (%s), 撤掉或等成交后再调仓", snap->pendings.size(), s.c_str()));
  }
  const Done done = plan_now(c, *snap);
  const live::rebal::Plan &p = done.p;
  std::vector<std::string> fails; // 没下成的单: 记下接着下后面的, 末了一并报
  c.broker->batch([&] {
    QuoteFeed feed(std::vector<live::Sec>(p.orders.begin(), p.orders.end()));
    std::vector<live::OrderReq> again; // 末了重下的 (见 redo), 原序
    for (size_t i = 0; i < p.orders.size(); ++i) {
      const live::rebal::Order &o = p.orders[i];
      const OrderJob j = exec(c, *done.in, feed, o, 0, strf("%s %zu/%zu", live::side_name(o.side), i + 1, p.orders.size()));
      if (std::optional<live::OrderReq> r = redo(c, j))
        again.push_back(std::move(*r));
      else if (j.st != JobSt::Ok)
        fails.push_back(failed(j));
    }
    for (size_t i = 0; i < again.size(); ++i) {
      const OrderJob j = exec(c, *done.in, feed, again[i], 0, strf("重下 %zu/%zu", i + 1, again.size()));
      if (j.st != JobSt::Ok)
        fails.push_back(failed(j));
    }
  });
  edit_inputs(c, [](Inputs &x) { x.cfg.sells.clear(); });
  {
    Lock lk(c.mu);
    writing(c.task).step.clear();
  }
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
  const auto [debts, owe] = live::orphans(*snap);
  for (const live::Debt *d : debts)
    codes.push_back(d->code);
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
          Lock lk(c.mu);
          auto &log = writing(c.task).log;
          log.push_back({t, kind, std::move(text)});
          if (log.size() > kLogTail)
            log.pop_front(); },
        .on_span = [&](std::string_view s) {
          const std::vector<std::string> &n = c.steps;
          if (const auto it = std::find(n.begin(), n.end(), s); it != n.end()) {
            Lock lk(c.mu);
            if (auto *j = ordering(c))
              j->at = static_cast<size_t>(it - n.begin());
          } },
        .on_live = [&](std::string line) {
          Lock lk(c.mu);
          if (auto *j = ordering(c))
            j->live = line;
          writing(c.task).live = std::move(line); },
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
    Lock lk(c.mu);
    auto &t = writing(c.task);
    t.st = msg.empty() ? JobSt::Ok : JobSt::Err;
    t.msg = std::move(msg);
    t.step.clear();
  });
  return true;
}

} // namespace detail

const PullSpec &spec(Pull p) { return def(p); }

void LiveHub::submit(const live::board::Row &row, int side, double yuan, live::Credit credit) {
  assert(yuan > 0 && row.quote && !row.closed && snapshot() && board().snap == snapshot());
  assert(row.balance > 0 || (side == live::kBuy && in_->terms.merged && live::rebal::why(in_->terms.merged->find(row.code)).empty()));
  const live::OrderReq o{row, side, credit};
  start(c_, "下单", [o, yuan, in = in_](Core &c) {
    QuoteFeed feed(std::vector<live::Sec>{});
    const OrderJob j = exec(c, *in, feed, o, yuan, "");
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
