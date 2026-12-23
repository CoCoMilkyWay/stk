#include "live/app/hub/live_hub/Common.hpp"
#include <utility>

#include "alpha/engine/factors/library/File.hpp"
#include "alpha/engine/portfolios/model/Portfolio.hpp"
#include "data/engine/asset/Info.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "lib/base/text/Str.hpp"
#include "lib/disk/Disk.hpp"
#include "lib/disk/Json.hpp"
#include "live/app/service/QuoteFeed.hpp"
#include "live/engine/broker/Base.hpp"
#include "live/engine/pull/Ledger.hpp"
#include "market/app/hub/MarketHub.hpp"
#include "market/engine/quote/base/Quote.hpp"

#include <cctype>
#include <filesystem>
#include <unordered_set>

namespace live::app {

using namespace detail;

namespace {

// 首列代码, 去重保留文件序
std::vector<std::string> read_list(const std::string &name) {
  std::vector<std::string> out;
  const bool ok = disk::load(disk::LiveListFile, {.name = name}, [&](const std::string &file) {
    std::string_view text = file;
    if (text.starts_with("\xEF\xBB\xBF"))
      text.remove_prefix(3);
    std::unordered_set<std::string> seen;
    bool first = true;
    for (const std::string_view line : base::str::lines(text)) {
      if (base::str::trim(line).empty())
        continue;
      std::string code(base::str::trim(line.substr(0, line.find(','))));
      if (std::exchange(first, false) && base::str::lower(code) == "code")
        continue;
      disk::need(code.size() == 6 && std::ranges::all_of(code, [](unsigned char c) { return std::isdigit(c) != 0; }), "名单里有非 6 位代码");
      if (seen.insert(code).second)
        out.push_back(std::move(code));
    }
    return true;
  });
  need(ok, "名单 %s 不在或读不回 (人写的件, 未动: 请修正)", name.c_str());
  return out;
}

// 每个池只收一次，补分钟 K 与打分用同一组池。
std::vector<uint32_t> pool_members(const LivePlan &plan) {
  std::vector<uint32_t> ids;
  for (const auto &[name, roots] : plan.roots) {
    const auto lib = features::store::load_lib(alpha::factors::label_lib(features::store::pool_id(name)));
    ids.insert(ids.end(), lib.axis.ids.begin(), lib.axis.ids.end());
  }
  std::ranges::sort(ids);
  ids.erase(std::ranges::unique(ids).begin(), ids.end());
  return ids;
}

// 策略按资金顺序，根按池内计算身份定序；同根的多条腿各自保留权重。
LivePlan live_plan_of(const features::Feature &feature, const Fund &fund, std::map<std::string, LiveHub::FactorInfo> &info) {
  alpha::portfolios::Resolver resolver(feature);
  LivePlan plan;
  info.clear();
  for (const auto &pool : fund.pools) {
    std::map<alpha::portfolios::LiveRoot, std::vector<std::pair<size_t, size_t>>> refs;
    for (const auto &s : pool.strats) {
      auto &port = plan.ports.emplace_back(alpha::portfolios::LivePortfolio{s.name, pool.name, s.why});
      for (const auto &f : s.facs) {
        const auto it = resolver.resolve(f.e);
        info.emplace(f.key, LiveHub::FactorInfo{it.name_cn.empty() ? it.name_en : it.name_cn, it.note, it.turn});
        if (!s.why.empty())
          continue;
        auto &leg = port.legs.emplace_back(alpha::portfolios::LiveLeg{f.key, it.missing.empty() ? it.live_block : it.missing});
        if (leg.why.empty())
          refs[{it.e.lv, it.e.expr, it.frame}].emplace_back(plan.ports.size() - 1, port.legs.size() - 1);
      }
      if (s.why.empty() && std::ranges::none_of(port.legs, [](const auto &l) { return l.why.empty(); }))
        port.why = "无可实时的权重";
    }
    for (const auto &[root, legs] : refs) {
      auto &roots = plan.roots[pool.name];
      for (auto [i, j] : legs)
        plan.ports[i].legs[j].root = static_cast<int>(roots.size());
      roots.push_back(root);
    }
  }
  return plan;
}

} // namespace

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(UiFile, priv, cap)

// ui.json (UiFile) + attrib.json (AttribFile) 读回: 界面态 ⇄ 策略序 / 份额 / 池的账 / 理论持股 / 上次调仓按名 / 键沿用
LiveHub::LiveHub() : c_(std::make_shared<Core>()) {
  portfolio_gen_ = alpha::portfolios::portfolio_gen();
  auto in = std::make_shared<Inputs>();
  if (live::terms::Cache x = live::terms::load(); x.pulled)
    in->terms.raw = std::make_shared<const live::terms::Cache>(std::move(x));
  in->terms.local = std::make_shared<const live::terms::Local>();
  derive(*in);
  c_->ledger = live::ledger::load().pulled;
  in->fund = std::make_shared<const Fund>();
  Saved saved;
  if (UiFile u{.cap = in->cfg.cap}; disk::load_json(disk::LiveUiFile, u)) {
    ui_saved_ = u;
    priv_ = u.priv;
    in->cfg.cap = u.cap;
  }
  if (AttribFile a; disk::load_json(disk::LiveAttribFile, a)) {
    for (const StratBook &s : a.strats) {
      strats_.push_back(s.name);
      saved.strat[s.name] = s.e;
    }
    saved.pool = std::move(a.pools);
    saved.fac = std::move(a.facs);
    saved.due_on = a.due_on;
    in->cfg.lock = std::move(a.lock);
  }
  c_->in = std::move(in);
  if (const auto names = lists(); !names.empty())
    set_list(names[0]);
  const std::vector<std::string> have = alpha::portfolios::list_portfolios();
  std::erase_if(strats_, [&](const std::string &n) { return std::ranges::find(have, n) == have.end(); });
  edit_inputs(*c_, [&](Inputs &x) { x.fund = std::make_shared<const Fund>(build(strats_, saved)); });
  peek();
}

// 存的是核心里最新的一份 (改动不等下一帧取快照)
void LiveHub::save_ui() const { disk::save_json(disk::LiveUiFile, UiFile{.priv = priv_, .cap = inputs(*c_)->cfg.cap}, ui_saved_); }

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
    ledger_ = c_->ledger;
    task_ = c_->task;
    jobs_ = c_->jobs;
  }
  task_at_ = c_->track.now();
  if (c_->broker) {
    const auto prev = snapshot();
    progress_ = c_->broker->refresh();
    if (snapshot() != prev) {
      orphans_ = live::orphans(*snapshot());
      px0_.reset();
    }
  }
}

void LiveHub::watch() {
  watch_.update({snapshot(), in_->fund, in_->universe, list_, in_->terms.merged}, [&](Watch &w) {
    const auto secs = quote_set(snapshot().get(), *in_, list_.get());
    w.syms.clear();
    w.syms.reserve(secs.size());
    for (const live::Sec &s : secs)
      w.syms.push_back(sina_sym(s.code, s.exch));
    const auto &t = in_->terms;
    w.missing = t.raw && live::terms::missing(t.raw->terms, *t.local, secs);
  });
}

void LiveHub::update(const data::asset::Info &info, const rule::Fee &fee) {
  if (in_->cfg.fee != fee)
    edit_cfg([&](live::rebal::Cfg &c) { c.fee = fee; });
  if (portfolio_gen_ != alpha::portfolios::portfolio_gen() && !busy()) {
    rebuild();
    seen_snap_.reset();
  }
  info_st_.update({info.pit_end, info.bar1m_end, static_cast<int64_t>(info.codes.size())}, [&](int &) {
    live::terms::Local l;
    std::string err = live::guard([&] { l = live::terms::local(info); });
    auto lp = std::make_shared<const live::terms::Local>(std::move(l));
    edit_inputs(*c_, [&](Inputs &x) {
      x.terms.local = std::move(lp);
      x.terms.err = std::move(err);
      derive(x);
    });
    in_ = inputs(*c_);
  });
  peek();
  const auto &snap = snapshot();
  if (!snap)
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
  if (snap != seen_snap_ && !busy()) {
    doubt_ = live::attrib::whole(*snap);
    if (!doubt_.empty() || reconcile(snap, false))
      seen_snap_ = snap;
    in_ = inputs(*c_);
  }
  // 池占比随快照现价 / 池的账: 变了才换 (派生, 不落盘)
  split_.update({snap, in_}, [&](live::attrib::Split &sp) {
    sp = live::attrib::split(*snap, books(*in_->fund), in_->cfg.lock);
    const auto es = shares_of(*in_->fund, sp);
    if (std::ranges::equal(es, in_->fund->pools, {}, {}, &Fund::Pool::e))
      return;
    edit_inputs(*c_, [&](Inputs &x) {
      if (x.fund != in_->fund)
        return;
      auto f = std::make_shared<Fund>(*x.fund);
      for (size_t k = 0; k < es.size(); ++k)
        f->pools[k].e = es[k];
      x.fund = f;
    });
    in_ = inputs(*c_);
  });
  watch();
  const base::Ymd d = base::today_ymd();
  for (const Pull p : kPulls) {
    base::Ymd &tried = tried_[static_cast<int>(p)];
    const auto at = pulled(p);
    if (tried < d && (!at || base::add_days(at, spec(p).age) <= d || (p == Pull::Terms && watch_.val.missing))) {
      if (start(c_, spec(p).name, [p](Core &c) { pull_run(c, p); }))
        tried = d;
      return;
    }
  }
}

void LiveHub::factors(const features::Feature &feature, market::app::MarketHub &quote, uint64_t data) {
  const auto files = alpha::factors::files_gen.load();
  if (!live_plan_ || files != files_gen_) {
    files_gen_ = files;
    auto next = live_plan_of(feature, *in_->fund, info_);
    if (!live_plan_ || *live_plan_ != next) {
      live_plan_ = std::make_shared<const LivePlan>(std::move(next));
      quote.prefer(pool_members(*live_plan_));
    }
  }
  const auto &y = quote.now().stock;
  std::shared_ptr<const LiveFactorResult> out;
  if (!live_plan_->ports.empty() && y && y->date && y->prev) {
    if (!factors_)
      factors_ = std::make_unique<LiveFactorService>();
    factor_sent_.send(*factors_, LiveFactorRequest{.plan = live_plan_, .live = y, .feature = &feature, .data = data});
    if (auto o = base::latest(*factors_); o && o->plan == live_plan_ && o->date == y->date)
      out = std::move(o);
  }
  factor_out_ = std::move(out);
}

const std::string &LiveHub::name_of(const std::string &code, const std::string &fallback) const { return local_name(*in_->terms.local, code, fallback); }

void LiveHub::tick(market::app::MarketHub &quote) {
  Core &c = *c_;
  assert(c.broker);
  c.broker->touch();
  // 计划按资金序建，打分按计划序发布。
  factor_.update({factor_out_, in_->fund}, [&](int &) {
    Inputs::Universe u;
    for (const FactorAt &a : flat(*in_->fund)) {
      const alpha::portfolios::LiveScore *s = score(a);
      if (!s)
        continue;
      std::vector<uint32_t> held;
      held.reserve(a.factor->theo.size());
      for (const auto &[code, n] : a.factor->theo)
        if (const size_t i = index_of(*s, code); i < s->A())
          held.push_back(static_cast<uint32_t>(i));
      const auto book = alpha::portfolios::live_book(*s, a.leg, a.factor->e.book, held);
      if (book.cap <= 0)
        continue;
      Inputs::Book b{.cap = book.cap};
      for (const uint32_t i : book.members)
        b.members.push_back(code_of(*s, i));
      u.books.emplace(a.factor->key, std::move(b));
    }
    if (factor_out_)
      for (const auto &s : factor_out_->scores)
        if (s->why.empty())
          if (std::set<std::string> &p = u.pools[s->pool]; p.empty())
            for (size_t i = 0; i < s->A(); ++i)
              p.insert(code_of(*s, i));
    const bool changed = u.pools != in_->universe->pools;
    if (changed || u.books != in_->universe->books) {
      if (changed)
        seen_snap_.reset(); // 池成分变了: 池外未分配进池的判据跟着变, 下一帧重对
      edit_inputs(c, [&](Inputs &x) {
        x.universe = std::make_shared<const Inputs::Universe>(std::move(u));
      });
      in_ = inputs(c);
    }
  });
  const auto &snap = snapshot();
  if (quote.started()) {
    watch();
    if (sent_ != watch_.gen) {
      quote.watch(watch_.val.syms);
      sent_ = watch_.gen;
    }
    if (const auto &y = quote.now().stock; y && y->watch && y->watch != seen_) {
      seen_ = y->watch;
      auto q = std::make_shared<live::Quotes>();
      q->reserve(seen_->size());
      merge(*q, *seen_);
      quotes_ = std::move(q);
      quote_sec_ = -1;
      for (const auto &x : *seen_)
        quote_sec_ = std::max(quote_sec_, x.sec);
    }
  }
  const Inputs &in = *in_;

  board_.update({snap, quotes_, in.terms.local}, [&](BoardView &cur) {
    BoardView b{.snap = snap, .quotes = quotes_};
    b.err = live::guard([&] {
      if (!snap)
        b.wait = "还没读到持仓与成交 (等刷新)";
      else if (!(b.frame = live::board::view(*snap, *quotes_)))
        b.wait = "等行情";
    });
    if (b.frame)
      for (live::board::Row &r : b.frame->rows)
        r.name = name_of(r.code, r.name);
    settle(cur, std::move(b));
  });

  plan_.update({snap, quotes_, in_}, [&](PlanView &cur) {
    if (snap && !px0_ && live::rebal::covers(*snap, *quotes_))
      px0_ = quotes_;
    PlanView p{.fund = in.fund};
    if (!in.terms.err.empty())
      p.err = in.terms.err;
    else if (!in.terms.merged)
      p.wait = strf("两融条款还没拉过 (%s)", spec(Pull::Terms).name);
    else if (!snap)
      p.wait = "还没读到信用账户 (等刷新)";
    else if (!px0_)
      p.wait = "等账户各只的行情";
    else
      p.err = live::guard([&] {
        if (!(p.plan = live::rebal::plan(*snap, *px0_, *quotes_, trial_of(in))))
          p.wait = "等行情";
      });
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

std::vector<std::string> LiveHub::lists() const {
  std::vector<std::pair<std::filesystem::file_time_type, std::string>> v;
  for (const disk::Key &k : disk::list(disk::LiveListFile))
    v.emplace_back(std::filesystem::last_write_time(disk::path(disk::LiveListFile, k)), k.name);
  std::ranges::stable_sort(v, std::greater{}, [](const auto &x) { return x.first; });
  std::vector<std::string> out;
  out.reserve(v.size());
  for (auto &[t, name] : v)
    out.push_back(std::move(name));
  return out;
}

void LiveHub::set_list(const std::string &name) {
  auto list = std::make_shared<WatchList>();
  list->name = name;
  if (!name.empty())
    list->err = live::guard([&] { list->codes = read_list(name); });
  list_ = std::move(list);
}

void LiveHub::edit_cfg(const std::function<void(live::rebal::Cfg &)> &f) {
  bool cap = false;
  edit_inputs(*c_, [&](Inputs &x) {
    const double was = x.cfg.cap;
    f(x.cfg);
    assert(x.cfg.unit >= 0 && x.cfg.pct >= 0 && x.cfg.pct <= 100 && x.cfg.cap > 0 && x.cfg.cap <= 1);
    cap = x.cfg.cap != was;
  });
  if (cap)
    save_ui();
}

void LiveHub::set_focus(Focus f) {
  edit_inputs(*c_, [&](Inputs &x) { x.focus = std::move(f); });
}

} // namespace live::app
