#include "live/app/hub/live_hub/Common.hpp"

#include "alpha/factors/File.hpp"
#include "data/asset/Info.hpp"
#include "lib/disk/Json.hpp"
#include "live/app/service/QuoteFeed.hpp"
#include "live/broker/Base.hpp"
#include "live/pull/Ledger.hpp"
#include "market/app/hub/MarketHub.hpp"
#include "market/quote/base/Quote.hpp"

namespace live::app {

using namespace detail;

namespace {

// 策略 names 所用各池的 Bar 库轴 (全局 id 升序): 补分钟 K 插队的码; 不可实时的组合 / 池不计 (同 LiveFactorService 的判据)
std::vector<uint32_t> pool_members(const std::vector<std::string> &names) {
  std::vector<uint32_t> ids;
  for (const std::string &n : names) {
    const std::vector<alpha::portfolios::PortfolioEntry> es = alpha::portfolios::load_portfolio(n);
    if (!alpha::portfolios::live_why(es).empty())
      continue;
    const features::store::Lib lib = features::store::load_lib(features::lib_id(features::store::pool_id(es.front().pool), features::TierId::Bar));
    ids.insert(ids.end(), lib.axis.ids.begin(), lib.axis.ids.end());
  }
  std::ranges::sort(ids);
  ids.erase(std::ranges::unique(ids).begin(), ids.end());
  return ids;
}

} // namespace

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(UiFile, priv, cap)

// ui.json (UiFile) + attrib.json (AttribFile) 读回: 界面态 ⇄ 策略序 / 份额 / 池的账 / 理论持股 / 上次调仓按名 / 键沿用
LiveHub::LiveHub() : c_(std::make_shared<Core>()) {
  auto in = std::make_shared<Inputs>();
  if (live::terms::Cache x = live::terms::load(); x.pulled)
    in->terms.raw = std::make_shared<const live::terms::Cache>(std::move(x));
  in->terms.local = std::make_shared<const live::terms::Local>();
  derive(*in);
  in->pulled = {in->terms.raw ? in->terms.raw->pulled : 0, live::ledger::load().pulled};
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
  if (const std::vector<std::string> names = live::rebal::lists(); !names.empty())
    set_list(names[0]);
  const std::vector<std::string> have = alpha::portfolios::list_portfolios();
  std::erase_if(strats_, [&](const std::string &n) { return std::ranges::find(have, n) == have.end(); });
  edit(*c_, &Core::in, [&](Inputs &x) { x.fund = std::make_shared<const Fund>(build(strats_, saved)); });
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
      const alpha::portfolios::PortfolioEntry &e = a.factor->e;
      FactorInfo x{.name = std::filesystem::path(e.file).stem().string()};
      const alpha::factors::FactorDir dir = alpha::factors::factor_dir_of(e.pool, e.lv);
      if (features::store::has_pool(e.pool) && std::filesystem::is_regular_file(dir.path(e.file))) {
        const alpha::factors::Factor f = alpha::factors::load_factor(dir, e.file, *alpha::factors::table_of(feature, e.lv));
        if (!f.name_cn.empty())
          x.name = f.name_cn;
        x.note = f.note;
        for (const alpha::factors::FactorHold &h : f.holds)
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
  factor_.update({factor_out_.get(), in_->fund.get()}, [&](std::vector<const alpha::portfolios::LiveScore *> &scores) {
    const std::vector<std::string> names = strat_names(*in_->fund);
    scores.assign(names.size(), nullptr);
    for (size_t k = 0; factor_out_ && k < std::min(names.size(), factor_out_->scores.size()); ++k)
      if (factor_out_->scores[k]->name == names[k])
        scores[k] = factor_out_->scores[k].get();
    std::map<std::string, Inputs::Book> books;
    std::map<std::string, std::set<std::string>> pools;
    for (const FactorAt &a : flat(*in_->fund)) {
      const alpha::portfolios::LiveScore *s = scored(scores[a.k], a);
      if (!s)
        continue;
      const int cap = alpha::portfolios::live_cap(*s, a.leg, a.factor->e.m);
      if (cap <= 0)
        continue;
      std::vector<uint8_t> held(s->A(), 0);
      for (const auto &[code, n] : a.factor->theo)
        if (const size_t i = index_of(*s, code); i < s->A())
          held[i] = 1;
      const std::vector<uint8_t> in = alpha::portfolios::live_book(*s, a.leg, a.factor->e.m, a.factor->e.n, held);
      Inputs::Book b{.cap = cap};
      for (size_t i = 0; i < s->A(); ++i)
        if (in[i])
          b.members.push_back(code_of(*s, i));
      books.emplace(a.factor->key, std::move(b));
    }
    for (const alpha::portfolios::LiveScore *s : scores)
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

} // namespace live::app
