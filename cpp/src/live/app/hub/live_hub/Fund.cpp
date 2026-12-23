// LiveHub — 资金 —— 重建 / 落盘 / 对账 / 份额与池现金 / 策略增删 / 归属 / 锁仓
#include "live/app/hub/live_hub/Common.hpp"

#include "lib/disk/Json.hpp"

namespace live::app {

using namespace detail;

namespace detail {

// ---- 资金 ----

std::vector<std::string> strat_names(const Fund &f) {
  std::vector<std::string> out;
  for (const Fund::Pool &p : f.pools)
    for (const Fund::Strat &s : p.strats)
      out.push_back(s.name);
  return out;
}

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
    const std::vector<alpha::portfolios::PortfolioEntry> es = alpha::portfolios::load_portfolio(name);
    Fund::Strat st{.name = name, .e = saved_at(s.strat, name, 0.0), .why = alpha::portfolios::live_why(es)};
    for (const alpha::portfolios::PortfolioEntry &e : es) {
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

void save_attrib(const Fund &f, const std::set<std::string> &lock) {
  AttribFile o{.lock = lock, .due_on = f.due_on};
  for (const Fund::Pool &p : f.pools) {
    for (const Fund::Strat &s : p.strats)
      o.strats.push_back({s.name, s.e});
    if (!p.held.empty() || p.cash != 0)
      o.pools[p.name] = {p.held, p.cash};
  }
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
const alpha::portfolios::LiveScore *scored(const alpha::portfolios::LiveScore *s, const FactorAt &a) {
  return s && s->why.empty() && a.leg < s->legs.size() && s->legs[a.leg].root >= 0 && s->legs[a.leg].it.e.key() == a.factor->e.key() ? s : nullptr;
}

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

} // namespace detail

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
  const std::vector<std::string> have = alpha::portfolios::list_portfolios();
  std::erase_if(strats_, [&](const std::string &n) { return std::ranges::find(have, n) == have.end(); });
  edit_fund([&](Fund &f) { f = build(strats_, saved_of(f)); });
}

LiveHub::~LiveHub() = default;

void LiveHub::set_share(const std::string &strat, double v) {
  assert(v >= 0 && v <= 1);
  edit_fund([&](Fund &x) {
    for (Fund::Pool &p : x.pools)
      if (const auto s = std::ranges::find(p.strats, strat, &Fund::Strat::name); s != p.strats.end())
        p.set(static_cast<size_t>(s - p.strats.begin()), v);
  });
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
      if (const alpha::portfolios::LiveScore *sc = score(a); b && sc) {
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

const alpha::portfolios::LiveScore *LiveHub::score(const FactorAt &a) const { return scored(a.k < factor_.val.size() ? factor_.val[a.k] : nullptr, a); }

std::optional<float> LiveHub::pct(const FactorAt &a, const std::string &code) const {
  const alpha::portfolios::LiveScore *s = score(a);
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

} // namespace live::app
