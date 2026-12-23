#include "alpha/engine/portfolios/model/Portfolio.hpp"
#include "alpha/engine/factors/library/File.hpp"
#include "alpha/engine/factors/model/Table.hpp"
#include "features/engine/store/file/Pools.hpp"
#include "lib/disk/Disk.hpp"
#include "lib/disk/Json.hpp"
#include "lib/factor/expr/Expr.hpp"

#include <algorithm>
#include <cassert>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

namespace alpha::portfolios {

namespace {

uint64_t generation = 0; // 组合编辑在 GUI 线程，行情拍不读文件

disk::Key portfolio_key(const std::string &name) {
  assert(valid_factor_name(name) && "组合名: 仅 [A-Za-z0-9_]");
  return {.name = name};
}

} // namespace

uint64_t portfolio_gen() { return generation; }

std::vector<std::string> list_portfolios() {
  std::vector<std::string> names;
  for (const disk::Key &k : disk::list(disk::PortfolioFile))
    names.push_back(k.name);
  return names;
}

namespace {

// 组合文件 output/alpha/portfolios/<名>.json = {factors: [条目…]}; 条目的层 / 持有期按名写 (读写同一份清单)
struct EntryDoc {
  std::string pool, level, file, hold;
  int m = 0, n = 0;
  std::string expr;
};
struct PortfolioDoc {
  std::vector<EntryDoc> factors;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(EntryDoc, pool, level, file, hold, m, n, expr)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(PortfolioDoc, factors)

} // namespace

// 读不回 (坏 JSON / 层名不认识 / 基名不合 / hold 不是持有期 token / 缓冲本 m · n 越界) → 已删, 同无组合; 池不在池表不算读不回, 条目解析时记失效
std::vector<PortfolioEntry> load_portfolio(const std::string &name) {
  std::vector<PortfolioEntry> es;
  PortfolioDoc doc;
  const bool ok = disk::load_json(disk::PortfolioFile, portfolio_key(name), doc, [&](const PortfolioDoc &x) {
    for (const EntryDoc &d : x.factors) {
      const auto lv = std::ranges::find_if(kFactorLevels, [&](const FactorLevel &l) { return d.level == l.name; });
      const std::filesystem::path f(d.file);
      if (lv == kFactorLevels.end() || d.pool.empty() || f.extension() != ".json" || !valid_factor_name(f.stem().string()))
        return false;
      PortfolioEntry e{.pool = d.pool, .lv = lv->id, .file = d.file, .expr = d.expr, .book = {d.m, d.n}};
      if (!hold_parse(d.hold, e.hold) || !e.book.valid())
        return false;
      es.push_back(std::move(e));
    }
    return true;
  });
  if (!ok)
    es.clear();
  return es;
}

void save_portfolio(const std::string &name, const std::vector<PortfolioEntry> &es) {
  PortfolioDoc d;
  for (const PortfolioEntry &e : es)
    d.factors.push_back({e.pool, factor_level(e.lv).name, e.file, std::string(hold_token(e.hold)), e.book.r, e.book.n, e.expr});
  disk::write_json(disk::PortfolioFile, portfolio_key(name), d);
  ++generation;
}

bool rename_portfolio(const std::string &from, const std::string &to) {
  if (disk::exists(disk::PortfolioFile, portfolio_key(to)))
    return false;
  disk::rename(disk::PortfolioFile, portfolio_key(from), portfolio_key(to));
  ++generation;
  return true;
}

void delete_portfolio(const std::string &name) {
  disk::remove(disk::PortfolioFile, portfolio_key(name));
  ++generation;
}

PortfolioItem Resolver::resolve(const PortfolioEntry &e) {
  PortfolioItem it{.e = e, .name_en = std::filesystem::path(e.file).stem().string()};
  if (!features::store::has_pool(e.pool)) {
    it.missing = "池不在池表: " + e.pool;
    return it;
  }
  const auto ft = table_of(e.lv);
  auto [at, fresh] = loaded_.try_emplace(std::tuple{e.pool, e.lv, e.file});
  Factor &f = at->second;
  if (fresh) {
    const FactorDir dir = factor_dir_of(e.pool, e.lv);
    if (std::filesystem::is_regular_file(dir.path(e.file)))
      f = load_factor(dir, e.file, *ft);
    else
      f.error = "因子基不存在: " + dir.path(e.file).string();
  }
  it.name_cn = f.name_cn;
  it.note = f.note;
  it.frame = f.frame;
  it.ret = f.ret;
  if (!f.error.empty())
    it.missing = f.error;
  else if (!ft->y.has(e.hold))
    it.missing = "持有期 " + hold_name(e.hold) + " 不在该层标签里";
  else {
    for (const FactorHold &h : f.holds) {
      if (!h.weighted() || h.expr != e.expr)
        continue;
      if (!it.libs) {
        const factor::expr::Expr expr = ft->reparse(e.expr);
        const auto use = ft->x.use(expr);
        it.libs = use.libs(features::store::pool_id(e.pool));
        if (use.target)
          it.live_block = "N 元回归要标签 (目标叶 " + use.target->code + "), 盘中不可算";
        else if (use.lob)
          it.live_block = "叶 " + use.lob->code + " 在 Lob 库 (实盘无逐笔)";
      }
      if (const EvalStat *s = f.display(h, ft->seg))
        if (const HoldEval *x = s->find_hold(e.hold))
          it.stat = std::make_shared<const HoldEval>(*x);
      if (h.stat)
        if (const HoldEval *x = h.stat->find_hold(e.hold))
          it.turn = factor::stat::turn_ann(*x, x->buf.at(e.book).flow);
    }
    if (!it.libs)
      it.missing = "该池权重里没有这个权重 (规范串 (含方向) 已变 / 未搜)";
  }
  return it;
}

std::vector<PortfolioItem> Resolver::resolve(const std::vector<PortfolioEntry> &entries) {
  std::vector<PortfolioItem> out;
  out.reserve(entries.size());
  for (const auto &e : entries)
    out.push_back(resolve(e));
  return out;
}

FactorRef PortfolioItem::ref() const {
  FactorRef o{.expr = e.expr, .frame = frame, .ret = ret};
  if (stat)
    o.at.r[e.hold] = static_cast<int16_t>(stat->row);
  return o;
}

std::optional<float> PortfolioItem::cap() const {
  return stat ? std::optional(stat->buf.at(e.book).hold) : std::nullopt;
}

std::optional<factor::stat::Pnl> PortfolioItem::pnl(const rule::Fee &fee, rule::AmountId amount) const {
  return stat ? std::optional(stat->buf_pnl(e.book, amount, fee)) : std::nullopt;
}

} // namespace alpha::portfolios
