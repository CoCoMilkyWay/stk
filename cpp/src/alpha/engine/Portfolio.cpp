#include "alpha/engine/Portfolio.hpp"
#include "alpha/engine/File.hpp"
#include "disk/Disk.hpp"
#include "disk/Json.hpp"
#include "features/Feature.hpp"
#include "features/store/Lib.hpp"

#include <algorithm>
#include <cassert>
#include <filesystem>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace alpha::engine {

namespace {

disk::Key portfolio_key(const std::string &name) {
  assert(valid_factor_name(name) && "组合名: 仅 [A-Za-z0-9_]");
  return {.name = name};
}

} // namespace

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

// 读不回 (坏 JSON / 池不在池表 / 层名不认识 / 基名不合 / hold 不是持有期 token / 缓冲本 m · n 越界) → 已删, 空组合
std::vector<PortfolioEntry> load_portfolio(const std::string &name) {
  std::vector<PortfolioEntry> es;
  PortfolioDoc doc;
  const std::span<const features::store::PoolDef> pools = features::store::feature_pools();
  const bool ok = disk::load_json(disk::PortfolioFile, portfolio_key(name), doc, [&](const PortfolioDoc &x) {
    for (const EntryDoc &d : x.factors) {
      const auto lv = std::ranges::find_if(kFactorLevels, [&](const FactorLevel &l) { return d.level == l.name; });
      const std::filesystem::path f(d.file);
      if (lv == kFactorLevels.end() || std::ranges::none_of(pools, [&](const features::store::PoolDef &p) { return p.name == d.pool; }) ||
          f.extension() != ".json" || !valid_factor_name(f.stem().string()))
        return false;
      PortfolioEntry e{.pool = d.pool, .lv = lv->id, .file = d.file, .expr = d.expr, .m = d.m, .n = d.n};
      if (!hold_parse(d.hold, e.hold) || e.m < 0 || e.m >= factor::stat::kBufRowN || e.n < 0 || e.n >= factor::stat::kBufs)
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
    d.factors.push_back({e.pool, factor_level(e.lv).name, e.file, std::string(hold_token(e.hold)), e.m, e.n, e.expr});
  disk::write_json(disk::PortfolioFile, portfolio_key(name), d);
}

bool rename_portfolio(const std::string &from, const std::string &to) {
  if (disk::exists(disk::PortfolioFile, portfolio_key(to)))
    return false;
  disk::rename(disk::PortfolioFile, portfolio_key(from), portfolio_key(to));
  return true;
}

void delete_portfolio(const std::string &name) { disk::remove(disk::PortfolioFile, portfolio_key(name)); }

void resolve_portfolio(const features::Feature &feature, const std::vector<PortfolioEntry> &es, std::vector<PortfolioItem> &out) {
  out.clear();
  std::map<std::string, Factor> loaded;
  for (const PortfolioEntry &e : es) {
    PortfolioItem it;
    it.e = e;
    it.name_en = std::filesystem::path(e.file).stem().string();
    const std::shared_ptr<const FeatureTable> ft = table_of(feature, e.lv);
    const FactorDir dir = factor_dir_of(e.pool, e.lv);
    const std::filesystem::path p = dir.path(e.file);
    const bool exists = std::filesystem::is_regular_file(p);
    auto [fit, fresh] = loaded.try_emplace(disk::path(dir.weight, dir.of(e.file)).string()); // 基各池共享: 按 (池, 基) = 权重文件分
    if (fresh && exists)
      fit->second = load_factor(dir, e.file, *ft);
    const Factor &f = fit->second;
    if (!exists) {
      it.missing = "因子基不存在: " + p.string();
    } else if (std::ranges::none_of(f.holds, [&](const FactorHold &h) { return h.weighted() && h.expr == e.expr; })) {
      it.missing = "该池权重里没有这个权重 (规范串 (含方向) 已变 / 未搜)";
    } else {
      it.name_cn = f.name_cn;
      it.frame = f.frame;
      it.ret = f.ret;
      if (!ft->y.has(e.hold))
        it.missing = "持有期 " + hold_name(e.hold) + " 不在该层标签里";
      const bool tm = timed(f.frame, ft->seg);
      for (const FactorHold &h : f.holds)
        if (const std::optional<EvalStat> &st = tm ? h.peak : h.stat; h.weighted() && h.expr == e.expr && st && st->find_hold(e.hold))
          it.stat = std::make_shared<const EvalStat>(*st);
    }
    out.push_back(std::move(it));
  }
}

FactorRef PortfolioItem::ref() const {
  FactorRef o{.expr = e.expr, .frame = frame, .ret = ret};
  if (const factor::stat::HoldStat *hs = stat ? stat->find_hold(e.hold) : nullptr)
    o.at.r[e.hold] = static_cast<int16_t>(hs->row);
  return o;
}

std::optional<float> PortfolioItem::cap() const {
  const factor::stat::HoldStat *hs = stat ? stat->find_hold(e.hold) : nullptr;
  return hs ? std::optional<float>(stat->buf_of(*hs).hold[e.m][e.n]) : std::nullopt;
}

std::optional<factor::stat::Pnl> PortfolioItem::pnl(const rule::Fee &fee, rule::AmountId amount) const {
  const factor::stat::HoldStat *hs = stat ? stat->find_hold(e.hold) : nullptr;
  if (!hs)
    return std::nullopt;
  const BufStat &b = stat->buf_of(*hs);
  return factor::stat::pnl(*hs, factor::stat::per_period(*hs, b.ret[e.m][e.n]), b.flow[e.m][e.n], amount, fee);
}

} // namespace alpha::engine
