#include "live/engine/pull/Terms.hpp"

#include "data/engine/asset/Info.hpp"
#include "lib/base/file/Parquet.hpp"
#include "lib/disk/Disk.hpp"
#include "live/engine/broker/Base.hpp"
#include "live/engine/broker/Trace.hpp"
#include "live/engine/pull/Pulled.hpp"

#include <algorithm>
#include <cassert>
#include <filesystem>
#include <optional>
#include <unordered_set>

namespace live::terms {

namespace {

constexpr const char *kHead = "code,name,mkt,ratio,financeable,rate,pledgeable";
constexpr const char *kMarginTable = "cn_stock_margin_trading_detail";

// 本地两融明细最新一日的代码 ("000001.SZ"): T 日盘后余额 T+1 盘前公布, 最新一日即上个交易日的交易所两融标的
std::unordered_set<std::string> margin_codes() {
  const std::vector<disk::Key> ks = disk::list(disk::FundShard, {.name = kMarginTable});
  for (auto k = ks.rbegin(); k != ks.rend(); ++k) {
    const std::filesystem::path p = disk::path(disk::FundShard, *k);
    const std::optional<base::Ymd> last = base::parquet::max_yyyymmdd(p, "date");
    if (!last)
      disk::bad(disk::FundShard, *k, "parquet 读不回");
    if (!last.value_or(0))
      continue;
    std::shared_ptr<arrow::Table> got = base::parquet::read_table(p, {"date", "instrument"});
    if (!got) {
      disk::bad(disk::FundShard, *k, "parquet 读不回");
      continue;
    }
    const base::parquet::TableView t(std::move(got));
    const base::parquet::Col d = t.col("date"), ins = t.col("instrument");
    std::unordered_set<std::string> out;
    for (std::int64_t i = 0; i < t.rows(); ++i)
      if (d.yyyymmdd(i) == *last)
        out.emplace(ins.str(i));
    return out;
  }
  fail("本地库没有两融明细, 先在 Data 同步");
}

void save(const Cache &c) {
  Pulled s{c.pulled, {}, {}};
  for (const Term &t : c.terms.list)
    s.rows.push_back({t.code, t.name, rule::kExchDefs[t.exch].name, t.ratio ? strf("%.10g", *t.ratio) : "", strf("%d", t.financeable), strf("%.10g", t.rate),
                      strf("%d", t.pledgeable)});
  save_pulled(disk::LiveTermsFile, kHead, s);
}

} // namespace

// 读不回 (格式 / 市场列 / 数 / 代码重复) → 已删, 同无缓存
Cache load() {
  Cache c;
  load_pulled(disk::LiveTermsFile, kHead, [&](const Pulled &s) {
    Cache x{s.pulled, {}};
    for (const std::vector<std::string> &f : s.rows) {
      Term t;
      t.code = f[0];
      t.name = f[1];
      t.exch = rule::exch_named(f[2]);
      disk::need(t.exch < rule::kExchCount, "两融条款缓存: 市场列");
      if (!f[3].empty())
        t.ratio = std::stod(f[3]);
      t.financeable = f[4] == "1";
      t.rate = std::stod(f[5]);
      t.pledgeable = f[6] == "1";
      disk::need(x.terms.add(f[0], std::move(t)), "两融条款缓存: 代码重复");
    }
    c = std::move(x);
  });
  return c;
}

Cache pull(Broker &b) {
  Cache c{base::today_ymd(), b.terms()};
  int fin = 0, pl = 0;
  for (const Term &t : c.terms.list) {
    fin += t.financeable;
    pl += t.pledgeable;
  }
  const size_t n = c.terms.list.size();
  trace::note("terms", strf("条款 %zu 只 (融资标的 %d · 担保品 %d)", n, fin, pl), {{"n", n}, {"financeable", fin}, {"pledgeable", pl}});
  save(c);
  return c;
}

Local local(const data::asset::Info &info) {
  Local out;
  if (info.codes.empty())
    return out;
  const std::unordered_set<std::string> margin = margin_codes();
  for (size_t id = 0; id < info.codes.size(); ++id) {
    const data::asset::StockInfo *s = info.find(id);
    if (!s)
      continue;
    const std::string &c = info.codes[id];
    out[c.substr(0, 6)] = {s->name, rule::exch_of(c), s->out_date == 0, margin.contains(c)};
  }
  return out;
}

Terms merged(const Terms &raw, const Local &local) {
  Terms out = raw;
  for (Term &t : out.list) {
    const auto i = local.find(t.code);
    if (i == local.end())
      continue;
    const Stock &s = i->second;
    t.name = s.name;
    t.exch = s.exch;
    t.financeable = t.financeable && s.margin;
    t.pledgeable = t.pledgeable && s.listed;
  }
  return out;
}

bool missing(const Terms &raw, const Local &local, const std::vector<Sec> &secs) {
  return std::ranges::any_of(secs, [&](const Sec &s) {
    if (raw.find(s.code))
      return false;
    const auto i = local.find(s.code);
    return i == local.end() || (i->second.listed && i->second.exch != rule::kExchBj);
  });
}

} // namespace live::terms
