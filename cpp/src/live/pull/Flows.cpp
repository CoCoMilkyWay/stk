#include "live/pull/Flows.hpp"

#include "lib/disk/Disk.hpp"
#include "live/broker/Base.hpp"
#include "live/broker/Trace.hpp"
#include "live/pull/Pulled.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cmath>
#include <iterator>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <string_view>

namespace live::flows {

namespace {

constexpr const char *kRate = "rate";
constexpr const char *kHead = "date,code,name,price,qty,kind,amount,balance";
constexpr const char *kDealHead = "date,time,code,name,side,price,qty,amount,fill,order";
constexpr double kCent = 0.005; // 余额链容差 [元]

std::atomic<uint64_t> gen{1};
std::mutex disk_mu; // 账本两件的存 ⇄ 读 (进程内各线程不见半份: 拉于不同只剩两次落盘之间被杀一种)

// 业务表: 业务名 (suffix = 只比结尾, 如各种「…偿还融资负债」) → 所动的账 (见 Move); 表外的 = 不动账
struct Biz {
  std::string_view name;
  bool suffix;
  uint8_t moves;
};
constexpr Biz kBiz[] = {
    {"证券买入", false, kHold | kTrade},
    {"证券卖出", false, kHold | kTrade},
    {"融资买入", false, kHold | kTrade},
    {"担保品划入", false, kHold | kPledge},
    {"新股入账", false, kHold},
    {"申购配号", false, kPass},
    {"市值申购中签", false, kPass},
    {"托管转出", false, kPass},
    {"新股申购确认缴款", false, kPass},
    {"融资借款", false, kDebt},
    {"偿还融资负债", true, kDebt},
    {"偿还融资费用", true, kDebt},
    {"偿还融资利息", true, kInterest},
    {"银行转存", false, kBank},
    {"银行转取", false, kBank},
};

// 日序、余额链 (动资金的行: 上一行剩余 + 本行发生 = 本行剩余)、业务分类
void check(const std::vector<CashFlow> &rows) {
  const CashFlow *prev = nullptr;
  for (size_t i = 0; i < rows.size(); ++i) {
    const CashFlow &r = rows[i];
    if (i > 0 && rows[i - 1].date > r.date)
      fail(strf("资金流水第 %zu 行日期 %d 早于上一行 %d", i, r.date, rows[i - 1].date));
    moves(r);
    if (r.amount == 0)
      continue;
    if (prev && std::fabs(prev->balance + r.amount - r.balance) > kCent)
      fail(strf("资金流水 %d %s: 上一行剩余 %.2f + 发生 %.2f ≠ 剩余 %.2f, 余额链断开", r.date, r.kind.c_str(), prev->balance, r.amount, r.balance));
    prev = &r;
  }
}

std::string show(const CashFlow &r) {
  return strf("%d|%s|%s|%.10g|%.10g|%s|%.10g|%.10g", r.date, r.code.c_str(), r.name.c_str(), r.price, r.qty, r.kind.c_str(), r.amount, r.balance);
}

// 同一条流水: 名称除外 (券商给证券现名, 改名后旧行随之变)
bool same(const CashFlow &a, const CashFlow &b) {
  return a.date == b.date && a.code == b.code && a.price == b.price && a.qty == b.qty && a.kind == b.kind && a.amount == b.amount && a.balance == b.balance;
}

// 账本的一样 (流水 / 历史成交) 并入一次重查: from 日起整段换成重查的 (重查回来的须都不早于 from)
template <class T>
std::vector<T> splice(const char *what, const std::vector<T> &old, base::Ymd from, std::vector<T> fresh) {
  for (const T &r : fresh)
    if (r.date < from)
      fail(strf("%s重查 %s 起, 回来 %d 的行", what, base::dash(from).c_str(), r.date));
  std::vector<T> out(old.begin(), std::ranges::lower_bound(old, from, {}, &T::date));
  out.insert(out.end(), std::make_move_iterator(fresh.begin()), std::make_move_iterator(fresh.end()));
  return out;
}

// 流水另核: 账本 from 日起的各行须恰为重查的开头几行; 并后核日序 / 余额链 / 业务分类
std::vector<CashFlow> merge(const std::vector<CashFlow> &old, base::Ymd from, std::vector<CashFlow> fresh) {
  const auto cut = std::ranges::lower_bound(old, from, {}, &CashFlow::date);
  std::vector<CashFlow> out = splice("资金流水", old, from, std::move(fresh));
  const auto at = out.begin() + (cut - old.begin()); // 重查的首行
  const auto [o, f] = std::mismatch(cut, old.end(), at, out.end(), same);
  if (o != old.end())
    fail(strf("资金流水重查与账本对不上: %s 起账本 %zu 行不是重查 %zu 行的开头, 第 %zu 行起不同: 账本 %s / 重查 %s", base::dash(from).c_str(),
              static_cast<size_t>(old.end() - cut), static_cast<size_t>(out.end() - at), static_cast<size_t>(o - cut), show(*o).c_str(), f == out.end() ? "(无)" : show(*f).c_str()));
  check(out);
  return out;
}

// 流水累计的持仓: 代码 → 股 (不含 0)
std::map<std::string, double> holdings(const std::vector<CashFlow> &rows) {
  std::map<std::string, double> h;
  for (const CashFlow &r : rows)
    if (moves(r) & kHold)
      h[r.code] += r.qty;
  std::erase_if(h, [](const auto &x) { return std::fabs(x.second) < kShare; });
  return h;
}

// 流水累计的持仓 + 今日成交 对 券商持仓: 对不上的各只 "代码 流水/券商" (对上 → 空)
std::string reconcile(const std::vector<CashFlow> &rows, const Snapshot &s) {
  std::map<std::string, double> want = holdings(rows), got;
  for (const Traded &f : s.fills.by_code.list)
    want[f.code] += static_cast<double>(f.qty[kBuy] - f.qty[kSell]);
  for (const Position &p : s.positions.list)
    got[p.code] += static_cast<double>(p.balance);
  std::set<std::string> codes;
  for (const auto &[c, n] : want)
    codes.insert(c);
  for (const auto &[c, n] : got)
    codes.insert(c);
  std::string out;
  for (const std::string &c : codes)
    if (const double a = want[c], b = got[c]; std::fabs(a - b) >= kShare)
      out += strf("%s%s %.0f/%.0f", out.empty() ? "" : " · ", c.c_str(), a, b);
  return out;
}

void save(const Cache &c) {
  Pulled s{c.pulled, {{kRate, strf("%.6g", c.rate)}}, {}};
  for (const CashFlow &r : c.ledger.flows)
    s.rows.push_back({base::dense(r.date), r.code, r.name, strf("%.4f", r.price), strf("%.2f", r.qty), r.kind, strf("%.2f", r.amount), strf("%.2f", r.balance)});
  Pulled d{c.pulled, {}, {}};
  for (const Deal &x : c.ledger.deals)
    d.rows.push_back({base::dense(x.date), base::hms(x.sec), x.code, x.name, side_name(x.side), strf("%.4f", x.price), std::to_string(x.qty), strf("%.2f", x.amount), x.fill_id, x.order_id});
  const std::lock_guard<std::mutex> lock(disk_mu);
  save_pulled(disk::LiveDealsFile, kDealHead, d);
  save_pulled(disk::LiveFlowsFile, kHead, s);
  gen.fetch_add(1, std::memory_order_release);
}

} // namespace

uint8_t moves(const CashFlow &r) {
  const std::string_view k = r.kind;
  const auto b = std::ranges::find_if(kBiz, [&](const Biz &x) { return x.suffix ? k.ends_with(x.name) : k == x.name; });
  const uint8_t m = b == std::end(kBiz) ? 0 : b->moves;
  if (r.qty != 0 && !(m & (kHold | kPass)))
    fail(strf("资金流水 %d %s %s: 业务「%s」带股数 %.0f, 不认识", r.date, r.code.c_str(), r.name.c_str(), r.kind.c_str(), r.qty));
  return m;
}

void match(const std::vector<CashFlow> &rows, const std::vector<Deal> &deals) {
  std::map<std::pair<base::Ymd, std::string>, std::pair<double, double>> by; // → (流水, 成交)
  for (const CashFlow &r : rows)
    if (moves(r) & kTrade)
      by[{r.date, r.code}].first += r.qty;
  for (const Deal &d : deals)
    by[{d.date, d.code}].second += static_cast<double>(d.side * d.qty);
  std::string off;
  for (const auto &[k, v] : by)
    if (std::fabs(v.first - v.second) >= kShare)
      off += strf("%s%d %s %.0f/%.0f", off.empty() ? "" : " · ", k.first, k.second.c_str(), v.first, v.second);
  need(off.empty(), "历史成交对不上资金流水的买卖 (日 代码 流水/成交): " + off);
}

// 两件同在账本单元 (disk::LiveLedger): 任一读不回 / 拉于不同 (两次落盘之间被杀) / 缺一 → 按布局表处置 (Cache 单元: 删整个账本), 同无账本 (下次开户起重查)
Cache load() {
  const std::lock_guard<std::mutex> lock(disk_mu);
  Cache c;
  base::Ymd deals_at = 0;
  std::vector<Deal> deals;
  const bool had_flows = disk::exists(disk::LiveFlowsFile);
  load_pulled(disk::LiveDealsFile, kDealHead, [&](const Pulled &t) {
    std::vector<Deal> v;
    for (const std::vector<std::string> &f : t.rows) {
      disk::need(f[2].size() == 6 && std::ranges::all_of(f[2], [](char ch) { return ch >= '0' && ch <= '9'; }), "历史成交账本: 代码");
      Deal d;
      d.date = base::parse_ymd(f[0]), d.sec = parse_sec(f[1]), d.code = f[2], d.name = f[3], d.exch = rule::exch_of(f[2]);
      d.side = f[4] == side_name(kBuy) ? kBuy : kSell, d.price = std::stod(f[5]), d.qty = std::stoll(f[6]), d.amount = std::stod(f[7]), d.fill_id = f[8], d.order_id = f[9];
      disk::need(d.date > 0 && d.sec >= 0 && (f[4] == side_name(kBuy) || f[4] == side_name(kSell)), "历史成交账本: 日期 / 时刻 / 方向");
      v.push_back(std::move(d));
    }
    deals = std::move(v), deals_at = t.pulled;
  });
  load_pulled(disk::LiveFlowsFile, kHead, [&](const Pulled &s) {
    disk::need(s.pulled == deals_at, "资金流水与历史成交拉于不同 (同拉同存, 缺一不可)");
    disk::need(s.meta.contains(kRate), "资金流水账本: 缺 rate");
    Cache x{s.pulled, {}, std::stod(s.meta.at(kRate))};
    for (const std::vector<std::string> &f : s.rows) {
      x.ledger.flows.push_back({base::parse_ymd(f[0]), f[1], f[2], std::stod(f[3]), std::stod(f[4]), f[5], std::stod(f[6]), std::stod(f[7])});
      disk::need(x.ledger.flows.back().date > 0, "资金流水账本: 日期");
    }
    x.ledger.deals = std::move(deals);
    c = std::move(x);
  });
  if (deals_at && !had_flows)
    disk::bad(disk::LiveFlowsFile, {}, "缺件 (与历史成交同拉同存, 缺一不可)");
  return c;
}

Cache pull(Broker &b) {
  Cache c = load();
  Ledger &l = c.ledger;
  const base::Ymd from = l.flows.empty() ? 0 : l.flows.back().date;
  Ledger fresh = b.ledger(from);
  const size_t n = fresh.flows.size();
  l.flows = merge(l.flows, from, std::move(fresh.flows));
  l.deals = splice("历史成交", l.deals, from, std::move(fresh.deals));
  match(l.flows, l.deals);
  {
    trace::Span sp("核对");
    trace::live("刷新持仓, 核对资金流水…");
    b.sync();
  }
  const std::shared_ptr<const Snapshot> s = b.snapshot();
  need(s != nullptr, "持仓 / 成交 / 信用账户没读到");
  const std::string off = reconcile(l.flows, *s);
  need(off.empty(), "资金流水累计的持仓 + 今日成交对不上券商持仓 (代码 流水/券商): " + off);
  c.pulled = base::today_ymd();
  c.rate = s->account.rate;
  trace::note("flows", strf("资金流水账本 %zu 条 (%s起重查 %zu 条), 持仓对上", l.flows.size(), from ? base::dash(from).c_str() : "开户", n),
              {{"rows", l.flows.size()}, {"from", from}, {"fresh", n}});
  save(c);
  return c;
}

uint64_t generation() { return gen.load(std::memory_order_acquire); }

} // namespace live::flows
