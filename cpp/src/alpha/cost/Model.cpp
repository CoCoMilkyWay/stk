#include "alpha/cost/Model.hpp"
#include "features/schema/TimeIndex.hpp" // L_sec_to_clock
#include "features/store/Lib.hpp"
#include "features/store/Reader.hpp"
#include "lib/base/thread/Epoch.hpp"
#include "lib/disk/Json.hpp"
#include "lib/math/stat/Stat.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <filesystem>
#include <map>
#include <mutex>

namespace alpha::cost {

namespace {

// impact 只算到末段所在档为止 (累计最大只依赖前缀)
constexpr int kAmountTop = kAmountGrid[rule::kAmtCount - 1] + 1;

// 暴露的两半 (缩尾 / 平方之前): 各只读本半输入, 只写本半暴露
void raw_day(const Inputs &in, Expos &x) {
  x[kConst] = 1.0;
  x[kLadv] = std::log(in[kAdv] / 1e8);
  x[kLhl] = std::log(in[kHl]);
  x[kLamt1] = std::log(in[kAmt1]);
  x[kMret1X] = in[kMret1];
  x[kLmcap] = std::log(in[kMcap] / 1e8);
}
void raw_row(const Inputs &in, Expos &x) {
  const double price = in[kPx], tod = in[kTod];
  const bool na = !std::isfinite(in[kHl1m]), pm = tod >= kTodNoon;
  x[kLp] = std::log(price);
  x[kLhl1m] = std::log((na ? 0.0 : in[kHl1m]) * price / kTick + 0.5); // 跳
  x[kHlNa] = na ? 1.0 : 0.0;
  x[kRdayX] = in[kRday];
  x[kAbsRday] = std::abs(in[kRday]);
  x[kLopen] = std::log1p(pm ? tod - kTodNoon : tod);
  x[kLclose] = std::log1p(kTodEnd - tod);
  x[kPm] = pm ? 1.0 : 0.0;
  x[kLp2] = 0.0;
}
// 半 h 的暴露缩尾; 行半再补 lp² (取缩尾后的 lp)
void clip(const Model &m, Half h, Expos &x) {
  for (int j = kExpoAt[h]; j < kExpoAt[h + 1]; ++j)
    if (kWinsor[j])
      x[j] = std::clamp(x[j], m.lo[j], m.hi[j]);
  if (h == kRow)
    x[kLp2] = (x[kLp] - m.lp_center) * (x[kLp] - m.lp_center);
}
// 一式系数 b 在半 h 的暴露上的点积
double dot(const double (&b)[kExpos], const Expos &x, Half h) {
  double s = 0;
  for (int j = kExpoAt[h]; j < kExpoAt[h + 1]; ++j)
    s += b[j] * x[j];
  return s;
}
// 日半: 日输入 → 各式预测子的日半 z
void day_z(const Model &m, const Inputs &in, double (&z)[kForms]) {
  Expos x{};
  raw_day(in, x);
  clip(m, kDay, x);
  for (int f = 0; f < kForms; ++f)
    z[f] = dot(m.coef[f], x, kDay);
}
// 行半: z + 行输入 → 曲线的前 n 档
Curve row_c(const Model &m, const double (&z)[kForms], const Inputs &in, int n) {
  Expos x{};
  raw_row(in, x);
  clip(m, kRow, x);
  const auto mu = [&](int f) { return std::exp(std::clamp(z[f] + dot(m.coef[f], x, kRow), -50.0, 30.0)); };
  Curve c;
  c.h = std::min(kTick / (2.0 * in[kPx]) * (1.0 + mu(0)), kCap);
  for (int s = 0; s < rule::kSideCount; ++s)
    for (int k = 0; k < n; ++k)
      c.c[s][k] = std::max(k ? c.c[s][k - 1] : 0.0, c.h + std::min(mu(form(s, k)), kCap));
  return c;
}

} // namespace

Expos raw(const Inputs &in) {
  Expos x{};
  raw_day(in, x);
  raw_row(in, x);
  return x;
}

Expos Model::x(const Inputs &in) const {
  Expos x = raw(in);
  clip(*this, kDay, x);
  clip(*this, kRow, x);
  return x;
}

Curve Model::curve(const Inputs &in) const {
  double z[kForms];
  day_z(*this, in, z);
  return row_c(*this, z, in, kAmounts);
}

std::optional<Day> Model::day(const float (&c)[kDayN], double mret) const {
  Inputs in{};
  Day d;
  if (!day_of(c, mret, in, d.pre))
    return std::nullopt;
  day_z(*this, in, d.z);
  return d;
}

std::optional<Impact> Model::impact(const Day &d, const float (&c)[kRowN], std::size_t sec) const {
  Inputs in{};
  if (!row_of(c, d.pre, sec, in))
    return std::nullopt;
  const Curve cv = row_c(*this, d.z, in, kAmountTop);
  Impact o;
  for (int a = 0; a < rule::kAmtCount; ++a)
    for (int s = 0; s < rule::kSideCount; ++s)
      o[a][s] = cv.c[s][kAmountGrid[a]];
  return o;
}

double Curve::at(rule::Side s, double amount) const {
  const double w = amount / 1e4;
  if (w <= kWan[0])
    return c[s][0];
  for (int k = 1; k < kAmounts; ++k)
    if (w <= kWan[k]) {
      const double t = std::log(w / kWan[k - 1]) / std::log(static_cast<double>(kWan[k]) / kWan[k - 1]);
      return c[s][k - 1] + t * (c[s][k] - c[s][k - 1]);
    }
  return c[s][kAmounts - 1];
}

double hist_edge(const double (&q)[kNQ], int i, int b) {
  const double lo = q[0], hi = q[kNQ - 1], u = static_cast<double>(b) / kHistBins;
  return kInputDefs[i].log && lo > 0 ? lo * std::pow(hi / lo, u) : lo + (hi - lo) * u;
}

namespace {
bool pos(double v) { return std::isfinite(v) && v > 0; }
} // namespace

double tod_of(std::size_t sec) { return std::min(rule::aclock::fold(features::L_sec_to_clock(sec), rule::aclock::kAmOpen) / 60.0, kTodEnd); }

bool day_of(const float (&c)[kDayN], double mret, Inputs &in, double &pre) {
  const double amt1 = std::expm1(static_cast<double>(c[0])), adv = std::expm1(static_cast<double>(c[1])), hl = c[2], mcap = static_cast<double>(c[3]) * c[4] * 1e8;
  pre = c[3];
  if (!pos(adv) || !pos(hl) || !pos(amt1) || !pos(pre) || !pos(mcap) || !std::isfinite(mret))
    return false;
  in[kAdv] = adv, in[kHl] = hl, in[kAmt1] = amt1 / adv, in[kMret1] = mret, in[kMcap] = mcap;
  return true;
}

bool row_of(const float (&c)[kRowN], double pre, std::size_t sec, Inputs &in) {
  const double price = c[0], hl1m = c[1];
  if (!pos(price))
    return false;
  in[kPx] = price, in[kHl1m] = hl1m > 0 ? hl1m : NAN, in[kRday] = std::log(price / pre) * 100.0, in[kTod] = tod_of(sec);
  return true;
}

std::vector<double> market(std::span<const base::Ymd> dates) {
  static constexpr features::ColDef kCols[] = {{"close_adj_day"}, {"ts_valid"}};
  // 进程代内一份 (all.bar 重算 = 进程内重启换代, 不留旧值): 读端 + 已算过的日
  struct Memo {
    std::mutex mu;
    features::store::Lib lib = features::store::load_lib(features::kAllBar);
    std::optional<features::store::Reader> rd;
    features::store::Reader::DayColumns c[2]; // 直读: 前一 / 前二交易日的 kCols
    std::map<base::Ymd, double> at;
    Memo() {
      if (!lib.ready())
        return;
      rd.emplace(lib);
      for (features::store::Reader::DayColumns &x : c)
        x.bind(lib.axis.size(), features::L_1day, features::level_cols(features::TierId::Bar, features::L_1day, kCols));
    }
  };
  static base::Epochal<Memo> memo;
  Memo &m = memo.get();
  std::lock_guard<std::mutex> lock(m.mu);
  std::vector<double> out(dates.size(), NAN);
  std::vector<double> r;
  for (std::size_t i = 0; i < dates.size(); ++i) {
    const base::Ymd d = dates[i];
    if (const auto it = m.at.find(d); it != m.at.end()) {
      out[i] = it->second;
      continue;
    }
    const std::size_t e = base::lower(m.lib.dates, d);
    if (m.rd && e >= 2 && m.rd->has_date(m.lib.dates[e - 1]) && m.rd->has_date(m.lib.dates[e - 2])) {
      for (std::size_t k = 0; k < 2; ++k)
        m.rd->read(m.lib.dates[e - 1 - k], m.c[k]);
      r.clear();
      for (std::size_t a = 0; a < m.lib.axis.size(); ++a) {
        const double c1 = m.c[0].get(0, 0, a), v1 = m.c[0].get(0, 1, a), c2 = m.c[1].get(0, 0, a), v2 = m.c[1].get(0, 1, a);
        if (v1 > 0.5 && v2 > 0.5 && c1 > 0 && c2 > 0)
          r.push_back(std::log(c1 / c2));
      }
      if (!r.empty())
        out[i] = math::median(r) * 100.0;
    }
    m.at[d] = out[i];
  }
  return out;
}

namespace {

// 定长多维 double 数组 ⇄ 平铺一行 (NaN ⇄ null)
template <class Ar, class A>
void flat(Ar &ar, const char *key, A &a) {
  double *p = reinterpret_cast<double *>(&a);
  disk::fixed(ar, key, sizeof(A) / sizeof(double), [&](size_t i) { ar(nullptr, p[i]); });
}
// 按输入名的子对象: fn(键, 输入下标)
template <class Ar, class Fn>
void by_input(Ar &ar, const char *key, Fn &&fn) {
  ar.obj(key, [&] {
    for (int i = 0; i < kInputs; ++i)
      fn(kInputDefs[i].name, i);
  });
}
// 形状 (金额网格 + 暴露表 + 分布格数 + 分位表 + 实测关系的字段): 落盘写在清单前, 读回逐键比对
nlohmann::ordered_json shape() {
  nlohmann::ordered_json wan = nlohmann::ordered_json::array(), names = nlohmann::ordered_json::array(), qs = nlohmann::ordered_json::array();
  for (const int w : kWan)
    wan.push_back(w);
  for (const char *n : kExpoNames)
    names.push_back(n);
  for (const double q : kQs)
    qs.push_back(q);
  return {{"wan", wan}, {"expos", names}, {"bins", kHistBins}, {"qs", qs}, {"rel_fields", nlohmann::ordered_json::array({"act", "fit"})}};
}

} // namespace

// cost.json 清单 (两向一份, lib/disk/Json.hpp; 全精度)
template <class Ar>
void io(Ar &ar, Model &m) {
  flat(ar, "lo", m.lo);
  flat(ar, "hi", m.hi);
  ar("lp_center", m.lp_center);
  disk::fixed(ar, "coef", kForms, [&](size_t f) { flat(ar, nullptr, m.coef[f]); });
  by_input(ar, "inputs", [&](const char *k, int i) { flat(ar, k, m.q[i]); });
  by_input(ar, "mean", [&](const char *k, int i) { ar(k, m.mean[i]); });
  by_input(ar, "hist", [&](const char *k, int i) { flat(ar, k, m.hist[i]); });
  by_input(ar, "rel", [&](const char *k, int i) {
    ar.obj(k, [&] {
      flat(ar, "act", m.rel[i].act);
      flat(ar, "fit", m.rel[i].fit);
    });
  });
  ar.obj("amt", [&] {
    flat(ar, "act", m.amount_act);
    flat(ar, "fit", m.amount_fit);
    flat(ar, "q", m.amount_q);
    flat(ar, "fq", m.amount_fq);
  });
  ar.obj("sample", [&] {
    ar("days", m.sample.days);
    ar("first", m.sample.first);
    ar("last", m.sample.last);
    ar("rows", m.sample.rows);
  });
  ar.obj("test", [&] {
    ar("year", m.test.year);
    ar("rows", m.test.rows);
    ar("r2", m.test.r2);
    ar("mae", m.test.mae);
    ar("mae_fixed", m.test.mae_fixed);
  });
}

void save(const Model &m) {
  nlohmann::ordered_json j = shape();
  disk::JsonOut ar(j, disk::Digits::Full);
  io(ar, const_cast<Model &>(m));
  disk::write_json(disk::CostModel, {}, j);
}

// 无件 / 读不回 (坏 JSON / 形状键对不上 / 清单不合: 已删) → 空
std::optional<Model> load() {
  Model m;
  const bool ok = disk::load(disk::CostModel, {}, [&](const std::string &text) {
    const nlohmann::json j = nlohmann::json::parse(text);
    for (const auto &[k, v] : shape().items())
      if (!j.contains(k) || j.at(k).dump() != v.dump())
        return false;
    disk::json_to(j, m);
    return true;
  });
  return ok ? std::optional<Model>(std::move(m)) : std::nullopt;
}

namespace {
// 盘上件的进程内镜像: 件的有无 / 写时刻变了才重读 (读不成 = 空, 同一份件不反复解析), 每变一次代号 +1
struct Disk {
  std::mutex mu;
  bool present = false;
  std::filesystem::file_time_type at{};
  std::shared_ptr<const Model> cur;
  uint64_t gen = 0;
};
Disk &disk_state() {
  static Disk d;
  return d;
}
// 持 mu 调
void refresh(Disk &d) {
  const bool present = disk::exists(disk::CostModel);
  const std::filesystem::file_time_type t = present ? std::filesystem::last_write_time(disk::path(disk::CostModel)) : std::filesystem::file_time_type{};
  if (d.gen > 0 && present == d.present && t == d.at)
    return;
  std::optional<Model> m = present ? load() : std::nullopt;
  d.cur = m ? std::make_shared<const Model>(std::move(*m)) : nullptr;
  d.present = present && disk::exists(disk::CostModel), d.at = d.present ? t : std::filesystem::file_time_type{}, ++d.gen; // 读不回已删 = 无件
}
} // namespace

std::shared_ptr<const Model> cur() {
  Disk &d = disk_state();
  std::lock_guard<std::mutex> lock(d.mu);
  refresh(d);
  return d.cur;
}

uint64_t cur_gen() {
  Disk &d = disk_state();
  std::lock_guard<std::mutex> lock(d.mu);
  refresh(d);
  return d.gen;
}

} // namespace alpha::cost
