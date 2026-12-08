#include "cost/Model.hpp"
#include "disk/Disk.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "features/TimeIndex.hpp" // OPEN_BIN_MINUTES / MORNING_SECONDS / Clock_to_L_sec

#include "nlohmann/json.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <map>
#include <mutex>

namespace cost {

namespace {

// impact 只算到末段所在档为止 (累计最大只依赖前缀)
constexpr int kAmtTop = kAmtGrid[kAmtCount - 1] + 1;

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
  const double px = in[kPx], tod = in[kTod];
  const bool na = !std::isfinite(in[kHl1m]), pm = tod >= kTodNoon;
  x[kLp] = std::log(px);
  x[kLhl1m] = std::log((na ? 0.0 : in[kHl1m]) * px / kTick + 0.5); // 跳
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
  for (int s = 0; s < kSides; ++s)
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
  return row_c(*this, z, in, kAmts);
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
  const Curve cv = row_c(*this, d.z, in, kAmtTop);
  Impact o;
  for (int a = 0; a < kAmtCount; ++a)
    for (int s = 0; s < kSides; ++s)
      o[a][s] = cv.c[s][kAmtGrid[a]];
  return o;
}

double Curve::at(Side s, double amount) const {
  const double w = amount / 1e4;
  if (w <= kWan[0])
    return c[s][0];
  for (int k = 1; k < kAmts; ++k)
    if (w <= kWan[k]) {
      const double t = std::log(w / kWan[k - 1]) / std::log(static_cast<double>(kWan[k]) / kWan[k - 1]);
      return c[s][k - 1] + t * (c[s][k] - c[s][k - 1]);
    }
  return c[s][kAmts - 1];
}

double hist_edge(const double (&q)[kNQ], int i, int b) {
  const double lo = q[0], hi = q[kNQ - 1], u = static_cast<double>(b) / kHistBins;
  return kInputDefs[i].log && lo > 0 ? lo * std::pow(hi / lo, u) : lo + (hi - lo) * u;
}

std::vector<std::size_t> bar_cols(std::size_t lvl, std::span<const char *const> names) {
  const LevelInfo &li = level_info(TierId::Bar, lvl);
  std::vector<std::size_t> o;
  for (const char *n : names) {
    std::size_t i = 0;
    while (i < li.field_count && std::strcmp(li.fields[i].code, n) != 0)
      ++i;
    assert(i < li.field_count && "Bar 档缺成本模型的列 (库须按当前字段表重算)");
    o.push_back(i);
  }
  return o;
}

namespace {
bool pos(double v) { return std::isfinite(v) && v > 0; }
} // namespace

double tod_of(std::size_t sec) {
  constexpr std::size_t kOpen = OPEN_BIN_MINUTES * 60; // 09:30
  static_assert(MORNING_SECONDS - kOpen == static_cast<std::size_t>(kTodNoon) * 60 && Clock_to_L_sec(14, 56, 59) + 1 - kOpen == static_cast<std::size_t>(kTodEnd) * 60,
                "日内时刻: 13:00 / 14:57 的连续竞价分钟");
  return std::clamp((static_cast<double>(sec) - static_cast<double>(kOpen)) / 60.0, 0.0, kTodEnd);
}

bool day_of(const float (&c)[kDayN], double mret, Inputs &in, double &pre) {
  const double amt1 = std::expm1(static_cast<double>(c[0])), adv = std::expm1(static_cast<double>(c[1])), hl = c[2], mcap = static_cast<double>(c[3]) * c[4] * 1e8;
  pre = c[3];
  if (!pos(adv) || !pos(hl) || !pos(amt1) || !pos(pre) || !pos(mcap) || !std::isfinite(mret))
    return false;
  in[kAdv] = adv, in[kHl] = hl, in[kAmt1] = amt1 / adv, in[kMret1] = mret, in[kMcap] = mcap;
  return true;
}

bool row_of(const float (&c)[kRowN], double pre, std::size_t sec, Inputs &in) {
  const double px = c[0], hl1m = c[1];
  if (!pos(px))
    return false;
  in[kPx] = px, in[kHl1m] = hl1m > 0 ? hl1m : NAN, in[kRday] = std::log(px / pre) * 100.0, in[kTod] = tod_of(sec);
  return true;
}

std::vector<double> market(std::span<const misc::Ymd> dates) {
  static constexpr const char *kCols[] = {"close_adj_day", "ts_valid"};
  static std::mutex mu;
  static std::map<misc::Ymd, double> memo;
  std::lock_guard<std::mutex> lock(mu);
  std::vector<double> out(dates.size(), NAN);
  std::optional<FeatureLib> lib;
  std::optional<FeatureRead> rd;
  std::vector<std::size_t> f;
  FeatureRead::DayColumns c[2];
  std::vector<double> r;
  for (std::size_t i = 0; i < dates.size(); ++i) {
    const misc::Ymd d = dates[i];
    if (const auto it = memo.find(d); it != memo.end()) {
      out[i] = it->second;
      continue;
    }
    if (!lib) {
      lib = load_lib(kAllBar);
      if (lib->ready()) {
        rd.emplace(*lib);
        f = bar_cols(L_1day, kCols);
        for (FeatureRead::DayColumns &x : c)
          x.preallocate(lib->axis.size(), L_1day, f.size());
      }
    }
    const auto it = std::lower_bound(lib->dates.begin(), lib->dates.end(), d);
    if (rd && it - lib->dates.begin() >= 2 && rd->has_date(it[-1]) && rd->has_date(it[-2])) {
      for (int k = 0; k < 2; ++k)
        rd->load_day_columns(it[-1 - k], f, c[k]);
      r.clear();
      for (std::size_t a = 0; a < lib->axis.size(); ++a) {
        const double c1 = c[0].get(0, 0, a), v1 = c[0].get(0, 1, a), c2 = c[1].get(0, 0, a), v2 = c[1].get(0, 1, a);
        if (v1 > 0.5 && v2 > 0.5 && c1 > 0 && c2 > 0)
          r.push_back(std::log(c1 / c2));
      }
      if (!r.empty()) {
        std::nth_element(r.begin(), r.begin() + static_cast<std::ptrdiff_t>(r.size() / 2), r.end());
        out[i] = r[r.size() / 2] * 100.0;
      }
    }
    memo[d] = out[i];
  }
  return out;
}

namespace {

using nlohmann::json;

template <class T, size_t N>
json arr(const T (&a)[N]) {
  return json(std::vector<T>(a, a + N));
}
// 形状已核过 → 定长数组的长度必合
template <class T, size_t N>
void take(const json &j, T (&a)[N]) {
  assert(j.is_array() && j.size() == N && "model.json 数组长与当前形状不符");
  for (size_t i = 0; i < N; ++i)
    a[i] = j[i].get<T>();
}
// 多维定长数组 ⇄ 平铺 (NaN ⇄ null)
template <class A>
json flat(const A &a) {
  const double *p = reinterpret_cast<const double *>(&a);
  return json(std::vector<double>(p, p + sizeof(A) / sizeof(double)));
}
template <class A>
void take_flat(const json &j, A &a) {
  double *p = reinterpret_cast<double *>(&a);
  assert(j.is_array() && j.size() == sizeof(A) / sizeof(double) && "model.json 数组长与当前形状不符");
  for (size_t i = 0; i < j.size(); ++i)
    p[i] = j[i].is_null() ? NAN : j[i].get<double>();
}
// 形状 (金额网格 + 暴露表 + 分布格数 + 分位表 + 实测关系的字段): 落盘写入, 读回逐键比对
json shape() {
  json wan = json::array(), names = json::array();
  for (const int w : kWan)
    wan.push_back(w);
  for (const char *n : kExpoNames)
    names.push_back(n);
  return {{"wan", wan}, {"expos", names}, {"bins", kHistBins}, {"qs", arr(kQs)}, {"rel_fields", json::array({"act", "fit"})}};
}

} // namespace

void save(const Model &m) {
  json coef = json::array(), inputs = json::object(), mean = json::object(), hist = json::object();
  for (const auto &c : m.coef)
    coef.push_back(arr(c));
  json rel = json::object();
  for (int i = 0; i < kInputs; ++i) {
    inputs[kInputDefs[i].name] = arr(m.q[i]), mean[kInputDefs[i].name] = m.mean[i], hist[kInputDefs[i].name] = arr(m.hist[i]);
    rel[kInputDefs[i].name] = {{"act", flat(m.rel[i].act)}, {"fit", flat(m.rel[i].fit)}};
  }
  json j = shape();
  j["lo"] = arr(m.lo);
  j["hi"] = arr(m.hi);
  j["lp_center"] = m.lp_center;
  j["coef"] = coef;
  j["inputs"] = inputs;
  j["mean"] = mean;
  j["hist"] = hist;
  j["rel"] = rel;
  j["amt"] = {{"act", flat(m.amt_act)}, {"fit", flat(m.amt_fit)}, {"q", flat(m.amt_q)}, {"fq", flat(m.amt_fq)}};
  j["sample"] = {{"days", m.sample.days}, {"first", m.sample.first}, {"last", m.sample.last}, {"rows", m.sample.rows}};
  j["test"] = {{"year", m.test.year}, {"rows", m.test.rows}, {"r2", m.test.r2}, {"mae", m.test.mae}, {"mae_fixed", m.test.mae_fixed}};
  disk::write(disk::CostModel, {}, j.dump(1) + "\n");
}

std::optional<Model> load() {
  if (!disk::exists(disk::CostModel))
    return std::nullopt;
  const json j = json::parse(disk::read(disk::CostModel));
  for (const auto &[k, v] : shape().items())
    if (!j.contains(k) || j.at(k) != v)
      return std::nullopt;
  Model m;
  take(j.at("lo"), m.lo), take(j.at("hi"), m.hi);
  assert(j.at("coef").size() == kForms);
  for (int f = 0; f < kForms; ++f)
    take(j.at("coef").at(f), m.coef[f]);
  for (int i = 0; i < kInputs; ++i) {
    take(j.at("inputs").at(kInputDefs[i].name), m.q[i]), take(j.at("hist").at(kInputDefs[i].name), m.hist[i]);
    m.mean[i] = j.at("mean").at(kInputDefs[i].name).get<double>();
  }
  for (int i = 0; i < kInputs; ++i) {
    const json &r = j.at("rel").at(kInputDefs[i].name);
    take_flat(r.at("act"), m.rel[i].act), take_flat(r.at("fit"), m.rel[i].fit);
  }
  take_flat(j.at("amt").at("act"), m.amt_act), take_flat(j.at("amt").at("fit"), m.amt_fit), take_flat(j.at("amt").at("q"), m.amt_q), take_flat(j.at("amt").at("fq"), m.amt_fq);
  m.lp_center = j.at("lp_center").get<double>();
  const json &sm = j.at("sample"), &t = j.at("test");
  m.sample.days = sm.at("days").get<int>(), m.sample.first = sm.at("first").get<misc::Ymd>(), m.sample.last = sm.at("last").get<misc::Ymd>(), m.sample.rows = sm.at("rows").get<std::size_t>();
  m.test.year = t.at("year").get<int>(), m.test.rows = t.at("rows").get<std::size_t>();
  m.test.r2 = t.at("r2").get<double>(), m.test.mae = t.at("mae").get<double>(), m.test.mae_fixed = t.at("mae_fixed").get<double>();
  return m;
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
  d.present = present, d.at = t, ++d.gen;
}
} // namespace

std::shared_ptr<const Model> current() {
  Disk &d = disk_state();
  std::lock_guard<std::mutex> lock(d.mu);
  refresh(d);
  return d.cur;
}

uint64_t current_gen() {
  Disk &d = disk_state();
  std::lock_guard<std::mutex> lock(d.mu);
  refresh(d);
  return d.gen;
}

} // namespace cost
