#include "cost/Model.hpp"
#include "disk/Disk.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "features/Storage/FeatureRead.hpp"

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

// 冲击金额段 AmtId 在网格上的档; impact 只算到末段所在档为止 (累计最大只依赖前缀)
constexpr auto kAmtGrid = [] {
  std::array<int, kAmtCount> g{};
  for (int a = 0; a < kAmtCount; ++a) {
    g[a] = -1;
    for (int k = 0; k < kAmts; ++k)
      g[a] = kWan[k] == kAmtWan[a] ? k : g[a];
  }
  return g;
}();
static_assert(std::ranges::none_of(kAmtGrid, [](int k) { return k < 0; }), "冲击金额段 LABEL_AMTS 须都在成本网格 kWan 上");
constexpr int kAmtTop = kAmtGrid[kAmtCount - 1] + 1;

// 暴露的两半 (缩尾 / 平方之前): 日半只读日输入 ⇄ 行半只读行输入; 各写本半
void raw_day(const Inputs &in, Expos &x) {
  x[kConst] = 1.0;
  x[kLadv] = std::log(in[kAdv] / 1e8);
  x[kLhl] = std::log(in[kHl]);
  x[kLamt1] = std::log(in[kAmt1]);
  x[kMret1X] = in[kMret1];
}
void raw_row(const Inputs &in, Expos &x) {
  const double px = in[kPx];
  const bool na = !std::isfinite(in[kHl1m]);
  x[kLp] = std::log(px);
  x[kLhl1m] = std::log((na ? 0.0 : in[kHl1m]) * px / kTick + 0.5); // 跳
  x[kHlNa] = na ? 1.0 : 0.0;
  x[kRdayX] = in[kRday];
  x[kAbsRday] = std::abs(in[kRday]);
  x[kLp2] = 0.0;
}
// 暴露 [j0, j1) 缩尾; 含行半则补 lp²
void clip(const Model &m, Expos &x, int j0, int j1) {
  for (int j = j0; j < j1; ++j)
    if (kWinsor[j])
      x[j] = std::clamp(x[j], m.lo[j], m.hi[j]);
  if (j1 == kExpos)
    x[kLp2] = (x[kLp] - m.lp_center) * (x[kLp] - m.lp_center);
}
double dot(const double (&b)[kExpos], const Expos &x, int j0, int j1) {
  double s = 0;
  for (int j = j0; j < j1; ++j)
    s += b[j] * x[j];
  return s;
}
// 日半: 日暴露 → 各式预测子的日半 z
void day_z(const Model &m, const Inputs &in, double (&z)[kForms]) {
  Expos x{};
  raw_day(in, x);
  clip(m, x, 0, kDayExpos);
  for (int f = 0; f < kForms; ++f)
    z[f] = dot(m.coef[f], x, 0, kDayExpos);
}
// 行半: z + 行暴露 → 曲线的前 n 档
Curve row_c(const Model &m, const double (&z)[kForms], const Inputs &in, int n) {
  Expos x{};
  raw_row(in, x);
  clip(m, x, kDayExpos, kExpos);
  const auto mu = [&](int f) { return std::exp(std::clamp(z[f] + dot(m.coef[f], x, kDayExpos, kExpos), -50.0, 30.0)); };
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
  clip(*this, x, 0, kExpos);
  return x;
}

Curve Model::curve(const Inputs &in) const {
  double z[kForms];
  day_z(*this, in, z);
  return row_c(*this, z, in, kAmts);
}

std::optional<Day> Model::day(const float (&cols)[kDayN], double mret) const {
  Day d;
  if (!day_of(cols, mret, d.in, d.pre))
    return std::nullopt;
  day_z(*this, d.in, d.z);
  return d;
}

std::optional<Impact> Model::impact(const Day &d, const float (&cols)[kMinN]) const {
  Inputs in = d.in;
  if (!min_of(cols, d.pre, in))
    return std::nullopt;
  const Curve c = row_c(*this, d.z, in, kAmtTop);
  Impact o;
  for (int a = 0; a < kAmtCount; ++a)
    for (int s = 0; s < kSides; ++s)
      o[a][s] = c.c[s][kAmtGrid[a]];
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

bool day_of(const float (&day)[kDayN], double mret, Inputs &in, double &pre) {
  const double amt1 = std::expm1(static_cast<double>(day[0])), adv = std::expm1(static_cast<double>(day[1])), hl = day[2];
  pre = day[3];
  if (!pos(adv) || !pos(hl) || !pos(amt1) || !pos(pre) || !std::isfinite(mret))
    return false;
  in[kAdv] = adv, in[kHl] = hl, in[kAmt1] = amt1 / adv, in[kMret1] = mret;
  return true;
}

bool min_of(const float (&min)[kMinN], double pre, Inputs &in) {
  const double px = min[0], hl1m = min[1];
  if (!pos(px))
    return false;
  in[kPx] = px, in[kHl1m] = hl1m > 0 ? hl1m : NAN, in[kRday] = std::log(px / pre) * 100.0;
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
template <class T, size_t N>
bool take(const json &j, T (&a)[N]) {
  if (!j.is_array() || j.size() != N)
    return false;
  for (size_t i = 0; i < N; ++i)
    a[i] = j[i].get<T>();
  return true;
}
// 形状 (金额网格 + 暴露表): 落盘写入, 读回比对
json shape() {
  json wan = json::array(), names = json::array();
  for (const int w : kWan)
    wan.push_back(w);
  for (const char *n : kExpoNames)
    names.push_back(n);
  return {{"wan", wan}, {"expos", names}};
}

} // namespace

void save(const Model &m) {
  json coef = json::array(), inputs = json::object(), hist = json::object();
  for (const auto &c : m.coef)
    coef.push_back(arr(c));
  for (int i = 0; i < kInputs; ++i)
    inputs[kInputDefs[i].name] = arr(m.q[i]), hist[kInputDefs[i].name] = arr(m.hist[i]);
  json j = shape();
  j["lo"] = arr(m.lo);
  j["hi"] = arr(m.hi);
  j["lp_center"] = m.lp_center;
  j["coef"] = coef;
  j["inputs"] = inputs;
  j["hist"] = hist;
  j["sample"] = {{"days", m.days}, {"first", m.first}, {"last", m.last}, {"rows", m.rows}};
  j["test"] = {{"year", m.test_year}, {"rows", m.test_rows}, {"r2", m.r2}, {"mae", m.mae}, {"mae_fixed", m.mae_fixed}};
  disk::write(disk::CostModel, {}, j.dump(1) + "\n");
}

std::optional<Model> load() {
  if (!disk::exists(disk::CostModel))
    return std::nullopt;
  const json j = json::parse(disk::read(disk::CostModel));
  const json sh = shape();
  if (j.at("wan") != sh.at("wan") || j.at("expos") != sh.at("expos") || j.at("coef").size() != kForms)
    return std::nullopt;
  Model m;
  bool ok = take(j.at("lo"), m.lo) && take(j.at("hi"), m.hi);
  for (int f = 0; f < kForms && ok; ++f)
    ok = take(j.at("coef").at(f), m.coef[f]);
  for (int i = 0; i < kInputs && ok; ++i)
    ok = j.at("inputs").contains(kInputDefs[i].name) && take(j.at("inputs").at(kInputDefs[i].name), m.q[i]) && j.at("hist").contains(kInputDefs[i].name) &&
         take(j.at("hist").at(kInputDefs[i].name), m.hist[i]);
  if (!ok)
    return std::nullopt;
  m.lp_center = j.at("lp_center").get<double>();
  const json &sm = j.at("sample"), &t = j.at("test");
  m.days = sm.at("days").get<int>(), m.first = sm.at("first").get<misc::Ymd>(), m.last = sm.at("last").get<misc::Ymd>();
  m.rows = sm.at("rows").get<std::size_t>();
  m.test_year = t.at("year").get<int>(), m.test_rows = t.at("rows").get<std::size_t>();
  m.r2 = t.at("r2").get<double>(), m.mae = t.at("mae").get<double>(), m.mae_fixed = t.at("mae_fixed").get<double>();
  return m;
}

std::shared_ptr<const Model> current() {
  static std::mutex mu;
  static std::shared_ptr<const Model> cur;
  static std::filesystem::file_time_type at{};
  std::lock_guard<std::mutex> lock(mu);
  if (!disk::exists(disk::CostModel))
    return cur = nullptr;
  const std::filesystem::file_time_type t = std::filesystem::last_write_time(disk::path(disk::CostModel));
  if (!cur || t != at) {
    std::optional<Model> m = load();
    cur = m ? std::make_shared<const Model>(std::move(*m)) : nullptr;
    at = t;
  }
  return cur;
}

} // namespace cost
