#include "cost/Model.hpp"
#include "disk/Disk.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "features/Storage/FeatureRead.hpp"

#include "nlohmann/json.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <map>
#include <mutex>

namespace cost {

Expos raw(const Inputs &in) {
  Expos x{};
  const double px = in[kPx];
  const bool na = !std::isfinite(in[kHl1m]);
  x[kConst] = 1.0;
  x[kLp] = std::log(px);
  x[kLadv] = std::log(in[kAdv] / 1e8);
  x[kLhl] = std::log(in[kHl]);
  x[kLamt1] = std::log(in[kAmt1]);
  x[kLhl1m] = std::log((na ? 0.0 : in[kHl1m]) * px / kTick + 0.5); // 跳
  x[kHlNa] = na ? 1.0 : 0.0;
  x[kRdayX] = in[kRday];
  x[kAbsRday] = std::abs(in[kRday]);
  x[kMret1X] = in[kMret1];
  return x;
}

Expos Model::x(const Inputs &in) const {
  Expos x = raw(in);
  for (int j = 0; j < kExpos; ++j)
    if (kWinsor[j])
      x[j] = std::clamp(x[j], lo[j], hi[j]);
  x[kLp2] = (x[kLp] - lp_center) * (x[kLp] - lp_center);
  return x;
}

Cost Model::predict(const Inputs &in) const {
  const Expos x = this->x(in);
  const auto dot = [&](const double *b) {
    double s = 0;
    for (int j = 0; j < kExpos; ++j)
      s += b[j] * x[j];
    return std::exp(std::clamp(s, -50.0, 30.0));
  };
  Cost c;
  c.h = std::min(kTick / (2.0 * in[kPx]) * (1.0 + dot(spread)), kCap);
  for (int s = 0; s < kSides; ++s)
    for (int k = 0; k < kAmts; ++k)
      c.c[s][k] = std::max(k ? c.c[s][k - 1] : 0.0, c.h + std::min(dot(walk[s][k]), kCap));
  return c;
}

double hist_edge(const double (&q)[kNQ], int i, int b) {
  const double lo = q[0], hi = q[kNQ - 1], u = static_cast<double>(b) / kHistBins;
  return kInputDefs[i].log && lo > 0 ? lo * std::pow(hi / lo, u) : lo + (hi - lo) * u;
}

double cost_at(const Cost &c, Side s, double amount) {
  const double w = amount / 1e4;
  if (w <= kWan[0])
    return c.c[s][0];
  for (int k = 1; k < kAmts; ++k)
    if (w <= kWan[k]) {
      const double t = std::log(w / kWan[k - 1]) / std::log(static_cast<double>(kWan[k]) / kWan[k - 1]);
      return c.c[s][k - 1] + t * (c.c[s][k] - c.c[s][k - 1]);
    }
  return c.c[s][kAmts - 1];
}

std::optional<Inputs> inputs_of(const float (&min)[std::size(kMinCols)], const float (&day)[std::size(kDayCols)], double mret) {
  const double px = min[0], hl1m = min[1], amt1 = std::expm1(static_cast<double>(day[0])), adv = std::expm1(static_cast<double>(day[1])), hl = day[2], pre = day[3];
  const auto pos = [](double v) { return std::isfinite(v) && v > 0; };
  if (!pos(px) || !pos(adv) || !pos(hl) || !pos(amt1) || !pos(pre) || !std::isfinite(mret))
    return std::nullopt;
  Inputs in;
  in[kPx] = px, in[kAdv] = adv, in[kHl] = hl, in[kAmt1] = amt1 / adv, in[kHl1m] = hl1m > 0 ? hl1m : NAN;
  in[kRday] = std::log(px / pre) * 100.0, in[kMret1] = mret;
  return in;
}

double market_ret(const float *c1, const float *v1, const float *c2, const float *v2, std::size_t A) {
  std::vector<double> r;
  r.reserve(A);
  for (std::size_t a = 0; a < A; ++a)
    if (v1[a] > 0.5f && v2[a] > 0.5f && c1[a] > 0 && c2[a] > 0)
      r.push_back(std::log(static_cast<double>(c1[a]) / c2[a]));
  if (r.empty())
    return NAN;
  std::nth_element(r.begin(), r.begin() + static_cast<std::ptrdiff_t>(r.size() / 2), r.end());
  return r[r.size() / 2] * 100.0;
}

namespace {

using nlohmann::json;
constexpr const char *kSideName[kSides] = {"buy", "sell"};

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

} // namespace

void save(const Model &m) {
  json names = json::array(), wan = json::array(), inputs = json::object(), walk = json::object();
  for (const char *n : kExpoNames)
    names.push_back(n);
  for (const int w : kWan)
    wan.push_back(w);
  json hist = json::object();
  for (int i = 0; i < kInputs; ++i)
    inputs[kInputDefs[i].name] = arr(m.q[i]), hist[kInputDefs[i].name] = arr(m.hist[i]);
  for (int s = 0; s < kSides; ++s) {
    json side = json::array();
    for (int k = 0; k < kAmts; ++k)
      side.push_back(arr(m.walk[s][k]));
    walk[kSideName[s]] = std::move(side);
  }
  const json j = {
      {"wan", wan},
      {"expos", names},
      {"lo", arr(m.lo)},
      {"hi", arr(m.hi)},
      {"lp_center", m.lp_center},
      {"spread", arr(m.spread)},
      {"walk", walk},
      {"inputs", inputs},
      {"hist", hist},
      {"sample", {{"days", m.days}, {"first", m.first}, {"last", m.last}, {"rows", m.rows}}},
      {"test", {{"year", m.test_year}, {"rows", m.test_rows}, {"r2", m.r2}, {"mae", m.mae}, {"mae_fixed", m.mae_fixed}}},
  };
  disk::write(disk::CostModel, {}, j.dump(1) + "\n");
}

std::optional<Model> load() {
  if (!disk::exists(disk::CostModel))
    return std::nullopt;
  const json j = json::parse(disk::read(disk::CostModel));
  json wan = json::array(), names = json::array();
  for (const int w : kWan)
    wan.push_back(w);
  for (const char *n : kExpoNames)
    names.push_back(n);
  if (j.at("wan") != wan || j.at("expos") != names)
    return std::nullopt;
  Model m;
  bool ok = take(j.at("lo"), m.lo) && take(j.at("hi"), m.hi) && take(j.at("spread"), m.spread);
  for (int s = 0; s < kSides && ok; ++s)
    for (int k = 0; k < kAmts && ok; ++k)
      ok = take(j.at("walk").at(kSideName[s]).at(k), m.walk[s][k]);
  for (int i = 0; i < kInputs && ok; ++i)
    ok = j.at("inputs").contains(kInputDefs[i].name) && take(j.at("inputs").at(kInputDefs[i].name), m.q[i]) && j.contains("hist") &&
         j.at("hist").contains(kInputDefs[i].name) && take(j.at("hist").at(kInputDefs[i].name), m.hist[i]);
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

double market_on(misc::Ymd d) {
  static std::mutex mu;
  static std::map<misc::Ymd, double> memo;
  std::lock_guard<std::mutex> lock(mu);
  if (const auto it = memo.find(d); it != memo.end())
    return it->second;
  const FeatureLib lib = load_lib(kAllBar);
  double r = NAN;
  const auto it = std::lower_bound(lib.dates.begin(), lib.dates.end(), d);
  if (lib.ready() && it - lib.dates.begin() >= 2 && FeatureRead::has_date(kAllBar, it[-1]) && FeatureRead::has_date(kAllBar, it[-2])) {
    const LevelInfo &li = level_info(TierId::Bar, L_1day);
    std::vector<size_t> f;
    for (const char *n : kMarketCols) {
      size_t i = 0;
      while (i < li.field_count && std::strcmp(li.fields[i].code, n) != 0)
        ++i;
      assert(i < li.field_count && "all.bar 缺全市场列");
      f.push_back(i);
    }
    const FeatureRead rd(lib);
    const size_t A = lib.axis.size();
    FeatureRead::DayColumns c[2];
    std::vector<float> v[4];
    for (int k = 0; k < 2; ++k) {
      c[k].preallocate(A, L_1day, f.size());
      rd.load_day_columns(it[-1 - k], f, c[k]);
      v[2 * k].resize(A), v[2 * k + 1].resize(A);
      for (size_t a = 0; a < A; ++a)
        v[2 * k][a] = static_cast<float>(c[k].get(0, 0, a)), v[2 * k + 1][a] = static_cast<float>(c[k].get(0, 1, a));
    }
    r = market_ret(v[0].data(), v[1].data(), v[2].data(), v[3].data(), A);
  }
  return memo[d] = r;
}

} // namespace cost
