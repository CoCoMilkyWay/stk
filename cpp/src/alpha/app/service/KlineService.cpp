#include "alpha/app/service/KlineService.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "features/engine/store/read/Plan.hpp"

#include "features/engine/schema/MetaCol.hpp" // metacol::data_valid
#include "features/engine/store/read/Reader.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/rule/Bench.hpp"

#include <cassert>
#include <utility>
#include <vector>

namespace alpha::app {

namespace {
constexpr size_t kCs = features::kKCols; // 直读列集 = 本层 K 线列 (KCol 序) + cs_valid
} // namespace

struct KlineService::Impl {
  std::optional<features::store::Reader> reader; // 作用域 (目录 + 池轴) 变了重建
  std::string dir;
  uint64_t hash = 0;
  size_t A = 0, level = 0;
  features::store::Reader::DayColumns cols, day; // 直读: 因子层 K 线列 + cs_valid / L_1day 前收
  // 逐日推进的状态 (每代从头)
  std::vector<rule::RefPrice> ref; // [A] 参考价链 (lib/rule/Bench.hpp)
  std::vector<float> pre;          // [A] 前一交易日 L_1day 的 pre_close (= 今日前收; 非正 / NaN = 无)
  double adj = 1.0, level_price = 1.0;

  void ensure(const features::store::ReadScope &sc, size_t lvl) {
    const features::store::Lib &lib = sc.lib();
    if (reader && dir == lib.dir && hash == lib.axis.hash && A == lib.axis.size() && level == lvl) {
      reader->revive(); // 新请求 = Inspect 刚读过库 (库已落地), 判废解除
      return;
    }
    dir = lib.dir, hash = lib.axis.hash, A = lib.axis.size(), level = lvl;
    reader.emplace(lib);
  }
};

KlineService::KlineService() { start(); }
KlineService::~KlineService() { stop(); }

void KlineService::request(KlineRequest req) {
  assert(req.sub >= 0 && static_cast<size_t>(req.sub) < req.scope.axis.size() && !req.dates.empty());
  const std::vector<uint32_t> &to = req.scope.to[req.scope.main];
  assert((to.empty() || to[static_cast<size_t>(req.sub)] != features::store::kAbsent) && "A 轴资产须在主池轴上");
  Service::request(std::move(req));
}

bool KlineService::run(KlineRequest &req) {
  reset(std::move(req));
  s_.begin(base::Phase::Running, cur_.dates.size());
  for (size_t d = 0; d < cur_.dates.size(); ++d) {
    if (cancel_.load(std::memory_order_relaxed))
      return false; // 一天一步: 新请求在天与天之间打断
    if (!step(d))
      return false; // 库判废: 停流 (Inspect 重算后新代重来)
    s_.publish(1);
  }
  return true;
}

void KlineService::reset(KlineRequest &&req) {
  TRACE_N("KlineBegin");
  // 此刻 GUI 请求代 == req.gen ≠ 发布代 → GUI 不读前缀, 数组可整体重建
  if (!impl_)
    impl_ = std::make_unique<Impl>();
  Impl &m = *impl_;
  m.ensure(req.scope, req.level);
  std::vector<size_t> cols = features::kline_cols(req.level);
  cols.push_back(features::level_col(features::TierId::Bar, req.level, "cs_valid"));
  m.cols.bind(m.A, req.level, std::move(cols));
  m.day.bind(m.A, features::L_1day, {features::level_col(features::TierId::Bar, features::L_1day, "pre_close", features::ts::TfId::None)});
  m.ref.assign(m.A, rule::RefPrice{});
  m.pre.assign(m.A, 0.f);
  m.adj = m.level_price = 1.0;
  cur_ = std::move(req);
  s_.store(cur_.gen, 0, 0); // 先零计数再换代
  const size_t days = cur_.dates.size(), cap = days * features::level_valid_rows(cur_.level);
  for (std::vector<double> *v : {&s_.x, &s_.open, &s_.high, &s_.low, &s_.close, &s_.index}) {
    v->clear();
    v->reserve(cap); // 满容量: 之后只 push_back, data() 恒稳定
  }
  s_.adj.clear();
  s_.adj.reserve(days);
}

bool KlineService::step(size_t d) {
  TRACE_N("KlineDay");
  assert(d < cur_.dates.size());
  Impl &m = *impl_;
  features::store::Reader &reader = *m.reader;
  reader.read(cur_.dates[d], m.cols);
  reader.read(cur_.dates[d], m.day);
  if (reader.stale())
    return false;
  const std::vector<uint32_t> &to = cur_.scope.to[cur_.scope.main];
  const size_t A = m.A, s = to.empty() ? static_cast<size_t>(cur_.sub) : to[static_cast<size_t>(cur_.sub)], VR = features::level_valid_rows(cur_.level);
  assert(s < A);
  // 日首: 参考价链换成前收; 选中资产的复权乘子乘上其日首一步 (换前的参考价 = 前日末根原价 / 前收)
  for (size_t a = 0; a < A; ++a)
    if (const double k = m.ref[a].day(static_cast<double>(m.pre[a])); a == s)
      m.adj *= k;
  const features::FeatureFloat *ts = m.cols.col(features::kKTs), *cs = m.cols.col(kCs), *cl = m.cols.col(features::kKClose);
  for (size_t t = 0; t < VR; ++t) { // 池等权逐行指数 (lib/rule/Bench.hpp)
    rule::BenchStep st;
    for (size_t a = 0, o = t * A; a < A; ++a, ++o) {
      if (!features::metacol::data_valid(static_cast<float>(ts[o])))
        continue;
      const double price = static_cast<double>(cl[o]);
      assert(price > 0.0 && "有成交行的 close 须为正");
      if (const double b = m.ref[a].take(price); features::metacol::data_valid(static_cast<float>(cs[o])))
        st.add(price, b);
    }
    m.level_price *= 1.0 + st.ret();
    s_.index.push_back(m.level_price);
  }
  const double x0 = static_cast<double>(d * VR);
  const features::store::Reader::DayColumns &c = m.cols;
  for (size_t t = 0; t < VR; ++t) { // 选中资产的蜡烛 (后复权)
    if (!features::metacol::data_valid(c.at(t, features::kKTs, s)))
      continue;
    s_.x.push_back(x0 + static_cast<double>(t));
    s_.open.push_back(static_cast<double>(c.at(t, features::kKOpen, s)) * m.adj);
    s_.high.push_back(static_cast<double>(c.at(t, features::kKHigh, s)) * m.adj);
    s_.low.push_back(static_cast<double>(c.at(t, features::kKLow, s)) * m.adj);
    s_.close.push_back(static_cast<double>(c.at(t, features::kKClose, s)) * m.adj);
  }
  s_.adj.push_back(m.adj);
  for (size_t a = 0; a < A; ++a)
    m.pre[a] = m.day.at(0, 0, a);
  // 发布: pub word (release) — GUI acquire 读 pub 即见全量
  s_.store(cur_.gen, d + 1, s_.x.size());
  return true;
}

} // namespace alpha::app
