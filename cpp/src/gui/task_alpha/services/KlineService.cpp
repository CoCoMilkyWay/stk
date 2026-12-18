// KlineService — 见头文件
#include "gui/task_alpha/services/KlineService.hpp"

#include "features/MetaFlag.hpp" // fmeta::data_valid
#include "features/Storage/FeatureRead.hpp"
#include "misc/profiler.hpp"

#include <cassert>

namespace GUI::Alpha {

struct KlineService::Impl {
  std::optional<FeatureRead> reader; // 作用域 (目录 + 池轴) 变了重建
  std::string dir;
  uint64_t hash = 0;
  size_t A = 0, level = 0;
  FeatureRead::DayColumns cols, day; // 因子层 KlineCol 各列 / L_1day 前收
  std::vector<size_t> idx;
  // 逐日推进的状态 (每代从头)
  std::vector<double> ref; // [A] 参考价 (下一根收益的分母; 0 = 尚无)
  std::vector<float> pre;  // [A] 前一交易日 L_1day 的 pre_close (= 今日前收; 非正 / NaN = 无)
  double adj = 1.0, level_px = 1.0;

  void ensure(const reader::ReadScope &sc, size_t lvl) {
    const FeatureLib &lib = sc.lib();
    if (reader && dir == lib.dir && hash == lib.axis.hash && A == lib.axis.size() && level == lvl) {
      reader->revive(); // 新请求 = Inspect 刚读过库 (库已落地), 判废解除
      return;
    }
    dir = lib.dir, hash = lib.axis.hash, A = lib.axis.size(), level = lvl;
    reader.emplace(lib);
    cols.preallocate(A, level, kKlCols);
    day.preallocate(A, L_1day, 1);
  }
};

KlineService::KlineService() { Start(); }
KlineService::~KlineService() { Stop(); }

void KlineService::Request(KlineRequest req) {
  assert(req.sub >= 0 && static_cast<size_t>(req.sub) < req.scope.axis.size() && !req.dates.empty());
  const std::vector<uint32_t> &to = req.scope.to[req.scope.main];
  assert((to.empty() || to[static_cast<size_t>(req.sub)] != kAbsent) && "A 轴资产须在主池轴上");
  Service::Request(std::move(req));
}

bool KlineService::run(KlineRequest &req) {
  reset(std::move(req));
  s_.begin(Phase::Running, cur_.dates.size());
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
  TraceN("KlineBegin");
  // 此刻 GUI 请求代 == req.gen ≠ 发布代 → GUI 不读前缀, 数组可整体重建
  if (!impl_)
    impl_ = std::make_unique<Impl>();
  Impl &m = *impl_;
  m.ensure(req.scope, req.level);
  m.ref.assign(m.A, 0.0);
  m.pre.assign(m.A, 0.f);
  m.adj = m.level_px = 1.0;
  cur_ = std::move(req);
  s_.store(cur_.gen, 0, 0); // 先零计数再换代
  const size_t days = cur_.dates.size(), cap = days * level_valid_rows(cur_.level);
  for (std::vector<double> *v : {&s_.x, &s_.open, &s_.high, &s_.low, &s_.close, &s_.index}) {
    v->clear();
    v->reserve(cap); // 满容量: 之后只 push_back, data() 恒稳定
  }
  s_.adj.clear();
  s_.adj.reserve(days);
}

bool KlineService::step(size_t d) {
  TraceN("KlineDay");
  assert(d < cur_.dates.size());
  Impl &m = *impl_;
  FeatureRead &reader = *m.reader;
  m.idx.assign(std::begin(cur_.col), std::end(cur_.col));
  reader.load_day_columns(cur_.dates[d], m.idx, m.cols);
  m.idx.assign(1, cur_.pre);
  reader.load_day_columns(cur_.dates[d], m.idx, m.day);
  if (reader.stale())
    return false;
  const std::vector<uint32_t> &to = cur_.scope.to[cur_.scope.main];
  const size_t A = m.A, s = to.empty() ? static_cast<size_t>(cur_.sub) : to[static_cast<size_t>(cur_.sub)], VR = level_valid_rows(cur_.level);
  assert(s < A);
  // 日首: 参考价换成前收 (无前收 → 沿用前日末价); 选中资产的复权乘子先按换前的参考价 (前日末根原价) 推进
  if (m.pre[s] > 0.f && m.ref[s] > 0.0)
    m.adj *= m.ref[s] / static_cast<double>(m.pre[s]);
  for (size_t a = 0; a < A; ++a)
    if (m.pre[a] > 0.f)
      m.ref[a] = static_cast<double>(m.pre[a]);
  const feature_storage_t *ts = m.cols.col(kKlTs), *cs = m.cols.col(kKlCs), *cl = m.cols.col(kKlClose);
  for (size_t t = 0; t < VR; ++t) { // 池等权逐行指数
    double sum = 0.0;
    int n = 0;
    for (size_t a = 0, o = t * A; a < A; ++a, ++o) {
      if (!fmeta::data_valid(static_cast<float>(ts[o])))
        continue;
      const double px = static_cast<double>(cl[o]);
      assert(px > 0.0 && "有成交行的 close 须为正");
      if (m.ref[a] > 0.0 && fmeta::data_valid(static_cast<float>(cs[o])))
        sum += px / m.ref[a] - 1.0, ++n;
      m.ref[a] = px;
    }
    m.level_px *= 1.0 + (n ? sum / n : 0.0);
    s_.index.push_back(m.level_px);
  }
  const double x0 = static_cast<double>(d * VR);
  const FeatureRead::DayColumns &c = m.cols;
  for (size_t t = 0; t < VR; ++t) { // 选中资产的蜡烛 (后复权)
    if (!fmeta::data_valid(static_cast<float>(c.get(t, kKlTs, s))))
      continue;
    s_.x.push_back(x0 + static_cast<double>(t));
    s_.open.push_back(static_cast<double>(c.get(t, kKlOpen, s)) * m.adj);
    s_.high.push_back(static_cast<double>(c.get(t, kKlHigh, s)) * m.adj);
    s_.low.push_back(static_cast<double>(c.get(t, kKlLow, s)) * m.adj);
    s_.close.push_back(static_cast<double>(c.get(t, kKlClose, s)) * m.adj);
  }
  s_.adj.push_back(m.adj);
  for (size_t a = 0; a < A; ++a)
    m.pre[a] = static_cast<float>(m.day.get(0, 0, a));
  // 发布: pub word (release) — GUI acquire 读 pub 即见全量
  s_.store(cur_.gen, d + 1, s_.x.size());
  return true;
}

} // namespace GUI::Alpha
