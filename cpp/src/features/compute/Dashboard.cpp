// ComputeDashboard —— 特征计算管线的采样线程 (拉取式, 发布到 ComputeBoard; 口径见 Dashboard.hpp)
#include "features/compute/Dashboard.hpp"
#include "features/compute/Layout.hpp" // ComputeStage (段序)
#include "features/compute/Stages.hpp"

#include "features/store/FeatureStore.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <thread>
#include <utility>
#include <vector>

namespace {

constexpr int kRefreshMs = 100;
constexpr size_t kWindow = 30;     // 滑窗 (tick 数, ~3s)
constexpr float kIdleBusy = 0.05f; // 忙碌低于它 = 基本全在干等

} // namespace

ComputeDashboard::ComputeDashboard(const StoreRing &store, const TsSchedule &sched, const ComputeStats &stats, const std::vector<base::Ymd> &dates, const char *unit,
                                   ComputeBoard &board)
    : store_(store), unit_(unit), sched_(sched), stats_(stats), dates_(dates), board_(board), start_time_(std::chrono::steady_clock::now()) {
  assert(!dates_.empty() && "日期轴为空, 不应启动采样");
  assert(stats_.ts.size() == sched_.frontier.size() && "stats 槽位数与 TS worker 数不符");

  const size_t num_cores = stats_.prefetch.size() + stats_.ts.size() + stats_.cs.size() + stats_.io.size(); // [预取..., ts..., 截面..., 落盘...]
  hist_work_.assign(num_cores * kWindow, 0);
  hist_idle_.assign(num_cores * kWindow, 0);
  hist_ms_.assign(kWindow, 0);

  refresh_thread_ = std::thread([this] {
    while (running_.load(std::memory_order_acquire)) {
      sample();
      std::this_thread::sleep_for(std::chrono::milliseconds(kRefreshMs));
    }
  });
}

ComputeDashboard::~ComputeDashboard() { stop(); }

void ComputeDashboard::stop() {
  if (!running_.exchange(false, std::memory_order_release))
    return;
  if (refresh_thread_.joinable())
    refresh_thread_.join();
  sample();
}

long long ComputeDashboard::elapsed_ms() const {
  return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start_time_).count();
}

void ComputeDashboard::sample() {
  const size_t total = dates_.size();
  const std::array<const std::vector<ComputeStats::Core> *, 4> groups = {&stats_.prefetch, &stats_.ts, &stats_.cs, &stats_.io};
  const long long now_ms = elapsed_ms();

  // ---- 采样 (原子读一轮快照; 各值间不要求一致, 展示用) ----
  const size_t pf_days = store_.query_pf_done();
  const size_t cs_days = store_.query_cs_done();
  const size_t io_days = store_.query_io_done();
  const size_t num_ts = sched_.frontier.size();
  std::vector<size_t> frontier(num_ts);
  for (size_t w = 0; w < num_ts; ++w)
    frontier[w] = sched_.frontier[w].load(std::memory_order_acquire);
  const size_t lead = *std::max_element(frontier.begin(), frontier.end());
  const size_t lag = *std::min_element(frontier.begin(), frontier.end());

  // ---- 滑窗轧差: work → 当前速率, idle_us → 忙碌占比 ----
  const size_t slot = tick_ % kWindow;
  const size_t oldest = tick_ < kWindow ? 0 : (tick_ + 1) % kWindow;
  const double win_s = tick_ == 0 ? 0.0 : static_cast<double>(now_ms - hist_ms_[oldest]) / 1000.0;
  PipeView v;
  size_t c = 0; // 全局核序
  for (size_t g = 0; g < groups.size(); ++g) {
    PipeView::Stage &st = v.stages[g];
    st.cores.resize(groups[g]->size());
    for (size_t k = 0; k < st.cores.size(); ++k, ++c) {
      const ComputeStats::Core &src = (*groups[g])[k];
      PipeView::Core &o = st.cores[k];
      o.work = src.work.load(std::memory_order_relaxed);
      const size_t idle = src.idle_us.load(std::memory_order_relaxed);
      if (win_s > 0.0) {
        o.rate = static_cast<double>(o.work - hist_work_[c * kWindow + oldest]) / win_s;
        const double idle_s = static_cast<double>(idle - hist_idle_[c * kWindow + oldest]) / 1e6;
        o.busy = static_cast<float>(std::clamp(1.0 - idle_s / win_s, 0.0, 1.0));
      }
      hist_work_[c * kWindow + slot] = o.work;
      hist_idle_[c * kWindow + slot] = idle;
      // 干完活线程已退出的核 idle 不再累计, busy 会假读成 1: 由各段完成天数另行判
      if (g == static_cast<size_t>(ComputeStage::TS))
        o.frontier = frontier[k];
      const size_t days = g == static_cast<size_t>(ComputeStage::Prefetch) ? pf_days : g == static_cast<size_t>(ComputeStage::TS) ? o.frontier
                                                                                   : g == static_cast<size_t>(ComputeStage::CS)   ? cs_days
                                                                                                                                  : io_days;
      o.done = days >= total;
      st.work += o.work;
      st.rate += o.rate;
    }
    // 段忙碌 = 段内未完成核的 均 / 峰
    size_t n = 0;
    for (const PipeView::Core &o : st.cores)
      if (!o.done) {
        st.mean += o.busy;
        st.peak = std::max(st.peak, o.busy);
        ++n;
      }
    if (n > 0)
      st.mean /= static_cast<float>(n);
  }
  hist_ms_[slot] = now_ms;
  ++tick_;

  const auto date_of = [&](size_t days) { return days > 0 ? dates_[std::min(days, total) - 1] : base::Ymd{0}; };
  v.stages[static_cast<size_t>(ComputeStage::Prefetch)].days = pf_days;
  v.stages[static_cast<size_t>(ComputeStage::Prefetch)].date = date_of(pf_days);
  v.stages[static_cast<size_t>(ComputeStage::TS)].days = lag;
  v.stages[static_cast<size_t>(ComputeStage::TS)].date = date_of(lead);
  v.stages[static_cast<size_t>(ComputeStage::CS)].days = cs_days;
  v.stages[static_cast<size_t>(ComputeStage::CS)].date = date_of(cs_days);
  v.stages[static_cast<size_t>(ComputeStage::IO)].days = io_days;
  v.stages[static_cast<size_t>(ComputeStage::IO)].date = date_of(io_days);

  v.unit = unit_;
  v.total = total;
  v.lead = lead;
  v.ring_used = lead > io_days ? lead - io_days : 0; // io_days 先于 frontier 采样
  v.ring_slots = store_.query_slots();
  v.elapsed = static_cast<double>(now_ms) / 1000.0;
  v.day_avg = io_days > 0 ? v.elapsed / static_cast<double>(io_days) : 0.0;

  if (first_io_ms_ < 0 && io_days > 0) {
    first_io_ms_ = now_ms;
    first_io_days_ = io_days;
  }
  if (first_io_ms_ >= 0 && io_days > first_io_days_ && io_days < total)
    v.eta = static_cast<double>(now_ms - first_io_ms_) / 1000.0 / static_cast<double>(io_days - first_io_days_) * static_cast<double>(total - io_days);

  if (tick_ > 1) {
    float best = -1.0f;
    for (size_t g = 0; g < v.stages.size(); ++g)
      if (v.stages[g].mean > best && std::ranges::any_of(v.stages[g].cores, [](const PipeView::Core &o) { return !o.done; })) {
        best = v.stages[g].mean;
        v.busiest = static_cast<int>(g);
      }
    if (best < kIdleBusy)
      v.busiest = -1;
  }
  board_.post(std::move(v));
}
