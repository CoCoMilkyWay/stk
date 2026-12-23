// SizeThresholds — 大小单分桶阈值: 固定金额 B 轴 + 本股前 N_DAYS 日分位 q 轴, 合并升序一次分桶
//   阈值 kNb = NFIX + NQ 个, 输出槽序固定 (前 NFIX 固定, 后 NQ 分位); 当日生效阈值合并升序, slot(k) 记升序第 k 个的输出槽.
//   每笔 bucket(a) = 满足 "a ≥ 阈值" 的个数 0..n(); "≥ 第 k 个阈值" ⇔ 桶 ≥ k+1, 消费方 flush 时按桶做后缀和 / 分派.
//   分位 (DailyQuantile): 当日一只 Kll (ln a), 归档 = 当日 NQ 个分位 (Kll::quantile) 入日环 (sketch 换新), 阈值 = 前 N_DAYS 日各日分位的均值;
//     首日无历史 → n() = NFIX, q 轴槽消费方归 0.
//   用法: add(a) 逐样本 (a > 0), flush_batch() 每分钟入 sketch, roll() 每日 reset. 使用方: TradeSize (单笔成交额), OrderQuad (委托申报额).
//   续算点 (snap): 当日先归档 (早于次日 roll 归档, 结果相同), 记录只有日环分位 —— sketch 不入快照.
//   SizeBins<Cells> = 两使用方的分钟累加同一件: 同一副阈值轴 thr + 本分钟的格 cells (形归使用方); 分钟末出完 clear, 跨天 roll, 续算点只有阈值.
#pragma once

#include "lib/math/distribution/Kll.hpp"

#include <cassert>
#include <cmath>
#include <cstddef>
#include <utility>
#include <vector>

namespace features::node {

// 两使用方同一副阈值轴 (列名的 4w / 20w / 100w · p50 … p98 与之逐一对应) + 分位回看日数
inline constexpr size_t kSizeFixCount = 3, kSizeProbCount = 6, kSizeDays = 5;
inline constexpr size_t kSizeCount = kSizeFixCount + kSizeProbCount;
#define SIZE_SLOTS(T, side) T(side, 4w) T(side, 20w) T(side, 100w) T(side, p50) T(side, p80) T(side, p84) T(side, p93) T(side, p95) T(side, p98)
inline constexpr float kSizeFix[kSizeFixCount] = {40000.0f, 200000.0f, 1000000.0f}; // 元, 升序
inline constexpr float kSizeProbs[kSizeProbCount] = {0.50f, 0.80f, 0.84f, 0.93f, 0.95f, 0.98f};

// 前 N_DAYS 日分位 (日更, 节点自持的短周期因果基准)
template <size_t NQ, size_t N_DAYS>
class DailyQuantile {
  static constexpr size_t kK = 128, kRes = 128; // u 网格 1/127, P98 落在网格内插

public:
  explicit DailyQuantile(const float (&probs)[NQ]) : cur_(kK, kRes) {
    for (size_t i = 0; i < NQ; ++i)
      probs_[i] = probs[i];
    buf_.reserve(1024);
  }

  inline void add(float x) { buf_.push_back(x); }
  inline void flush_batch() {
    cur_.add(buf_);
    buf_.clear();
  }

  // 跨日: 归档当日, 阈值 ← 历史各日分位均值 (新 → 老累加); 返回是否有可用阈值
  bool roll(float (&thr)[NQ]) {
    archive();
    if (n_days_ == 0)
      return false;
    float sum[NQ] = {};
    for (size_t i = 0; i < n_days_; ++i) {
      const float (&q)[NQ] = q_[(write_ + N_DAYS - 1 - i) % N_DAYS];
      for (size_t j = 0; j < NQ; ++j)
        sum[j] += q[j];
    }
    const float inv = 1.0f / static_cast<float>(n_days_);
    for (size_t j = 0; j < NQ; ++j)
      thr[j] = sum[j] * inv;
    return true;
  }

  template <class Ar>
  void snap(Ar &ar) {
    if constexpr (!Ar::kLoad)
      archive();
    assert(cur_.empty() && buf_.empty() && "续算点: 当日 sketch 须已归档");
    ar(q_);
    ar(write_);
    ar(n_days_);
  }

private:
  // 当日 sketch (含未入批样本) 折成分位入日环, sketch 换新; 空 sketch 不入
  void archive() {
    flush_batch();
    if (cur_.empty())
      return;
    for (size_t j = 0; j < NQ; ++j)
      q_[write_][j] = cur_.quantile(probs_[j]);
    cur_ = math::distribution::Kll(kK, kRes);
    write_ = (write_ + 1) % N_DAYS;
    if (n_days_ < N_DAYS)
      ++n_days_;
  }

  float probs_[NQ];
  math::distribution::Kll cur_;
  float q_[N_DAYS][NQ] = {}; // 日环: 各日 ln 分位 (q_[write_ − 1] = 最近一日)
  size_t write_ = 0, n_days_ = 0;
  std::vector<float> buf_;
};

template <size_t NFIX, size_t NQ, size_t N_DAYS>
class SizeThresholds {
public:
  static constexpr size_t kNb = NFIX + NQ;

  SizeThresholds(const float (&fix)[NFIX], const float (&probs)[NQ]) : dq_(probs) {
    for (size_t k = 0; k < NFIX; ++k)
      fix_[k] = fix[k];
    rebuild();
  }

  inline void add(float a) { dq_.add(std::log(a)); }
  inline void flush_batch() { dq_.flush_batch(); }

  // 跨日: 取前 N_DAYS 日分位阈值, 与固定阈值合并升序
  void roll() {
    float lq[NQ];
    has_q_ = dq_.roll(lq);
    if (has_q_)
      for (size_t j = 0; j < NQ; ++j)
        thr_q_[j] = std::exp(lq[j]);
    rebuild();
  }

  // 续算点: 只有分位日环; 生效阈值 / 槽序由次日 roll 重给
  template <class Ar>
  void snap(Ar &ar) { dq_.snap(ar); }

  inline size_t bucket(float a) const {
    size_t b = 0;
    while (b < n_ && a >= thr_[b])
      ++b;
    return b;
  }
  size_t n() const { return n_; }
  size_t slot(size_t k) const { return slot_[k]; }
  bool has_q() const { return has_q_; }

private:
  // 固定 + 分位 阈值合并升序 (插入排序, kNb 个), slot_ 记每个阈值的输出槽 (0..NFIX-1 固定, NFIX.. 分位)
  void rebuild() {
    n_ = NFIX + (has_q_ ? NQ : 0);
    for (size_t k = 0; k < n_; ++k)
      thr_[k] = k < NFIX ? fix_[k] : thr_q_[k - NFIX], slot_[k] = k;
    for (size_t k = 1; k < n_; ++k)
      for (size_t m = k; m > 0 && thr_[m] < thr_[m - 1]; --m)
        std::swap(thr_[m], thr_[m - 1]), std::swap(slot_[m], slot_[m - 1]);
  }

  DailyQuantile<NQ, N_DAYS> dq_;
  float fix_[NFIX] = {}; // 元, 升序
  float thr_q_[NQ] = {}; // 元, 升序 (分位单调)
  bool has_q_ = false;
  float thr_[kNb] = {};   // 当日生效阈值, 升序
  size_t slot_[kNb] = {}; // thr_[k] 对应的输出槽
  size_t n_ = 0;
};

// Cells = 使用方的格 (平凡聚合, 值初始化即全 0)
template <class Cells>
struct SizeBins {
  SizeThresholds<kSizeFixCount, kSizeProbCount, kSizeDays> thr{kSizeFix, kSizeProbs};
  Cells cells{};

  template <size_t N>
  static void add(float (&cell)[N], float amount, float volume) {
    static_assert(N >= 3);
    cell[0] += amount;
    cell[1] += volume;
    cell[2] += 1.f;
  }
  template <size_t N, class Emit>
  void flush(float (&y)[N], Emit emit) {
    thr.flush_batch();
    for (auto &x : y)
      x = 0.f;
    emit(thr.n());
    cells = Cells{};
  }
  void roll() {
    thr.roll();
    cells = Cells{};
  }
  template <class Ar>
  void snap(Ar &ar) { thr.snap(ar); }
};

} // namespace features::node
