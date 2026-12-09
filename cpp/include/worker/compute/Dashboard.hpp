#pragma once

#include "misc/date.hpp"

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

class StoreRing;
struct TsSchedule;

// ============================================================================
// 特征计算进度面 ComputeBoard —— 一轮 = 步骤 + 管线实况; 写端 = 服务线程 / 管线, 读端 = GUI (Compute 页 / 计算弹窗)
//
// 步骤 (ComputeStep, 时间上依次走): 规划 → 基本面 → 池面板 → 准备 → 源 → 日环 → 尾窗 → 快照读 → 计算 → 快照写 → 收尾
//   enter(下一步) 收上一步用时 (原子, UI 免锁读); 没走的步 (全量无尾窗 / 快照读, 取消无快照写) 用时 −1
//   接回 (时序核构造 + 续算点读回) 在计算步内与预取重叠, 另记最慢核用时
// 管线实况 PipeView: 仪表盘 ComputeDashboard 的采样线程每 100ms 拉取全量状态一份, 持锁整份替换 (计算步之前为空)
//
// worker 不持进度句柄: 各段已完成天数在 FeatureStore (query_*_done), TS 逐核前沿在 TsSchedule,
// worker 只发布统一的两件事 (ComputeStats::Core, 单写者, 采样线程只读): 单调工作量计数 work + 累计干等微秒 idle_us.
//
// 每核同一个指标 —— 忙碌占比 (滑窗内不在干等的时间比例): 某段整行满忙 = 该段力竭, 即流水线瓶颈, 上游各段随之变闲 (日环满背压);
// 最忙段 = 段均值最高的段. 本核已完成 (线程已退, idle 不再累计) 另行标出, 不进段统计.
// 忙碌占比 = 1 − Δidle_us/Δ墙钟 (滑窗): worker 把每次干等实测的微秒数 (steady_clock, 含 sleep 超时余量)
// 累计进 idle_us, 采样线程滑窗轧差 —— 连续、无采样撞相位问题, 且不依赖
// 带宽标定 (落盘一天一跳的粗粒度计数没法测瞬时带宽). 干等之外都算忙 (含时序日环边领养回填).
// 总进度以落盘天数为准 (端到端真完成). 时序核间的进度差看前沿 最慢..领跑, 环 = 在用 / 环深:
// 在用 = 领跑时序前沿 − 落盘前沿 (逐 tick 实测), 环深 = 定长 P (启动按内存预算一次定死).
// ETA 只用首个落盘样本之后的增量标定 (首日落盘要等流水线灌满, 混进平均只会虚高).
// ============================================================================
struct ComputeStats {
  // 每核一槽, 四类统一: work = 单调工作量 (预取=字节, 时序=源条数 (Lob 逐笔 / Bar 分钟 K),
  // 截面=拍格, 落盘=字节), idle_us = 累计干等微秒 (每次 sleep 后按实测时长累加);
  // edge_us = 其中的日环边干等 (只时序: 源已就绪而日环满)
  struct alignas(64) Core {
    std::atomic<size_t> work{0};
    std::atomic<size_t> idle_us{0};
    std::atomic<size_t> edge_us{0};
  };
  std::vector<Core> prefetch;
  std::vector<Core> ts;
  std::vector<Core> cs;
  std::vector<Core> io;
  ComputeStats(size_t num_pf, size_t num_ts, size_t num_cs, size_t num_io) : prefetch(num_pf), ts(num_ts), cs(num_cs), io(num_io) {}
};

enum class ComputeStep : uint8_t { Plan,
                                   Fund,
                                   Pool,
                                   Prep,
                                   Feed,
                                   Ring,
                                   Seed,
                                   Snap,
                                   Run,
                                   Save,
                                   Finish };
inline constexpr size_t kComputeSteps = 11;
struct ComputeStepDef {
  const char *name;
  const char *tag; // 左栏状态标签
  const char *desc;
};
inline constexpr ComputeStepDef kComputeStepDefs[kComputeSteps] = {
    {"规划", "planning", "本轮写端规划: 新清单 + 管线日期轴 (续算 = 尾窗 + 新日)"},
    {"基本面", "paneling", "日频 PIT 基本面面板: 全部基本面表按库日期轴全史扫表 + 资产态 / 估值史 / 行情派生 (fund::Panel::build)"},
    {"池面板", "pooling", "本库 A 轴 × 管线日期轴的逐日成员 (根库 = 当日活跃; 子池 bar = all.bar 选股表; lob = 同池 bar 的 cs_valid)"},
    {"准备", "preparing", "载旁读档的库清单 / 全量清库并落清单 / 重建本库日志目录"},
    {"源", "sourcing", "档的源 (帧目录 / 源格 / 名单) + 时序初始分配 (按待算日负载切段)"},
    {"日环", "allocating", "日环张量分配 + 清零坐实物理页 (环深按内存预算一次定死)"},
    {"尾窗", "seeding", "续算: 库末尾窗日的张量从盘读回日环 (标签此轮结清后重落盘)"},
    {"快照读", "restoring", "续算: 续算点 snapshot.bin 整读 (头须对上尾窗末日 / 本库轴 / 状态指纹)"},
    {"计算", "computing", "四段流水线 预取 → 时序 → 截面 → 落盘; 时序核起跑先构造 + 接回续算点 (与预取重叠)"},
    {"快照写", "saving", "末日收盘态落续算点 (.tmp → rename 原子替换)"},
    {"收尾", "finishing", "节点用时落盘 + 续算落新清单 + 面板析构 / 释放内存"},
};

// 管线实况 (一次采样): 四段 [ComputeStage 序: 预取 / 时序 / 截面 / 落盘] 各核 + 段汇总 + 全局
struct PipeView {
  struct Core {
    float busy = 0.0f;   // 忙碌占比 (滑窗)
    bool done = false;   // 本核已完成 (不进段统计)
    double rate = 0.0;   // 工作量速率 (每秒; 单位见 ComputeStats::Core)
    size_t work = 0;     // 累计工作量
    size_t frontier = 0; // 时序: 本核已完成日数 (余段 0)
  };
  struct Stage {
    std::vector<Core> cores;
    float mean = 0.0f, peak = 0.0f; // 段内未完成核的忙碌 均 / 峰
    size_t days = 0;                // 本段已完成日数 (时序 = 最慢核前沿)
    misc::Ymd date = 0;             // 本段已到的日 (时序 = 领跑核前沿所在日; 0 = 未到)
    double rate = 0.0;              // 段内速率和
    size_t work = 0;                // 段内累计
  };
  std::array<Stage, 4> stages;
  const char *unit = ""; // 时序工作量单位 (Lob "单" / Bar "bar")
  size_t total = 0;      // 管线日期轴天数
  size_t lead = 0;       // 领跑时序前沿
  size_t ring_used = 0;  // 日环在用 = 领跑时序前沿 − 落盘前沿
  size_t ring_slots = 0; // 日环深
  double elapsed = 0.0;  // 计算步已用 (秒)
  double day_avg = 0.0;  // 全程均每日用时 (秒; 0 = 尚无落盘)
  double eta = 0.0;      // 剩余 (秒; 0 = 未标定 / 已完)
  int busiest = -1;      // 最忙段 (段均最高; 采样不足 −1)
};

class ComputeBoard {
public:
  using Clock = std::chrono::steady_clock;
  static constexpr int kNone = -1;                                // 不在一轮里 (未起)
  static constexpr int kClosed = static_cast<int>(kComputeSteps); // 本轮已收尾 (步骤面留作回看)

  ComputeBoard() { reset(); }

  // ---- 写端 (服务线程 / 管线协调线程) ----
  // 本轮起: 各步未到, 入规划步; wait = 开跑前的等待 (秒), boot = 等待起点是进程启动 (否则是上一轮收尾)
  void open(double wait, bool boot) {
    reset();
    wait_.store(static_cast<float>(wait), std::memory_order_relaxed);
    boot_.store(boot, std::memory_order_relaxed);
    {
      std::lock_guard<std::mutex> lock(mu_);
      pipe_.reset();
    }
    at_.store(Clock::now().time_since_epoch().count(), std::memory_order_relaxed);
    step_.store(static_cast<int>(ComputeStep::Plan), std::memory_order_release);
  }
  // 规划定了: 管线日期轴 = 新日 days + 尾窗 tail
  void plan(size_t days, size_t tail) {
    days_.store(days, std::memory_order_relaxed);
    tail_.store(tail, std::memory_order_relaxed);
  }
  // 收当前步用时, 入 s (步序只进不退)
  void enter(ComputeStep s) {
    assert(static_cast<int>(s) > step_.load(std::memory_order_relaxed) && "进度面: 步序只进不退");
    at_.store(settle(), std::memory_order_relaxed);
    step_.store(static_cast<int>(s), std::memory_order_release);
  }
  void close() {
    settle();
    step_.store(kClosed, std::memory_order_release);
  }
  void set_init(double s) { init_.store(static_cast<float>(s), std::memory_order_relaxed); }
  void post(PipeView v) {
    std::lock_guard<std::mutex> lock(mu_);
    pipe_ = std::move(v);
  }

  // ---- 读端 ----
  int step() const { return step_.load(std::memory_order_acquire); }
  float secs(size_t s) const { return secs_[s].load(std::memory_order_relaxed); } // −1 = 未走 / 未到
  float running() const { return static_cast<float>(seconds(at_.load(std::memory_order_relaxed), Clock::now().time_since_epoch().count())); }
  float init() const { return init_.load(std::memory_order_relaxed); } // −1 = 未接回
  float wait() const { return wait_.load(std::memory_order_relaxed); }
  bool boot() const { return boot_.load(std::memory_order_relaxed); }
  size_t days() const { return days_.load(std::memory_order_relaxed); }
  size_t tail() const { return tail_.load(std::memory_order_relaxed); }
  std::optional<PipeView> pipe() const {
    std::lock_guard<std::mutex> lock(mu_);
    return pipe_;
  }

private:
  static double seconds(int64_t a, int64_t b) { return std::chrono::duration<double>(Clock::duration(b - a)).count(); }
  // 当前步记用时, 返回此刻
  int64_t settle() {
    const int64_t now = Clock::now().time_since_epoch().count();
    const int s = step_.load(std::memory_order_relaxed);
    assert(s >= 0 && s < kClosed && "进度面: 不在一轮里");
    secs_[static_cast<size_t>(s)].store(static_cast<float>(seconds(at_.load(std::memory_order_relaxed), now)), std::memory_order_relaxed);
    return now;
  }
  void reset() {
    for (std::atomic<float> &s : secs_)
      s.store(-1.0f, std::memory_order_relaxed);
    init_.store(-1.0f, std::memory_order_relaxed);
    days_.store(0, std::memory_order_relaxed);
    tail_.store(0, std::memory_order_relaxed);
  }

  std::atomic<int> step_{kNone};
  std::atomic<int64_t> at_{0}; // 当前步起点 (Clock 计数)
  std::array<std::atomic<float>, kComputeSteps> secs_;
  std::atomic<float> init_{-1.0f}, wait_{-1.0f};
  std::atomic<bool> boot_{false};
  std::atomic<size_t> days_{0}, tail_{0};
  mutable std::mutex mu_;
  std::optional<PipeView> pipe_;
};

// 采样线程: 构造即起, 每 100ms 拉取 store / sched / stats 一份 PipeView 发布到 board; stop 终采一份 (幂等).
// dates = 档的日期轴 (采样期内调用方保证存活); unit = 时序工作量单位 (Lob "单" = 逐笔条, Bar "bar" = 分钟 K)
class ComputeDashboard {
public:
  ComputeDashboard(const StoreRing &store, const TsSchedule &sched, const ComputeStats &stats, const std::vector<misc::Ymd> &dates, const char *unit,
                   ComputeBoard &board);
  ~ComputeDashboard();

  void stop();

private:
  void sample();
  long long elapsed_ms() const;

  const StoreRing &store_;
  const char *unit_;
  const TsSchedule &sched_;
  const ComputeStats &stats_;
  const std::vector<misc::Ymd> &dates_;
  ComputeBoard &board_;
  std::chrono::steady_clock::time_point start_time_;

  // 滑窗历史 (仅采样线程触碰): work → 当前速率, idle_us → 忙碌占比.
  // 核序 = [预取 × K_pf, ts0..tsN-1, 截面 × K_cs, 落盘 × K_io].
  std::vector<size_t> hist_work_; // [core][kWindow] 环形
  std::vector<size_t> hist_idle_; // [core][kWindow] 环形
  std::vector<long long> hist_ms_;
  size_t tick_ = 0;

  // ETA 标定: 首个落盘样本 (时刻, 当时天数)
  long long first_io_ms_ = -1;
  size_t first_io_days_ = 0;

  std::atomic<bool> running_{true};
  std::thread refresh_thread_;
};
