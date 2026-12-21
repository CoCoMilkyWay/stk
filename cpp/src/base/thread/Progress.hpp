#pragma once

#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <utility>

namespace base {

// ============================================================================
// Progress — 全部后台计算的进度面 (流式分析目标 / 因子服务 / K 线流 同一份)
// ============================================================================
//   原子, UI 免锁读. epoch = 变化计数: 每个动词 +1, 跨轮单调不归零 (UI 以此判 "数据变了")
//
//   worker 骨架 (base/thread/Service.hpp):   begin(kStart)  ……  end(完成?)
//   run 内:                              begin(阶段, 总量)    阶段切换 (Loading → Running), 计数归零
//                                        publish(n)           done += n; 只改了数据不推进度 → publish()
//                                        at(层, i, n)         多层作业的外层计数 (组 / 定参 / 趟 / 块 / 读盘 / 森林; begin / publish 只管最内一层)
//   回收:                                idle()               回到未算
//
// Published = 进度 + 发布快照锁 (worker 经 edit 短锁写, UI 渲染帧内持锁读)
// PrefixPub = 免锁单调前缀发布字 (流式 K 线)
// Mailbox   = 整件交接 (worker post → GUI 帧首 take, 所有权转到 GUI 线程; Database 流水线)
// ============================================================================
enum class Phase : uint8_t { Idle,
                             Scanning,
                             Loading,
                             Running,
                             Done,
                             Cancelled };

inline const char *phase_name(Phase p) {
  constexpr const char *kNames[] = {"idle", "scanning", "loading", "running", "done", "cancelled"};
  return kNames[static_cast<size_t>(p)];
}

// 外层计数的层 (多层作业: begin / publish 只管最内一层; 外层各自 at 报 "第 i / 共 n", n = 0 = 本作业无此层)
enum class ProgressLevel : uint8_t { Group,  // 一组 (因子 Search: 落 h 后模板相同的持有期)
                                     Prep,   // 一步定参 (Search: 首块上定自由参数区间, 各步各走一趟首块; 与趟不同时)
                                     Pass,   // 一趟 (Search: 一批候选走完全期)
                                     Chunk,  // 一块 (块循环 run_job)
                                     Read,   // 块内一趟读盘 (钉块: 标签侧 / 叶侧各自 begin)
                                     Forest, // 块内一张森林 (森林批逐张评估, 各张评估各自 begin)
                                     Count };

struct Progress {
  std::atomic<Phase> phase{Phase::Idle};
  std::atomic<size_t> done{0}, total{0};
  std::atomic<uint64_t> epoch{0};
  std::array<std::atomic<uint32_t>, static_cast<size_t>(ProgressLevel::Count)> at_i{}, at_n{}; // [层] 外层计数

  void at(ProgressLevel l, size_t i, size_t n) {
    assert(i <= n);
    at_i[static_cast<size_t>(l)].store(static_cast<uint32_t>(i), std::memory_order_relaxed);
    at_n[static_cast<size_t>(l)].store(static_cast<uint32_t>(n), std::memory_order_relaxed);
  }
  std::pair<uint32_t, uint32_t> at(ProgressLevel l) const {
    return {at_i[static_cast<size_t>(l)].load(std::memory_order_relaxed), at_n[static_cast<size_t>(l)].load(std::memory_order_relaxed)};
  }
  void clear_at() {
    for (size_t l = 0; l < static_cast<size_t>(ProgressLevel::Count); ++l)
      at(static_cast<ProgressLevel>(l), 0, 0);
  }

  void begin(Phase p, size_t n = 0) {
    done.store(0, std::memory_order_relaxed);
    total.store(n, std::memory_order_relaxed);
    phase.store(p, std::memory_order_release);
    epoch.fetch_add(1, std::memory_order_release);
  }
  void publish(size_t n = 0) {
    done.fetch_add(n, std::memory_order_release);
    epoch.fetch_add(1, std::memory_order_release);
  }
  void end(bool completed) {
    phase.store(completed ? Phase::Done : Phase::Cancelled, std::memory_order_release);
    epoch.fetch_add(1, std::memory_order_release);
  }
  void idle() {
    done.store(0, std::memory_order_relaxed);
    total.store(0, std::memory_order_relaxed);
    phase.store(Phase::Idle, std::memory_order_release);
    epoch.fetch_add(1, std::memory_order_release);
  }

  bool busy() const {
    const Phase p = phase.load(std::memory_order_acquire);
    return p == Phase::Scanning || p == Phase::Loading || p == Phase::Running;
  }
};

struct Published : Progress {
  mutable std::mutex mutex;
  // worker 改发布面并推进度: 持锁 f() 改 → publish(n)
  template <class F>
  void edit(F &&f, size_t n = 0) {
    {
      std::lock_guard<std::mutex> lock(mutex);
      f();
    }
    publish(n);
  }
};

// PrefixPub — 单调前缀发布字 (流式 K 线): 数组按满容量预留后只 push_back → data() 稳定,
// worker 写完一批 release pub (store), GUI acquire 读 pub (prefix) 只画前缀. 换代: 先零计数再置 gen (GUI 见到新 gen 时旧计数必已归零)
struct PrefixPub {
  // pub word: [gen:16][days:16][pts:32]
  static constexpr uint64_t pack(uint64_t gen, size_t days, size_t pts) {
    return ((gen & 0xFFFF) << 48) | (static_cast<uint64_t>(days & 0xFFFF) << 32) | static_cast<uint64_t>(pts & 0xFFFFFFFF);
  }
  void store(uint64_t gen, size_t days, size_t pts) { pub.store(pack(gen, days, pts), std::memory_order_release); }

  // GUI: 已发布前缀 (发布代 ≠ 请求代 → 未就绪, 计数归零: 数组正在重建)
  struct Prefix {
    bool ready = false;
    size_t days = 0, pts = 0;
  };
  Prefix prefix(uint64_t gen) const {
    const uint64_t w = pub.load(std::memory_order_acquire);
    if ((w >> 48) != (gen & 0xFFFF))
      return {};
    return {true, static_cast<size_t>((w >> 32) & 0xFFFF), static_cast<size_t>(w & 0xFFFFFFFF)};
  }

  std::atomic<uint64_t> pub{0};
};

// Mailbox — 单件交接 (单写 worker / 单读 GUI): worker 一轮收尾 post 一件, 未取走的旧件被覆盖 (最新覆盖旧的, 与 Service 请求同义);
// GUI 帧首 take 拿走所有权, 在 GUI 线程换进共享状态 (asset::Info / 扫描产物只许在 GUI 线程替换). 锁每轮各碰一次, 不在热路径
template <class T>
class Mailbox {
public:
  void post(T v) {
    std::lock_guard<std::mutex> lock(mutex_);
    slot_ = std::move(v);
  }
  std::optional<T> take() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::optional<T> out = std::move(slot_);
    slot_.reset();
    return out;
  }

private:
  std::mutex mutex_;
  std::optional<T> slot_;
};

} // namespace base
