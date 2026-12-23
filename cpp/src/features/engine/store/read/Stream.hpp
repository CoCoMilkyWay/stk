#pragma once

#include "features/engine/store/read/Load.hpp"
#include "lib/base/thread/Exec.hpp"
#include <algorithm>
#include <atomic>
#include <cassert>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

namespace features::store {

// ============================================================================
// Stream<Plane>: 双缓冲预读 —— 算 front 的同时后台线程把下一批读进 back
// ============================================================================
// 两个池互不重入: 计算池由 worker 线程 dispatch, io 池由预读线程 dispatch.
// 循环契约 (issue 与 wait 之间不许 return: 预读线程引用着调用方栈) 只在 run 里写一份:
//   now(load 0);
//   for b: { if (有下一批) issue(load b+1);  compute(front());  wait();  if (cancel) return false;  publish;  flip(); }
template <class Plane>
struct Stream {
  Plane buf[2];
  size_t cur = 0;
  std::unique_ptr<base::exec::ForkJoin> io;
  std::vector<IoSlot> slots; // [io 线程数]
  std::thread th;

  Plane &front() { return buf[cur]; }
  Plane &back() { return buf[cur ^ 1]; }

  // 幂等: 建 io 池 + 暂存 (As / max_cols 见 IoSlot::prepare); 两个平面的尺寸由调用方各自 prepare
  void prepare(size_t n_io, const ReadPlan &plan, const PerLib<size_t> &As, size_t max_cols) {
    assert(!th.joinable());
    base::exec::ensure(io, static_cast<int>(n_io));
    slots.resize(n_io);
    for (IoSlot &s : slots)
      s.prepare(plan, As, max_cols);
    cur = 0;
  }
  // fn(Plane &, ForkJoin &io, std::vector<IoSlot> &)
  template <class Fn>
  void now(Fn &&fn) {
    assert(!th.joinable());
    fn(front(), *io, slots);
  }
  template <class Fn>
  void issue(Fn &&fn) {
    assert(!th.joinable());
    th = std::thread([this, fn = std::forward<Fn>(fn)]() mutable { fn(back(), *io, slots); });
  }
  void wait() {
    if (th.joinable())
      th.join();
  }
  void flip() {
    assert(!th.joinable());
    cur ^= 1;
  }
  // 流式批骨架 (Distribution / Transform / Correlation / OrderFlow Min 同一份): n 段每批 bs 段, 算本批的同时预读下一批; 取消 → false (半批不发布)
  //   load(b0, bd) → fn(Plane &, ForkJoin &io, std::vector<IoSlot> &);  compute(const Plane &, b0, bd);  publish(b0, bd)
  template <class Load, class Compute, class Publish>
  bool run(size_t n, size_t bs, const std::atomic<bool> &cancel, Load &&load, Compute &&compute, Publish &&publish) {
    assert(bs > 0);
    if (n == 0)
      return true; // 空日轴: 直接 Done
    now(load(size_t{0}, std::min(bs, n)));
    for (size_t b0 = 0; b0 < n; b0 += bs) {
      const size_t bd = std::min(bs, n - b0);
      if (b0 + bd < n)
        issue(load(b0 + bd, std::min(bs, n - b0 - bd)));
      compute(static_cast<const Plane &>(front()), b0, bd);
      wait();
      if (cancel.load(std::memory_order_relaxed))
        return false;
      publish(b0, bd);
      flip();
    }
    return true;
  }
  void clear() {
    wait();
    buf[0].clear();
    buf[1].clear();
    io.reset();
    slots = std::vector<IoSlot>{};
    cur = 0;
  }
  ~Stream() { wait(); }
};

} // namespace features::store
