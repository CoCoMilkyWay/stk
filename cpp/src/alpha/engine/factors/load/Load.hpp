// Load — 评估域 / 分块计划 / 两侧特征库装载 / 进程唯一计算面 Store / 作业层 (全部因子服务、篮子账与观察工具共用):
//   结局 Rc; 评估域 Domain (domain_of: 所用库 + 评估期 + 预热 + A 轴) × 需求 Need (前后带 Bands + 格 / 行 / 日字节) → 分块 Plan;
//   两侧严格对仗 (共享逐天并行骨架 read_days, 统一经 Store::pin 钉成 Block):
//     X (特征输入叶: LeafId → Leaf → XPlanes, load_x; 含池篮子复用的 bar.1d 估值七叶)
//     Y (截面门控 + 建仓可成交码 YCore + 标签平面 [hold] (含逐行池基准 / 满仓: 钉时 pool_mean) + 冲击平面 [金额段] (成本模型) → YPlanes, load_y)
//     一日的装载核 (叶 leaf_day / 门控 gate_day (因果), 收视图函数 PlanAt::of) 与实盘因子 (LiveFactor.hpp) 同一份: 盘上一日 disk_day (回测块 / 实盘尾窗) ⇄ 内存 intraday::Bar 张量 (临时整日 / 今日)
//   Store = 进程唯一的计算面 (线程池 ex + 库 lr + 宿主平面 LRU + 常驻算子/评估工作区 ExecSpace + 计算权优先级队列):
//     计算请求 FactorFlow (取消 / 进度 / 优先级) → 计算句柄 Lease (独占租约, 排到计算权才成; 计算核一律收它 = 持句柄即持计算权; 跨文件 / 跨趟零重分配复用).
//   作业层 = 需求 Need × 块消费者 Pass: open_job (定域 → plan_job 排预算与分块) ⇄ run_job (唯一的块循环 = 一趟: init → 日窗内的块逐个钉住 → block → tap → finish);
//     eval_job = 两拍 (需求取自消费者 need()); 改需求或一个作业跑多趟的直调两拍 (Inspect 整期一块 / 择时两趟 / Agent 观察另加 K 线叶与前后带并核日段); 定域后按其形状改需求的重排 plan_job (Search 按评估域定每趟候选数).
//     块自述 (块号 k / 末块 last / 统计首行 u_lo); 块消费者两种对仗 (构造即定, 契约 need() / init(F, j) / block(F, 块) / finish(j), 与探针的 init ⇄ finish 同构): 森林 ForestPass (Engine.hpp) ⇄ 篮子 BasketPass (Ledger.hpp);
//     块后另有动作的 (Search 阈值槽分位表与装载用时 / Agent 观察段内归约) 交 run_job 的块后钩子 tap(块).
#pragma once

#include "alpha/engine/factors/load/Flow.hpp"
#include "alpha/engine/factors/load/Job.hpp"
#include "features/engine/store/read/Load.hpp"
#include "lib/base/container/Lru.hpp"
#include "lib/base/thread/Epoch.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/base/thread/Progress.hpp" // Progress

#include <atomic>
#include <cassert>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace alpha::factors {
// 块后钩子缺省: 无
struct NoTap {
  void operator()(const Block &) const {}
};

// 唯一的块循环 (作业层; 钉块 Store::pin 只给它)
template <class P, class Tap = NoTap>
Rc run_job(Lease &F, const Job &j, P &p, Tap &&tap = {}, Days win = {});

// 引擎常驻执行环境接口 (Engine.cpp 实现唯一实例挂入 Store; 宿主与显存占用纳入 Store 统一预算)
struct ExecSpace {
  virtual ~ExecSpace() = default;
  virtual double host_bytes() const = 0;
  virtual double vram_bytes() const = 0;
  virtual void drop_host() = 0;
  virtual void clear() = 0;
};

class Store {
public:
  static Store &get();
  base::exec::ForkJoin ex;
  features::store::LibReaders lr;

  double budget() const;
  double vram() const;
  uint64_t epoch() const { return epoch_; }
  Rc prepare_members(Lease &F, Job &j);
  void clear();
  Rc fail(); // 读库中断的结局: 库判废 → 弃缓存 Stale, 否则 Cancel

  ExecSpace *exec() const {
    own();
    return exec_.get();
  }
  void set_exec(std::unique_ptr<ExecSpace> e) {
    own();
    exec_ = std::move(e);
  }

private:
  friend class base::Epochal<Store>;
  friend class Lease;
  template <class P, class Tap>
  friend Rc run_job(Lease &, const Job &, P &, Tap &&, Days);
  Store();
  bool acquire(Prio p, const std::atomic<bool> &cancel);
  void release();
  // 作业 j 的块 k 钉成 c (命中缓存的平面直接钉, 其余按作业的 X 叶 / Y 规格装载后入缓存)
  Rc pin(Lease &F, const Job &j, size_t k, Block &c);
  template <class T>
  std::shared_ptr<const T> find(const std::string &key);
  template <class T>
  std::shared_ptr<const T> put(const std::string &key, T &&v, double bytes);
  template <class T, class Set>
  bool hit(Block &c, const std::string &key, Set &&set);
  template <class T, class Set>
  void land(Block &c, const std::string &key, T &&v, double n, Set &&set);
  void room(double need, double reserve);
  void own() const { assert(owner_ == std::this_thread::get_id() && "Store 只给计算权持有者"); }

  std::mutex mu_;
  std::condition_variable cv_;
  bool busy_ = false;
  int waiting_[2] = {};
  std::thread::id owner_;
  base::Lru<std::string, void> cache_; // 宿主平面 (代价 = 字节; 钉着的不逐)
  std::unique_ptr<ExecSpace> exec_;
  uint64_t epoch_ = 0;
};

// 第一拍 open_job = bind_job (定域 + 开库) → plan_job。Search 定域后按候选森林逐趟排块。
Rc bind_job(Lease &F, const FactorScope &sc, Need n, Job &j);
Rc open_job(Lease &F, const FactorScope &sc, Need n, Job &j);
// 排块 = 按作业的需求 j.n 在评估域上排预算 (整期一块装不下即封顶年数, Empty) → 分块计划 j.P; 定域后改了需求即重排
Rc plan_job(Lease &F, Job &j);

// 第二拍 = 唯一的块循环 = 一趟: 块消费者 p (ForestPass ⇄ BasketPass) init(F, j) → 日窗 win 内的块逐个钉住 → p.block(F, 块) → tap(块) → finish(j);
//   init / 装载 / 块非 Ok 或取消即返回 (不 finish). 进度: 外层计数 块 = 日窗内第几块 (块内装载 / 评估各自 begin)
template <class P, class Tap>
Rc run_job(Lease &F, const Job &j, P &p, Tap &&tap, Days win) {
  const size_t warm = j.dm.warm;
  assert(!j.P.chunks.empty() && win.lo < win.hi);
  if (const Rc rc = p.init(F, j); rc != Rc::Ok)
    return rc;
  std::vector<size_t> ks; // 日窗内的块
  for (size_t k = 0; k < j.P.chunks.size(); ++k)
    if (const Chunk &ck = j.P.chunks[k]; ck.s1 - warm > win.lo && ck.s0 - warm < win.hi)
      ks.push_back(k);
  for (size_t i = 0; i < ks.size(); ++i) {
    const size_t k = ks[i];
    F.progress.at(base::ProgressLevel::Chunk, i + 1, ks.size());
    F.progress.at(base::ProgressLevel::Read, 0, 0), F.progress.at(base::ProgressLevel::Forest, 0, 0); // 块内两层逐块重来 (钉块报读盘, 块消费者报森林)
    Block c;
    if (const Rc rc = F.S.pin(F, j, k, c); rc != Rc::Ok)
      return rc;
    if (const Rc rc = p.block(F, std::as_const(c)); rc != Rc::Ok)
      return rc;
    tap(std::as_const(c));
    if (F.cancel.load(std::memory_order_relaxed))
      return Rc::Cancel;
  }
  p.finish(j);
  return Rc::Ok;
}

// 作业 = 两拍: open_job(p.need()) → run_job(p)
template <class P>
Rc eval_job(Lease &F, const FactorScope &sc, P &p, Job &j) {
  const Rc rc = open_job(F, sc, p.need(), j);
  return rc == Rc::Ok ? run_job(F, j, p) : rc;
}

} // namespace alpha::factors
