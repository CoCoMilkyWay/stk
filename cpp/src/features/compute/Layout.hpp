#pragma once

#include <array>
#include <cassert>
#include <cstddef>
#include <iterator>
#include <sstream>
#include <string>
#include <vector>

namespace features::compute {

// ============================================================================
// Stage Layout - 核布局: 按物理核分 stage, 由机器拓扑 + 预取 / 截面 / 落盘核数 (按档配, 见 ComputeRequest) 推导
//
//   [TS × (P − K_cs − K_io − K_pf)] [CS × K_cs] [IO × K_io] [预取 × K_pf]     P = 物理核数
//
// 超线程对布局透明: stage 只占物理核, 再展开到该核的逻辑 CPU ——
//   TS:             每个逻辑 CPU 一个 worker, pin 单个逻辑 CPU (超线程吞吐全归 TS; 无超线程即每核一个)
//   CS / IO / 预取: 各 K 个 worker 各独占一个物理核 (pin 该核全部逻辑 CPU), 按日轮转 (日 d 归第 d % K 个;
//                   三段日间无状态, 逐值与 K 无关)
// CS / IO / 预取不要落在 TS 物理核的超线程兄弟上, 也不要互相共核: 同核争访存资源, 慢数倍, 整条流水线被日环卡住
// (Bar 硬源的预取是 parquet 解码, 与落盘编码同为 CPU 活).
//
// 全部线程 pin 死 —— 没有浮动线程抢占 pinned worker 的时间片.
// worker_id = 全局序号 [TS 0..n_ts−1][CS × K_cs][IO × K_io][预取 × K_pf] (TS 用作 frontier / stats 下标), 与 pin 的 CPU 号无关.
// stage 顺序 = UI 表格顺序 = 预取, TS..., CS, IO.
// 进度不按行挂 worker: 仪表盘 (compute::Dashboard) 自行采样, 见 Dashboard.hpp.
// ============================================================================
enum class Stage : size_t { Pf,
                            Ts,
                            Cs,
                            Io };

struct StageDef {
  Stage kind;
  const char *label;
};
inline constexpr StageDef kStages[] = {
    {Stage::Pf, "预取"},
    {Stage::Ts, "时序"},
    {Stage::Cs, "截面"},
    {Stage::Io, "落盘"},
};
static_assert([] {
  for (size_t i = 0; i < std::size(kStages); ++i)
    if (static_cast<size_t>(kStages[i].kind) != i)
      return false;
  return true;
}());

template <class T>
using PerStage = std::array<T, std::size(kStages)>;

// 日环按总内存预留余量, 格数下限由各档的悬挂日数与在飞核数决定。
inline constexpr double kRingMemMargin = 0.25;
inline constexpr size_t kMaxRingSlots = 64;

struct Layout {
  using Topology = std::vector<std::vector<unsigned int>>; // [物理核][逻辑 CPU], 见 base::Affinity::physical_cores

  struct Seg { // 一段 (stage) 的布局
    Stage kind = Stage::Pf;
    const char *tag = ""; // 短名: 线程名 <tag>_<段内序号> (perf / top 按线程分核, 见 thread_name)
    const char *name = "";
    const char *desc = "";
    int threads = 0;      // worker thread 数
    int cores = 0;        // 独占物理核数
    int first_worker = 0; // worker_id 区间 [first_worker, first_worker + threads)
    int first_phys = 0;   // 物理核区间 [first_phys, last_phys]
    int last_phys = 0;
  };

  const Topology *topo = nullptr; // 进程级常驻 (physical_cores 的 static)
  int n_ts_phys = 0;              // TS 物理核数, 物理核 0..n_ts_phys-1
  int n_ts = 0;                   // TS worker 数 = 这些物理核上的逻辑 CPU 总数
  int n_cs = 0;                   // CS worker 数 = 物理核数, 紧接 TS 之后
  int n_io = 0;                   // IO worker 数 = 物理核数, 紧接 CS 之后
  int n_pf = 0;                   // 预取 worker 数 = 物理核数, 紧接 IO 之后 (末尾)

  int total_phys() const { return static_cast<int>(topo->size()); }
  int total_threads() const { return n_ts + n_cs + n_io + n_pf; }

  Seg stage(Stage kind) const {
    const int cs = n_ts_phys, io = cs + n_cs, pf = io + n_io;
    switch (kind) {
    case Stage::Pf:
      return {kind, "pf", "预取 Prefetch", "顺日期备源 (Lob: 逐笔帧读进 page cache; Bar: 解码 bar1m 进源格), 领先计满日不超过日环格数 + 2 天; 多核按日轮转",
              n_pf, n_pf, n_ts + n_cs + n_io, pf, pf + n_pf - 1};
    case Stage::Ts:
      return {kind, "ts", "时序 TS", "逐资产喂源 + DAG, 写 L_sec/L_1min 张量; 领跑核自动接手落后核的资产 (处置权转移)",
              n_ts, n_ts_phys, 0, 0, n_ts_phys - 1};
    case Stage::Cs:
      return {kind, "cs", "截面 CS", "本日全部时序核写完后逐拍重放截面 (与实盘同一调用); 多核按日轮转",
              n_cs, n_cs, n_ts, cs, io - 1};
    case Stage::Io:
      return {kind, "io", "落盘 IO", "本日截面写完后逐层落盘, 清零交还 slot; 多核按日轮转",
              n_io, n_io, n_ts + n_cs, io, pf - 1};
    }
    assert(false && "unknown compute stage");
    return {};
  }

  PerStage<Seg> stages() const {
    PerStage<Seg> result;
    for (size_t i = 0; i < result.size(); ++i)
      result[i] = stage(kStages[i].kind);
    return result;
  }

  // stage 内第 i 个 worker pin 的逻辑 CPU: TS 单个逻辑 CPU (物理核序展开), 其余 = 所在物理核 (第 i 个) 全部逻辑 CPU
  std::vector<unsigned int> cpus_of(const Seg &s, int i) const {
    assert(i >= 0 && i < s.threads);
    if (s.kind != Stage::Ts)
      return (*topo)[static_cast<size_t>(s.first_phys + i)];
    for (int p = 0; p < n_ts_phys; ++p) {
      const std::vector<unsigned int> &cpus = (*topo)[static_cast<size_t>(p)];
      if (i < static_cast<int>(cpus.size()))
        return {cpus[static_cast<size_t>(i)]};
      i -= static_cast<int>(cpus.size());
    }
    assert(false && "TS worker 序号越界");
    return {};
  }

  // stage 内第 i 个 worker 的线程名
  static std::string thread_name(const Seg &s, int i) { return std::string(s.tag) + "_" + std::to_string(i); }

  static std::string core_text(const Seg &s) {
    std::ostringstream os;
    os << "#" << s.first_phys;
    if (s.last_phys != s.first_phys)
      os << "-" << s.last_phys;
    return os.str();
  }

  std::string summary() const {
    std::ostringstream os;
    os << "Stages (物理核):";
    bool first = true;
    for (const Seg &s : stages()) {
      os << (first ? " " : " | ") << s.name << "×" << s.threads << " (" << core_text(s) << ")";
      first = false;
    }
    return os.str();
  }

  static Layout make(const Topology &topo, int n_pf, int n_cs, int n_io) {
    assert(n_pf >= 1 && n_cs >= 1 && n_io >= 1 && "预取 / 截面 / 落盘各至少 1 核");
    Layout l;
    l.topo = &topo;
    l.n_cs = n_cs;
    l.n_io = n_io;
    l.n_pf = n_pf;
    l.n_ts_phys = static_cast<int>(topo.size()) - n_cs - n_io - n_pf;
    assert(l.n_ts_phys >= 1 && "物理核不足: 至少 TS × 1 + CS × K_cs + IO × K_io + 预取 × K_pf");
    for (int p = 0; p < l.n_ts_phys; ++p)
      l.n_ts += static_cast<int>(topo[static_cast<size_t>(p)].size());
    return l;
  }
};

} // namespace features::compute
