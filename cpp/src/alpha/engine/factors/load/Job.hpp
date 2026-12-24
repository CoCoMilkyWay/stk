#pragma once

#include "alpha/engine/factors/load/Domain.hpp"
#include "alpha/engine/factors/load/Input.hpp"
#include "lib/factor/stat/model/View.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace alpha::factors {

// 一块 = 评估域日 [d0, d1): 前带 [d0, s0) 只给回看 / lag / 交接链, 统计日 [s0, s1), 后带 [s1, d1) 只给续持; 首块 d0 = 0 (含整段预热)
struct Chunk {
  size_t d0 = 0, s0 = 0, s1 = 0, d1 = 0;
  std::vector<uint32_t> axis; // 块内列 → 主库列, 覆盖含带各日在池成员的并集; 空 = 主库全轴
  int days() const { return static_cast<int>(d1 - d0); }
  int width(int full) const { return axis.empty() ? full : static_cast<int>(axis.size()); }
};
using Members = std::vector<std::vector<uint32_t>>; // [装载日] 主库列号
// 前后带日数; whole = 整期一块 (无带)
struct Bands {
  int front = 0, back = 0;
  bool whole = false;
  int min_days(int days, int warm) const { return whole ? days : std::min(days, std::max(front, warm) + 1 + back); }
};
// 分块计划: 每日装载 / 工作区按块计, 常驻按全期计。
struct Plan {
  std::vector<Chunk> chunks;
  int D = 0; // 每块统计日上限
  double load = 0.0, work = 0.0, fixed = 0.0;
  double host = 0.0;                        // 宿主可用预算 (字节, 已扣 fixed)
  double vram = 0.0;                        // 显存可用预算 (字节; 无显存需求 → 0)
  double cache = 0.0;                       // 全部块的装载量 (字节)
  double peak_work = 0.0, peak_bytes = 0.0; // 最大工作区、单块装载与工作区合计峰值
  size_t cells = 0;                         // 含前后带, 逐块实际格数之和
};

// ---- 两侧规格与平面: X ↔ Y 同形 (形状 = 契约 Span, 整块 t_lo = t_back = 0) ----
using factor::stat::Span;
// 评估域全段 (含预热) 的形状
inline Span dom_shape(const Domain &dm, int seg) { return {static_cast<int>(dm.days.size()) * seg, static_cast<int>(dm.rs.axis.size()), factor::geo_of(seg)}; }
// 线性字节式 (探针 / 账的常驻与暂存; 按评估域形状现乘): cell · T·A + row · T + day · 日数
struct Bytes {
  double cell = 0.0, row = 0.0, day = 0.0;
  constexpr Bytes operator+(const Bytes &o) const { return {cell + o.cell, row + o.row, day + o.day}; }
  constexpr Bytes operator*(double k) const { return {cell * k, row * k, day * k}; }
  constexpr bool empty() const { return !cell && !row && !day; }
  double at(const Span &sh) const { return cell * static_cast<double>(sh.n()) + row * sh.T + day * sh.days(); }
};
// Y 规格 (门控恒装; X 一侧 = 叶表 Need::x)
struct YSpec {
  rule::Holds hd;          // 标签的持有期
  bool imp = false;        // 冲击平面 (全部金额段; 成本模型现算)
  bool ry = false;         // 标签秩 (Stat 根 · CPU)
  std::string key() const; // 设备常驻标签的持有期轴; 冲击和宿主标签秩单独缓存
};
inline constexpr double kPlaneBytes = 5.0;

struct YCore {
  std::vector<uint8_t> gate;
  std::vector<uint8_t> eo;
};
// 一个持有期的标签平面 = 契约 LabelPlanes (做多 lv / 名义 nv (只偏移型) / 有效位 m + 逐行池基准 mk / 满仓 cap)
using factor::stat::LabelPlanes;

struct XPlanes {
  std::vector<const Leaf *> v; // [LeafId] 钉住的叶; nullptr = 不在块上
  const Leaf *find(LeafId id) const { return id < v.size() ? v[id] : nullptr; }
};
struct YPlanes {
  const uint8_t *gate = nullptr;
  const uint8_t *eo = nullptr;
  rule::Holds hd;
  const LabelPlanes *labels[rule::kHoldCount] = {}; // [hd 下标]
  const uint16_t *ry[rule::kHoldCount] = {};        // [hd 下标]
  factor::stat::Impact imp;                         // 块首的冲击平面 [金额段][侧] (账集 Book.hpp; 不装 = 空) + 封顶 (作用域成本口径 CostSpec::top)
};
// 块上的标签 (契约 Labels: 各持有期标签 + 共用的 eo)
factor::stat::Labels labels_of(const YPlanes &y);

// 块内串行调度处计时, 并行核不写。DAG 按实际走过的节点计, 不按根重复计共享子树。
struct StageMs {
  double load = 0, transfer = 0, dag = 0, turn = 0, buf = 0;
  factor::stat::StatTime eval;
};
struct Measure {
  double &ms;
  double *parent = nullptr;
  std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
  ~Measure() {
    const double elapsed = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
    ms += elapsed;
    if (parent)
      *parent -= elapsed;
  }
};

// 块视图: 评估域首日 d0 / 块号 k / 末块 last (止于评估期末) (x_gen = 层|域|日段|代, gen = x_gen + YSpec); s = 块形 + 统计行 [t_lo, t_hi) (X ↔ Y 同形);
//   u0 = 块行 0 的评估期行 (块行 t ↔ 评估期行 u0 + t; 首块含预热, 为负), u_lo() = 统计首行的评估期行
struct Block {
  size_t d0 = 0, k = 0;
  std::vector<uint32_t> remap; // 前块列 → 本块列, 等轴时为空
  bool last = false;
  Span s;
  int u0 = 0;
  uint64_t x_gen = 0, gen = 0;
  mutable StageMs ms;
  XPlanes x;
  YPlanes y;
  std::vector<std::shared_ptr<const void>> pins;
  int u_lo() const { return u0 + s.t_lo; }
};
std::vector<const factor::HostPlane *> leaves_of(const Block &c, std::span<const LeafId> ids);

// 统计日窗 [lo, hi) (评估期日; 缺省 = 全期): 一趟只装统计日与之相交的块
struct Days {
  size_t lo = 0, hi = SIZE_MAX;
};

// 前后带: 前带 = 回看 look 行 + 最长持有期 (rAC lag / 前一批) 折日 + 交接链 kChainDays 日 (只同刻型的链跨日; 分钟型的链不出当日, 锚点型不交接);
//   后带 = 最长持有期折日 (续持 / 整批平仓的 E 价点)
inline Bands bands_of(int look, const rule::Holds &hd, int seg) {
  const int h = factor::stat::hold_reach(hd, seg);
  bool same = false;
  for (int i = 0; i < hd.n; ++i)
    same = same || hold_kind(hd.k[i]) == rule::HoldKind::Same;
  return {(look + h + seg - 1) / seg + (same ? rule::kChainDays : 0), (h + seg - 1) / seg};
}

// 一个作业对装载与预算的全部要求 (块消费者 need() 给: ForestPass ⇄ BasketPass; 交给 open_job 前可改: Inspect 整期一块 / Agent 观察另加 K 线叶 / 前后带 / 工作量; 定域后改了交 plan_job 重排)
struct Need {
  std::vector<LeafId> x; // X 叶
  YSpec y;               // Y 规格
  Bands bands;           // 前后带 (whole = 整期一块: 装不下即封顶年数)
  Bytes work, dev;       // 块级宿主工作区 / 显存
  Bytes fixed;           // 趟级宿主常驻
  bool compact = false;  // 只读池内结果, 可沿块内成员并集压缩 A 轴
};

// 一个作业 = 需求 n + 评估域 dm + 分块 P (open_job 定后只读; 块消费者 / 探针的 init ⇄ finish 读它; 可跑多趟); 作用域 sc 须活过作业
struct Job {
  const FactorScope *sc = nullptr;
  Need n;
  Domain dm;
  std::shared_ptr<const Members> members;
  Plan P;
  std::string why;
  const FeatureTable &ft() const { return *sc->ft; }
  double reserve() const { return P.peak_work + P.fixed; }
  // 作业形: 层每日行数 / A 轴 / 评估期日数 · 行数 / 标签持有期 / 冲击平面
  int seg() const { return ft().seg; }
  int A() const { return static_cast<int>(dm.rs.axis.size()); }
  int days() const { return static_cast<int>(dm.stat_days()); }
  int rows() const { return days() * seg(); }
  const rule::Holds &hd() const { return n.y.hd; }
  bool imp() const { return n.y.imp; }
};

} // namespace alpha::factors
