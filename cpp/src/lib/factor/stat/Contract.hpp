// Stat — 因子评估算子的语义契约 (CPU / GPU 两后端唯一共享件; 无流式后端 —— 评估只在挖掘侧)
//   一条链, 每环一个头: rank (本头: r16) → pos (Pos.hpp: 仓位感知) → row (本头 Row, 行核 Row.hpp ⇄ Row.cuh) ⇄ book (Book.hpp: 账集 / 换手)
//     → fold (Fold.hpp: Sum / Realize / HoldStat) → roll (Roll.hpp). 持有期几何 / 协议表在 lib/rule/Label.hpp (Hold), 费率与流水在 lib/rule/Fee.hpp.
//
//   输入  因子平面 x [T][A] (SoA: float + 有效位) + 评估口径 Mode (口径 Frame × 方向 Dir × 收益 Ret, 逐根) + H 组常驻标签 (每组一个持有期 HoldId):
//           lv       做多收益 (features LabelBar lb_<h>, 毛口径, 平仓顺延; fp16 位, 与落盘同格式). 冲击不进标签: 超额对每 t 去均值,
//                    成本进来只剩截面相对项 —— 消费端在换手账上扣. 分钟型 entry / exit 同为分钟 VWAP (行 m 的 exit = 行 m+h 的
//                    entry), 相邻行精确伸缩: 留仓成员逐期标签之和 = 连续持有收益, 换手的"留仓不付"才成立
//           nv       名义收益 (lb_nom_<h>, 只偏移型): 名义价点即平不顺延 —— 交接续持的估值 (Pos.hpp); 锚点型无此列 (空指针)
//           m        标签有效位
//           ry       预处理: 做多标签逐行截面 rank (r16), 与因子无关, 常驻期算一次 (prep_label)
//           mk       池基准 [T]: 逐行 池内全部有标签的格各自做多 (可买才建仓, 续持取名义值) 的等权收益 = 池均线的批收益 (Book.hpp pool_mean),
//                    与因子无关, 装载时一次 (超额的基准)
//           cap      满仓 [T]: 逐行 标签有效格数 / kGroups (【持仓口径】), 与 mk 同时算
//         + 各持有期共用的 eo  建仓可成交码 kEoBuy | kEoSell (features lb_entry_ok)
//
//   【只做多】一切组合 (组 / 尾部 / 多空两端 / 池篮子 / 单只) 都是做多账本: 收益取 lv (续持取名义值), 建仓要价点可买, 冲击取买入冲击.
//   【多空 LS】两端 End = 最高组 G20 (kTop) 与最低组 G1 (kBot), 各是一本做多账本; 多空 = ½ (G20 − G1) (资金 1 两本各半, 不做空).
//   【方向 Dir】方向随规范串 (前导 '-' = 整体取反, Expr.hpp dir_of), 树不变, 在源头一次定: r16 已定向 (反向 = kRankMax − r16, 高 = 做多端),
//     其后 Row / Sum / 尾部 / 换手全部只按"高端做多"读. rIC 精确变号; 组边界上 group_of(kRankMax − r) 与 K−1−group_of(r) 至多差一个 r16 取值.
//     Search 只正向评一遍 (模板不带方向), 由 summarize 按中位窗定向 (号为负即规范串加前导 '-' 写进 weights, Run 在源头按它精确评).
//   输出  三级:
//     一级 Row[H][统计行]  每 (持有期, 时刻) 一行沿 A 轴归约的统计; 可只取 rIC
//     二级 Sum[H][D]  每 (持有期, 统计日) 一份 Row 的可合并和 (唯一累加单元); 按需出
//     三级 HoldStat   任一日段的 Sum 之和 finish (全期 / 分年 / 滚动窗 / 观察分段同一份; Fold.hpp, 主机 double)
//
//   【口径 Frame】因子分两种坐标系, 由因子表达式的根算子决定 (Expr.hpp root_frame):
//     CS  截面: 根是截面归一算子 (CsRank / CsNormRank / CsZ). 每 t 沿 A 轴 rank x (排序) → 20 组 = 截面分位组;
//     TS  时序: 根是 TsRankRoll(d = ts_norm_d(seg), 整数个交易日), 输出已是每资产对自身滚动历史的分位 ∈ [0,1];
//         不排序, 直接量化 r16 = round(x · kRankMax) (r16_quant) → 20 组 = 自身历史分位组.
//     两口径之后逐字共用: group_of / rIC / 收益 / 持仓口径 / 尾部 / ls / market / rAC / 二级汇总. 组允许空 (空组收益 0).
//   【收益 Ret】组 / 尾部的持仓收益按因子的收益口径 (因子文件 type, 人定; Mode::r, 逐根给; 标签与之无关). 行核与 Row 只出绝对值,
//     口径只在折进二级 (Sum::add) 与逐行读法 (ret_as / group_as / tail_as / ls_row) 选, 唯一换算式 ret_as:
//     Excess 超额: e = lv − market (market = 池基准 mk[t]), 每 t 的共同分量 (市场水平 / 市场择时) 被扔掉, 评的是"相对池";
//     Abs    绝对: e = lv, 留着市场分量, 评的是"能不能赚绝对收益" (择时).
//     rIC / rAC / market 与口径无关 (截面秩不受每 t 的平移影响; market 与因子无关, 各因子同一基准); 满仓组两口径只差同一个 market, LS / mono 近乎不变,
//     差别主要在 TS 口径 (组随时间不满).
//   【调仓时刻 Mode::at】逐持有期一个段内行 (lib/rule/Label.hpp Hold::row): 缺省每行一批; 给了即只该行开仓 (每日一批), 其余行不 ok (标签侧全 0),
//     交接 (Hold::nets) / 资金口径 h̄ / 记日 / 重叠折算 (Hold::lap) 全随 Hold 走. 完整统计的 rAC 仍逐行算; 单时刻缓冲本与 rIC 可只排调仓行.
//
//   【持仓口径】每组资金固定为 1, 满仓 cap = Label::cap[t] 只 (当行池内标签有效格数 / kGroups, 与因子无关), 每只 1/cap:
//     真持有 n 只 → 持仓 min(n, cap) / cap, 超过 cap 满仓在 n 只里均分 → 组收益 = Σe / max(n, cap) (book_den); 未持有 → 0.
//
//   【rank 口径】精确并列均秩 (排序, 不用桶近似): r16 = round(pct · kRankMax) ∈ [0, kRankMax], 全整数公式 (r16_of), 两后端逐位一致;
//     kRankNone = 无效. 行有效样本 n < 2 或全并列 → 整行 kRankNone. rank(x) 只看 x 的有效集, rank(y) 只看 y 的有效集; 两者的联合集 J 上算统计.
//
//   【一级 Row (每 h, t)】J = {a : rx ≠ None ∧ ry ≠ None}; e = 做多收益 (续持取名义值; 绝对口径)
//     ric    rank IC = Pearson(r16_x, r16_y) over J (整数五和 → pearson_int, 两后端逐位一致)
//     group[k] 第 k 组 (k = group_of(r16_x)) 的持仓收益 Σe / max(n, cap); n[k] = 组真持有只数 (Pos.hpp)
//     tail   两端组内更极端的一截 (【尾部】), 同式 Σe / max(n, cap · tail_frac(j))
//     ls_row 多空 = ½ (group[K−1] − group[0]) (按口径读); market = 池基准 mk[t] (超额基准, 二级回归 beta 用)
//     ok     标签侧有效: 开仓行 (Hold::opens) ∧ ric 可算 (n ≥ 2, 两侧方差 > 0). rac = Pearson(r16_x(t), r16_x(t−h)) (lag = h 行), ok_rac 同理.
//     ok / ok_rac 为假时对应字段全 0. J / ric 与可成交无关; group / n / tail 只收真持有的格.
//
//   【尾部】两端组 (顶 / 底) 内更极端的一截, 占该组 tail_frac(j) (= 整截面 2.5% / 1% / 0.25%), j 越大越极端; 阈值按 r16 定 (tail_thr),
//     与 group_of 的组边界同口径. 尾部集合嵌套 (组 ⊃ 尾 0 ⊃ 尾 1 ⊃ 尾 2) = 成员层级 (Pos.hpp InRank), 一次链回走同出各级.
//
//   【分块流式】超大张量沿 T 切块 (Span; 块首恒在段首, Hold 只看段内行): 统计行 [t_lo, T − t_back), 前带只给因子回看 /
//     rAC lag / 交接链 (≥ 回看 + hold_reach + kChainDays 日), 后带只给续持 / 平仓行冲击 (≥ hold_reach); 两者按整日对齐. 分块 ≡ 整张量 (逐日 Sum 按绝对日拼回).
//   【视图】Plane (因子平面) · Batch (C 个同形候选; 交互 C = 1) · Mode (评估口径, 逐根) ⇄ Labels (持有期 hd 与其标签 l[] + 共用的 eo 同处; 同块各根共用) · Span.
//     流程 (evaluate / run_batch / stat_eval) 收 Mode: 秩收口径与方向, 行核的持有期几何收调仓时刻, 折进二级收收益口径, 行核不收口径.
//   【数值】整数和精确 (r16 ≤ 65534, A ≤ kMaxA); 浮点和两后端求和序不同, 走对拍容差. Row 以 ok 标有效, 独立 rIC 线无效记 NaN.
//   【一份公式】契约公式标 HOST_DEV (lib/base/os/HostDev.hpp): CPU / GPU 两后端直接调用这一份, 后端只剩访存与并行.
//   【precise-math】依赖受控浮点, 编进 -fno-fast-math TU.
#pragma once

#include "lib/factor/contract/Contract.hpp"
#include "lib/math/order/Ord.hpp"
#include "lib/rule/Label.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace factor::stat {

// ---- 常量 ----
inline constexpr int kGroups = 20;              // 分组数 (等分 pct rank)
inline constexpr int kMaxA = 8192;              // 资产轴上限 (GPU 一行一 block 的片上排序容量)
inline constexpr uint16_t kRankNone = 0xFFFF;   // r16 无效
inline constexpr int kRankMax = 65534;          // r16 = round(pct · kRankMax) ∈ [0, kRankMax]
inline constexpr unsigned kNoKey = 0xFFFFFFFFu; // 排序键的"无效"哨兵 (有限 float 的保序键 ≤ 0xFF800000, 不冲突)
static_assert(rule::kLastAnchorRow + 5 == kSegMax, "末个可成交锚点 = 收盘集合竞价 (末 3 分钟) 前一分钟的起始");
// TS 口径根 TsRankRoll 的窗长 (行) = ≤ kMaxD 行的最大整交易日数
constexpr int ts_norm_d(int seg) { return kMaxD / seg * seg; }

// ---- 多空两端 / 方向 ----
enum End : int { kTop = 0,
                 kBot = 1 };
inline constexpr int kEnds = 2;
enum Dir : int { kFwd = 0,
                 kRev = 1 };
// 端 e 的组号 (G20 / G1)
HOST_DEV inline constexpr int end_group(int e) { return e == kTop ? kGroups - 1 : 0; }
HOST_DEV inline constexpr int group_end(int g) { return g == end_group(kTop) ? kTop : g == end_group(kBot) ? kBot
                                                                                                           : -1; }
// 建仓可成交码 (features lb_entry_ok): 价点可买 | 可卖. 做多建仓要可买, 名义平仓要可卖
inline constexpr uint8_t kEoBuy = 1, kEoSell = 2;
// 【涨跌停都不交易】因子评估口径: 价点封涨停 (不可买) 或封跌停 (不可卖) → 两侧都不成交 (封涨停不卖, 封跌停不买); 装载时一次改码 (Load eo_cell),
//   其后各核照读两位. 标签 lv 的平仓顺延按落盘口径 (只顺延卖不出的), 整批平仓恰落在封涨停价点时仍按该价实现
HOST_DEV inline constexpr uint8_t eo_no_limit(uint8_t c) { return c == (kEoBuy | kEoSell) ? c : uint8_t{0}; }

// ---- 口径 ----
enum class Frame : uint8_t { Cs,
                             Ts };
inline constexpr const char *frame_name(Frame f) { return f == Frame::Cs ? "CS" : "TS"; }

// ---- 收益口径 (【收益 Ret】) ----
enum class Ret : uint8_t { Excess,
                           Abs };
inline constexpr const char *ret_token(Ret r) { return r == Ret::Excess ? "excess" : "absolute"; } // 因子文件 type / run.ret 的写法
inline constexpr const char *ret_name(Ret r) { return r == Ret::Excess ? "超额" : "绝对"; }        // 显示

// ---- 评估口径: 一个根怎么评 (口径 × 方向 × 收益口径 × 调仓时刻; 与标签无关, 逐根给) ----
struct Mode {
  Frame f = Frame::Cs;
  Dir d = kFwd;
  Ret r = Ret::Excess;
  rule::HoldRows at; // 各持有期的调仓时刻 (【调仓时刻】; 缺省每行一批)
  bool operator==(const Mode &) const = default;
};

// ---- 持有期集合在层上 (几何见 lib/rule/Label.hpp Hold) ----
inline rule::Holds holds_on(int seg) {
  rule::Holds s;
  for (int i = 0; i < rule::kHoldCount; ++i)
    if (hold_ok(static_cast<rule::HoldId>(i), geo_of(seg)))
      s = s.with(static_cast<rule::HoldId>(i));
  return s;
}
inline void assert_holds(const rule::Holds &hd, int seg) {
  assert(hd.n >= 1 && hd.n <= rule::kHoldCount);
  for (int i = 0; i < hd.n; ++i)
    assert(hold_ok(hd.k[i], geo_of(seg)) && "持有期在本层不合法 (分钟型须是行长整数倍且尾部不吞整段; 日层无 close)");
  (void)seg;
}
// 最长持有期的行数 (rAC 的 lag / 续持前看 / 前一批的链; 分块前后带都按它)
inline int hold_reach(const rule::Holds &hd, int seg) {
  int m = 0;
  for (int i = 0; i < hd.n; ++i)
    m = std::max(m, hold_on(hd.k[i], geo_of(seg)).h);
  return m;
}

// ---- 输入: 一个持有期的标签 = [T][A] 平面的指针 (宿主或设备, 由后端定); 建仓可成交码 eo 各持有期共用, 在 Labels ----
struct Label {
  const uint16_t *lv = nullptr;       // 做多收益 fp16 位 (毛, 顺延)
  const uint16_t *nv = nullptr;       // 名义收益 fp16 位 (只偏移型; 锚点型空)
  const uint8_t *m = nullptr;         // 有效位
  const uint16_t *ry = nullptr;       // 做多收益逐行 r16 (后端 prep_label 填; 与因子无关, 常驻期一次)
  const float *mk = nullptr;          // [T] 池基准 (逐行, 不随格偏; 装载时一次)
  const float *cap = nullptr;         // [T] 满仓只数 (逐行, 不随格偏; 与 mk 同时算)
  HOST_DEV Label at(size_t i) const { // 格平面偏到第 i 格 (行首 = t·A); mk / cap 按行取, 不偏
    return {lv + i, nv ? nv + i : nullptr, m + i, ry ? ry + i : nullptr, mk, cap};
  }
};
// 账只需逐格标签; 截面统计另有逐行池属性 mk / cap (Book.hpp pool_mean)。
struct LabelData {
  std::vector<uint16_t> lv, nv;
  std::vector<uint8_t> m;
  Label at(size_t i) const { return {lv.data() + i, nv.empty() ? nullptr : nv.data() + i, m.data() + i}; }
};
struct LabelPlanes : LabelData {
  std::vector<float> mk, cap;
  void assign(size_t T, size_t A, bool nom) {
    lv.assign(T * A, 0), m.assign(T * A, 0), mk.assign(T, 0.f), cap.assign(T, 0.f);
    nom ? nv.assign(T * A, 0) : nv.clear();
  }
  size_t A() const { return lv.size() / mk.size(); }
};
// 平面 p 自第 t0 行起的契约视图 (ry 是与 p 同形的整平面, 同偏; 空 = 未预处理)
inline Label label_of(const LabelPlanes &p, const uint16_t *ry = nullptr, size_t t0 = 0) {
  const size_t o = t0 * p.A();
  Label l = p.at(o);
  l.ry = ry ? ry + o : nullptr;
  l.mk = p.mk.data() + t0, l.cap = p.cap.data() + t0;
  return l;
}

// ---- 视图 ----
inline constexpr int kMaxBatch = 128; // 一批候选上限 (GPU 走 kernel 参数区: 128 × 16 B = 2 KB)
struct Plane {                        // 因子平面 [T][A]: 值 + 有效位
  const float *v = nullptr;
  const uint8_t *m = nullptr;
};
struct Batch { // C 个同形候选 (同池 g / 同口径 / 同方向 / 同标签集); 交互 = 1
  int C = 0;
  Plane x[kMaxBatch];
};
struct Labels { // l[i] ↔ hd.k[i]; eo = 各持有期共用的建仓可成交码平面
  rule::Holds hd;
  const uint8_t *eo = nullptr;
  Label l[rule::kHoldCount];
};
struct Span { // 块形 + 层几何 + 分块流式; 整张量 t_lo = t_back = 0
  int T = 0, A = 0;
  Geo g;
  int t_lo = 0, t_back = 0;
  HOST_DEV size_t n() const { return static_cast<size_t>(T) * A; }
  HOST_DEV int t_hi() const { return T - t_back; } // 统计行 [t_lo, t_hi)
  HOST_DEV int rows() const { return t_hi() - t_lo; }
  HOST_DEV int days() const { return rows() / g.S; } // 统计日数 (二级逐日 Sum 的条数)
};

// 秩平面按采样行密排。行统计需要全轴; 只调仓可直接在每日同一行采样。
struct RankGrid {
  int first = 0, step = 1;
  static RankGrid daily(const Span &s, int row) {
    assert(row >= 0 && row < s.g.S);
    return {row, s.g.S};
  }
  HOST_DEV int time(int i) const { return first + i * step; }
  HOST_DEV int index(int t) const {
    if (step == 1)
      return t;
    assert(t % step == first);
    return t / step;
  }
  int rows(const Span &s) const { return s.T / step; }
  size_t cells(const Span &s) const { return s.n() / step; }
};

inline void assert_span(const Span &s) {
  assert(s.T >= 1 && s.A >= 1 && s.A <= kMaxA && static_cast<long long>(s.T) * s.A < (1LL << 31));
  assert(is_seg(s.g.S) && geo_of(s.g.S).N == s.g.N && geo_of(s.g.S).M0 == s.g.M0 && "Span::g 须是 kGeos 之一");
  assert(s.t_lo >= 0 && s.t_back >= 0 && s.t_lo < s.t_hi());
  assert(s.T % s.g.S == 0 && s.t_lo % s.g.S == 0 && s.rows() % s.g.S == 0 && "块与统计行按整日对齐");
}
// prepped = ry 已由 prep_label 填 (评估入口); 假 = 只要标签 + 掩码 (宿主输入). seg = 因子所在层
inline void assert_labels(const Labels &L, int seg, bool prepped) {
  assert_holds(L.hd, seg);
  assert(L.eo && "缺建仓可成交码");
  for (int i = 0; i < L.hd.n; ++i)
    assert(L.l[i].lv && (!hold_offset(L.hd.k[i]) || L.l[i].nv) && L.l[i].m && L.l[i].mk && L.l[i].cap && (!prepped || L.l[i].ry) && "标签不全 / 未预处理 (prep_label)");
}

// ---- 尾部 (见文件头【尾部】) ----
inline constexpr int kTails = 3;
inline constexpr int kLevels = 1 + kTails; // 端组的成员层级: 0 = 整组, 1 + j = 尾部 j
// 尾部 j 占端组的比例 (j 越大越极端)
HOST_DEV inline constexpr float tail_frac(int j) { return j == 0 ? 0.5f : j == 1 ? 0.2f
                                                                                 : 0.05f; }
// 层级 l 占端组的比例 (满仓 cap · level_frac)
HOST_DEV inline constexpr float level_frac(int l) { return l == 0 ? 1.f : tail_frac(l - 1); }
// r16 阈值: 顶端 r ≥ ⌈(1 − q)(kRankMax + 1)⌉, 底端 r < ⌈q (kRankMax + 1)⌉, q = tail_frac / kGroups (与 group_of 组边界同口径)
HOST_DEV inline constexpr int tail_thr(int e, int j) {
  const double q = static_cast<double>(tail_frac(j)) / kGroups, span = kRankMax + 1.0, x = (e == kTop ? 1.0 - q : q) * span;
  const int i = static_cast<int>(x);
  return i < x ? i + 1 : i;
}
HOST_DEV inline constexpr bool in_tail(int e, unsigned r, int j) { return e == kTop ? r >= static_cast<unsigned>(tail_thr(kTop, j)) : r < static_cast<unsigned>(tail_thr(kBot, j)); }

// ---- 一级输出: 每 (持有期, 统计行) 一行; 布局见 Fold.hpp StatOut ----
struct Row {
  float ric = 0.f, rac = 0.f;
  float market = 0.f;                  // 池基准 (超额基准; 本行 ok 才填)
  float cap = 0.f;                     // 满仓只数 (本行 ok 才填; 超额改读 ret_as 用)
  float group[kGroups] = {};           // 组的持仓收益 Σe / max(n, cap) (绝对)
  uint16_t n[kGroups] = {};            // 组真持有只数 (A ≤ kMaxA < 65536)
  float tail[kEnds][kTails] = {};      // 两端尾部的持仓收益 Σe / max(n, cap · tail_frac) (绝对)
  uint16_t tail_n[kEnds][kTails] = {}; // 两端尾部真持有只数
  uint8_t ok = 0, ok_rac = 0;
};
// 行内按资产升序, 有效前缀长度 = 各组真持有数之和。
struct HeldCell {
  uint16_t a, g;
  float ret;
};
static_assert(kMaxA <= UINT16_MAX && kGroups <= UINT16_MAX);
// r16 改读成方向 d: 反向 = kRankMax − x (高 = 做多端), 无效不动
HOST_DEV inline uint16_t oriented(uint16_t x, int d) { return x == kRankNone || d == kFwd ? x : static_cast<uint16_t>(kRankMax - x); }

// ---- 共享公式 (HOST_DEV: 两后端同一份) ----

// float → 保序无符号键 (lib/math/order/Ord.hpp)
using math::ord;

// 并列均秩 r16: 段前 less 名、段内 eq 名并列 → 均秩 (0 起) = less + (eq − 1)/2, pct = 均秩 / (n − 1), r16 = round(pct · kRankMax) (全整数);
//   r16_mid2 收 2 · 均秩 (整数): 已有均秩的子截面 (lib/math/order/Rank.hpp mid) 直接用它, 与 r16_of 同一式
HOST_DEV inline uint16_t r16_mid2(long long m2, int n) {
  assert(n >= 2 && m2 >= 0 && m2 <= 2LL * (n - 1));
  const long long num = m2 * kRankMax;
  const long long den = 2LL * (n - 1);
  return static_cast<uint16_t>((2 * num + den) / (2 * den));
}
HOST_DEV inline uint16_t r16_of(int less, int eq, int n) {
  assert(n >= 2 && eq >= 1 && less >= 0 && less + eq <= n);
  return r16_mid2(2LL * less + eq - 1, n);
}

// 分位 ⇄ r16。缺失格的展示哨兵由调用方指定。
inline float rank_of_r16(uint16_t r, float missing = NAN) {
  return r == kRankNone ? missing : static_cast<float>(r) / kRankMax;
}
HOST_DEV inline uint16_t r16_quant(float x) {
  assert(x >= 0.f && x <= 1.f);
  return static_cast<uint16_t>(std::lround(static_cast<double>(x) * kRankMax));
}

// 组号: r16 等分 kGroups 组
HOST_DEV inline int group_of(unsigned r16) {
  const int g = static_cast<int>(r16 * kGroups / (kRankMax + 1));
  return g < kGroups - 1 ? g : kGroups - 1;
}
inline int group_of_r16(uint16_t r) { return r == kRankNone ? -1 : group_of(r); }

// 整数五和 + 计数 (rIC / rAC 的 Pearson 原料)
enum : int { kSn,
             kSx,
             kSy,
             kSxx,
             kSyy,
             kSxy,
             kSums };
HOST_DEV inline void pair_add(unsigned long long *s, unsigned x, unsigned y, bool ok) {
  s[kSn] += ok;
  s[kSx] += ok ? x : 0u;
  s[kSy] += ok ? y : 0u;
  s[kSxx] += ok ? x * x : 0u;
  s[kSyy] += ok ? y * y : 0u;
  s[kSxy] += ok ? x * y : 0u;
}

// 整数五和的 Pearson: 方差 / 协方差全在 64 位整数内精确, 只有最后一步除法/开方是浮点 (两后端逐位一致). ok = n ≥ 2 ∧ vx > 0 ∧ vy > 0
HOST_DEV inline float pearson_int(const unsigned long long *s, bool &ok) {
  const unsigned long long n = s[kSn];
  if (n < 2) {
    ok = false;
    return 0.f;
  }
  const long long vx = static_cast<long long>(n * s[kSxx]) - static_cast<long long>(s[kSx] * s[kSx]);
  const long long vy = static_cast<long long>(n * s[kSyy]) - static_cast<long long>(s[kSy] * s[kSy]);
  const long long cxy = static_cast<long long>(n * s[kSxy]) - static_cast<long long>(s[kSx] * s[kSy]);
  ok = vx > 0 && vy > 0;
  return ok ? static_cast<float>(static_cast<double>(cxy) / std::sqrt(static_cast<double>(vx) * static_cast<double>(vy))) : 0.f;
}

// 持仓分母 = max(只数, cap)
HOST_DEV inline double book_den(double n, double cap) { return n > cap ? n : cap; }
// 一本 n 只 (满仓 cap) 的绝对持仓收益 v 按口径 r 读 (唯一换算式): 超额 = v − n · market / 分母, 绝对 = v
HOST_DEV inline double ret_as(double v, double n, double market, double cap, Ret r) { return r == Ret::Abs ? v : v - n * market / book_den(n, cap); }
// 行 r 的第 k 组 / 端 e 尾部 j / 多空 ½ (G20 − G1) 按口径 ret 读 (不 ok 的行字段全 0, 读出 0)
HOST_DEV inline double group_as(const Row &r, int k, Ret ret) { return ret_as(r.group[k], r.n[k], r.market, r.cap, ret); }
HOST_DEV inline double tail_as(const Row &r, int e, int j, Ret ret) { return ret_as(r.tail[e][j], r.tail_n[e][j], r.market, r.cap * tail_frac(j), ret); }
HOST_DEV inline double ls_row(const Row &r, Ret ret) { return 0.5 * (group_as(r, end_group(kTop), ret) - group_as(r, end_group(kBot), ret)); }

// 一行标签侧的收尾 (两后端同一份): J 上整数五和 s → ric; 组和 gs / gc + 尾部和 ts / tc → group / n / tail / tail_n (绝对); 池基准 market / 满仓 cap 照录.
//   不 ok → r 标签侧字段保持 0
HOST_DEV inline void finish_row(const unsigned long long *s, double market, const double *gs, const int *gc, const double (*ts)[kTails], const int (*tc)[kTails],
                                double cap, Row &r) {
  bool icok = false;
  const float ric = pearson_int(s, icok);
  if (!icok)
    return;
  r.ok = 1;
  r.ric = ric;
  r.market = static_cast<float>(market);
  r.cap = static_cast<float>(cap);
  for (int k = 0; k < kGroups; ++k) {
    r.n[k] = static_cast<uint16_t>(gc[k]);
    r.group[k] = static_cast<float>(gs[k] / book_den(gc[k], cap));
  }
  for (int e = 0; e < kEnds; ++e)
    for (int j = 0; j < kTails; ++j) {
      r.tail_n[e][j] = static_cast<uint16_t>(tc[e][j]);
      r.tail[e][j] = static_cast<float>(ts[e][j] / book_den(tc[e][j], cap * tail_frac(j)));
    }
}

} // namespace factor::stat
