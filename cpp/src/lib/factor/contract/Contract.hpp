// 因子算子语义契约 (三后端唯一共享件之一, 另一件是 lib/factor/contract/OpTable.hpp)
//   【分类】算子 = 核作用在支撑集 S(t,a) 上, 三个正交维度各取一值 (每维穷尽互斥):
//     T 窗 (enum T)    输出在 t 依赖的时间支撑: POINT 当前点 / EXPAND 段内 expanding / ROLL 最近 d 期 / EXPO 最近 kMaxD 期按行龄指数加权
//     A 域 (enum A)    资产支撑: SELF 只看本资产 / ALL 同一时刻全截面 / GROUP 同一时刻组内 (整数组 id 列给组)
//     核类 (Kern)   统计核的代数类: MAP 逐元素变换 / SHIFT 下标平移 / MOMENT 可和分解 (矩族) /
//                   EXTREME 极值及 arg 族 (半群不可逆) / ORDER 序统计 / RECUR 递推
//   类型约束 (非归约核不消费集合, 部分格子空): MAP ⇒ POINT×SELF; SHIFT ⇒ SELF 纯滞后 (不看整窗);
//   RECUR ⇔ EXPO 一一绑定; 归约核 (MOMENT / EXTREME / ORDER) 与窗/域自由组合. 复合算子标主导 (最重) 一级.
//   现库只填积空间里的"十字": SELF×任意窗 (Ts 前缀) ∪ POINT×{ALL, GROUP} (Cs 前缀), 外加 N 元 POINT×SELF (TsLinFix) / {POINT, ROLL}×ALL (CsLinRank*);
//   十字外 (如 EXPAND×GROUP 段内组均值) 是合法格子, 未填; 其命名按计算顺序 TsCs<核> / CsTs<核>.
//   【N 元】元数 N (kNary) 的算子: 2..kLrN 个特征元, 输出 Σ w_i·x̃_i (任一元无效 → 无效); x̃ 按 A 域:
//     SELF x̃ = 原值 (TsLinFix); ALL x̃ = 池内截面秩 pct − 1/2 (CsLinRank*).
//     定权 POINT (TsLinFix / CsLinRankFix): w = 参数 w, 一元一个, 逐行无状态; Σ 一律 double 按元序累加 (三后端同序).
//   【N 元回归】ROLL (CsLinRankRoll): 特征元后接末元回归目标 (h 持有期的做多标签, 表达式不写, 解析时补);
//     窗 = 行 t 收盘时**已实现**的最近 d 个标签行 (Hold::known / Hold::last, lib/rule/Label.hpp), 截面秩化后池化岭回归出 w (见 OpTable 该行).
//   CPU / GPU 具体怎么算 (逐格融合 / scan / van Herk / 直方图 …) 是后端私事, 不进表不进分类.
//
//   【三后端】同名 struct, 三处**完全独立**实现, 不共享一行算法代码 (否则对拍空转):
//     factor::ts::stream::<Name>  factor::cs::stream::<Name>  实盘流式 (逐点因果, O(d) 状态)  ts/Stream.hpp  cs/Stream.hpp
//     factor::ts::cpu::<Name>     factor::cs::cpu::<Name>     挖掘 CPU (整张量向量化批算)     ts/Cpu.hpp     cs/Cpu.hpp
//     factor::ts::gpu::<Name>     factor::cs::gpu::<Name>     挖掘 GPU (CUDA, 向量化)         ts/Gpu.cuh     cs/Gpu.cuh
//   缺任一侧 → 编译错 (各后端末尾的算子类型表 Ops 由 OP_ALL 展开, 分派 / 对拍按下标取, OpTable.hpp).
//   OpTable 的"T 窗"列是**载荷**: 流式 TS struct 带 kT, op_check static_assert 对表;
//   A 域 / 核类是纯语义列, 实现侧不带载荷 (后端怎么算不受表约束).
//
//   【调用形状】三后端同一个 Call (下文): 输入表 xs[0..n) (前三元别名 x/y/z) + 输出 o 的 SoA 指针, 池掩码 g, 形状 T×A (行距恒 A),
//     层几何 geo, 参数 p. 定元算子读 x/y/z (元数不到的槽为空), N 元算子读 xs; g 只 CS 读 (TS 不读, 调用方有就给).
//     架构层只认这一个形状, 算子的特殊性全在算子内部.
//     流式  TS 一资产一个对象: Op(p), Val step(x[kMaxIn], n, t_seg) 逐点推 (资产可晚到, 互不等待; x 前 n 个是输入, 其余槽恒 Val{});
//           CS 一个对象推全部截面: Op op; void step(Call, t) 推第 t 行 (暂存是成员, 跨行复用)
//     CPU   scratch(Call) = 每线程暂存字节; run(Call, Range, ws): TS 的 Range = 资产列 [lo, hi) (全 T 行), CS 的 Range = 行 [lo, hi)
//     GPU   scratch(Call) = 设备暂存字节; run(Call, ws, stream): 整张量
//     暂存由调用方持有 (只增不减), 算子用 Bump 从中切, 内部不分配.
//
//   【数据布局】
//     数组一律 SoA 两平面: 值 float* + 有效位 uint8_t*, 行主序 [T][A] (t*A + a).
//     标量用 Val {v, m}. GPU 侧同 SoA, 不用 AoS.
//     段 = 一个交易日 = S 行 (层几何 Geo, 见下【层几何】; L_1min S = 255: 15 分钟集合竞价 + 240 分钟连续竞价, 竞价段也要有因子值).
//     S 是运行期量 (Call::geo.S). 段内位置 t_seg = t % S (块起点对齐段起点).
//     Expand 窗按段 reset (流式实现在 t_seg = 0 归零); Roll 窗**跨段**不 reset (窗口单位是行, 与日界无关);
//     Expo 窗 = 最近 kMaxD 行 (同 Roll 跨段不 reset, 未满窗取已有前缀), 权 (1−k)^行龄, 按有效格的权和归一.
//     各窗回看都有限 (≤ kMaxD 行) ⇒ 分块评估只要前带盖住回看, 块内值与整张量一致.
//
//   【层几何 Geo】因子在哪一层上算 (L_1min / 分钟箱 n / 日): S / N / M0 三个数, 见 lib/rule/Geo.hpp.
//     Roll 窗未满 (t < d−1) **不是无效**: 窗 = 已有前缀 [max(0, t−d+1), t], 同公式 (expanding 直到满窗);
//     TsDelayRoll / TsDeltaRoll 的滞后夹到序列头: 取 x_{max(t−d, 0)}, 满窗后与 x_{t−d} 无缝衔接.
//     窗内位置 (Wma 权 / Arg 距今期数) 以**最新一格 = d−1** 锚定, 未满窗时最旧格的位置 = d−n, 三后端同口径.
//
//   【截面池 g】CS 算子 (A 域 ALL / GROUP) 与 Stat 多收一张池掩码 g (uint8 [T][A], 流式 = 一行 [A]; 特征库 cs_valid 列
//     = 当日在池, 整日常量; 必填非空). TS 算子没有池概念 (只有张量并集), 不读 g, 跨进出池的历史照常算.
//     样本集 S_t = {a : g ∧ 输入有效}: 截面统计量 (μ/σ/分位/直方图/β/组统计) **只由池内算出**, 池内资产结果与"只喂池内"逐位相同.
//     输出 = 对每个输入有效的资产, 把池内统计量作用在它自己的 x 上 (池外资产零成本拿到公允值: 在池内有序样本里定位 = 在池内找最像的,
//     (x−μ)/σ / x−α−βy 连续外推); 广播型整行同值. GROUP: 组内池成员的统计量, 该组当天无池内成员 → 回退全池统计量.
//     池外格的掩码由算子自己给 (输入有效 ∧ 统计量存在), 评估器不二次门控; Stat 只看 g 为真的格.
//
//   【数值 / 退化契约】全程 branchless, 任何后端都不产 NaN / inf. 退化**不置无效**, 给该统计量的连续极限 / 中性值
//   (与 CS 池外资产"池内统计量连续外推"同一思路: 掩码只表达"这一格的输入有没有", 不表达"统计量好不好算";
//   TS 窗 / 段内一个有效样本都没有 = 没有输入, 无效, 不是退化):
//     1. 入口: 落盘用 NaN 表缺失 → Val{0, false}. 之后 v 恒为有限值.
//     2. 全并列判据 = **精确** spread(lo, hi) = hi > lo (Std/Skew/Kurt/Z/Corr/Beta/Resid; 序统计族不用判据, 见【序统计】).
//        比的是同一份 fp32 输入的极值, 无舍入 → 三后端逐位一致, 且与量级无关: 价格 50 元窗内一跳 0.01 有离散度;
//        常值窗哪怕滑窗累加器残留 1e-14 也判全并列 (GPU 侧用"最近变动位置 > 窗内首个有效位置"等价实现, 无需减法).
//     3. 相消判据 den_ok(): 分母相对两侧量级 < kRelEps (Imb/Hhi/WMean 的 Σ ≈ 0 是数值无意义, 不是并列).
//        这是唯一保留阈值的判据; 恰落在阈值带内的输入三后端可能不一致, 造数刻意避开.
//     4. 逐点除法 (Div/Recip): 三后端同序 IEEE 运算, 直接判 y ≠ 0.
//     5. **没有分母钳位**: 退化走 select 给中性值, 非退化分母原样; 绝对 eps 钳位只会在小量级输入上把正确值改错.
//     6. 中性值表 (n = 窗/截面内有效样本数, TS 下 n ≥ 1 (n = 0 见第 7 条); "全并列" 指 spread 为假; 判据只决定 select 哪支, 掩码不动):
//          Std                  n < 2 或全并列 → 0                Skew (n < 3) / Kurt (n < 4) / 全并列 → 0
//          Z                    σ 退化 → 0 (x = μ)               Cov (n < 2) / Corr (无离散度) / Beta (y 无离散度) / Slope (n < 2) → 0
//          Resid                y 无离散度 → β = 0, 即 x − μ^x    Rank   全并列或 n ≤ 1 → 0.5 (pct_of 自然给出, 见【序统计】)
//          Hhi                  Σx 相消 → 1/n (均匀的极限)        Entropy 有样本而无正样本 → 0 (单样本熵 = 0 的极限)
//          WMean                Σy 相消 → Σx/n (等权的极限)
//          Imb                  和相消 → 0                       Div / Recip  除数 0 → 0;  Pow  底数 0 → 0 (含负次幂)
//          LogRatio             比值夹到 [ε, 1/ε] (ε = kRelEps): x ≤ 0 → −kLogCap, y ≤ 0 → +kLogCap, 双非正 → 0
//          CS 同表: 空池行广播 0, Winsor → x 原值, Z → 0, Resid → x − μ^x, Rank / GroupRank → 0.5 (池外格见【序统计】),
//                   NormRank → Φ⁻¹(0.5) = 0, Bucket → floor(0.5·k), GroupMean 组空 → 全池, 全池空 → 0.
//                   Group*: 组 id 格有效但 < 0 (未知行业) = 无组 → 以全池为组 (GroupMean 全池均值, GroupRank 全池分位, GroupResid 按全池去均值);
//                           只有组 id 格**无效**才无效.
//     7. 掩码为假**只剩**五种来源 (消费端只看 m; m = false 时 v = 0):
//          a. 入口 NaN (第 1 条);
//          b. 逐点算子的输入格无效 (含 TsMask y ≤ 0 —— 它的用途就是把点踢出下游窗);
//          c. 相对型算子 (Ts Z / Rank / Resid; Cs Z / Rank / NormRank / Winsor / Bucket / Resid / Group*) 描述的是
//             资产自身这一格, 该格 x_t (二元还要 y_t, 分组还要组 id 格) 无效即无效; 窗内其余样本无效不影响;
//          d. 出口溢出 (inf) 由 mk() 转成无效 —— 溢出是数据属性, 不是 bug;
//          e. TS 窗 / 段内算子 (Sum / Mean / Std … / Max / Min / Arg* / Wma / Slope / Quantile / Hhi / Entropy / Cov / Corr / Beta / WMean / Ema)
//             的窗 / 段内一个有效样本都没有 (TsMask 掩光的窗、整段缺失的叶): 没有输入可统计, 不给 0 冒充数值.
//     8. 累加: CPU 用 double; GPU 幂和用 double, 按段/按块分块, 禁全局长 cumsum.
//     9. 输出 float (挖掘侧量化到 fp16 前需 clamp 到 ±65504).
//
//   【对拍】掩码逐位相等, 且有效位上 |Δ| ≤ atol + rtol·max(|a|,|b|).
//
//   【precise-math】本模块依赖受控浮点语义, 必须编进 -fno-fast-math TU (CMake MATH_PRECISE).
#pragma once

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

#include "lib/base/os/HostDev.hpp" // HOST_DEV: 两后端共用的契约公式 (stat/Contract.hpp【一份公式】)
#include "lib/math/fit/Lsq.hpp"    // N 元回归的岭解 (lr_solve)
#include "lib/rule/Geo.hpp"
#include "lib/rule/Label.hpp" // HoldId / Hold (N 元回归的目标持有期)

namespace factor {

namespace lsq = math::lsq;

inline constexpr int kMaxIn = 8;        // 算子输入上限 (N 元回归: 至多 kLrN 个特征元 + 末元回归目标)
inline constexpr int kNary = -1;        // OpTable 元数列的 N 元 (元数由表达式定)
inline constexpr int kLrN = kMaxIn - 1; // N 元的特征元上限

// ---- 运行期参数 (每个算子只读 OpTable 里声明的字段) ----
struct Param {
  int d = 0;                      // 窗长 / 滞后 (期 = 本层的行)
  float k = 0.f;                  // 阈值 / 桶数 / EMA 系数 / 分位 / 岭强度
  float k2 = 0.f;                 // 第二阈值 (TodMask 上界)
  rule::HoldId h = rule::kHoldT1; // 回归目标的持有期 (只 N 元回归)
  float w[kLrN] = {};             // 各特征元的权 (前 N 个有效; 只 N 元定权)
};

// ---- 常量 ----
inline constexpr float kRelEps = 1e-6f;               // 相消退化阈值 (den_ok; LogRatio 的饱和比值 ε)
inline constexpr float kLogCap = 13.815510557964274f; // −ln kRelEps: LogRatio 的饱和上界 (比值夹到 [ε, 1/ε])
inline constexpr int kNoGroup = -2;                   // 组 id: 有效但为负 (未知行业) = 无组, 以全池为组 (三后端同义)
inline constexpr int kMaxGroup = 1024;                // 分组列 id 上限 (三后端同一上限; GPU 用作片上槽数)
inline constexpr int kTileA = 128;                    // CPU 资产列块宽: TS 有状态算子的状态容量 / evaluator 的 TS 任务宽上限 / 融合块宽 (⇄ GPU 块宽 kCB, Contract.cuh)

// ---- 层几何 (见文件头【层几何 Geo】; 定义在 lib/rule/Geo.hpp) ----
using rule::Geo;
using rule::geo_of;
using rule::is_seg;
using rule::kGeoCount;
using rule::kGeos;
using rule::kSegMax;
inline constexpr int kMaxD = 255;  // 窗长 / 滞后 d 的上限 (行, 各层同一个): 长窗口应降到更粗的层上做, 不在细层上拉长
inline constexpr int kMaxOps = 40; // 一个表达式的算子节点数上限 (复用的子式只计一次, = expr::Expr::n_ops)
// ---- 调用形状 (文件头【调用形状】; 指针是宿主还是设备地址由后端定) ----
struct In {
  const float *v = nullptr;
  const uint8_t *m = nullptr;
};
struct Out {
  float *v = nullptr;
  uint8_t *m = nullptr;
};
struct Call {
  In x, y, z;                 // = xs 前三元 (定元算子读这三个名字; 元数不到的槽为空)
  In xs[kMaxIn];              // 输入表 (前 n 个有效; N 元算子读它)
  int n = 0;                  // 输入数
  const uint8_t *g = nullptr; // 截面池掩码 [T][A] (CS 必填, TS 不读)
  Out o;                      // 输出 [T][A], 不与输入重叠
  int T = 0, A = 0;           // 行数 / 列数 (= 行距)
  int t0 = 0;                 // 行 0 的全局行号: 只有逐点算子接受非 0 (融合块), 段内位置 = (t0 + t) % geo.S
  Geo geo;
  Param p;
};
// 输入表 in[0..n) 装进 Call (xs 全收, x / y / z 取前三元)
inline void bind_in(Call &c, const In *in, int n) {
  assert(n >= 0 && n <= kMaxIn);
  c.n = n;
  for (int i = 0; i < n; ++i)
    c.xs[i] = in[i];
  c.x = n > 0 ? in[0] : In{};
  c.y = n > 1 ? in[1] : In{};
  c.z = n > 2 ? in[2] : In{};
}
// CPU 一次 run 负责的区间: TS = 资产列 [lo, hi), CS = 行 [lo, hi)
struct Range {
  int lo = 0, hi = 0;
};
// 暂存切分: 同一段切分代码两用 —— base 为空只计字节 (scratch 求大小), 否则按序切出 64B 对齐的指针 (run).
// 只做指针算术不解引用, 设备地址同样可切
struct Bump {
  char *base = nullptr;
  size_t used = 0;
  template <class E>
  E *take(size_t n) {
    used = (used + 63) & ~static_cast<size_t>(63);
    E *r = base ? reinterpret_cast<E *>(base + used) : nullptr;
    used += n * sizeof(E);
    return r;
  }
};
// 宿主 SoA 平面 [T][A] (值 + 有效位, 拥有; In / Out 是它的视图): 对拍造数 / CPU evaluator 槽池 / 引擎宿主平面同一型
struct HostPlane {
  std::vector<float> v;
  std::vector<uint8_t> m;
  void resize(size_t n) { v.assign(n, 0.f), m.assign(n, 1); }
  // 只保证尺寸, 不清 (输出缓冲跨算子复用: 契约是后端写满每格, 清零 + 首次触页不该混进算子计时)
  void ensure(size_t n) {
    if (v.size() != n)
      resize(n);
  }
};
// 每线程暂存 (算子 scratch 声明的字节数, Bump 在其上切): 只增不缩, 返回 64B 对齐首址 (Bump 的对齐以它为基)
struct Arena {
  std::vector<char> buf;
  void *get(size_t n) {
    if (buf.size() < n + 64)
      buf.resize(n + 64);
    const uintptr_t p = reinterpret_cast<uintptr_t>(buf.data());
    return reinterpret_cast<void *>((p + 63) & ~static_cast<uintptr_t>(63));
  }
};

// CPU 列循环: 暂存 / 输入 / 输出三块互不重叠 (暂存由调用方另给; Call::o 不与输入重叠), 故每次迭代只写本格 ([a] / [r + a])、
// 所读不被本循环写的循环, 迭代间无依赖 —— 告诉向量化器, 免掉逐行的运行期别名检查 (状态数组一多, 检查要么超限退回标量,
// 要么每行几十次比较吃掉向量化收益). 它同时**强制**向量化: 体内有 libm 调用 / 按数据下标查表 / 写表的循环不用
// (逐 lane 标量化反而更慢, 见 ts/Cpu.hpp TsLog)
#if defined(__clang__)
#define FACTOR_COLS _Pragma("clang loop vectorize(assume_safety)")
#else
#define FACTOR_COLS
#endif

// ---- 逐点链融合程序 (Dag 产出, CPU / GPU evaluator 执行; 只装定元 POINT × SELF 算子 (≤ 3 元), 每步结果过 mk 与单算子逐位同) ----
inline constexpr int kFuseIn = 8, kFuseLen = 16; // 外部输入 / 步数上限 (GPU 走 kernel 参数区)
struct FuseStep {
  int op = -1;     // OpTable 行序下标 (= expr::kOps 下标)
  int arg[3] = {}; // ≥ 0: 外部输入 arg; < 0: 第 ~arg 步的结果; 元数不到的槽不读
  Param p;
};
struct Fuse {
  int n = 0; // 步数 (0 = 非融合); 拓扑序, 末步 = 输出
  FuseStep s[kFuseLen];
};

// ---- 三维分类 (OpTable 三列; 列名 = 枚举名 = 行字段名, 全库统一叫 T / A; 流式 TS struct::kT 对表) ----
enum class T { POINT,
               EXPAND,
               ROLL,
               EXPO };
enum class A { SELF,
               ALL,
               GROUP };
enum class Kern { MAP,
                  SHIFT,
                  MOMENT,
                  EXTREME,
                  ORDER,
                  RECUR };
// 三维分类的名 (算子表 / operators.json 同一写法)
inline constexpr const char *t_name(T t) {
  constexpr const char *kNames[] = {"POINT", "EXPAND", "ROLL", "EXPO"};
  return kNames[static_cast<int>(t)];
}
inline constexpr const char *a_name(A a) {
  constexpr const char *kNames[] = {"SELF", "ALL", "GROUP"};
  return kNames[static_cast<int>(a)];
}
inline constexpr const char *kern_name(Kern k) {
  constexpr const char *kNames[] = {"MAP", "SHIFT", "MOMENT", "EXTREME", "ORDER", "RECUR"};
  return kNames[static_cast<int>(k)];
}

// ---- ROLL 窗长下限 (parse 拒收更短的 d, Search 的 d 区间由它起): 窗内样本不足时统计量按【退化】第 6 条恒为中性值 ----
//   2: d = 1 时 Std / Z / Cov / Corr / Beta / Resid / Slope / ArgMax / ArgMin 恒 0, Rank 恒 0.5; 偏度 3 / 峰度 4 同理.
//   表外 = 1: d = 1 时 Sum / Mean / Max / Min / Wma / WMean / Quantile 即 x 本身 ("不加窗" 是合法的搜索点); SHIFT 与 N 元回归 (窗 = 标签行) 本就有意义.
//   表内名字须是 OpTable 的 ROLL 行 (Expr.hpp 编译期对表)
struct RollDMin {
  std::string_view name;
  int d;
};
inline constexpr RollDMin kRollDMin[] = {{"TsStdRoll", 2}, {"TsZRoll", 2}, {"TsCovRoll", 2}, {"TsCorrRoll", 2}, {"TsBetaRoll", 2}, {"TsResidRoll", 2}, {"TsSlopeRoll", 2}, {"TsArgMaxRoll", 2}, {"TsArgMinRoll", 2}, {"TsRankRoll", 2}, {"TsSkewRoll", 3}, {"TsKurtRoll", 4}};
inline constexpr int roll_d_min(std::string_view name) {
  for (const RollDMin &r : kRollDMin)
    if (r.name == name)
      return r.d;
  return 1;
}

// ---- 值域 (OpTable in / out 列 = 自变量 / 因变量值域; 机器可读, 表里不手写值域 LaTeX) ----
//   同一套枚举两头用: 子节点的 out 对父算子对应元的 in 逐元查 (parser, 不点算子名):
//     严格域 (dom_strict: INT, 越界 = 算子内部 assert) → 子.out 须 ⊆ in (dom_sub), 特征叶按数据逐格查 (dom_holds);
//     其余域是语义声明 (越界格按【退化】规则给中性值 / 饱和值), 不能静态否决 (Σ 正量的 out 只能写 REAL),
//     只用于渲染签名与算子表.
//   只表达能写成集合的约束 (y ≠ 0 之类写 REAL); out 只按算子自身声明, 不随输入推导
//   (透传 Mask / Where / Delay 与取大取小写 REAL). 表格 / JSON 渲染用 dom_tex / dom_name.
//   Expr 另用: 离散 (dom_discrete) 不能作因子归一算子的输入 (分位只有几个取值, 20 组填不满);
//   BCAST 抹掉截面变异 (每 t 全资产同值), 沿 A 变异按结构推 (Expr.hpp varies_a).
enum class Dom { REAL,   // ℝ (首项 = 0: in[] 数组未写的元默认 REAL)
                 NONNEG, // ℝ≥0 (含整数计数: ArgMax 等期数)
                 POS,    // ℝ>0 (只作输入要求: 对数 / 熵; 无算子能保证输出 > 0, 只特征叶可满足)
                 UNIT,   // [0,1] (分位 / 占比)
                 SIGNED, // [−1,1] (相关 / 失衡)
                 BIN,    // {0,1} 指示
                 SIGN3,  // {−1,0,1}
                 INT,    // 非负小整数 [0, kMaxGroup) (桶号 / 组 id)
                 BCAST,  // ℝ 且截面广播 (同一 t 全资产同值)
                 RET };  // ℝ>−1 (收益率: 1 + x > 0)
inline constexpr bool dom_discrete(Dom d) { return d == Dom::BIN || d == Dom::SIGN3 || d == Dom::INT; }
inline constexpr bool dom_strict(Dom d) { return d == Dom::INT; } // 作 in 时必须静态 / 按数据保证 (组 id 越界 = assert)
// 集合包含 child ⊆ need
inline constexpr bool dom_sub(Dom child, Dom need) {
  if (child == need || need == Dom::REAL)
    return true;
  switch (need) {
  case Dom::NONNEG:
    return child == Dom::POS || child == Dom::UNIT || child == Dom::BIN || child == Dom::INT;
  case Dom::UNIT:
    return child == Dom::BIN;
  case Dom::SIGNED:
    return child == Dom::UNIT || child == Dom::BIN || child == Dom::SIGN3;
  case Dom::INT:
    return child == Dom::BIN;
  case Dom::SIGN3:
    return child == Dom::BIN;
  case Dom::RET:
    return child == Dom::NONNEG || child == Dom::POS || child == Dom::UNIT || child == Dom::BIN || child == Dom::INT;
  case Dom::REAL:
  case Dom::POS:
  case Dom::BIN:
  case Dom::BCAST:
    return false;
  }
  return false;
}
inline constexpr const char *dom_name(Dom d) {
  switch (d) {
  case Dom::REAL:
    return "REAL";
  case Dom::NONNEG:
    return "NONNEG";
  case Dom::POS:
    return "POS";
  case Dom::UNIT:
    return "UNIT";
  case Dom::SIGNED:
    return "SIGNED";
  case Dom::BIN:
    return "BIN";
  case Dom::SIGN3:
    return "SIGN3";
  case Dom::INT:
    return "INT";
  case Dom::BCAST:
    return "BCAST";
  case Dom::RET:
    return "RET";
  }
  return "?";
}
static_assert(kMaxGroup == 1024, "dom_tex(INT) 的字面上限须随 kMaxGroup 改");
inline constexpr const char *dom_tex(Dom d) {
  switch (d) {
  case Dom::REAL:
    return R"tex(\mathbb{R})tex";
  case Dom::NONNEG:
    return R"tex(\mathbb{R}_{\ge 0})tex";
  case Dom::POS:
    return R"tex(\mathbb{R}_{>0})tex";
  case Dom::UNIT:
    return R"tex([0,1])tex";
  case Dom::SIGNED:
    return R"tex([-1,1])tex";
  case Dom::BIN:
    return R"tex(\{0,1\})tex";
  case Dom::SIGN3:
    return R"tex(\{-1,0,1\})tex";
  case Dom::INT:
    return R"tex(\{0..1023\})tex";
  case Dom::BCAST:
    return R"tex(\mathbb{R}\ (\mathrm{bcast}))tex";
  case Dom::RET:
    return R"tex((-1,\infty))tex";
  }
  return "?";
}
// OpTable in 列的写法: 按元数选 OP_IN0..3, 逐元给 Dom (展开成 Dom[3] 的聚合初始化, 未写的元 = REAL);
// N 元写 OP_INN, 全部特征元同一 Dom (存在 in[0])
#define OP_IN0() \
  {              \
  }
#define OP_IN1(a) {factor::Dom::a}
#define OP_IN2(a, b) {factor::Dom::a, factor::Dom::b}
#define OP_IN3(a, b, c) {factor::Dom::a, factor::Dom::b, factor::Dom::c}
#define OP_INN(a) {factor::Dom::a}

// ---- 参数域 (OpTable k 列): k 的值域按算子声明; d 由 T 窗决定 (ROLL 必有且仅 ROLL 有), k2 只随 TOD, h / w 只随 N 元 (ROLL / POINT) ----
//   参数集合因此完全由 (T, KDom, 元数) 推出 (params_str), 表里不单列参数名
enum class KDom { NONE,          // 无 k
                  ANY,           // k ∈ ℝ
                  GE0,           // k ≥ 0
                  GT0,           // k > 0
                  OPEN01,        // 0 < k < 1
                  OPEN0_CLOSED1, // 0 < k ≤ 1
                  OPEN0_HALF,    // 0 < k < 1/2
                  POSINT_GROUP,  // 正整数 ≤ kMaxGroup (桶数, 输出可作组 id)
                  TOD };         // 0 ≤ k < k2 ≤ S, 皆整数 (TsTodMask; 唯一带 k2 的域; S = 本层每段行数)
inline constexpr bool has_d(T t) { return t == T::ROLL; }
inline constexpr bool has_k(KDom k) { return k != KDom::NONE; }
inline constexpr bool has_k2(KDom k) { return k == KDom::TOD; }
inline constexpr bool has_h(T t, int arity) { return arity == kNary && t == T::ROLL; }
inline constexpr bool has_w(T t, int arity) { return arity == kNary && t == T::POINT; }
inline constexpr const char *params_str(T t, KDom k, int arity) {
  if (has_h(t, arity))
    return "d,k,h"; // N 元回归恒有 k (Expr table_consistent)
  if (has_w(t, arity))
    return "w"; // N 元定权恒无 k (同上)
  if (has_d(t))
    return has_k(k) ? "d,k" : "d";
  return has_k2(k) ? "k,k2" : (has_k(k) ? "k" : "");
}
// k 的值域 LaTeX (TOD 整段自带 k / k2 占位符, 见 Expr.hpp operand_tex)
inline constexpr const char *kdom_tex(KDom k) {
  switch (k) {
  case KDom::NONE:
    return "";
  case KDom::ANY:
    return R"tex(\mathbb{R})tex";
  case KDom::GE0:
    return R"tex(\mathbb{R}_{\ge 0})tex";
  case KDom::GT0:
    return R"tex(\mathbb{R}_{>0})tex";
  case KDom::OPEN01:
    return R"tex((0,1))tex";
  case KDom::OPEN0_CLOSED1:
    return R"tex((0,1])tex";
  case KDom::OPEN0_HALF:
    return R"tex((0,\,1/2))tex";
  case KDom::POSINT_GROUP:
    return R"tex(\mathbb{Z}_{+})tex";
  case KDom::TOD:
    return R"tex(t_D \in \{0..S-1\};\; 0 \le k{=}⟨k⟩ < k_2{=}⟨k2⟩ \le S)tex";
  }
  return "?";
}

// ---- 值 + 有效位 ----
struct Val {
  float v = 0.f;
  bool m = false;
};

// 入口: 非有限 → 无效. 落盘 NaN 在此转成 {0, false}, 之后全链路无 NaN
inline Val in(float x) { return std::isfinite(x) ? Val{x, true} : Val{0.f, false}; }
// 出口: 无效或非有限 (溢出) → {0, false}
inline Val mk(double v, bool m) {
  const float f = static_cast<float>(v);
  const bool ok = m && std::isfinite(f);
  return Val{ok ? f : 0.f, ok};
}

// ---- 退化判据 (三后端必须用同一式) ----
// 全并列: lo/hi = 有效样本极值. 精确比较, 无阈值
inline bool spread(float lo, float hi) { return hi > lo; }
// 相消: den 相对于两侧量级 scale
inline bool den_ok(double den, double scale) { return std::fabs(den) > static_cast<double>(kRelEps) * (scale + 1e-30); }
// 对数比 ln(clamp(x/y, ε, 1/ε)): 两侧皆正 → 夹到 ±kLogCap; x ≤ 0 → −kLogCap (比值 → 0); y ≤ 0 → +kLogCap; 双非正 → 0
inline float log_ratio(float x, float y) {
  const bool px = x > 0.f, py = y > 0.f;
  const float l = std::log(std::fmax(x, 1e-30f)) - std::log(std::fmax(y, 1e-30f)); // fmax 只为不算 log(≤0), 非正侧在下行被 select 掉
  return px && py ? std::clamp(l, -kLogCap, kLogCap) : (py ? -kLogCap : (px ? kLogCap : 0.f));
}

// ---- 并列均秩的 pct rank: (mean_rank − 1)/(m − 1), m ≤ 1 → 0.5 ----
inline float pct_of(int less, int eq, int m) {
  if (m <= 1)
    return 0.5f;
  const double mean = static_cast<double>(less) + (static_cast<double>(eq) + 1.0) * 0.5;
  return static_cast<float>((mean - 1.0) / static_cast<double>(m - 1));
}

// ---- 标准正态分位 Φ⁻¹ (Wichura AS241 PPND16, 相对误差 < 1e-15) ----
//   仓库里 vendored boost 只是子集, 与系统 boost 混链会炸, 所以自带一份.
//   这是共享数学件 (与 pct_of 同性质), 不是算子算法; GPU 侧用 normcdfinvf, 两者差 ~1e-7, 对拍容差已放宽.
inline float probit(double p) {
  assert(p > 0.0 && p < 1.0);
  const double q = p - 0.5;
  if (std::fabs(q) <= 0.425) {
    const double r = 0.180625 - q * q;
    const double num = (((((((2.5090809287301226727e+3 * r + 3.3430575583588128105e+4) * r +
                             6.7265770927008700853e+4) *
                                r +
                            4.5921953931549871457e+4) *
                               r +
                           1.3731693765509461125e+4) *
                              r +
                          1.9715909503065514427e+3) *
                             r +
                         1.3314166789178437745e+2) *
                            r +
                        3.3871328727963666080);
    const double den = (((((((5.2264952788528545610e+3 * r + 2.8729085735721942674e+4) * r +
                             3.9307895800092710610e+4) *
                                r +
                            2.1213794301586595867e+4) *
                               r +
                           5.3941960214247511077e+3) *
                              r +
                          6.8718700749205790830e+2) *
                             r +
                         4.2313330701600911252e+1) *
                            r +
                        1.0);
    return static_cast<float>(q * num / den);
  }
  double r = std::sqrt(-std::log(q < 0 ? p : 1.0 - p));
  double v;
  if (r <= 5.0) {
    r -= 1.6;
    const double num = (((((((7.74545014278341407640e-4 * r + 2.27238449892691845833e-2) * r +
                             2.41780725177450611770e-1) *
                                r +
                            1.27045825245236838258) *
                               r +
                           3.64784832476320460504) *
                              r +
                          5.76949722146069140550) *
                             r +
                         4.63033784615654529590) *
                            r +
                        1.42343711074968357734);
    const double den = (((((((1.05075007164441684324e-9 * r + 5.47593808499534494600e-4) * r +
                             1.51986665636164571966e-2) *
                                r +
                            1.48103976427480074590e-1) *
                               r +
                           6.89767334985100004550e-1) *
                              r +
                          1.67638483018380384940) *
                             r +
                         2.05319162663775882187) *
                            r +
                        1.0);
    v = num / den;
  } else {
    r -= 5.0;
    const double num = (((((((2.01033439929228813265e-7 * r + 2.71155556874348757815e-5) * r +
                             1.24266094738807843860e-3) *
                                r +
                            2.65321895265761230930e-2) *
                               r +
                           2.96560571828504891230e-1) *
                              r +
                          1.78482653991729133580) *
                             r +
                         5.46378491116411436990) *
                            r +
                        6.65790464350110377720);
    const double den = (((((((2.04426310338993978564e-15 * r + 1.42151175831644588870e-7) * r +
                             1.84631831751005468180e-5) *
                                r +
                            7.86869131145613259100e-4) *
                               r +
                           1.48753612908506148525e-2) *
                              r +
                          1.36929880922735805310e-1) *
                             r +
                         5.99832206555887937690e-1) *
                            r +
                        1.0);
    v = num / den;
  }
  return static_cast<float>(q < 0 ? -v : v);
}

// ---- 【序统计】全族精确: 秩 (TsRankCum / TsRankRoll / CsRank / CsNormRank / CsGroupRank / CsBucket / CsLinRank* 的元) 与分位 (TsQuantileRoll / CsQuantile / CsWinsor) ----
//   不用等宽桶: 桶的分辨率由极值定, 重尾输入一个离群点就把其余样本压进同一桶 —— 秩成大块并列, 分位 / 缩尾界落到桶心,
//   恰在最需要稳健统计的时候失真.
//   秩: less / eq = 样本集里 < x / = x 的个数 (float 判等, ±0 同值), pct = pct_of(less, eq, n); 计数是整数 → 三后端逐位一致.
//     TS 样本集含 x_t 自身 (eq ≥ 1). CS 样本集 = 池内 (组秩 = 本组池成员); 池外格 eq 可为 0 (落在相邻两池样本秩的中点), 夹到 [0, 1].
//     全并列 → pct_of 自然给 0.5 (池外格按自身位置给 0 / 0.5 / 1).
//   分位: Q_k = 升序样本的第 q_rank(k, n) 个 (取样本本身, 不插值) → 三后端逐位一致 (±0 只差符号, 值相等).
//   分桶: bucket_of(pct, k) 作用在精确秩上.
// 第 ⌈k·n⌉ 名 (1 起, 夹到 [1, n]; k ≤ 0 → 最小, k ≥ 1 → 最大). k·n 须在 double 下取整: k 是 Param 的 float, 先提升再乘
// (float 乘法会把 1.0000000149 舍成 1.0, 差一名); 上分位的 1 − k 同样先提升再减
HOST_DEV inline int q_rank(double k, int n) {
  const double c = ceil(k * n);
  return c < 1.0 ? 1 : (c > n ? n : static_cast<int>(c));
}
// floor(pct·k) 夹到 [0, k−1] (pct 已夹到 [0, 1]; pct = 1 落末桶)
HOST_DEV inline int bucket_of(float pct, int k) {
  const int b = static_cast<int>(floor(static_cast<double>(pct) * k));
  return b < 0 ? 0 : (b >= k ? k - 1 : b);
}

// ---- N 元回归 (CsLinRankRoll; 三后端共用) ----
//   一行的矩 = 样本格上 x̃ x̃ᵀ 的上三角 (math::lsq::tri_index 布局) 接 Σ x̃ r̃ (n 个), 共 lr_moms(n) 个 double; 窗内各行矩相加即池化.
//   岭解 (G + k·(tr G / n)·I) w = b (lib/math/fit/Lsq.hpp); tr G = 0 (窗内无样本) / 非正定 → w = 0
HOST_DEV constexpr int lr_moms(int n) { return lsq::tri(n) + n; }
inline constexpr int kLrMoms = lr_moms(kLrN);
HOST_DEV inline void lr_solve(const double *s, int n, double k, double *w) {
  double A[kLrN * kLrN];
  lsq::unpack(s, n, A);
  for (int i = 0; i < n; ++i)
    w[i] = s[lsq::tri(n) + i];
  if (!lsq::ridge(A, n, k) || !lsq::chol(A, n)) {
    for (int i = 0; i < n; ++i)
      w[i] = 0.0;
    return;
  }
  lsq::chol_solve(A, n, w);
}

} // namespace factor
