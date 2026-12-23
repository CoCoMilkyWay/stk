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

#include "lib/factor/contract/Param.hpp"
#include <string_view>

namespace factor {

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

} // namespace factor
