#pragma once

// =============================================================================
// 因子表达式 解析 / 序列化: 文本 ↔ 树 (parse / to_str) + 静态校验
// =============================================================================
//   语法 (前缀函数式; 算子名 = OpTable e_name, 特征 = 限定名, 参数命名):
//     src     := ['-'] {bind ';'} expr          (前导 '-' = 整体取反 (Expr::neg → Stat 方向 kRev, dir_of); 只在最外层, 不是算子, 不进树)
//     bind    := '$' name '=' expr              (子式命名: 先定义后引用, 定义体可引用前面的名; name := [A-Za-z0-9_]+)
//     expr    := Op '(' [expr {',' expr}] {',' param} ')' | feature | '$' name
//     feature := ident {'.' [A-Za-z0-9_]+}      (限定名整串交 FeatureLookup::feature 解释, 如 档.层.列)
//     param   := key '=' number | 'h' '=' hold | 'w' '=' '[' number {',' number} ']' | key      key := 'd' | 'k' | 'k2' | 'h' | 'w'
//     hold    := 持有期 token (5m / close / t1o / t2 …, rule/Label.hpp hold_parse)
//   d / TOD 的单位是因子层的行 (Contract【层几何】, parse 收 seg)
//   例:  CsRank(TsMeanRoll(TsLog(bar.5m.amt_todz_5d), d=30))      TsTodMask(k=15, k2=255)      CsRank(TsMeanRoll(TsLog(lob.1m.amt), d))
//        CsRank(CsLinRankRoll(bar.1d.mcap, bar.1d.sp_neu, bar.1d.cp_neu, d=60, k=0.1, h=t1))
//        CsRank(CsLinRankFix(bar.1d.mcap, bar.1d.sp_neu, bar.1d.cp_neu, w=[-1, 0.5, 0.5]))
//        CsRank(TsCorrRoll(TsLinFix(bar.1d.open_day, bar.1d.vwap_day, w), bar.1d.volume_day, d))
//        $ma = TsMeanRoll(bar.1d.close_adj_day, d); CsRank(TsDiv(TsLinFix($ma, $ma, $ma, w), bar.1d.close_adj_day))      (三条各自搜窗长的均线)
//   复用 (写法强制复用, 参数各处独立): 名 = 写法的复用 (宏), 每处引用展开成定义体的一份拷贝 (树里各是各的节点);
//     拷贝里的裸键自由参数各处独立 (各自一个搜索维), 写了 键:名 的照旧同名一维, 写了数字的照抄.
//     同一写法的算子子式在源串里只许写一处 —— 写了两处即拒 (改写成 $名); 名须引用 ≥ 2 处 (只用一处就地写), 不绑定叶 (叶本身就是名).
//     同一写法 = 算子 / 参数段 (含自由键与绑定名) / 子写法依次相同 (Shape). 计算上的复用 (同一具体子式只算一次) 在落值后由 Dag 按规范串去重, 与写法无关
//   规范串 (canon_of / to_str): 出现 ≥ 2 处的同一写法的算子子式写成绑定, 名按定义序 $1 $2 … (定义序 = 自左向右首次写完的次序), 与书写的名 / 次序无关;
//     模板与具体式同一写法 (具体式里落值后碰巧相同的两处同样写成一个名)
//   规矩:
//     序列参数在前 (个数 = 元数; N 元算子 2..kLrN 个), 命名参数在后 (= OpTable 参数列声明的全部字段, 不多不少, 无隐含默认)
//     N 元定权的 w 一元一个, 个数 = 特征元数; 裸 w = 全部分量自由.
//     N 元回归的目标 (h 持有期的做多标签列) 不写: h 具体时由 FeatureLookup::label 查出, 作末元叶 (Node::target) 补进树,
//       不进规范串 (h 已说明它); h 自由时没有这一叶 —— Search 先把 h 落到所搜持有期再解析 (bind_hold), h 不作搜索维.
//     裸键名 (无 '=') = **自由参数** (Node::free 位): 值待参数搜索定, 各节点独立.
//     带名裸键 键:名 (只 d / k / w, 如 d:fast) = **绑定的自由参数**: 同键同名的各处是同一个搜索维 (各处须同 k 域 / 同特征元数; 展开后须 ≥ 2 处,
//       只一处即拒 (写裸键)). 复用的几处要同一个值 (如同一个滞后) 就在定义体里写 键:名.
//       含自由参数的树是**模板** (is_template), 只能进 Search (search/Space.hpp 的槽 = 自由参数); 评估 / Dag 只接具体树.
//       自由参数在树里带一个合法占位值 (free_value), 只为 check_params / 规范串往返, 无业务含义; 规范串里仍打裸键名.
//     因子基的模板 (tmpl_ok): 参数**全部交给 Search** — d / k / k2 / w 一律写裸键, 写数字即拒; 例外是定义而非可调的 —
//       TS 口径根的 d (root_frame 另核写死) / 回归目标 h / 0 元算子的 ANY / GE0 域 k (TsConst: 无输入定不出搜索区间, 只许写死);
//       写出的算子 (Expr::n_ops, 复用的只计一次) ≤ kMaxOps. 具体式 (权重 / 观察) 照常写数字, 不限长度 (落值后不同的几处各写一遍)
//     无标量常量元 (OpTable 无常量输入; 阈值一律走 k)
//     PascalCase 算子 / snake_case 特征, 大小写敏感, 词法上无歧义 (裸 d / k / k2 / h / w 是参数关键字, 不作特征名)
//   静态校验 (parse 内一次做完):
//     算子在 OpTable / 算子在本层有意义 (layer_ok: 日层拒 Cum 与日内时段) / 元数对 / 参数声明齐且无多余 / 参数值域 (d ∈ [窗长下限 roll_d_min, kMaxD]; k 按 OpTable k域 列; h 本层合法且有标签列; w 有限) /
//     特征存在且可作输入 (LB 标签 / META 门控列不许: 前视) / 逐元值域: 父算子该元 in 为严格域 (INT, 即组 id) 时
//     子算子 out ⊆ in (OpTable in / out 列; 特征叶放行 —— 其整数性与 [0, kMaxGroup) 值域在 eval 前按数据查) /
//     复用 (见上)
//   类型信息只读 OpTable 的 (k域, in, out) 列, 本头不点任何算子名 (根归一算子集除外: 那是口径定义, 不是类型)
//   节点序 = 展开后的前序 (根 = 0, 子树紧随, 左→右): 只由结构定, 与书写次序 / 名无关
//   本头只依赖 Contract / OpTable, 不依赖 features/: 特征 / 标签查询由调用方经 FeatureLookup 注入.
//   出错策略: 表达式来自人 / agent / 落盘文件, 不合法是**正常输入** → parse 返回 false + err, 不 assert; 内部不变量照旧 assert.
// =============================================================================

#include "factor/Contract.hpp"
#include "factor/OpTable.hpp"
#include "factor/stat/Contract.hpp" // Frame / ts_norm_d (root_frame)

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <map>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace factor::expr {

// ---- 算子静态表 (OpTable 展开, 下标 = 全局 idx − 1, Stat 不在) ----
struct OpInfo {
  const char *name;
  const char *c_name;
  int arity; // 0..3 或 kNary
  T t;
  A a;
  Kern kern;
  KDom kdom;          // k 的值域 (NONE = 无 k); 参数集合 = params_str(t, kdom, arity)
  const char *params; // "d,k" 等 (由 (t, kdom, arity) 推出, 与 OpTable 无独立列)
  Dom in[3];          // 逐元自变量值域 (前 arity 个有效; N 元各特征元 = in[0])
  Dom out;            // 因变量值域
  const char *op;
  const char *note;
};
#define FACTOR_EXPR_OPINFO(Name, c_name, ar, t, a, kern, kdom, in, out, op, note) \
  OpInfo{#Name, c_name, ar, T::t, A::a, Kern::kern, KDom::kdom, params_str(T::t, KDom::kdom, ar), in, Dom::out, op, note},
inline constexpr OpInfo kOps[] = {OP_ALL(FACTOR_EXPR_OPINFO)};
#undef FACTOR_EXPR_OPINFO
inline constexpr int kOpCount = static_cast<int>(sizeof(kOps) / sizeof(kOps[0]));

inline constexpr bool nary(const OpInfo &o) { return o.arity == kNary; }

// 名字 → kOps 下标; 不在表 → -1
constexpr int op_index(std::string_view name) {
  for (int i = 0; i < kOpCount; ++i)
    if (std::string_view(kOps[i].name) == name)
      return i;
  return -1;
}

// ---- 归一根 (alpha 口径的唯一判据, 见文末 root_frame): 名字编译期落成下标, 表里没有即编译错 ----
inline constexpr int kCsRoots[] = {op_index("CsRank"), op_index("CsNormRank"), op_index("CsZ")}; // 截面口径
inline constexpr int kTsRoot = op_index("TsRankRoll");                                           // 时序口径 (d 写死 ts_norm_d)
constexpr bool cs_root(int op) {
  for (const int r : kCsRoots)
    if (r == op)
      return true;
  return false;
}
static_assert(kTsRoot >= 0 && kCsRoots[0] >= 0 && kCsRoots[1] >= 0 && kCsRoots[2] >= 0, "归一根须都在 OpTable 里");
// 第 s 个特征元的自变量值域 (N 元各元同 in[0]; 回归目标叶不经此校验)
inline constexpr Dom in_of(const OpInfo &o, int s) { return nary(o) ? o.in[0] : o.in[s]; }

// 参数列是否声明了 key ("d" / "k" / "k2" / "h" / "w"; 逗号分隔, 无空格)
constexpr bool declares(const char *params, std::string_view key) {
  std::string_view s(params);
  while (!s.empty()) {
    const size_t c = s.find(',');
    const std::string_view tok = s.substr(0, c);
    if (tok == key)
      return true;
    if (c == std::string_view::npos)
      break;
    s.remove_prefix(c + 1);
  }
  return false;
}

// ---- 参数值域 (d 上限 kMaxD 见 Contract.hpp) ----

// 表的静态一致性: TOD 只许 0 元 POINT (t_D 是隐含输入); GROUP 域的组 id 元 (末元) 必须要求 INT;
// N 元特征元不是组 id / 广播; 定权 POINT × NONE (权 w; SELF 或 ALL), 回归 ROLL × GT0 (窗 d / 岭强度 k / 持有期 h; 只 ALL)
constexpr bool table_consistent() {
  for (int i = 0; i < kOpCount; ++i) {
    const OpInfo &o = kOps[i];
    if (o.kdom == KDom::TOD && !(o.arity == 0 && o.t == T::POINT))
      return false;
    if (nary(o)) {
      if (!(o.in[0] != Dom::INT && o.in[0] != Dom::BCAST &&
            ((o.t == T::POINT && o.kdom == KDom::NONE && o.a != A::GROUP) || (o.t == T::ROLL && o.kdom == KDom::GT0 && o.a == A::ALL))))
        return false;
      continue;
    }
    if (o.a == A::GROUP && !(o.arity >= 2 && o.in[o.arity - 1] == Dom::INT))
      return false;
    if (o.a != A::GROUP)
      for (int k = 0; k < o.arity; ++k)
        if (o.in[k] == Dom::INT || o.in[k] == Dom::BCAST)
          return false;
  }
  return true;
}
static_assert(table_consistent(), "OpTable in / k域 列与 A 域 / 元数不一致");
// 窗长下限表 (Contract kRollDMin) 的名字须是 OpTable 的 ROLL 行
constexpr bool d_min_consistent() {
  for (const RollDMin &r : kRollDMin)
    if (op_index(r.name) < 0 || kOps[op_index(r.name)].t != T::ROLL)
      return false;
  return true;
}
static_assert(d_min_consistent(), "kRollDMin 的算子名须是 OpTable 的 ROLL 行");

inline bool is_int(float v) { return std::isfinite(v) && std::floor(v) == v; }

// 有效格的值是否落在值域内 (特征叶元按数据查 in 列; BCAST 不是逐值可判的集合, 特征叶不可能满足)
inline bool dom_holds(Dom d, float v) {
  switch (d) {
  case Dom::REAL:
    return true;
  case Dom::NONNEG:
    return v >= 0.f;
  case Dom::POS:
    return v > 0.f;
  case Dom::UNIT:
    return v >= 0.f && v <= 1.f;
  case Dom::SIGNED:
    return v >= -1.f && v <= 1.f;
  case Dom::BIN:
    return v == 0.f || v == 1.f;
  case Dom::SIGN3:
    return v == 0.f || v == 1.f || v == -1.f;
  case Dom::INT:
    return is_int(v) && v >= 0.f && v < static_cast<float>(kMaxGroup);
  case Dom::BCAST:
    return false;
  case Dom::RET:
    return v > -1.f;
  }
  return false;
}

// 算子在本层是否有意义: nullptr = 有, 否则一句话原因. 日层 (seg = 1, 每段一行) 上段内 expanding 恒是单点
// (均值 = x, 标准差 / 偏度 / 峰度 / Arg = 0, 秩 = 0.5), 日内时段掩码无时段可选, 两者必然退化
inline const char *layer_ok(const OpInfo &o, int seg) {
  assert(is_seg(seg));
  if (seg == 1 && o.t == T::EXPAND)
    return "日层每日一行, 段内 expanding (…Cum) 恒是单点; 跨日统计用 …Roll";
  if (seg == 1 && o.kdom == KDom::TOD)
    return "日层每日一行, 无日内时段可选";
  return nullptr;
}

// 参数值域校验: nullptr = 合法, 否则一句话原因 (只查该算子声明的字段; k 按 OpTable k域 列; seg = 本层每段行数, TOD 上界 / h 合法性)
inline const char *check_params(const OpInfo &o, const Param &p, int seg) {
  assert(is_seg(seg));
  if (has_d(o.t) && (p.d < 1 || p.d > kMaxD))
    return "d 须为 1..kMaxD (255 行) 的整数; 更长的窗口请降到更粗的层上做";
  if (has_d(o.t) && p.d < roll_d_min(o.name))
    return roll_d_min(o.name) == 2 ? "d 须 ≥ 2: 单样本窗恒为中性值" : (roll_d_min(o.name) == 3 ? "d 须 ≥ 3: 偏度要 3 个样本, 更短恒为 0" : "d 须 ≥ 4: 峰度要 4 个样本, 更短恒为 0");
  if (has_h(o.t, o.arity) && !hold_ok(p.h, geo_of(seg)))
    return "h 须为本层合法的持有期 (日内持有期须为本层行宽的整倍数)";
  if (has_w(o.t, o.arity))
    for (const float w : p.w)
      if (!std::isfinite(w))
        return "w 的分量须有限";
  if (has_k(o.kdom)) {
    const float k = p.k;
    if (!std::isfinite(k))
      return "k 须有限";
    switch (o.kdom) {
    case KDom::NONE:
    case KDom::ANY:
      break;
    case KDom::GE0:
      if (!(k >= 0.f))
        return "k 须 ≥ 0";
      break;
    case KDom::GT0:
      if (!(k > 0.f))
        return "k 须 > 0";
      break;
    case KDom::OPEN01:
      if (!(k > 0.f && k < 1.f))
        return "k 须在 (0, 1)";
      break;
    case KDom::OPEN0_CLOSED1:
      if (!(k > 0.f && k <= 1.f))
        return "k 须在 (0, 1]";
      break;
    case KDom::OPEN0_HALF:
      if (!(k > 0.f && k < 0.5f))
        return "k 须在 (0, 1/2)";
      break;
    case KDom::POSINT_GROUP:
      if (!(is_int(k) && k >= 1.f && k <= static_cast<float>(kMaxGroup)))
        return "k 须为 1..kMaxGroup 的整数 (桶数)";
      break;
    case KDom::TOD:
      if (!(is_int(k) && is_int(p.k2) && k >= 0.f && k < p.k2 && p.k2 <= static_cast<float>(seg)))
        return "须 0 ≤ k < k2 ≤ S (本层每段行数), 皆整数";
      break;
    }
  }
  return nullptr;
}

// 自由参数的占位值 (过 check_params 的任一合法值; d = 窗长下限, k 按 k域, TOD 的 k = 0 / k2 = seg, h = T+1 同刻, w = 全 1, 只动该键)
inline void free_value(const OpInfo &o, std::string_view key, Param &p, int seg) {
  if (key == "d") {
    p.d = roll_d_min(o.name);
    return;
  }
  if (key == "h") {
    assert(has_h(o.t, o.arity));
    p.h = rule::kHoldT1;
    return;
  }
  if (key == "w") {
    assert(has_w(o.t, o.arity));
    std::fill(p.w, p.w + kLrN, 1.f);
    return;
  }
  if (key == "k2") {
    assert(o.kdom == KDom::TOD);
    p.k2 = static_cast<float>(seg);
    return;
  }
  switch (o.kdom) {
  case KDom::TOD:
    p.k = 0.f;
    return;
  case KDom::OPEN01:
    p.k = 0.5f;
    return;
  case KDom::OPEN0_HALF:
    p.k = 0.25f;
    return;
  case KDom::OPEN0_CLOSED1:
  case KDom::POSINT_GROUP:
  case KDom::GT0:
    p.k = 1.f;
    return;
  case KDom::GE0:
  case KDom::ANY:
    p.k = 0.f;
    return;
  case KDom::NONE:
    break;
  }
  assert(false && "无 k 的算子没有 k 参数");
}

// 签名 LaTeX (GUI Operators 表 operand 列 / operators.json operand 键), 从表列生成:
//   序列元 x, y, z 按 in 值域, 相邻同域合并 ("x, y \in ℝ"); 再参数 d{=}⟨d⟩ ∈ ℤ₊ / k{=}⟨k⟩ ∈ k域 (TOD 整段自带 k, k2);
//   N 元写 x_1, \dots, x_N 并注元数 2..kLrN; 末加 h{=}⟨h⟩ (回归) / w{=}⟨w⟩ (定权); 元与参数间 ";\; ", 占位符 ⟨d⟩ ⟨k⟩ ⟨k2⟩ ⟨h⟩ ⟨w⟩ 由 GUI 换成本轮实际值
inline std::string operand_tex(const OpInfo &o) {
  static constexpr const char *kVar[3] = {"x", "y", "z"};
  std::string s;
  if (nary(o)) {
    s += R"tex(x_1, \dots, x_N \in )tex";
    s += dom_tex(o.in[0]);
    s += R"tex(\; (2 \le N \le )tex" + std::to_string(kLrN) + ")";
  }
  for (int i = 0; i < o.arity;) {
    int j = i + 1;
    while (j < o.arity && o.in[j] == o.in[i])
      ++j;
    if (!s.empty())
      s += ",\\; ";
    for (int k = i; k < j; ++k)
      s += (k > i ? ", " : "") + std::string(kVar[k]);
    s += " \\in ";
    s += dom_tex(o.in[i]);
    i = j;
  }
  bool in_params = false; // 元 → 参数用 ";\;", 参数之间用 ",\;"
  const auto sep = [&] {
    if (!s.empty())
      s += in_params ? ",\\; " : ";\\; ";
    in_params = true;
  };
  if (has_d(o.t)) {
    sep();
    s += R"tex(d{=}⟨d⟩ \in \mathbb{Z}_{+})tex";
  }
  if (o.kdom == KDom::TOD) {
    sep();
    s += kdom_tex(o.kdom);
  } else if (has_k(o.kdom)) {
    sep();
    s += R"tex(k{=}⟨k⟩ \in )tex";
    s += kdom_tex(o.kdom);
  }
  if (has_h(o.t, o.arity)) {
    sep();
    s += R"tex(h{=}⟨h⟩)tex";
  }
  if (has_w(o.t, o.arity)) {
    sep();
    s += R"tex(w{=}⟨w⟩ \in \mathbb{R}^N)tex";
  }
  return s;
}

// ---- 树 ----
inline constexpr uint8_t kFreeD = 1, kFreeK = 2, kFreeK2 = 4, kFreeH = 8, kFreeW = 16; // Node::free 位
inline constexpr uint8_t free_bit(std::string_view key) { return key == "d" ? kFreeD : key == "k" ? kFreeK
                                                                                   : key == "k2"  ? kFreeK2
                                                                                   : key == "h"   ? kFreeH
                                                                                                  : kFreeW; }

// 可绑定的自由参数键 → Node::tag 下标; 其余键 → -1
constexpr int tag_index(std::string_view key) { return key == "d" ? 0 : key == "k" ? 1
                                                                    : key == "w"   ? 2
                                                                                   : -1; }
inline std::string tag_text(const std::string &t) { return t.empty() ? std::string() : ":" + t; }

struct Node {
  int op = -1;         // kOps 下标; -1 = 特征叶
  std::string feature; // 叶: 特征 code
  bool target = false; // 叶: N 元回归的目标 (标签列; 规范串不写, 由父节点 h 推出)
  int args[kMaxIn];    // 子节点下标 (前 n_args 个有效)
  int n_args = 0;      // 子节点数 (定元 = arity; N 元 = 特征元数, 回归另加 1 个目标叶 (h 自由时无))
  Param p;             // 本节点参数 (只有 OpTable 声明的字段有意义; 自由参数处是占位值)
  uint8_t free = 0;    // 自由参数位 (kFreeD / kFreeK / kFreeK2 / kFreeH / kFreeW); 非 0 ⇒ 模板
  std::string tag[3];  // 自由 d / k / w 的绑定名 (tag_index 下标; 空 = 独立)
  Node() { std::fill(args, args + kMaxIn, -1); }
};

struct Expr {
  std::vector<Node> nodes; // 前序 (文件头 节点序), 根 = 0
  int n_ops = 0;           // 写出的算子数 (parse: 源串里的, 复用的只计一次; 展开后的树可能更多)
  bool neg = false;        // 前导 '-': 整体取反 (树不变, 只定 Stat 方向; 规范串写在最前)
  std::string canon;       // 规范串 (= canon_of: 方向记号 + 绑定 + 根式, 含当前参数, 自由参数打裸键名; parse 末尾刷新)

  const Node &root() const {
    assert(!nodes.empty());
    return nodes[0];
  }
  // 含自由参数 (只能进 Search, 不能评估)
  bool is_template() const {
    for (const Node &n : nodes)
      if (n.free)
        return true;
    return false;
  }
  // 模板按占位值落成具体树 (结构 / 特征叶 / 槽数与任一具体化相同; 只给 Search 做结构性准备, 不是候选)
  Expr placeholder() const;
  // 第 j 个算子节点 (节点序) 的下标
  int op_node(int j) const {
    for (size_t i = 0; i < nodes.size(); ++i)
      if (nodes[i].op >= 0 && j-- == 0)
        return static_cast<int>(i);
    assert(false && "算子节点序号越界");
    return -1;
  }
};

// 静态类型检查的唯一规则: 父算子该元的 in 是严格域 (dom_strict) 时, 子节点 (算子) 的 out 须 ⊆ in;
// 特征叶放行 (值域只能在 eval 前按数据查 dom_holds); 非严格域是语义声明, 越界格由算子自身按退化规则处理, 不在此否决
inline bool arg_ok(const Node &child, const OpInfo &parent, int slot) {
  const Dom in = in_of(parent, slot);
  return child.op < 0 || !dom_strict(in) || dom_sub(kOps[child.op].out, in);
}
// ---- 序列化 ----
// k / k2 / w 分量在规范串里的写法 (唯一一处); kv_of = 值经规范串往返 (写出再解析) 后的 float. 程序落值 (Search) 先过它,
// 树上的值与解析规范串所得逐位相同 ⇒ 评过的就是落盘的
inline std::string k_text(double v) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%g", v);
  return buf;
}
inline float kv_of(double v) { return static_cast<float>(std::strtod(k_text(static_cast<float>(v)).c_str(), nullptr)); }
namespace detail {
// 项之间 ", " 分隔: 序列参数 (不含目标叶) → d → k → k2 → h → w (与 OpTable operand 列同序)
inline void sep(std::string &s, bool &first) {
  if (!first)
    s += ", ";
  first = false;
}
} // namespace detail
// 一个算子节点的参数段 (接在序列参数之后; 自由参数打 键[:名]): 规范串 / 构建器源串 (TabFactors) 同一份. n_w = w 的分量数
inline void params_text(const OpInfo &o, const Param &p, uint8_t free, const std::string (&tag)[3], int n_w, std::string &s, bool &first) {
  if (declares(o.params, "d")) {
    detail::sep(s, first);
    s += (free & kFreeD) ? "d" + tag_text(tag[0]) : "d=" + std::to_string(p.d);
  }
  if (declares(o.params, "k")) {
    detail::sep(s, first);
    s += (free & kFreeK) ? "k" + tag_text(tag[1]) : "k=" + k_text(p.k);
  }
  if (declares(o.params, "k2")) {
    detail::sep(s, first);
    s += (free & kFreeK2) ? std::string("k2") : "k2=" + k_text(p.k2);
  }
  if (declares(o.params, "h")) {
    detail::sep(s, first);
    s += (free & kFreeH) ? std::string("h") : "h=" + std::string(hold_token(p.h));
  }
  if (declares(o.params, "w")) {
    detail::sep(s, first);
    if (free & kFreeW) {
      s += "w" + tag_text(tag[2]);
    } else {
      s += "w=[";
      for (int a = 0; a < n_w; ++a)
        s += (a ? ", " : "") + k_text(p.w[a]);
      s += ']';
    }
  }
}
namespace detail {
// 写法号 (文件头 复用): 同一写法的节点同号, 号按首见序; 叶 = 同 code, 算子 = 同名同参数段且子写法依次相同 (目标叶不入: 由父的 h 定)
struct Shape {
  std::vector<int> id;  // 节点 → 写法号 (-1 = 未算)
  std::vector<int> rep; // 写法号 → 首见节点
  explicit Shape(const Expr &e) : id(e.nodes.size(), -1), e_(e) {}
  int of(int i) {
    if (id[static_cast<size_t>(i)] >= 0)
      return id[static_cast<size_t>(i)];
    const Node &n = e_.nodes[static_cast<size_t>(i)];
    std::string key = n.op < 0 ? "@" + n.feature : std::string(kOps[n.op].name) + "(";
    if (n.op >= 0) {
      bool first = true;
      for (int a = 0; a < n.n_args; ++a)
        if (!e_.nodes[static_cast<size_t>(n.args[a])].target)
          sep(key, first), key += std::to_string(of(n.args[a]));
      params_text(kOps[n.op], n.p, n.free, n.tag, n.n_args, key, first);
      key += ')';
    }
    const auto [it, fresh] = m_.emplace(std::move(key), static_cast<int>(rep.size()));
    if (fresh)
      rep.push_back(i);
    return id[static_cast<size_t>(i)] = it->second;
  }

private:
  const Expr &e_;
  std::map<std::string, int> m_;
};
} // namespace detail

// 子树 i 的规范串 (根 i = 0 即整式; 不带方向记号): 子树内出现 ≥ 2 处的同一写法的算子子式写成 "$k = 定义; ", 各处写 $k (k 按定义序), 末尾是根式
inline std::string to_str(const Expr &e, int i = 0) {
  detail::Shape sh(e);
  sh.of(i);
  const size_t S = sh.rep.size();
  std::vector<int> refs(S, 0), label(S, 0);
  std::vector<uint8_t> seen(S, 0);
  const auto count = [&](const auto &self, int n) -> void { // 各结构只数一遍 (同结构的另一节点子结构相同)
    const Node &x = e.nodes[static_cast<size_t>(n)];
    if (std::exchange(seen[static_cast<size_t>(sh.id[static_cast<size_t>(n)])], 1))
      return;
    for (int a = 0; a < x.n_args; ++a)
      if (!e.nodes[static_cast<size_t>(x.args[a])].target)
        ++refs[static_cast<size_t>(sh.id[static_cast<size_t>(x.args[a])])], self(self, x.args[a]);
  };
  count(count, i);
  std::string defs;
  int n_def = 0;
  const auto emit = [&](const auto &self, int n, std::string &s) -> void {
    const Node &x = e.nodes[static_cast<size_t>(n)];
    const size_t id = static_cast<size_t>(sh.id[static_cast<size_t>(n)]);
    if (x.op < 0) {
      s += x.feature;
      return;
    }
    if (label[id]) {
      s += "$" + std::to_string(label[id]);
      return;
    }
    const OpInfo &o = kOps[x.op];
    std::string b = std::string(o.name) + "(";
    bool first = true;
    for (int a = 0; a < x.n_args; ++a)
      if (!e.nodes[static_cast<size_t>(x.args[a])].target)
        detail::sep(b, first), self(self, x.args[a], b);
    params_text(o, x.p, x.free, x.tag, x.n_args, b, first);
    b += ')';
    if (refs[id] < 2) {
      s += b;
      return;
    }
    label[id] = ++n_def;
    defs += "$" + std::to_string(n_def) + " = " + b + "; ";
    s += "$" + std::to_string(n_def);
  };
  std::string root;
  emit(emit, i, root);
  return defs + root;
}
// 规范串的展开写法 (方向记号 + 绑定逐处代入的根式; 只认规范串的句法, 不解析): 模板与其具体式展开后逐字对齐 (各处的参数各在各的位置)
inline std::string expand_text(std::string_view canon) {
  std::string_view s = canon;
  const bool neg = s.starts_with('-');
  if (neg)
    s.remove_prefix(1);
  std::vector<std::pair<std::string, std::string>> defs; // 名 → 展开后的定义体
  const auto sub = [&](std::string_view t) {
    std::string o;
    for (size_t i = 0; i < t.size();) {
      if (t[i] != '$') {
        o += t[i++];
        continue;
      }
      size_t j = i + 1;
      while (j < t.size() && ((t[j] >= '0' && t[j] <= '9') || (t[j] >= 'A' && t[j] <= 'Z') || (t[j] >= 'a' && t[j] <= 'z') || t[j] == '_'))
        ++j;
      const auto it = std::ranges::find(defs, t.substr(i, j - i), [](const auto &d) { return std::string_view(d.first); });
      assert(it != defs.end() && "规范串的引用须在定义之后");
      o += it->second;
      i = j;
    }
    return o;
  };
  for (size_t semi; (semi = s.find("; ")) != std::string_view::npos;) {
    const std::string_view st = s.substr(0, semi);
    const size_t eq = st.find(" = ");
    assert(st.starts_with('$') && eq != std::string_view::npos);
    defs.emplace_back(std::string(st.substr(0, eq)), sub(st.substr(eq + 3)));
    s.remove_prefix(semi + 2);
  }
  return (neg ? "-" : "") + sub(s);
}
// 规范串里根式的起点 (方向记号与绑定之后; 根式里没有 ';')
inline size_t body_at(std::string_view canon) {
  const size_t p = canon.rfind("; ");
  return p != std::string_view::npos ? p + 2 : canon.starts_with('-') ? 1
                                                                      : 0;
}
// 整式的规范串 = 方向记号 + 绑定 + 根式
inline std::string canon_of(const Expr &e) { return (e.neg ? "-" : "") + to_str(e); }
// 方向 (Stat 契约【方向 Dir】): 前导 '-' = 反向
inline stat::Dir dir_of(const Expr &e) { return e.neg ? stat::kRev : stat::kFwd; }
// 规范串上的方向记号: 有无 / 去掉 / 翻转
inline bool negated(std::string_view canon) { return canon.starts_with('-'); }
inline std::string_view unsigned_of(std::string_view canon) { return negated(canon) ? canon.substr(1) : canon; }
inline std::string flipped(std::string_view canon) { return negated(canon) ? std::string(canon.substr(1)) : "-" + std::string(canon); }

// e 外套一元算子 op 的规范串 (方向记号照留): 新根接在原节点之前, 原节点整体后移一位
inline std::string wrapped(const Expr &e, int op) {
  assert(kOps[op].arity == 1 && !kOps[op].params[0] && "只套无参数的一元算子");
  Expr x;
  x.neg = e.neg;
  x.nodes.resize(1);
  x.nodes[0].op = op, x.nodes[0].n_args = 1, x.nodes[0].args[0] = 1;
  for (Node n : e.nodes) {
    for (int a = 0; a < n.n_args; ++a)
      ++n.args[a];
    x.nodes.push_back(std::move(n));
  }
  return canon_of(x);
}

inline Expr Expr::placeholder() const {
  Expr out = *this;
  for (Node &n : out.nodes) {
    assert(!(n.free & kFreeH) && "h 自由的模板缺目标叶, 先 bind_hold");
    n.free = 0;
  }
  out.canon = canon_of(out);
  return out;
}

// x 是模板 t 的实例: 展开后结构 (算子 / 特征叶 / 子序) 相同, t 的固定参数在 x 里同值, t 的自由参数在 x 里已落值 (x 具体); 方向不论 (由 Search 定).
//   两树展开后逐位置对应 (复用的各处各落各的值); 同名绑定 (键:名) 的各处不另核同值.
//   map 非空: 另交回节点对应 (t 的节点 → x 的节点)
inline bool instance_of(const Expr &t, const Expr &x, std::vector<int> *map = nullptr) {
  if (x.is_template())
    return false;
  std::vector<int> local, &to = map ? *map : local;
  to.assign(t.nodes.size(), -1);
  const auto same = [&](const auto &self, int i, int j) -> bool {
    to[static_cast<size_t>(i)] = j;
    const Node &a = t.nodes[static_cast<size_t>(i)], &b = x.nodes[static_cast<size_t>(j)];
    if (a.op != b.op || a.feature != b.feature || a.target != b.target || a.n_args != b.n_args)
      return false;
    for (int s = 0; s < a.n_args; ++s)
      if (!self(self, a.args[s], b.args[s]))
        return false;
    if (a.op < 0)
      return true;
    const OpInfo &o = kOps[a.op];
    if (declares(o.params, "d") && !(a.free & kFreeD) && a.p.d != b.p.d)
      return false;
    if (declares(o.params, "k") && !(a.free & kFreeK) && a.p.k != b.p.k)
      return false;
    if (declares(o.params, "k2") && !(a.free & kFreeK2) && a.p.k2 != b.p.k2)
      return false;
    if (declares(o.params, "h") && !(a.free & kFreeH) && a.p.h != b.p.h)
      return false;
    return !(declares(o.params, "w") && !(a.free & kFreeW) && !std::equal(a.p.w, a.p.w + a.n_args, b.p.w));
  };
  return same(same, 0, 0);
}

// 因子基的模板 (文件头 规矩): 参数全部交给 Search (写了数字的 d / k / k2 / w → false; 例外: TS 口径根的 d / h / 0 元算子的 ANY / GE0 域 k) + 写出的算子 ≤ kMaxOps
inline bool tmpl_ok(const Expr &e, std::string &err) {
  if (e.n_ops > kMaxOps) {
    err = "写出的算子 " + std::to_string(e.n_ops) + " 个 (复用的只计一次), 上限 " + std::to_string(kMaxOps) + ": 换更直接的叶或写法, 不靠堆成分";
    return false;
  }
  for (size_t i = 0; i < e.nodes.size(); ++i) {
    const Node &n = e.nodes[i];
    if (n.op < 0)
      continue;
    const OpInfo &o = kOps[n.op];
    const auto fixed = [&](const char *key, uint8_t bit) { return declares(o.params, key) && !(n.free & bit); };
    const bool root_d = i == 0 && n.op == kTsRoot, const_k = o.arity == 0 && (o.kdom == KDom::ANY || o.kdom == KDom::GE0);
    const char *key = fixed("d", kFreeD) && !root_d    ? "d"
                      : fixed("k", kFreeK) && !const_k ? "k"
                      : fixed("k2", kFreeK2)           ? "k2"
                      : fixed("w", kFreeW)             ? "w"
                                                       : nullptr;
    if (key) {
      err = std::string(o.name) + " 的 " + key + " 写了数字: 模板参数一律写裸键 " + key + ", 全部交给 Search (不同子式要同一个搜索维写 键:名)";
      return false;
    }
  }
  return true;
}

// ---- 特征查询 (调用方注入; factor/ 不认识字段表) ----
enum class FeatureState : uint8_t { Missing,   // 字段表里没有
                                    Forbidden, // 有, 但不许作因子输入 (标签 / ts_valid)
                                    Finer,     // 有, 但比因子层细 (因子层 = 所用特征的最细层)
                                    Ok };
struct FeatureLookup {
  std::function<FeatureState(std::string_view code)> feature;
  std::function<std::string(rule::HoldId hold)> label; // h 持有期的回归目标叶 code (本层做多标签列); 无 → 空串
};

// ---- 解析 ----
namespace detail {

inline bool is_ident0(char c) { return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'; }
inline bool is_ident(char c) { return is_ident0(c) || (c >= '0' && c <= '9'); }
inline bool is_ws(char c) { return c == ' ' || c == '\t' || c == '\n' || c == '\r'; }

class Parser {
public:
  Parser(std::string_view src, Expr &out, std::string &err, const FeatureLookup &fl, int seg) : s_(src), e_(out), err_(err), fl_(fl), seg_(seg) {}

  bool run() {
    e_.nodes.clear();
    e_.n_ops = 0;
    e_.canon.clear();
    e_.neg = eat('-');
    while (bind_ahead())
      if (!parse_bind())
        return false;
    int root = -1;
    if (!parse_expr(root))
      return false;
    skip_ws();
    if (i_ != s_.size())
      return fail(i_, peek(';') ? "根式之后不能再有内容 (绑定写在前: $名 = 子式; …; 根式)" : "表达式末尾有多余字符");
    for (const Bind &b : binds_)
      if (b.uses < 2)
        return fail(b.pos, "$" + b.name + " 引用了 " + std::to_string(b.uses) + " 处: 名只给引用 ≥ 2 处的子式, 只用一处就地写");
    if (!written_ok())
      return false;
    renumber(root);
    if (!tags_ok() || !bound_ok())
      return false;
    e_.canon = canon_of(e_);
    return true;
  }

private:
  struct Bind {
    std::string name;
    int node = -1, uses = 0;
    size_t pos = 0; // 定义处 (报错指位)
  };
  std::string_view s_;
  size_t i_ = 0;
  Expr &e_;
  std::string &err_;
  const FeatureLookup &fl_;
  int seg_;                   // 本层每段行数 (TOD 上界)
  std::vector<Bind> binds_;   // 已定义的名 (定义序)
  std::vector<uint8_t> copy_; // [节点] 1 = 引用展开的拷贝 (不是源串里写出的)

  int add(Node n, bool copy) {
    e_.nodes.push_back(std::move(n));
    copy_.push_back(copy);
    return static_cast<int>(e_.nodes.size()) - 1;
  }
  // 引用展开: 定义体子树 i 拷一份 (新节点; 裸键自由参数随之各自独立, 键:名 照旧同名)
  int clone(int i) {
    Node n = e_.nodes[static_cast<size_t>(i)];
    for (int a = 0; a < n.n_args; ++a)
      n.args[a] = clone(n.args[a]);
    return add(std::move(n), true);
  }

  // '$' 之后的名 (可数字开头, 如规范串的 $1)
  bool bind_name(std::string_view &out) {
    const size_t b = i_;
    while (i_ < s_.size() && is_ident(s_[i_]))
      ++i_;
    out = s_.substr(b, i_ - b);
    return i_ > b;
  }
  // 前视: 下一项是绑定 "$名 =" (而非根式里的引用)
  bool bind_ahead() {
    const size_t save = i_;
    std::string_view nm;
    const bool r = eat('$') && bind_name(nm) && peek('=');
    i_ = save;
    return r;
  }
  bool parse_bind() {
    const size_t pos = (skip_ws(), i_);
    std::string_view nm;
    eat('$');
    bind_name(nm);
    eat('=');
    if (std::ranges::any_of(binds_, [&](const Bind &b) { return b.name == nm; }))
      return fail(pos, "$" + std::string(nm) + " 重复定义");
    int node = -1;
    if (!parse_expr(node))
      return false;
    if (e_.nodes[static_cast<size_t>(node)].op < 0)
      return fail(pos, "$" + std::string(nm) + " 绑定的是叶: 叶本身就是名, 直接写叶");
    if (!eat(';'))
      return fail(i_, "绑定以 ';' 结尾 ($名 = 子式; …; 根式)");
    binds_.push_back({std::string(nm), node, 0, pos});
    return true;
  }
  // 只留根的树, 重排为前序 (文件头 节点序); 定义体本身 (引用处各是拷贝) 不在树里
  void renumber(int root) {
    std::vector<int> to(e_.nodes.size(), -1), order;
    const auto visit = [&](const auto &self, int i) -> void {
      assert(to[static_cast<size_t>(i)] < 0 && "展开后是树");
      to[static_cast<size_t>(i)] = static_cast<int>(order.size());
      order.push_back(i);
      const Node &n = e_.nodes[static_cast<size_t>(i)];
      for (int a = 0; a < n.n_args; ++a)
        self(self, n.args[a]);
    };
    visit(visit, root);
    std::vector<Node> out;
    out.reserve(order.size());
    for (const int i : order) {
      Node n = std::move(e_.nodes[static_cast<size_t>(i)]);
      for (int a = 0; a < n.n_args; ++a)
        n.args[a] = to[static_cast<size_t>(n.args[a])];
      out.push_back(std::move(n));
    }
    e_.nodes = std::move(out);
  }
  // 写法强制复用: 源串里写出的 (不算引用展开的拷贝) 同一写法的算子子式只许一处
  bool written_ok() {
    detail::Shape sh(e_);
    std::vector<int> n;
    for (size_t i = 0; i < e_.nodes.size(); ++i)
      if (e_.nodes[i].op >= 0 && !copy_[i]) {
        const size_t id = static_cast<size_t>(sh.of(static_cast<int>(i)));
        n.resize(std::max(n.size(), id + 1), 0);
        ++n[id];
      }
    for (size_t id = 0; id < n.size(); ++id)
      if (n[id] > 1) {
        err_ = "子式 " + to_str(e_, sh.rep[id]) + " 写了 " + std::to_string(n[id]) +
               " 处: 同一写法须复用, 定义一次 ($名 = 子式;) 各处写 $名 (各处的参数照样各自搜; 要同一个值就在定义体里写 键:名)";
        return false;
      }
    return true;
  }
  // 绑定名 (键:名) 展开后须 ≥ 2 处共用 (只一处 = 裸键)
  bool tags_ok() {
    static constexpr const char *kKey[3] = {"d", "k", "w"}; // tag_index 下标
    std::map<std::string, int> n_by_tag;
    for (const Node &n : e_.nodes)
      for (int t = 0; t < 3; ++t)
        if (n.op >= 0 && !n.tag[t].empty())
          ++n_by_tag[std::string(kKey[t]) + ":" + n.tag[t]];
    for (const auto &[k, c] : n_by_tag)
      if (c < 2) {
        err_ = "绑定名 " + k + " 只有一处: 绑定名给 ≥ 2 处共用一个搜索维, 一处的写裸键 " + k.substr(0, k.find(':'));
        return false;
      }
    return true;
  }

  // 原因前附位置与其前后片段 (‸ 指位; 片段端点退到 UTF-8 码点首字节)
  bool lead(size_t i) const { return i >= s_.size() || (static_cast<unsigned char>(s_[i]) & 0xC0) != 0x80; }
  std::string_view char_at(size_t i) const { // i 处的一个完整 UTF-8 字
    size_t j = i + 1;
    while (!lead(j))
      ++j;
    return s_.substr(i, j - i);
  }
  bool fail(size_t pos, const std::string &msg) {
    size_t a = pos > 24 ? pos - 24 : 0, b = std::min(s_.size(), pos + 16);
    while (!lead(a))
      --a;
    while (!lead(b))
      ++b;
    err_ = "位置 " + std::to_string(pos) + " (" + (a ? "…" : "") + std::string(s_.substr(a, pos - a)) + "‸" + std::string(s_.substr(pos, b - pos)) + (b < s_.size() ? "…" : "") +
           "): " + msg;
    return false;
  }
  void skip_ws() {
    while (i_ < s_.size() && is_ws(s_[i_]))
      ++i_;
  }
  bool peek(char c) {
    skip_ws();
    return i_ < s_.size() && s_[i_] == c;
  }
  bool eat(char c) {
    if (!peek(c))
      return false;
    ++i_;
    return true;
  }
  bool ident(std::string_view &out) {
    skip_ws();
    const size_t b = i_;
    if (b >= s_.size() || !is_ident0(s_[b]))
      return false;
    while (i_ < s_.size() && is_ident(s_[i_]))
      ++i_;
    out = s_.substr(b, i_ - b);
    return true;
  }
  bool number(double &out) {
    skip_ws();
    const size_t b = i_;
    size_t j = i_;
    if (j < s_.size() && (s_[j] == '+' || s_[j] == '-'))
      ++j;
    size_t digits = 0;
    while (j < s_.size() && s_[j] >= '0' && s_[j] <= '9')
      ++j, ++digits;
    if (j < s_.size() && s_[j] == '.') {
      ++j;
      while (j < s_.size() && s_[j] >= '0' && s_[j] <= '9')
        ++j, ++digits;
    }
    if (digits == 0)
      return false;
    if (j < s_.size() && (s_[j] == 'e' || s_[j] == 'E')) {
      size_t k = j + 1;
      if (k < s_.size() && (s_[k] == '+' || s_[k] == '-'))
        ++k;
      size_t ed = 0;
      while (k < s_.size() && s_[k] >= '0' && s_[k] <= '9')
        ++k, ++ed;
      if (ed)
        j = k;
    }
    const std::string tok(s_.substr(b, j - b));
    out = std::strtod(tok.c_str(), nullptr);
    i_ = j;
    return true;
  }
  // h= 后的持有期 token (标签列名写法, 可数字开头)
  bool hold_tok(std::string_view &out) {
    skip_ws();
    const size_t b = i_;
    while (i_ < s_.size() && is_ident(s_[i_]))
      ++i_;
    out = s_.substr(b, i_ - b);
    return i_ > b;
  }
  // 前视: 下一个项是命名参数吗 = "ident ws '='" 或裸参数关键字 d / k / k2 / h / w (后面不是 '(')
  bool lookahead_param() {
    const size_t save = i_;
    std::string_view id;
    const bool r = ident(id) && (peek('=') || (is_param_key(id) && !peek('(')));
    i_ = save;
    return r;
  }
  static bool is_param_key(std::string_view id) { return id == "d" || id == "k" || id == "k2" || id == "h" || id == "w"; }
  static bool is_num0(char c) { return (c >= '0' && c <= '9') || c == '+' || c == '-' || c == '.'; }
  static constexpr const char *kKeysHint = "参数键只有 d / k / k2 / h / w; 裸键各处独立 (复用展开的各处也各自独立), 要同一个搜索维写 键:名 (如 d:fast)";

  // 绑定组一致: 同键同名的各处 k 域相同 (k) / 特征元数相同 (w); d 恒同域
  bool bound_ok() {
    const auto &ns = e_.nodes;
    for (size_t i = 0; i < ns.size(); ++i)
      for (int t = 1; t < 3; ++t)
        for (size_t j = i + 1; ns[i].op >= 0 && !ns[i].tag[t].empty() && j < ns.size(); ++j) {
          if (ns[j].op < 0 || ns[j].tag[t] != ns[i].tag[t])
            continue;
          const bool same = t == 1 ? kOps[ns[i].op].kdom == kOps[ns[j].op].kdom : ns[i].n_args == ns[j].n_args;
          if (!same) {
            err_ = std::string("绑定 ") + (t == 1 ? "k:" : "w:") + ns[i].tag[t] + " 的各处须" + (t == 1 ? "同 k 域" : "同特征元数") + " (" + kOps[ns[i].op].name + " / " + kOps[ns[j].op].name + ")";
            return false;
          }
        }
    return true;
  }
  // pos 处多出的序列项像什么写错了 (数字 = 参数没写键; 无点的名字 = 编了号的参数键); 都不像 → 空
  std::string stray(size_t pos) {
    const size_t save = i_;
    i_ = pos;
    std::string_view id;
    std::string why;
    if (pos < s_.size() && is_num0(s_[pos]))
      why = "; 参数写成 键=数字 (如 d=30), 序列位置只接表达式";
    else if (ident(id) && id.find('.') == std::string_view::npos && !peek('(') && !peek('.'))
      why = "; " + std::string(id) + " 不是参数键 (" + kKeysHint + ")";
    i_ = save;
    return why;
  }

  // 解析一个表达式项, out = 新节点下标
  bool parse_expr(int &out) {
    const size_t pos0 = (skip_ws(), i_);
    std::string_view id;
    if (eat('$')) { // 引用: 展开成定义体的一份拷贝
      if (!bind_name(id))
        return fail(pos0, "$ 后须跟名 ($名, 名 = 字母 / 数字 / _)");
      const auto it = std::ranges::find_if(binds_, [&](const Bind &b) { return b.name == id; });
      if (it == binds_.end())
        return fail(pos0, "$" + std::string(id) + " 未定义 (先定义后引用: $名 = 子式; …; 根式)");
      ++it->uses;
      out = clone(it->node);
      return true;
    }
    if (!ident(id)) {
      if (i_ < s_.size() && is_num0(s_[i_]))
        return fail(pos0, "没有标量常量: 阈值写成算子的参数 k / k2, 窗长写成 d=数字");
      return fail(pos0, i_ < s_.size() ? std::string("期望算子名或特征 code, 遇到 '") + std::string(char_at(i_)) + "'" : "表达式不完整");
    }
    if (i_ < s_.size() && s_[i_] == '.') { // 限定名: 紧跟的 '.' 段并入 (段可数字开头, 如 5m)
      const size_t b = i_ - id.size();
      while (i_ < s_.size() && (is_ident(s_[i_]) || s_[i_] == '.'))
        ++i_;
      id = s_.substr(b, i_ - b);
    }
    if (!peek('(')) {
      // 特征叶
      if (op_index(id) >= 0)
        return fail(pos0, "算子 " + std::string(id) + " 后须跟 '('");
      switch (fl_.feature(id)) {
      case FeatureState::Missing:
        return fail(pos0, "字段表里没有特征 " + std::string(id) + (id.find('.') == std::string_view::npos ? std::string(" (特征写全名 档.层.列; ") + kKeysHint + ")" : ""));
      case FeatureState::Forbidden:
        return fail(pos0, "特征 " + std::string(id) + " 不许作因子输入 (标签 / 元数据列)");
      case FeatureState::Finer:
        return fail(pos0, "特征 " + std::string(id) + " 比因子层细 (叶的层不能细于因子层)");
      case FeatureState::Ok:
        break;
      }
      Node n;
      n.feature = std::string(id);
      out = add(std::move(n), false);
      return true;
    }
    ++i_; // '('
    const int op = op_index(id);
    if (op < 0)
      return fail(pos0, "未知算子 " + std::string(id));
    const OpInfo &o = kOps[op];
    if (const char *why = layer_ok(o, seg_))
      return fail(pos0, std::string(o.name) + ": " + why);
    {
      Node n;
      n.op = op;
      out = add(std::move(n), false);
    }
    e_.n_ops++;
    int n_args = 0;
    const int max_args = nary(o) ? kLrN : o.arity; // N 元回归的目标叶另占末槽
    bool got_d = false, got_k = false, got_k2 = false, got_h = false, got_w = false, seen_param = false;
    Param p;
    uint8_t free = 0;
    std::string tag[3];
    if (!eat(')')) {
      while (true) {
        skip_ws();
        const size_t pos = i_;
        if (lookahead_param()) {
          seen_param = true;
          std::string_view key;
          ident(key);
          if (!declares(o.params, key))
            return fail(pos, std::string(o.name) + " 不声明参数 " + std::string(key) + (o.params[0] ? " (声明: " + std::string(o.params) + "; " + kKeysHint + ")" : " (无参数)"));
          bool &got = key == "d" ? got_d : key == "k" ? got_k
                                       : key == "k2"  ? got_k2
                                       : key == "h"   ? got_h
                                                      : got_w;
          if (got)
            return fail(pos, "参数 " + std::string(key) + " 重复");
          got = true;
          if (eat(':')) { // 带名裸键 = 绑定的自由参数
            std::string_view nm;
            if (tag_index(key) < 0 || !ident(nm))
              return fail(pos, "绑定写成 键:名 (只 d / k / w, 如 d:fast); 同键同名的各处是同一个搜索维");
            free |= free_bit(key);
            free_value(o, key, p, seg_);
            tag[tag_index(key)] = std::string(nm);
          } else if (!eat('=')) { // 裸键名 = 自由参数
            free |= free_bit(key);
            free_value(o, key, p, seg_);
          } else if (key == "h") {
            std::string_view tok;
            const size_t pt = (skip_ws(), i_);
            if (!hold_tok(tok) || !hold_parse(tok, p.h))
              return fail(pt, "h 须为持有期 token (标签列名写法: 5m / close / t1o / t1 …)");
          } else if (key == "w") { // 序列参数已收齐 (命名参数在后), n_args = 特征元数
            if (!eat('['))
              return fail(i_, "w 写成 w=[数字, …], 一元一个权");
            int nw = 0;
            do {
              double v = 0;
              if (!number(v))
                return fail(i_, "w 的分量须为数字");
              if (nw == n_args)
                return fail(i_, "w 的个数须 = 特征元数 " + std::to_string(n_args));
              p.w[nw++] = static_cast<float>(v);
            } while (eat(','));
            if (!eat(']'))
              return fail(i_, "期望 ',' 或 ']'");
            if (nw != n_args)
              return fail(pos, "w 给了 " + std::to_string(nw) + " 个, 须 = 特征元数 " + std::to_string(n_args));
          } else if (double v = 0; !number(v)) {
            return fail(i_, "参数 " + std::string(key) + " 须为数字");
          } else if (key == "d") {
            if (std::floor(v) != v || v < -2e9 || v > 2e9)
              return fail(pos, "d 须为整数");
            p.d = static_cast<int>(v);
          } else if (key == "k") {
            p.k = static_cast<float>(v);
          } else {
            p.k2 = static_cast<float>(v);
          }
        } else {
          if (seen_param)
            return fail(pos, "序列参数须在命名参数之前");
          if (n_args >= max_args)
            return fail(pos, std::string(o.name) + " 是 " + (nary(o) ? "N (≤ " + std::to_string(max_args) + ")" : std::to_string(o.arity)) + " 元算子, 序列参数过多" + stray(pos));
          int child = -1;
          if (!parse_expr(child))
            return false;
          e_.nodes[static_cast<size_t>(out)].args[n_args++] = child;
        }
        if (eat(')'))
          break;
        if (!eat(','))
          return fail(i_, "期望 ',' 或 ')'");
      }
    }
    if (nary(o) ? n_args < 2 : n_args != o.arity)
      return fail(pos0, std::string(o.name) + " 是 " + (nary(o) ? std::string("N (2..") + std::to_string(max_args) + ")" : std::to_string(o.arity)) + " 元算子, 给了 " +
                            std::to_string(n_args) + " 个序列参数");
    if (declares(o.params, "d") && !got_d)
      return fail(pos0, std::string(o.name) + " 缺参数 d");
    if (declares(o.params, "k") && !got_k)
      return fail(pos0, std::string(o.name) + " 缺参数 k");
    if (declares(o.params, "k2") && !got_k2)
      return fail(pos0, std::string(o.name) + " 缺参数 k2");
    if (declares(o.params, "h") && !got_h)
      return fail(pos0, std::string(o.name) + " 缺参数 h");
    if (declares(o.params, "w") && !got_w)
      return fail(pos0, std::string(o.name) + " 缺参数 w");
    if (const char *why = check_params(o, p, seg_))
      return fail(pos0, std::string(o.name) + ": " + why);
    if ((free & kFreeK) && o.arity == 0 && (o.kdom == KDom::ANY || o.kdom == KDom::GE0)) // 搜 k 要输入分布的分位表, 0 元无输入
      return fail(pos0, std::string(o.name) + " 的 k 须写死 (无输入可定搜索区间)");
    for (int s = 0; s < n_args; ++s) { // 值域: 子.out ⊆ 本元.in (OpTable in / out 列, 逐元同一规则)
      const Node &c = e_.nodes[static_cast<size_t>(e_.nodes[static_cast<size_t>(out)].args[s])];
      if (!arg_ok(c, o, s))
        return fail(pos0, std::string(o.name) + " 第 " + std::to_string(s + 1) + " 元要求 " + dom_name(in_of(o, s)) + ", 而 " + kOps[c.op].name +
                              " 输出 " + dom_name(kOps[c.op].out));
    }
    if (has_h(o.t, o.arity) && !(free & kFreeH)) { // 目标叶: 末元 (前序里排在全部特征子树之后)
      std::string code = fl_.label(p.h);
      if (code.empty())
        return fail(pos0, std::string(o.name) + ": 本层没有 h=" + std::string(hold_token(p.h)) + " 的做多标签列");
      Node t;
      t.feature = std::move(code);
      t.target = true;
      const int ti = add(std::move(t), false);
      e_.nodes[static_cast<size_t>(out)].args[n_args++] = ti;
    }
    Node &n = e_.nodes[static_cast<size_t>(out)];
    n.p = p;
    n.free = free;
    for (int t = 0; t < 3; ++t)
      n.tag[t] = std::move(tag[t]);
    n.n_args = n_args;
    return true;
  }
};

} // namespace detail

// 解析 + 校验. seg = 因子所在层的每段行数 (Contract【层几何】). 失败 → false, err = "位置 N: 原因" (out 内容不可用)
inline bool parse(std::string_view src, const FeatureLookup &fl, int seg, Expr &out, std::string &err) {
  assert(is_seg(seg));
  err.clear();
  detail::Parser p(src, out, err, fl, seg);
  const bool ok = p.run();
  if (!ok)
    out.nodes.clear(), out.n_ops = 0, out.neg = false, out.canon.clear();
  return ok;
}

// 含自由 h (N 元回归的目标未定, 树里缺目标叶)
inline bool free_hold(const Expr &e) {
  for (const Node &n : e.nodes)
    if (n.free & kFreeH)
      return true;
  return false;
}
// 自由 h 落为 hold 后的规范串 (再 parse 即得带目标叶的树; 其余自由参数与方向照留)
inline std::string bind_hold(const Expr &e, rule::HoldId hold) {
  Expr x = e;
  for (Node &n : x.nodes)
    if (n.free & kFreeH) {
      n.free = static_cast<uint8_t>(n.free & ~kFreeH);
      n.p.h = hold;
    }
  return canon_of(x);
}

// ---- alpha 因子的口径 (stat/Contract.hpp【口径 Frame】): 由根算子严格判定, 且根必须是归一算子 ----
//   CS: 根 ∈ {CsRank, CsNormRank, CsZ} (截面居中 → 因子值 = 仓位, β 隔离)
//   TS: 根 = TsRankRoll(d = ts_norm_d(seg)) (自身滚动分位, 窗 = ≤ kMaxD 行的最大整交易日数; 整数天窗: 参照集各日内时刻等份)
//   其他根 (含 TS 包 CS: 截面不再居中, β 漏) → false + err.
//   再拦 alpha (根的输入) 的两种静态可判退化 (Stat 里必然全并列 / 20 组填不满, 评出来永远是空), 只读 OpTable out 列 + 树结构:
//     离散值域 (dom_discrete: 0/1 掩码 / 符号 / 桶号, 分位只有几个取值) / 沿资产轴不变异 (varies_a = false: 每 t 截面全相同)
//   因子文件 / 构建器都走这一个判据 (模板也判: TS 根的 d 须写死 ts_norm_d(seg), 裸 d 的占位值 1 过不了)

// 节点值是否沿资产轴 a 变异 (结构推导): 特征叶变异; 算子节点 = 非截面广播 (out ≠ BCAST) 且任一输入变异
//   (无特征叶的纯参数树 → 恒 false; TsTodMask 只看 t_D, 每 t 全资产同值)
inline bool varies_a(const Expr &e, int i) {
  const Node &n = e.nodes[static_cast<size_t>(i)];
  if (n.op < 0)
    return true;
  if (kOps[n.op].out == Dom::BCAST)
    return false;
  for (int k = 0; k < n.n_args; ++k)
    if (!e.nodes[static_cast<size_t>(n.args[k])].target && varies_a(e, n.args[k]))
      return true;
  return false;
}

// seg = 因子所在层的每段行数 (TS 根的 d = stat::ts_norm_d(seg))
inline bool root_frame(const Expr &e, int seg, stat::Frame &out, std::string &err) {
  const Node &r = e.root();
  const int nd = stat::ts_norm_d(seg);
  stat::Frame f;
  if (cs_root(r.op)) {
    f = stat::Frame::Cs;
  } else if (r.op == kTsRoot) {
    if (r.free & kFreeD) {
      err = "TS 口径根 TsRankRoll 的 d 是口径定义, 须写死 " + std::to_string(nd) + ", 不能是自由参数";
      return false;
    }
    if (r.p.d != nd) {
      err = "TS 口径根 TsRankRoll 的 d 须为 " + std::to_string(nd) + " (本层 " + std::to_string(nd / seg) + " 个交易日), 现为 " + std::to_string(r.p.d);
      return false;
    }
    f = stat::Frame::Ts;
  } else {
    err = "根须是归一算子: CsRank / CsNormRank / CsZ (截面口径) 或 TsRankRoll(d=" + std::to_string(nd) + ") (时序口径)";
    return false;
  }
  assert(kOps[r.op].arity == 1); // 归一算子都是一元
  const int in = r.args[0];
  const Node &n = e.nodes[static_cast<size_t>(in)];
  if (n.op >= 0 && dom_discrete(kOps[n.op].out)) {
    err = std::string("根的输入 ") + kOps[n.op].name + " 是离散值域 (0/1 掩码 / 符号 / 桶号), 分位只有几个取值 (退化); 先套窗口统计 (如 TsMeanRoll) 再归一";
    return false;
  }
  if (!varies_a(e, in)) {
    err = std::string("根的输入 ") + (n.op >= 0 ? kOps[n.op].name : n.feature.c_str()) + " 沿资产轴不变异 (无特征叶或被截面广播量抹平), 每 t 截面全相同 (退化)";
    return false;
  }
  out = f;
  return true;
}

} // namespace factor::expr
