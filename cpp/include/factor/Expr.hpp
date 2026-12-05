#pragma once

// =============================================================================
// 因子表达式 解析 / 序列化: 文本 ↔ 树 (parse / to_string) + 静态校验
// =============================================================================
//   语法 (前缀函数式; 算子名 = OpTable e_name, 特征 = 限定名, 参数命名):
//     expr    := Op '(' [expr {',' expr}] {',' param} ')' | feature
//     feature := ident {'.' [A-Za-z0-9_]+}      (限定名整串交 FeatureLookup::feat 解释, 如 档.层.列)
//     param   := key '=' number | 'h' '=' hold | 'w' '=' '[' number {',' number} ']' | key      key := 'd' | 'k' | 'k2' | 'h' | 'w'
//     hold    := 持有期 token (5m / close / t1o / t2 …, define/Label.hpp hold_parse)
//   d / TOD 的单位是因子层的行 (Contract【层几何】, parse 收 seg)
//   例:  CsRank(TsMeanRoll(TsLog(bar.5m.amt_todz_5d), d=30))      TsTodMask(k=15, k2=255)      CsRank(TsMeanRoll(TsLog(lob.1m.amt), d))
//        CsRank(CsLinRankRoll(bar.1d.mcap, bar.1d.sp_neu, bar.1d.cp_neu, d=60, k=0.1, h=t1))
//        CsRank(CsLinRankFix(bar.1d.mcap, bar.1d.sp_neu, bar.1d.cp_neu, w=[-1, 0.5, 0.5]))
//        CsRank(TsCorrRoll(TsLinFix(bar.1d.open_day, bar.1d.vwap_day, w), bar.1d.volume_day, d))
//   规矩:
//     序列参数在前 (个数 = 元数; N 元算子 2..kLrN 个), 命名参数在后 (= OpTable 参数列声明的全部字段, 不多不少, 无隐含默认)
//     N 元定权的 w 一元一个, 个数 = 特征元数; 裸 w = 全部分量自由.
//     N 元回归的目标 (h 持有期的做多标签列) 不写: h 具体时由 FeatureLookup::label 查出, 作末元叶 (Node::target) 补进树,
//       不进规范串 (h 已说明它); h 自由时没有这一叶 —— Search 先把 h 落到所搜持有期再解析 (bind_hold), h 不作搜索维.
//     裸键名 (无 '=') = **自由参数** (Node::free 位): 值待参数搜索定, 各节点独立.
//     带名裸键 键:名 (只 d / k / w, 如 d:fast) = **绑定的自由参数**: 同键同名的各处是同一个搜索维 (重复子式的窗 / 权一起搜;
//       各处须同 k 域 / 同特征元数). 绑定后同一子式的各处规范串相同, Dag 去重只算一次.
//       含自由参数的树是**模板** (is_template), 只能进 Search (Search/Space.hpp 的槽 = 自由参数, 写数字的不搜); 评估 / Dag 只接具体树.
//       自由参数在树里带一个合法占位值 (free_value), 只为 check_params / 规范串往返, 无业务含义; 规范串里仍打裸键名.
//     无标量常量元 (OpTable 无常量输入; 阈值一律走 k)
//     PascalCase 算子 / snake_case 特征, 大小写敏感, 词法上无歧义 (裸 d / k / k2 / h / w 是参数关键字, 不作特征名)
//   静态校验 (parse 内一次做完):
//     算子在 OpTable / 算子在本层有意义 (layer_ok: 日层拒 Cum 与日内时段) / 元数对 / 参数声明齐且无多余 / 参数值域 (d ∈ [窗长下限 roll_d_min, kMaxD]; k 按 OpTable k域 列; h 本层合法且有标签列; w 有限) /
//     特征存在且可作输入 (LB 标签 / META 门控列不许: 前视) / 逐元值域: 父算子该元 in 为严格域 (INT, 即组 id) 时
//     子算子 out ⊆ in (OpTable in / out 列; 特征叶放行 —— 其整数性与 [0, kMaxGroup) 值域在 eval 前按数据查)
//   类型信息只读 OpTable 的 (k域, in, out) 列, 本头不点任何算子名 (根归一算子集除外: 那是口径定义, 不是类型)
//   节点序 = 前序 (根 = 0, 子树紧随, 左→右)
//   本头只依赖 Contract / OpTable, 不依赖 features/: 特征 / 标签查询由调用方经 FeatureLookup 注入.
//   出错策略: 表达式来自人 / agent / 落盘文件, 不合法是**正常输入** → parse 返回 false + err, 不 assert; 内部不变量照旧 assert.
// =============================================================================

#include "factor/Contract.hpp"
#include "factor/OpTable.hpp"
#include "factor/Stat/Contract.hpp" // Frame / ts_norm_d (root_frame)

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <string>
#include <string_view>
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
    p.h = kHoldT1;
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
constexpr int tag_ix(std::string_view key) { return key == "d" ? 0 : key == "k" ? 1
                                                                 : key == "w"   ? 2
                                                                                : -1; }
inline std::string tag_text(const std::string &t) { return t.empty() ? std::string() : ":" + t; }

struct Node {
  int op = -1;         // kOps 下标; -1 = 特征叶
  std::string feat;    // 叶: 特征 code
  bool target = false; // 叶: N 元回归的目标 (标签列; 规范串不写, 由父节点 h 推出)
  int args[kMaxIn];    // 子节点下标 (前 n_args 个有效)
  int n_args = 0;      // 子节点数 (定元 = arity; N 元 = 特征元数, 回归另加 1 个目标叶 (h 自由时无))
  Param p;             // 本节点参数 (只有 OpTable 声明的字段有意义; 自由参数处是占位值)
  uint8_t free = 0;    // 自由参数位 (kFreeD / kFreeK / kFreeK2 / kFreeH / kFreeW); 非 0 ⇒ 模板
  std::string tag[3];  // 自由 d / k / w 的绑定名 (tag_ix 下标; 空 = 独立)
  Node() { std::fill(args, args + kMaxIn, -1); }
};

struct Expr {
  std::vector<Node> nodes; // 前序, 根 = 0
  int n_ops = 0;           // 算子节点数
  std::string canon;       // 规范串 (含当前参数, 自由参数打裸键名; parse 末尾刷新)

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
  // 第 j 个算子节点 (前序) 的下标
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
inline void to_string_rec(const Expr &e, int i, std::string &s) {
  const Node &n = e.nodes[static_cast<size_t>(i)];
  if (n.op < 0) {
    s += n.feat;
    return;
  }
  const OpInfo &o = kOps[n.op];
  s += o.name;
  s += '(';
  bool first = true;
  for (int a = 0; a < n.n_args; ++a) {
    if (e.nodes[static_cast<size_t>(n.args[a])].target)
      continue;
    sep(s, first);
    to_string_rec(e, n.args[a], s);
  }
  params_text(o, n.p, n.free, n.tag, n.n_args, s, first);
  s += ')';
}
} // namespace detail

// 子树 i 的规范串 (根 i = 0 即整棵)
inline std::string to_string(const Expr &e, int i = 0) {
  std::string s;
  detail::to_string_rec(e, i, s);
  return s;
}

// 规模 (agent 的算子上限按它): 同一子式只计一次 (Dag 也只算一次), TsConst 不计 (常数项不是结构);
//   含未绑定自由参数的子式各自成维, 规范串相同也不并
inline int distinct_ops(const Expr &e) {
  static constexpr int kConst = op_index("TsConst");
  const std::function<bool(int)> loose = [&](int i) {
    const Node &n = e.nodes[static_cast<size_t>(i)];
    if (n.op < 0)
      return false;
    for (int t = 0; t < 3; ++t)
      if ((n.free & (t == 0 ? kFreeD : t == 1 ? kFreeK
                                              : kFreeW)) &&
          n.tag[t].empty())
        return true;
    if (n.free & kFreeK2)
      return true;
    for (int a = 0; a < n.n_args; ++a)
      if (loose(n.args[a]))
        return true;
    return false;
  };
  std::vector<std::string> seen;
  for (size_t i = 0; i < e.nodes.size(); ++i) {
    const Node &n = e.nodes[i];
    if (n.op < 0 || n.op == kConst)
      continue;
    std::string key = to_string(e, static_cast<int>(i)) + (loose(static_cast<int>(i)) ? "#" + std::to_string(i) : std::string());
    if (std::find(seen.begin(), seen.end(), key) == seen.end())
      seen.push_back(std::move(key));
  }
  return static_cast<int>(seen.size());
}

inline Expr Expr::placeholder() const {
  Expr out = *this;
  for (Node &n : out.nodes) {
    assert(!(n.free & kFreeH) && "h 自由的模板缺目标叶, 先 bind_hold");
    n.free = 0;
  }
  out.canon = to_string(out);
  return out;
}

// x 是模板 t 的实例: 结构 (算子 / 特征叶 / 子序) 相同, t 的固定参数在 x 里同值, t 的自由参数在 x 里已落值 (x 具体)
inline bool instance_of(const Expr &t, const Expr &x) {
  if (t.nodes.size() != x.nodes.size() || x.is_template())
    return false;
  for (size_t i = 0; i < t.nodes.size(); ++i) { // 前序一一对应
    const Node &a = t.nodes[i], &b = x.nodes[i];
    if (a.op != b.op || a.feat != b.feat || a.target != b.target || a.n_args != b.n_args)
      return false;
    for (int s = 0; s < a.n_args; ++s)
      if (a.args[s] != b.args[s])
        return false;
    if (a.op < 0)
      continue;
    const OpInfo &o = kOps[a.op];
    if (declares(o.params, "d") && !(a.free & kFreeD) && a.p.d != b.p.d)
      return false;
    if (declares(o.params, "k") && !(a.free & kFreeK) && a.p.k != b.p.k)
      return false;
    if (declares(o.params, "k2") && !(a.free & kFreeK2) && a.p.k2 != b.p.k2)
      return false;
    if (declares(o.params, "h") && !(a.free & kFreeH) && a.p.h != b.p.h)
      return false;
    if (declares(o.params, "w") && !(a.free & kFreeW) && !std::equal(a.p.w, a.p.w + a.n_args, b.p.w))
      return false;
  }
  return true;
}

// ---- 特征查询 (调用方注入; factor/ 不认识字段表) ----
enum class FeatState : uint8_t { MISSING,   // 字段表里没有
                                 FORBIDDEN, // 有, 但不许作因子输入 (标签 / ts_valid)
                                 FINER,     // 有, 但比因子层细 (因子层 = 所用特征的最细层)
                                 OK };
struct FeatureLookup {
  std::function<FeatState(std::string_view code)> feat;
  std::function<std::string(HoldId hold)> label; // h 持有期的回归目标叶 code (本层做多标签列); 无 → 空串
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
    int root = -1;
    if (!parse_expr(root))
      return false;
    assert(root == 0);
    skip_ws();
    if (i_ != s_.size())
      return fail(i_, "表达式末尾有多余字符");
    if (!bound_ok())
      return false;
    e_.canon = to_string(e_);
    return true;
  }

private:
  std::string_view s_;
  size_t i_ = 0;
  Expr &e_;
  std::string &err_;
  const FeatureLookup &fl_;
  int seg_; // 本层每段行数 (TOD 上界)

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
  static constexpr const char *kKeysHint = "参数键只有 d / k / k2 / h / w; 裸键各节点独立, 要多处同搜写 键:名 (如 d:fast)";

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
      switch (fl_.feat(id)) {
      case FeatState::MISSING:
        return fail(pos0, "字段表里没有特征 " + std::string(id) + (id.find('.') == std::string_view::npos ? std::string(" (特征写全名 档.层.列; ") + kKeysHint + ")" : ""));
      case FeatState::FORBIDDEN:
        return fail(pos0, "特征 " + std::string(id) + " 不许作因子输入 (标签 / 元数据列)");
      case FeatState::FINER:
        return fail(pos0, "特征 " + std::string(id) + " 比因子层细 (叶的层不能细于因子层)");
      case FeatState::OK:
        break;
      }
      out = static_cast<int>(e_.nodes.size());
      Node n;
      n.feat = std::string(id);
      e_.nodes.push_back(std::move(n));
      return true;
    }
    ++i_; // '('
    const int op = op_index(id);
    if (op < 0)
      return fail(pos0, "未知算子 " + std::string(id));
    const OpInfo &o = kOps[op];
    if (const char *why = layer_ok(o, seg_))
      return fail(pos0, std::string(o.name) + ": " + why);
    out = static_cast<int>(e_.nodes.size());
    {
      Node n;
      n.op = op;
      e_.nodes.push_back(std::move(n));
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
            if (tag_ix(key) < 0 || !ident(nm))
              return fail(pos, "绑定写成 键:名 (只 d / k / w, 如 d:fast); 同键同名的各处是同一个搜索维");
            free |= free_bit(key);
            free_value(o, key, p, seg_);
            tag[tag_ix(key)] = std::string(nm);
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
      t.feat = std::move(code);
      t.target = true;
      e_.nodes[static_cast<size_t>(out)].args[n_args++] = static_cast<int>(e_.nodes.size());
      e_.nodes.push_back(std::move(t));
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
    out.nodes.clear(), out.n_ops = 0, out.canon.clear();
  return ok;
}

// 含自由 h (N 元回归的目标未定, 树里缺目标叶)
inline bool free_hold(const Expr &e) {
  for (const Node &n : e.nodes)
    if (n.free & kFreeH)
      return true;
  return false;
}
// 自由 h 落为 hold 后的规范串 (再 parse 即得带目标叶的树; 其余自由参数照留)
inline std::string bind_hold(const Expr &e, HoldId hold) {
  Expr x = e;
  for (Node &n : x.nodes)
    if (n.free & kFreeH) {
      n.free = static_cast<uint8_t>(n.free & ~kFreeH);
      n.p.h = hold;
    }
  return to_string(x);
}

// ---- alpha 因子的口径 (Stat/Contract.hpp【口径 Frame】): 由根算子严格判定, 且根必须是归一算子 ----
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
    f = stat::Frame::CS;
  } else if (r.op == kTsRoot) {
    if (r.free & kFreeD) {
      err = "TS 口径根 TsRankRoll 的 d 是口径定义, 须写死 " + std::to_string(nd) + ", 不能是自由参数";
      return false;
    }
    if (r.p.d != nd) {
      err = "TS 口径根 TsRankRoll 的 d 须为 " + std::to_string(nd) + " (本层 " + std::to_string(nd / seg) + " 个交易日), 现为 " + std::to_string(r.p.d);
      return false;
    }
    f = stat::Frame::TS;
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
    err = std::string("根的输入 ") + (n.op >= 0 ? kOps[n.op].name : n.feat.c_str()) + " 沿资产轴不变异 (无特征叶或被截面广播量抹平), 每 t 截面全相同 (退化)";
    return false;
  }
  out = f;
  return true;
}

} // namespace factor::expr
