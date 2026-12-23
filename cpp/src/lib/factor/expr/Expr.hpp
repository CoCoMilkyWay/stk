// 因子表达式 解析 / 序列化: 文本 ↔ 树 (parse / to_str) + 静态校验
//   语法 (前缀函数式; 算子名 = OpTable e_name, 特征 = 限定名, 参数命名):
//     src     := ['-'] {bind ';'} expr          (前导 '-' = 整体取反 (Expr::neg → Stat 方向 kRev, dir_of); 只在最外层, 不是算子, 不进树)
//     bind    := '$' name '=' expr              (子式命名: 先定义后引用, 定义体可引用前面的名; name := [A-Za-z0-9_]+)
//     expr    := Op '(' [expr {',' expr}] {',' param} ')' | feature | '$' name
//     feature := ident {'.' [A-Za-z0-9_]+}      (限定名整串交 FeatureLookup::feature 解释, 如 档.层.列)
//     param   := key '=' number | 'h' '=' hold | 'w' '=' '[' number {',' number} ']' | key      key := 'd' | 'k' | 'k2' | 'h' | 'w'
//     hold    := 持有期 token (5m / close / t1o / t2 …, lib/rule/Label.hpp hold_parse)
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
#pragma once

#include "lib/factor/contract/Contract.hpp"
#include "lib/factor/contract/OpTable.hpp"
#include "lib/factor/stat/Contract.hpp" // Frame / ts_norm_d (root_frame)

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <functional>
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
const char *layer_ok(const OpInfo &o, int seg);

// 参数值域校验: nullptr = 合法, 否则一句话原因 (只查该算子声明的字段; k 按 OpTable k域 列; seg = 本层每段行数, TOD 上界 / h 合法性)
const char *check_params(const OpInfo &o, const Param &p, int seg);

// 签名 LaTeX (GUI Operators 表 operand 列 / operators.json operand 键), 从表列生成:
//   序列元 x, y, z 按 in 值域, 相邻同域合并 ("x, y \in ℝ"); 再参数 d{=}⟨d⟩ ∈ ℤ₊ / k{=}⟨k⟩ ∈ k域 (TOD 整段自带 k, k2);
//   N 元写 x_1, \dots, x_N 并注元数 2..kLrN; 末加 h{=}⟨h⟩ (回归) / w{=}⟨w⟩ (定权); 元与参数间 ";\; ", 占位符 ⟨d⟩ ⟨k⟩ ⟨k2⟩ ⟨h⟩ ⟨w⟩ 由 GUI 换成本轮实际值
std::string operand_tex(const OpInfo &o);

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

// ---- 序列化 ----
// k / k2 / w 分量在规范串里的写法 (唯一一处); kv_of = 值经规范串往返 (写出再解析) 后的 float. 程序落值 (Search) 先过它,
// 树上的值与解析规范串所得逐位相同 ⇒ 评过的就是落盘的
std::string k_text(double v);
float kv_of(double v);

// 子树 i 的规范串 (根 i = 0 即整式; 不带方向记号): 子树内出现 ≥ 2 处的同一写法的算子子式写成 "$k = 定义; ", 各处写 $k (k 按定义序), 末尾是根式
std::string to_str(const Expr &e, int i = 0);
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
std::string wrapped(const Expr &e, int op);

// x 是模板 t 的实例: 展开后结构 (算子 / 特征叶 / 子序) 相同, t 的固定参数在 x 里同值, t 的自由参数在 x 里已落值 (x 具体); 方向不论 (由 Search 定).
//   两树展开后逐位置对应: 裸键各自落值, 同名绑定 (键:名) 的各处须同值.
//   map 非空: 另交回节点对应 (t 的节点 → x 的节点)
bool instance_of(const Expr &t, const Expr &x, std::vector<int> *map = nullptr, const rule::HoldId *hold = nullptr);

// 因子基的模板 (文件头 规矩): 参数全部交给 Search (写了数字的 d / k / k2 / w → false; 例外: TS 口径根的 d / h / 0 元算子的 ANY / GE0 域 k) + 写出的算子 ≤ kMaxOps
bool tmpl_ok(const Expr &e, std::string &err);

// ---- 特征查询 (调用方注入; lib/factor/ 不认识字段表) ----
enum class FeatureState : uint8_t { Missing,   // 字段表里没有
                                    Forbidden, // 有, 但不许作因子输入 (标签 / ts_valid)
                                    Finer,     // 有, 但比因子层细 (因子层 = 所用特征的最细层)
                                    Ok };
struct FeatureLookup {
  std::function<FeatureState(std::string_view code)> feature;
  std::function<std::string(rule::HoldId hold)> label; // h 持有期的回归目标叶 code (本层做多标签列); 无 → 空串
};

// ---- 解析 ----
constexpr bool is_space(char c) { return c == ' ' || c == '\t' || c == '\n' || c == '\r'; }
// 解析 + 校验. seg = 因子所在层的每段行数 (Contract【层几何】). 失败 → false, err = "位置 N: 原因" (out 内容不可用)
bool parse(std::string_view src, const FeatureLookup &fl, int seg, Expr &out, std::string &err);

// 含自由 h (N 元回归的目标未定, 树里缺目标叶)
bool free_hold(const Expr &e);
// 自由 h 落为 hold 后的规范串 (再 parse 即得带目标叶的树; 其余自由参数与方向照留)
std::string bind_hold(const Expr &e, rule::HoldId hold);

// ---- alpha 因子的口径 (stat/Contract.hpp【口径 Frame】): 由根算子严格判定, 且根必须是归一算子 ----
//   CS: 根 ∈ {CsRank, CsNormRank, CsZ} (截面居中 → 因子值 = 仓位, β 隔离)
//   TS: 根 = TsRankRoll(d = ts_norm_d(seg)) (自身滚动分位, 窗 = ≤ kMaxD 行的最大整交易日数; 整数天窗: 参照集各日内时刻等份)
//   其他根 (含 TS 包 CS: 截面不再居中, β 漏) → false + err.
//   再拦 alpha (根的输入) 的两种静态可判退化 (Stat 里必然全并列 / 20 组填不满, 评出来永远是空), 只读 OpTable out 列 + 树结构:
//     离散值域 (dom_discrete: 0/1 掩码 / 符号 / 桶号, 分位只有几个取值) / 沿资产轴不变异 (varies_a = false: 每 t 截面全相同)
//   因子文件 / 构建器都走这一个判据 (模板也判: TS 根的 d 须写死 ts_norm_d(seg), 裸 d 的占位值 1 过不了)
bool root_frame(const Expr &e, int seg, stat::Frame &out, std::string &err);

} // namespace factor::expr
