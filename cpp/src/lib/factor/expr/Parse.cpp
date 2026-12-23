#include "lib/base/text/Str.hpp"
#include "lib/factor/expr/Shape.hpp"

#include <algorithm>
#include <cstdlib>
#include <map>
#include <utility>

namespace factor::expr {

namespace {
// 自由参数的占位值 (过 check_params 的任一合法值; d = 窗长下限, k 按 k域, TOD 的 k = 0 / k2 = seg, h = T+1 同刻, w = 全 1, 只动该键)
void free_value(const OpInfo &o, std::string_view key, Param &p, int seg) {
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

// 静态类型检查的唯一规则: 父算子该元的 in 是严格域 (dom_strict) 时, 子节点 (算子) 的 out 须 ⊆ in;
// 特征叶放行 (值域只能在 eval 前按数据查 dom_holds); 非严格域是语义声明, 越界格由算子自身按退化规则处理, 不在此否决
bool arg_ok(const Node &child, const OpInfo &parent, int slot) {
  const Dom in = in_of(parent, slot);
  return child.op < 0 || !dom_strict(in) || dom_sub(kOps[child.op].out, in);
}

bool is_ident0(char c) { return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'; }
bool is_ident(char c) { return is_ident0(c) || (c >= '0' && c <= '9'); }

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
  std::string_view char_at(size_t i) const { return s_.substr(i, base::str::fwd(s_, i, 1) - i); } // i 处的一个完整 UTF-8 字
  bool fail(size_t pos, const std::string &msg) {
    const size_t a = base::str::back(s_, pos > 24 ? pos - 24 : 0), b = base::str::back(s_, std::min(s_.size(), pos + 16));
    err_ = "位置 " + std::to_string(pos) + " (" + (a ? "…" : "") + std::string(s_.substr(a, pos - a)) + "‸" + std::string(s_.substr(pos, b - pos)) + (b < s_.size() ? "…" : "") +
           "): " + msg;
    return false;
  }
  void skip_ws() {
    while (i_ < s_.size() && is_space(s_[i_]))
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

} // namespace

// 解析 + 校验. seg = 因子所在层的每段行数 (Contract【层几何】). 失败 → false, err = "位置 N: 原因" (out 内容不可用)
bool parse(std::string_view src, const FeatureLookup &fl, int seg, Expr &out, std::string &err) {
  assert(is_seg(seg));
  err.clear();
  Parser p(src, out, err, fl, seg);
  const bool ok = p.run();
  if (!ok)
    out.nodes.clear(), out.n_ops = 0, out.neg = false, out.canon.clear();
  return ok;
}

} // namespace factor::expr
