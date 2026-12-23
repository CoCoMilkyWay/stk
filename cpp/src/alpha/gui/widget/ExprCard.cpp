#include "alpha/gui/widget/ExprCard.hpp"
#include "imgui.h"
#include "lib/factor/expr/Expr.hpp"
#include "shared/gui/task/Task.hpp"
#include "shared/gui/widget/Tip.hpp"

#include <algorithm>
#include <cassert>
#include <limits>
#include <utility>
#include <vector>

namespace alpha::gui {

// ============================================================================
// 表达式显示
// ============================================================================
namespace {

// 表达式 (显示的都是解析通过的规范串: 项间恒 ", ", 绑定间恒 "; ", 无多余空白). 按语法着色, 同类同色: 算子按类 (逐点 / 时序窗 / 截面 / 组截面, OpTable 的 t / a 列),
// 特征 (档.层. 淡 + 列名), 参数 (键 / 值 / 裸键 = 自由参数), 括号按嵌套深度轮换色, 逗号 / 等号淡, 复用的子式 $1 $2 ….
// 头行只占一行 (根式; 过宽截断补 …); 悬停 = 整式卡片, 点击 = 卡片常驻 (点外面关; 常驻时悬停算子 / 参数 / 名给说明). 卡片 = 缩进树 + 绑定:
//   · 树: 一行放得下的子式就地写一行; 放不下的算子独占一行 (名 + 参数), 序列参数缩进在下 (├─ │ └─ 引导线)
//   · 绑定: 规范串里复用的子式 (Expr.hpp 文件头 规范串), 各处只写名, 定义列在「其中」(定义序, 定义里可再引用前面的名)
constexpr ImVec4 kExOpPoint(0.72f, 0.66f, 0.98f, 1.f), kExOpRoll(0.45f, 0.85f, 0.55f, 1.f), kExOpCs(1.00f, 0.65f, 0.30f, 1.f),
    kExOpGroup(0.95f, 0.50f, 0.75f, 1.f);
constexpr ImVec4 kExFeaturePre(0.38f, 0.58f, 0.66f, 1.f), kExFeatureCol(0.45f, 0.85f, 0.95f, 1.f);
constexpr ImVec4 kExKey(0.85f, 0.80f, 0.45f, 1.f), kExNum(1.00f, 0.90f, 0.60f, 1.f), kExFree(0.95f, 0.40f, 0.95f, 1.f), kExNeg(1.00f, 0.35f, 0.35f, 1.f);
constexpr ImVec4 kExParen[] = {{0.85f, 0.85f, 0.55f, 1.f}, {0.55f, 0.70f, 0.95f, 1.f}, {0.80f, 0.55f, 0.85f, 1.f}, {0.50f, 0.80f, 0.65f, 1.f}};
constexpr ImVec4 kExRef(0.40f, 0.70f, 1.00f, 1.f);
constexpr float kCardEm = 48.f; // 卡片行宽 (字号倍数): 子式就地写超过它才拆行
constexpr std::string_view kTeeMid = "├─ ", kTeeEnd = "└─ ", kPipe = "│  ", kGap = "   ", kDefGap = "    ";

// 规范串的语法图 (只认句法: 绑定 / 算子 / 特征叶 / 引用 / 参数段, 不解释特征与参数)
struct ExNode {
  std::string_view s;      // 子式原文 (引用处 = 名)
  std::string_view name;   // 算子名 / 特征 / 引用的名 ($k)
  std::string_view params; // 参数段 (如 "d=30, k=0.1"; 无 = 空)
  std::vector<int> kids;   // 序列参数
  bool op = false;
  int ref = -1; // 引用: 绑定下标
};
struct ExTree {
  bool neg = false;                    // 前导 '-'
  std::vector<ExNode> nodes;           // 各定义体与根式的节点
  std::vector<std::string_view> names; // 绑定 → 名 (定义序)
  std::vector<int> defs;               // 绑定 → 定义体节点
  int root = -1;                       // 根式节点
};

// i 处是否参数项起头: 参数键 (k2 / d / k / h / w) 后跟 '=' / ':' (绑定名) / ',' / ')' (裸键)
bool ex_param_at(std::string_view s, size_t i) {
  for (const std::string_view k : {"k2", "d", "k", "h", "w"})
    if (s.substr(i, k.size()) == k && i + k.size() < s.size() && std::string_view("=:,)").find(s[i + k.size()]) != std::string_view::npos)
      return true;
  return false;
}
int ex_parse(std::string_view s, size_t &i, ExTree &t) {
  std::vector<ExNode> &out = t.nodes;
  const size_t b = i;
  const int me = static_cast<int>(out.size());
  out.emplace_back();
  i = std::min(s.find_first_of("(,);", i), s.size());
  out[static_cast<size_t>(me)].name = s.substr(b, i - b);
  if (s[b] == '$') {
    const auto it = std::ranges::find(t.names, out[static_cast<size_t>(me)].name);
    assert(it != t.names.end() && "引用须在定义之后");
    out[static_cast<size_t>(me)].ref = static_cast<int>(it - t.names.begin());
  } else if (i < s.size() && s[i] == '(') {
    out[static_cast<size_t>(me)].op = true;
    for (++i; i < s.size() && s[i] != ')';) {
      if (ex_param_at(s, i)) { // 参数段在末, 直到本层 ')' (w 的 [...] 里无括号)
        const size_t e = s.find(')', i);
        assert(e != std::string_view::npos);
        out[static_cast<size_t>(me)].params = s.substr(i, e - i);
        i = e;
        break;
      }
      const int k = ex_parse(s, i, t);
      out[static_cast<size_t>(me)].kids.push_back(k);
      if (i < s.size() && s[i] == ',') {
        assert(s.substr(i, 2) == ", ");
        i += 2;
      }
    }
    assert(i < s.size() && s[i] == ')');
    ++i;
  }
  out[static_cast<size_t>(me)].s = s.substr(b, i - b);
  return me;
}

// 建图: ['-'] {"$k = 定义; "} 根式
ExTree ex_tree(std::string_view s) {
  ExTree t;
  t.neg = !s.empty() && s[0] == '-';
  size_t i = t.neg ? 1 : 0;
  for (size_t e; s.substr(i, 1) == "$" && (e = s.find(" = ", i)) != std::string_view::npos && e < s.find_first_of("(,);", i);) {
    t.names.push_back(s.substr(i, e - i));
    i = e + 3;
    t.defs.push_back(ex_parse(s, i, t));
    assert(s.substr(i, 2) == "; ");
    i += 2;
  }
  t.root = ex_parse(s, i, t);
  assert(i == s.size());
  return t;
}

// 子式 n 就地写的串 (引用写名): 量宽用
void ex_flat(const ExTree &t, int n, std::string &o) {
  const ExNode &x = t.nodes[static_cast<size_t>(n)];
  o += x.name;
  if (!x.op)
    return;
  o += '(';
  for (size_t k = 0; k < x.kids.size(); ++k) {
    if (k)
      o += ", ";
    ex_flat(t, x.kids[k], o);
  }
  if (!x.params.empty())
    o.append(x.kids.empty() ? "" : ", ").append(x.params);
  o += ')';
}
float ex_width(std::string_view s) { return ImGui::CalcTextSize(s.data(), s.data() + s.size()).x; }

// 逐词同行画 (词间不留空); 过截断线的词不画, 补 … 后停笔. put 返回该词是否悬停 (tips 开才报)
struct ExPen {
  float stop = std::numeric_limits<float>::max(); // 截断线 (屏幕 x)
  bool tips = false;                              // 词上悬停给说明 (常驻卡片才开; 头行 / 悬停卡片的悬停归卡片)
  bool first = true, cut = false;                 // first = 下一词起新行
  bool put(std::string_view t, const ImVec4 &c) {
    if (cut)
      return false;
    if (!first)
      ImGui::SameLine(0.f, 0.f);
    first = false;
    if (ImGui::GetCursorScreenPos().x + ex_width(t) > stop) {
      cut = true;
      ImGui::TextDisabled("…");
      return false;
    }
    ImGui::PushStyleColor(ImGuiCol_Text, c);
    ImGui::TextUnformatted(t.data(), t.data() + t.size());
    ImGui::PopStyleColor();
    return tips && ImGui::IsItemHovered();
  }
};

void ex_neg(ExPen &p) {
  if (p.put("-", kExNeg))
    kit::tip("整体取反: 因子值越低越做多 (以下各图都按此方向, G20 恒是做多端)");
}
void ex_op(ExPen &p, std::string_view name) {
  const int oi = factor::expr::op_index(name);
  ImVec4 c = kit::status_color(state::TaskStatus::Kind::Error);
  if (oi >= 0) {
    const factor::expr::OpInfo &o = factor::expr::kOps[oi];
    c = o.a == factor::A::ALL ? kExOpCs : o.a == factor::A::GROUP ? kExOpGroup
                                      : o.t == factor::T::POINT   ? kExOpPoint
                                                                  : kExOpRoll;
  }
  if (p.put(name, c) && oi >= 0)
    kit::tip("%s  %s\n%s", factor::expr::kOps[oi].name, factor::expr::kOps[oi].c_name, factor::expr::kOps[oi].note);
}
void ex_feature(ExPen &p, std::string_view f) {
  const size_t dot = f.rfind('.');
  if (dot == std::string_view::npos) {
    p.put(f, kExFeatureCol);
    return;
  }
  p.put(f.substr(0, dot + 1), kExFeaturePre);
  p.put(f.substr(dot + 1), kExFeatureCol);
}
// 参数段: 键=值 (w=[…] 逐分量) / 裸键 / 键:名 (自由参数)
void ex_params(ExPen &p, std::string_view s) {
  const ImVec4 dim = ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled);
  for (size_t i = 0;;) {
    const size_t ke = std::min(s.find_first_of("=:,", i), s.size());
    const std::string_view key = s.substr(i, ke - i);
    i = ke;
    if (i < s.size() && s[i] == '=') {
      p.put(key, kExKey);
      p.put("=", dim);
      if (s[++i] == '[') {
        p.put("[", dim);
        for (++i;;) {
          const size_t e = s.find_first_of(",]", i);
          assert(e != std::string_view::npos);
          p.put(s.substr(i, e - i), kExNum);
          if ((i = e) < s.size() && s[i] == ']')
            break;
          p.put(", ", dim);
          i += 2;
        }
        p.put("]", dim);
        ++i;
      } else {
        const size_t e = std::min(s.find(',', i), s.size());
        p.put(s.substr(i, e - i), kExNum);
        i = e;
      }
    } else {
      const size_t e = std::min(s.find(',', i), s.size());
      const std::string_view tag = s.substr(i, e - i); // ":名" (绑定) / 空
      const bool on_key = p.put(key, kExFree), on_tag = !tag.empty() && p.put(tag, kExFree);
      if (on_key || on_tag) {
        if (tag.empty())
          kit::tip("自由参数 %.*s: 值待 Search 定", static_cast<int>(key.size()), key.data());
        else
          kit::tip("绑定的自由参数 %.*s%.*s: 同名各处是同一个搜索维, 值待 Search 定", static_cast<int>(key.size()), key.data(), static_cast<int>(tag.size()),
                   tag.data());
      }
      i = e;
    }
    if (i >= s.size())
      break;
    p.put(", ", dim);
    i += 2;
  }
}
// 子式 n 就地写 (引用写名, 悬停给定义); depth = 括号色层
void ex_inline(ExPen &p, const ExTree &t, int n, int depth) {
  const ExNode &x = t.nodes[static_cast<size_t>(n)];
  if (x.ref >= 0) {
    if (p.put(x.name, kExRef)) {
      std::string def;
      ex_flat(t, t.defs[static_cast<size_t>(x.ref)], def);
      kit::tip("%.*s = %s\n(复用的子式, 定义见「其中」)", static_cast<int>(x.name.size()), x.name.data(), def.c_str());
    }
    return;
  }
  if (!x.op) {
    ex_feature(p, x.name);
    return;
  }
  const ImVec4 dim = ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled), &pc = kExParen[static_cast<size_t>(depth) % std::size(kExParen)];
  ex_op(p, x.name);
  p.put("(", pc);
  for (size_t k = 0; k < x.kids.size(); ++k) {
    if (k)
      p.put(", ", dim);
    ex_inline(p, t, x.kids[k], depth + 1);
  }
  if (!x.params.empty()) {
    if (!x.kids.empty())
      p.put(", ", dim);
    ex_params(p, x.params);
  }
  p.put(")", pc);
}

// 卡片: 根式, 再「其中」逐条定义. 一行一个子式: 行首 (引导线 + 名) + 就地写 ≤ kCardEm 即就地, 否则算子名 + 参数一行, 序列参数缩进在下
void card(const ExTree &t, bool tips) {
  const ImVec4 dim = ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled);
  const float wrap = ImGui::GetFontSize() * kCardEm;
  ExPen p{.tips = tips};
  // label = 定义行的名 (空 = 根式); tee = 本行引导 (空 = 首行); guide = 祖先列的竖线 / 空白
  const auto block = [&](const auto &self, int n, const std::string &guide, std::string_view tee, std::string_view label) -> void {
    const ExNode &x = t.nodes[static_cast<size_t>(n)];
    const bool neg = n == t.root && t.neg;
    p.first = true;
    if (!guide.empty() || !tee.empty())
      p.put(guide + std::string(tee), dim);
    if (!label.empty() && p.put(label, kExRef))
      kit::tip("复用的子式: 式中各处写此名的都是这一式");
    if (!label.empty())
      p.put(" = ", dim);
    if (neg)
      ex_neg(p);
    std::string flat;
    ex_flat(t, n, flat);
    const float lead = ex_width(guide) + ex_width(tee) + (label.empty() ? 0.f : ex_width(label) + ex_width(" = ")) + (neg ? ex_width("-") : 0.f);
    if (!x.op || lead + ex_width(flat) <= wrap) {
      ex_inline(p, t, n, 0);
      return;
    }
    ex_op(p, x.name);
    if (!x.params.empty()) {
      p.put("  ", dim);
      ex_params(p, x.params);
    }
    const std::string sub = guide + std::string(tee == kTeeMid ? kPipe : tee == kTeeEnd ? kGap
                                                                     : label.empty()    ? std::string_view{}
                                                                                        : kDefGap);
    for (size_t k = 0; k < x.kids.size(); ++k)
      self(self, x.kids[k], sub, k + 1 == x.kids.size() ? kTeeEnd : kTeeMid, {});
  };
  block(block, t.root, {}, {}, {});
  if (t.defs.empty())
    return;
  ImGui::Spacing();
  ImGui::TextDisabled("其中");
  for (size_t d = 0; d < t.defs.size(); ++d)
    block(block, t.defs[d], {}, {}, t.names[d]);
}

} // namespace

void expr_card(std::string_view s, bool tips) { card(ex_tree(s), tips); }

std::string expr_pretty(std::string_view s) {
  constexpr size_t kPrettyCols = 72;
  const ExTree t = ex_tree(s);
  std::string o = t.neg ? "-" : "";
  const auto rec = [&](const auto &self, int n, size_t ind) -> void {
    const ExNode &x = t.nodes[static_cast<size_t>(n)];
    if (!x.op || ind + x.s.size() <= kPrettyCols) {
      o += x.s;
      return;
    }
    const std::string pad(ind + 2, ' ');
    o.append(x.name).append("(\n");
    for (size_t k = 0; k < x.kids.size(); ++k) {
      o += pad;
      self(self, x.kids[k], ind + 2);
      o += (k + 1 < x.kids.size() || !x.params.empty()) ? ",\n" : "\n";
    }
    if (!x.params.empty())
      o.append(pad).append(x.params).append("\n");
    o.append(ind, ' ').append(")");
  };
  for (size_t d = 0; d < t.defs.size(); ++d) {
    o.append(t.names[d]).append(" = ");
    rec(rec, t.defs[d], t.names[d].size() + 3);
    o += ";\n";
  }
  rec(rec, t.root, t.neg && t.defs.empty() ? 1 : 0);
  return o;
}

void expr_line(std::string_view s) {
  constexpr const char *kCard = "##expr_card";
  ExPen p;
  const ExTree t = ex_tree(s);
  if (const float avail = ImGui::GetContentRegionAvail().x; (t.neg ? ex_width("-") : 0.f) + ex_width(t.nodes[static_cast<size_t>(t.root)].s) > avail)
    p.stop = ImGui::GetCursorScreenPos().x + avail - ex_width("…");
  ImGui::BeginGroup();
  if (t.neg)
    ex_neg(p);
  ex_inline(p, t, t.root, 0);
  ImGui::EndGroup();
  const ImVec2 lo = ImGui::GetItemRectMin(), hi = ImGui::GetItemRectMax();
  const bool hover = ImGui::IsItemHovered();
  const ImVec2 max_size(std::numeric_limits<float>::max(), ImGui::GetMainViewport()->WorkSize.y * 0.8f);
  if (hover) {
    ImGui::SetMouseCursor(ImGuiMouseCursor_Hand);
    if (ImGui::IsMouseClicked(ImGuiMouseButton_Left))
      ImGui::OpenPopup(kCard);
  }
  if (hover && !ImGui::IsPopupOpen(kCard)) {
    ImGui::SetNextWindowSizeConstraints(ImVec2(0.f, 0.f), max_size);
    ImGui::BeginTooltip();
    card(t, false);
    ImGui::Spacing();
    ImGui::TextDisabled("点击常驻 (常驻时悬停算子 / 参数 / 名看说明; 点外面关)");
    ImGui::EndTooltip();
  }
  ImGui::SetNextWindowPos(ImVec2(lo.x, hi.y), ImGuiCond_Appearing);
  ImGui::SetNextWindowSizeConstraints(ImVec2(0.f, 0.f), max_size);
  if (ImGui::BeginPopup(kCard)) {
    card(t, true);
    ImGui::EndPopup();
  }
}

} // namespace alpha::gui
