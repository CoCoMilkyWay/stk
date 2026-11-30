// Tab Factors — 见头文件
#include "gui/task_alpha/ui/TabFactors.hpp"
#include "factor/Check.hpp"                 // default_d / set_k: 构建器选中算子时的参数默认值 (与 Operators 页同一张表)
#include "factor/GpuRun.hpp"                // available / device_name
#include "factor/Search/Config.hpp"         // kSearchHolds
#include "factor/Stat/Roll.hpp"             // score_of: 父行代表权重
#include "gui/Tasks.hpp"                    // StatusColor
#include "gui/engine/ui/PortfolioBoxes.hpp" // RenderPortfolioBoxes
#include "gui/util/Sparkline.hpp"           // ic~ / alpha~ 列迷你图

#include "gui/util/Tip.hpp"
#include "imgui.h"
#include "imgui_internal.h" // TableSetColumnWidthAutoAll
#include "implot.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <iterator>
#include <limits>
#include <mutex>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace GUI::Alpha {

constexpr ImVec4 kColHoldAt(0.45f, 0.75f, 1.f, 1.f), kColHoldPx(1.f, 0.78f, 0.40f, 1.f); // 开 / 清仓: 时点 / 价

float hold_points_line(const HoldPoints &p, bool draw) {
  constexpr float kSep = 4.f;
  struct Piece {
    const char *s;
    const ImVec4 *c; // nullptr = 灰字
    float gap;       // 与前一段的间距
  };
  const Piece ps[] = {{"开仓:", nullptr, 0.f}, {p.open.at.c_str(), &kColHoldAt, kSep}, {"@", nullptr, kSep}, {p.open.px.c_str(), &kColHoldPx, kSep}, {", 清仓:", nullptr, 0.f}, {p.close.at.c_str(), &kColHoldAt, kSep}, {"@", nullptr, kSep}, {p.close.px.c_str(), &kColHoldPx, kSep}};
  float w = 0.f;
  for (size_t i = 0; i < std::size(ps); ++i) {
    w += ps[i].gap + ImGui::CalcTextSize(ps[i].s).x;
    if (!draw)
      continue;
    if (i > 0)
      ImGui::SameLine(0.f, ps[i].gap);
    if (ps[i].c)
      ImGui::TextColored(*ps[i].c, "%s", ps[i].s);
    else
      ImGui::TextDisabled("%s", ps[i].s);
  }
  return w;
}

bool cycler(const char *label, int &idx, const char *const *values, int n) {
  assert(n >= 2 && idx >= 0 && idx < n);
  float w = 0.f;
  for (int i = 0; i < n; ++i)
    w = std::max(w, ImGui::CalcTextSize(values[i]).x);
  ImGui::PushID(label);
  ImGui::BeginGroup();
  ImGui::AlignTextToFramePadding();
  ImGui::TextDisabled("%s", label);
  ImGui::SameLine(0.f, 4.f);
  int delta = 0;
  if (n > 2) {
    if (ImGui::ArrowButton("##prev", ImGuiDir_Left))
      delta = -1;
    ImGui::SameLine(0.f, 2.f);
    const float x0 = ImGui::GetCursorPosX();
    ImGui::SetCursorPosX(x0 + (w - ImGui::CalcTextSize(values[idx]).x) * 0.5f);
    ImGui::TextUnformatted(values[idx]);
    ImGui::SameLine(0.f, 0.f);
    ImGui::SetCursorPosX(x0 + w + 2.f);
    if (ImGui::ArrowButton("##next", ImGuiDir_Right))
      delta = 1;
  } else if (ImGui::Button(values[idx], ImVec2(w + 2.f * ImGui::GetStyle().FramePadding.x, 0.f))) {
    delta = 1;
  }
  if (delta)
    idx = (idx + delta + n) % n;
  ImGui::EndGroup();
  ImGui::PopID();
  return delta != 0;
}

bool hold_cycler(int &hold_idx, const FeatureTable &ft) {
  const int n = static_cast<int>(static_cast<size_t>(ft.y.holds.n));
  if (n < 2) {
    ImGui::AlignTextToFramePadding();
    ImGui::TextDisabled("Hold %s", n ? hold_name(ft.y.holds.k[0]).c_str() : "-");
    return false;
  }
  std::vector<std::string> names(static_cast<size_t>(n));
  std::vector<const char *> cs(static_cast<size_t>(n));
  for (size_t i = 0; i < names.size(); ++i) {
    names[i] = hold_name(ft.y.holds.k[i]);
    cs[i] = names[i].c_str();
  }
  return cycler("Hold", hold_idx, cs.data(), n);
}

namespace {

// ============================================================================
// 构建器 (从外到内): 每个槽一个下拉 (过滤框 + 算子段 + 特征段), 选了算子就在下面缩进画它的子槽 + 参数.
// 结构编辑局部化: 换算子 / 套一层 / 拆一层 都只动本节点, 子树原样保留 (中间插删一个算子不必重选下面的)
// ============================================================================

const char *kSlotNames[3] = {"x", "y", "z"};
const char *kNaryNames[factor::kLrN] = {"x1", "x2", "x3", "x4", "x5", "x6", "x7"};
// 第 a 元的槽名: 组 id / N 元 x1.. / 定元 x y z
const char *slot_name(const factor::expr::OpInfo &o, size_t a) {
  const int s = static_cast<int>(a);
  return factor::expr::in_of(o, s) == factor::Dom::INT ? "组 id" : factor::expr::nary(o) ? kNaryNames[a]
                                                                                         : kSlotNames[a];
}

bool contains_ci(std::string_view hay, std::string_view needle) {
  if (needle.empty())
    return true;
  const auto lower = [](char c) { return static_cast<char>((c >= 'A' && c <= 'Z') ? c + 32 : c); };
  for (size_t i = 0; i + needle.size() <= hay.size(); ++i) {
    bool ok = true;
    for (size_t j = 0; j < needle.size() && ok; ++j)
      ok = lower(hay[i + j]) == lower(needle[j]);
    if (ok)
      return true;
  }
  return false;
}

// 换本层算子, 槽内原有内容保留: 原是算子 → 子槽逐位对应 (多出的截掉, 不够的补空; N 元留 2..kLrN 元); 原是叶 → 进第一元.
// 参数取默认表; N 元回归的 h 默认自由 (随所搜持有期), N 元定权的 w 默认自由 (取消自由时从等权起).
// 子槽值域不在这里查 (下拉只按本槽 need 过滤), 交给每帧 parse 即时校验标红
void set_op(BuildNode &n, int op, int seg) {
  std::vector<BuildNode> args;
  if (n.op >= 0) {
    args = std::move(n.args);
  } else if (!n.feat.empty()) {
    BuildNode leaf;
    leaf.feat = std::move(n.feat);
    args.push_back(std::move(leaf));
  }
  const factor::expr::OpInfo &o = factor::expr::kOps[op];
  const bool nary = factor::expr::nary(o);
  args.resize(nary ? std::clamp(args.size(), size_t{2}, size_t{factor::kLrN}) : static_cast<size_t>(o.arity));
  n.op = op;
  n.feat.clear();
  n.args = std::move(args);
  const std::string name = o.name;
  n.p = factor::Param{};
  n.free = 0;
  for (std::string &t : n.tag)
    t.clear();
  n.p.d = factor::check::default_d(name);
  factor::check::set_k(name, n.p, seg);
  if (factor::expr::declares(o.params, "h")) {
    n.p.h = kHoldT1;
    n.free = factor::expr::kFreeH;
  }
  if (factor::expr::declares(o.params, "w")) {
    std::fill(n.p.w, n.p.w + factor::kLrN, 1.f);
    n.free = factor::expr::kFreeW;
  }
}

// 外面套一层: 本节点整体成为新算子的第一元 (新算子有元, 列表已过滤)
void wrap_op(BuildNode &n, int op, int seg) {
  assert(factor::expr::kOps[op].arity != 0);
  BuildNode inner = std::move(n);
  n = BuildNode{};
  set_op(n, op, seg);
  n.args[0] = std::move(inner);
}

// 去掉本层: 第 a 元上提替换本节点 (空槽上提 = 清空)
void unwrap_op(BuildNode &n, size_t a) {
  assert(n.op >= 0 && a < n.args.size());
  BuildNode keep = std::move(n.args[a]);
  n = std::move(keep);
}

void set_feat(BuildNode &n, const std::string &code) {
  n.op = -1;
  n.feat = code;
  n.args.clear();
}

// 树 → 表达式源串 (与规范串同格式, 自由参数打裸键名); 有未选槽 → complete = false (源串里留 "?")
void to_source(const BuildNode &n, std::string &s, bool &complete) {
  if (n.op < 0) {
    if (n.feat.empty()) {
      s += '?';
      complete = false;
    } else {
      s += n.feat;
    }
    return;
  }
  const factor::expr::OpInfo &o = factor::expr::kOps[n.op];
  s += o.name;
  s += '(';
  bool first = true;
  const auto sep = [&] {
    if (!first)
      s += ", ";
    first = false;
  };
  for (const BuildNode &a : n.args) {
    sep();
    to_source(a, s, complete);
  }
  char buf[48];
  if (factor::expr::declares(o.params, "d")) {
    sep();
    std::snprintf(buf, sizeof(buf), "d=%d", n.p.d);
    s += (n.free & factor::expr::kFreeD) ? "d" + factor::expr::tag_text(n.tag[0]) : std::string(buf);
  }
  if (factor::expr::declares(o.params, "k")) {
    sep();
    std::snprintf(buf, sizeof(buf), "k=%g", static_cast<double>(n.p.k));
    s += (n.free & factor::expr::kFreeK) ? "k" + factor::expr::tag_text(n.tag[1]) : std::string(buf);
  }
  if (factor::expr::declares(o.params, "k2")) {
    sep();
    std::snprintf(buf, sizeof(buf), "k2=%g", static_cast<double>(n.p.k2));
    s += (n.free & factor::expr::kFreeK2) ? "k2" : buf;
  }
  if (factor::expr::declares(o.params, "h")) {
    sep();
    s += (n.free & factor::expr::kFreeH) ? std::string("h") : "h=" + std::string(hold_token(n.p.h));
  }
  if (factor::expr::declares(o.params, "w")) {
    sep();
    if (n.free & factor::expr::kFreeW) {
      s += "w" + factor::expr::tag_text(n.tag[2]);
    } else {
      s += "w=[";
      for (size_t a = 0; a < n.args.size(); ++a)
        s += (a ? ", " : "") + factor::expr::k_text(n.p.w[a]);
      s += ']';
    }
  }
  s += ')';
}

// Expr 树 → 构建器 (表格行勾选载入模板); 自由参数处的占位值换成默认表值 (取消自由时有个像样的起点)
void from_expr(const factor::expr::Expr &e, int i, int seg, BuildNode &n) {
  const factor::expr::Node &x = e.nodes[static_cast<size_t>(i)];
  if (x.op < 0) {
    set_feat(n, x.feat);
    return;
  }
  set_op(n, x.op, seg); // 参数 = 默认表
  if (!(x.free & factor::expr::kFreeD))
    n.p.d = x.p.d;
  if (!(x.free & factor::expr::kFreeK))
    n.p.k = x.p.k;
  if (!(x.free & factor::expr::kFreeK2))
    n.p.k2 = x.p.k2;
  if (!(x.free & factor::expr::kFreeH))
    n.p.h = x.p.h;
  if (!(x.free & factor::expr::kFreeW))
    std::copy(x.p.w, x.p.w + x.n_args, n.p.w);
  n.free = x.free;
  for (int t = 0; t < 3; ++t)
    n.tag[t] = x.tag[t];
  int na = 0; // 特征元数 (目标叶不进构建器, 由 h 推出)
  while (na < x.n_args && !e.nodes[static_cast<size_t>(x.args[na])].target)
    ++na;
  n.args.resize(static_cast<size_t>(na));
  for (size_t a = 0; a < n.args.size(); ++a)
    from_expr(e, x.args[a], seg, n.args[a]);
}

// 候选列表 (槽下拉 / 套一层弹窗公用): 过滤框 + 算子段 (+ 槽模式: <清空> + 特征段).
// need = 本槽值域 (父算子该元的 in 域, 根 = REAL); 严格域 (组 id 的 INT) 只列 out ⊆ need 的算子 (与 parse 同规则).
// wrap 模式只列 arity ≥ 1 的算子 (要装得下当前节点), 无叶 / 无清空. 本层退化的算子 (layer_ok) 不列.
// 选中 → 返回 true: op ≥ 0 算子; op < 0 且 feat 非空 = 叶; 都空 = 清空
bool pick_list(const FeatureTable &ft, char *filter, size_t filter_cap, factor::Dom need, bool wrap, int cur_op, const std::string &cur_feat, int &op,
               std::string &feat) {
  if (ImGui::IsWindowAppearing()) {
    filter[0] = '\0';
    ImGui::SetKeyboardFocusHere();
  }
  ImGui::SetNextItemWidth(-1);
  ImGui::InputTextWithHint("##filter", wrap ? "过滤: 算子名 / 中文名" : "过滤: 算子名 / 中文名 / 特征 code", filter, filter_cap);
  const std::string_view f(filter);
  ImGui::Separator();
  bool picked = false;
  op = -1;
  feat.clear();
  if (!wrap && ImGui::Selectable("<清空>", false))
    picked = true;
  ImGui::TextDisabled("算子");
  for (int i = 0; i < factor::expr::kOpCount; ++i) {
    const factor::expr::OpInfo &o = factor::expr::kOps[i];
    if (wrap && o.arity == 0)
      continue;
    if (factor::expr::layer_ok(o, ft.seg))
      continue;
    if (factor::dom_strict(need) && !factor::dom_sub(o.out, need))
      continue;
    if (!contains_ci(o.name, f) && !contains_ci(o.c_name, f))
      continue;
    char label[96];
    std::snprintf(label, sizeof(label), "%s  %s", o.name, o.c_name);
    if (ImGui::Selectable(label, cur_op == i)) {
      op = i;
      picked = true;
    }
    if (ImGui::IsItemHovered())
      tip("%s\n• 参数 %s", o.note, o.params[0] ? o.params : "无");
  }
  if (!wrap) {
    ImGui::TextDisabled("特征");
    for (const FeatCol &c : ft.x.leaves) {
      if (!c.allowed || !contains_ci(c.code, f))
        continue;
      if (ImGui::Selectable(c.code.c_str(), cur_op < 0 && cur_feat == c.code)) {
        feat = c.code;
        picked = true;
      }
    }
  }
  return picked;
}

// 一个槽的下拉: 换本层 (内容保留, 见 set_op) / 选叶 / 清空
void slot_combo(BuildNode &n, const FeatureTable &ft, char *filter, size_t filter_cap, factor::Dom need) {
  const char *preview = n.op >= 0 ? factor::expr::kOps[n.op].name : (n.feat.empty() ? "<选择>" : n.feat.c_str());
  ImGui::SetNextItemWidth(220);
  if (!ImGui::BeginCombo("##slot", preview, ImGuiComboFlags_HeightLargest))
    return;
  int op;
  std::string feat;
  if (pick_list(ft, filter, filter_cap, need, false, n.op, n.feat, op, feat)) {
    if (op >= 0)
      set_op(n, op, ft.seg);
    else if (!feat.empty())
      set_feat(n, feat);
    else
      n = BuildNode{};
  }
  ImGui::EndCombo();
}

// 递归画一个节点: [槽名] [下拉] [参数...] [中文名] [↑] [✕]; 算子的子槽缩进一层.
// 三种结构操作各管一件事: 下拉 = 换本层 (子槽留着); ↑ = 外面加一层 (本节点进第一元); ✕ = 去掉本层 (选一元上提)
void render_node(BuildNode &n, const FeatureTable &ft, char *filter, size_t filter_cap, const char *slot_label, factor::Dom need) {
  ImGui::PushID(&n);
  ImGui::AlignTextToFramePadding();
  ImGui::TextDisabled("%s", slot_label);
  if (need != factor::Dom::REAL && ImGui::IsItemHovered()) // 严格域 = 组 id (下拉只列整数列); 其余是语义声明, 越界格算子自置无效
    tip("值域 %s", factor::dom_name(need));
  ImGui::SameLine();
  slot_combo(n, ft, filter, filter_cap, need);
  if (n.op >= 0 || !n.feat.empty()) { // 非空槽才有结构操作
    ImGui::SameLine();
    if (ImGui::SmallButton("↑"))
      ImGui::OpenPopup("wrap");
    if (ImGui::IsItemHovered())
      tip("外面套一层 (本节点进新算子的第一元)");
    if (ImGui::BeginPopup("wrap")) {
      int op;
      std::string feat;
      if (pick_list(ft, filter, filter_cap, need, true, -1, std::string(), op, feat))
        wrap_op(n, op, ft.seg);
      ImGui::EndPopup();
    }
  }
  if (n.op >= 0 && !n.args.empty()) {
    ImGui::SameLine();
    const factor::expr::OpInfo &o = factor::expr::kOps[n.op];
    if (ImGui::SmallButton("✕")) {
      if (n.args.size() == 1)
        unwrap_op(n, 0); // 一元: 直接上提
      else
        ImGui::OpenPopup("unwrap");
    }
    if (ImGui::IsItemHovered())
      tip("去掉本层 %s (多元时选留哪一元)", o.name);
    if (ImGui::BeginPopup("unwrap")) {
      ImGui::TextDisabled("留下哪一元");
      ImGui::Separator();
      for (size_t a = 0; a < n.args.size(); ++a) {
        std::string src;
        bool complete = true;
        to_source(n.args[a], src, complete);
        char label[320];
        std::snprintf(label, sizeof(label), "%s: %s", slot_name(o, a), src.c_str());
        if (ImGui::Selectable(label)) {
          unwrap_op(n, a);
          break; // n 已变, 不再迭代旧 args
        }
      }
      ImGui::EndPopup();
    }
  }
  if (n.op >= 0) {
    const factor::expr::OpInfo &o = factor::expr::kOps[n.op];
    // 每个参数: [☐ 搜] [输入]; 勾上 = 自由参数 (源串打裸键名, 输入禁用, 由 Search 搜)
    const auto free_box = [&](const char *id, uint8_t bit, const char *hint = "勾上 = 自由参数, 由 Search 搜") {
      ImGui::SameLine();
      bool f = (n.free & bit) != 0;
      ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0.0f, ImGui::GetStyle().FramePadding.y));
      if (ImGui::Checkbox(id, &f))
        n.free = static_cast<uint8_t>(f ? (n.free | bit) : (n.free & ~bit));
      ImGui::PopStyleVar();
      if (ImGui::IsItemHovered())
        tip("%s", hint);
      return f;
    };
    if (factor::expr::declares(o.params, "d")) {
      const bool f = free_box("##fd", factor::expr::kFreeD);
      ImGui::SameLine(0, 2);
      ImGui::SetNextItemWidth(70);
      ImGui::BeginDisabled(f);
      ImGui::InputInt("d", &n.p.d, 0);
      ImGui::EndDisabled();
      if (ImGui::IsItemHovered())
        tip("窗长 / 滞后 (本层行), 1..%d", factor::kMaxD);
    }
    if (factor::expr::declares(o.params, "k")) {
      const bool f = free_box("##fk", factor::expr::kFreeK);
      ImGui::SameLine(0, 2);
      ImGui::SetNextItemWidth(70);
      ImGui::BeginDisabled(f);
      ImGui::InputFloat("k", &n.p.k, 0.f, 0.f, "%g");
      ImGui::EndDisabled();
    }
    if (factor::expr::declares(o.params, "k2")) {
      const bool f = free_box("##fk2", factor::expr::kFreeK2);
      ImGui::SameLine(0, 2);
      ImGui::SetNextItemWidth(70);
      ImGui::BeginDisabled(f);
      ImGui::InputFloat("k2", &n.p.k2, 0.f, 0.f, "%g");
      ImGui::EndDisabled();
    }
    if (factor::expr::declares(o.params, "h")) {
      const bool f = free_box("##fh", factor::expr::kFreeH, "勾上 = h 随所搜持有期");
      ImGui::SameLine(0, 2);
      ImGui::SetNextItemWidth(90);
      ImGui::BeginDisabled(f);
      if (ImGui::BeginCombo("h", hold_name(n.p.h).c_str())) {
        for (int li = 0; li < ft.y.holds.n; ++li)
          if (const HoldId lh = ft.y.holds.k[li]; ImGui::Selectable(hold_name(lh).c_str(), lh == n.p.h))
            n.p.h = lh;
        ImGui::EndCombo();
      }
      ImGui::EndDisabled();
      if (ImGui::IsItemHovered())
        tip("回归目标: 该持有期做多收益的截面秩");
    }
    if (factor::expr::declares(o.params, "w")) {
      const bool f = free_box("##fw", factor::expr::kFreeW, "勾上 = 各元的权都由 Search 搜");
      ImGui::BeginDisabled(f);
      for (size_t a = 0; a < n.args.size(); ++a) {
        ImGui::PushID(static_cast<int>(a));
        ImGui::SameLine(0, a ? 4 : 2);
        ImGui::SetNextItemWidth(50);
        ImGui::InputFloat("##w", &n.p.w[a], 0.f, 0.f, "%g");
        if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
          tip("%s 的权", kNaryNames[a]);
        ImGui::PopID();
      }
      ImGui::EndDisabled();
      ImGui::SameLine(0, 2);
      ImGui::TextUnformatted("w");
    }
    if (factor::expr::nary(o)) {
      ImGui::SameLine();
      ImGui::BeginDisabled(n.args.size() >= static_cast<size_t>(factor::kLrN));
      if (ImGui::SmallButton("+")) {
        n.args.emplace_back();
        n.p.w[n.args.size() - 1] = 1.f;
      }
      ImGui::EndDisabled();
      ImGui::SameLine(0, 2);
      ImGui::BeginDisabled(n.args.size() <= 2);
      if (ImGui::SmallButton("-"))
        n.args.pop_back();
      ImGui::EndDisabled();
      if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
        tip("增减特征元 (2..%d, 减去末元)", factor::kLrN);
    }
    ImGui::SameLine();
    ImGui::TextDisabled("%s", o.c_name);
    if (ImGui::IsItemHovered())
      tip("%s", o.note);
    ImGui::Indent(24.0f);
    for (size_t a = 0; a < n.args.size(); ++a)
      render_node(n.args[a], ft, filter, filter_cap, slot_name(o, a), factor::expr::in_of(o, static_cast<int>(a)));
    ImGui::Unindent(24.0f);
  }
  ImGui::PopID();
}

// 该行选定持有期的汇总; 没有 → nullptr
const factor::stat::HoldStat *hold_of(const FactorRow &r, HoldId hold) { return r.has_stat ? r.find_hold(hold) : nullptr; }

// stat 与当前作用域是否一致 (池 + 评估年数; 评估期首末随库落盘日走, 不比)
bool scope_matches(const FactorRow &r, const FactorsUIContext &ctx) { return r.scope.pool == ctx.pool && r.scope.years == ctx.years; }
// 评估年数的说法: 0 = 全期
std::string years_text(int years) { return years ? "近 " + std::to_string(years) + " 年" : std::string("全期"); }

// 评估期长度 "X年Y月" (整月 = 首末日历差, 末日的日 < 首日的日 少算一月); 不足一月 "<1月"
std::string period_text(misc::Ymd lo, misc::Ymd hi) {
  assert(lo > 0 && hi >= lo);
  const int m = (hi / 10000 - lo / 10000) * 12 + (hi / 100 % 100 - lo / 100 % 100) - (hi % 100 < lo % 100 ? 1 : 0);
  if (m < 1)
    return "<1月";
  if (m < 12)
    return std::to_string(m) + "月";
  return std::to_string(m / 12) + "年" + (m % 12 ? std::to_string(m % 12) + "月" : "");
}

// ============================================================================
// Stat 指标表: 主表 Stat 列 / 排序键 / 持有期对比卡片 都从这一张表展开 (加指标 = 加一行)
//   group  分组, 按重要性排: 覆盖 (有效 / 可秩 / 触发 / 利用) → 形态 (单调) → LS (能不能赚) → rIC (整体相关) → rAC (留仓程度) → 换手 → 样本;
//          卡片按组出标题行, 主表列同序; 组底色 (bg) 主表列 / 卡片行共用; 覆盖组只在主表的 cover% 列 (四项合一格, 无底色, 不进卡片)
//   col    非空 = 进主表 (列名), 空 = 只在卡片 (覆盖组: 只在 cover% 列)
//   desc / range / best  说明 / 取值范围 / 最优 (卡片三列, 主表列提示也由它们拼); 文案压短, 卡片宽度由它们定
//   get    (HoldStat (含平均满仓 cap), 该行 FactorRow: 行级 val% / rank%) → double (整数计数也走这里, fmt 用 %.0f)
//   grade  line(差端, 好端) (好端 < 差端 即越小越好); band(a, b) 中点最好 → 两端差; 默认不着色 (诊断量 / 尺度随 h 变的).
//          固定区间着色 (区间外钳位到端色): cover% 列 / 卡片 / Inspect 面板; 主表 Stat 列只取 line 的好坏方向, 按本页截面最差 → 最好渐变
//   lag    样本 = ok_rac 行 (n_rac; rAC 系), 否则 ok 行 (n); 对应行数 < 3 → 空
//   公式见 factor/Stat/Contract.hpp【持仓口径】/ Fold.hpp【三级 HoldStat】(rIC / rAC 同一套矩; t 值按 n/h 折算重叠持有期; LS% / SR = 日净值 LS
//   (不触发记 0, 每批 1/h̄) 的复利年化 / Sharpe, 与 Inspect 累计线 / Market / Beta 同一份 Daily)
// ============================================================================
using HS = factor::stat::HoldStat;
using FR = EvalStat;
enum class Group : uint8_t { Cover,
                             Shape,
                             Score,
                             LS,
                             RIC,
                             RAC,
                             Turn,
                             Sample,
                             kCount };
struct GroupInfo {
  const char *name, *desc;
  ImVec4 bg; // 组底色 (淡)
  bool tip;  // 进卡片 + 主表带底色; false = 只在主表显示
};
constexpr GroupInfo kGroupInfo[static_cast<size_t>(Group::kCount)] = {
    {"覆盖", "有效 / 可秩 / 触发 / 利用", ImVec4(), false},
    {"形态", "分层单调", ImVec4(0.70f, 0.45f, 0.95f, 0.10f), true},
    {"目标", "Search 打分: 滚动窗 mono 的中位", ImVec4(0.95f, 0.85f, 0.30f, 0.10f), true},
    {"LS", "顶底多空超额 ½ (做多 G20 − 做多 G1)", ImVec4(0.35f, 0.85f, 0.45f, 0.10f), true},
    {"rIC", "因子秩 × 标签秩 截面相关 (rank IC)", ImVec4(0.35f, 0.65f, 1.00f, 0.10f), true},
    {"rAC", "因子秩 lag=h 截面自相关 (rank AC)", ImVec4(1.00f, 0.65f, 0.25f, 0.10f), true},
    {"换手", "LS 年换手 (整组两端单边均, 同 Inspect 图例)", ImVec4(0.95f, 0.40f, 0.65f, 0.10f), true},
    {"样本", "有效 t 行数", ImVec4(0.60f, 0.60f, 0.60f, 0.08f), true},
};
ImU32 group_bg(Group g) { return ImGui::GetColorU32(kGroupInfo[static_cast<size_t>(g)].bg); }
bool group_tip(Group g) { return kGroupInfo[static_cast<size_t>(g)].tip; }
struct Grade {
  enum Kind : uint8_t { None,
                        Line,
                        Band } kind = None;
  double a = 0.0, b = 0.0; // Line: a 差端, b 好端; Band: 两端 (a < b)
};
constexpr Grade line(double bad, double good) { return {Grade::Line, bad, good}; }
constexpr Grade band(double a, double b) { return {Grade::Band, a, b}; }
struct Metric {
  Group group;
  const char *name; // 卡片行名 (组内短名)
  const char *col;  // 主表列名; nullptr = 不进主表
  const char *desc, *range, *best;
  const char *fmt;
  double (*get)(const HS &, const FR &);
  Grade grade = {};
  bool lag = false;
};
// 各指标的精确定义 (UI 只写一句话):
//   覆盖四项逐级收窄, 前项的分子即后项的分母 (格 → 格 → 行 → 只):
//     val%   有值格 / 在池格      有值 = 根平面有效位; 全评估期合计求比
//     rank%  可秩格 / 有值格      可秩 = 所在并列块 ≤ ⌈有值数/20⌉ 只 (不超一组, 不把整块挤进中间组); 逐行求比再行均
//     trig%  有仓行 / 可评行      可评 = ok 行; 有仓 = G20 / G1 至少一端真持有 ≥ 1 只
//     util%  每端只数 / 满仓只数  有仓行上两端平均真持有只数 / cap, 不封顶 (一端常空 ≈ 50)
//   mono  组均值对组号 Spearman;  turn  两端均 Σ Δw⁺ / 行数 × 每年满仓轮数 (单边)
//   LS% / SR  日净值 LS 的复利年化 / Sharpe: LS = ½ (做多 G20 − 做多 G1), 不触发记 0, 每批 1/h̄, 全日平均满仓;  LS 组 mean .. β 都只统计 ok 行
constexpr Metric kMetrics[] = {
    {Group::Cover, "val%", nullptr, "有效率: 有值格 / 在池格", "[0, 100]", "越大", "%.1f",
     [](const HS &, const FR &r) { return static_cast<double>(r.valid_pct); }, line(90, 100)},
    {Group::Cover, "rank%", nullptr, "可秩率: 可秩格 / 有值格 (并列不超一组)", "[0, 100]", "越大", "%.1f",
     [](const HS &, const FR &r) { return static_cast<double>(r.rank_pct); }, line(60, 90)},
    {Group::Cover, "trig%", nullptr, "触发率: 有仓行 / 可评行", "[0, 100]", "越大", "%.1f",
     [](const HS &h, const FR &) { return 100.0 * factor::stat::trigger_of(h); }, line(80, 90)},
    {Group::Cover, "util%", nullptr, "利用率: 每端只数 / 满仓只数", "[0, ∞)", "≈ 100", "%.1f",
     [](const HS &h, const FR &) { return 100.0 * factor::stat::util_of(h); }, band(80, 120)},
    {Group::Shape, "mono", "mono", "分层单调性", "[-1, 1]", "越大, 1 严格单调", "%+.3f",
     [](const HS &h, const FR &) { return static_cast<double>(h.mono); }, line(0.9, 1)},
    {Group::Score, "med", nullptr,
     "滚动窗 mono 的中位 (窗 = 评估期 / 10; 挑父行代表权重)", "[-1, 1]", "越大",
     "%+.4f", [](const HS &h, const FR &r) { return r.roll_of(h).med; }, line(0.5, 0.8)},
    {Group::LS, "LS%", "LS%", "日净值多空复利年化 %", "(-∞, ∞)", "越大", "%+.1f",
     [](const HS &h, const FR &) { return 100.0 * h.ann; }, line(10, 50)},
    {Group::LS, "SR", "SR", "日净值多空 Sharpe", "(-∞, ∞)", "越大", "%+.2f",
     [](const HS &h, const FR &) { return static_cast<double>(h.sharpe); }, line(5, 10)},
    {Group::LS, "mean", nullptr, "每期多空 均值", "(-∞, ∞)", "越大", "%+.5f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.mean); }},
    {Group::LS, "sd", nullptr, "每期多空 标准差", "[0, ∞)", "越小", "%.5f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.sd); }},
    {Group::LS, "IR", nullptr, "每期多空 均值 / 标准差", "(-∞, ∞)", "越大", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.ir); }},
    {Group::LS, "t", nullptr, "每期多空 t 值", "(-∞, ∞)", "越大, |t|>2 显著", "%+.2f",
     [](const HS &h, const FR &) { return static_cast<double>(h.ls.t); }},
    {Group::LS, "pos", nullptr, "每期多空 > 0 占比", "[0, 1]", "越大, 0.5 无信号", "%.2f",
     [](const HS &h, const FR &) { return static_cast<double>(h.ls.pos); }},
    {Group::LS, "β", nullptr, "每期多空 对市场 β", "(-∞, ∞)", "越近 0", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.beta); }},
    {Group::LS, "G20%", nullptr, "做多 G20 的满仓年化超额 %", "(-∞, ∞)", "越大", "%+.1f",
     [](const HS &h, const FR &) { return 100.0 * factor::stat::end_period(h, factor::stat::kTop) * factor::stat::span_per_year(h); }},
    {Group::LS, "G1%", nullptr, "做多 G1 的满仓年化超额 %", "(-∞, ∞)", "越小", "%+.1f",
     [](const HS &h, const FR &) { return 100.0 * factor::stat::end_period(h, factor::stat::kBot) * factor::stat::span_per_year(h); }},
    {Group::RIC, "mean", "rIC", "rIC 均值", "[-1, 1]", "越大", "%+.4f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.mean); },
     line(0.03, 0.05)},
    {Group::RIC, "sd", nullptr, "rIC 标准差", "[0, 1]", "越小", "%.4f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.sd); }},
    {Group::RIC, "IR", "rICIR", "rIC 均值 / 标准差", "(-∞, ∞)", "越大", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.ir); },
     line(0, 0.3)},
    {Group::RIC, "t", nullptr, "rIC t 值", "(-∞, ∞)", "越大, |t|>2 显著", "%+.2f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.t); }},
    {Group::RIC, "pos", "rIC>0", "rIC > 0 占比", "[0, 1]", "越大, 0.5 无信号", "%.2f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.pos); },
     line(0.5, 0.7)},
    {Group::RAC, "mean", "rAC", "rAC 均值", "[-1, 1]", "越大", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.rac.mean); },
     line(0.8, 1), true},
    {Group::RAC, "sd", nullptr, "rAC 标准差", "[0, 1]", "越小", "%.4f", [](const HS &h, const FR &) { return static_cast<double>(h.rac.sd); }, {}, true},
    {Group::Turn, "turn", "turn", "LS 年化单边换手 (倍/年)", "[0, ∞)", "越小", "%.0f",
     [](const HS &h, const FR &r) { return factor::stat::turn_annual(h, r.turn_of(h).lv[0]); }, line(1000, 100)},
    {Group::Sample, "n", nullptr, "有效行数", "[0, T]", "越大, <3 标签侧空", "%.0f", [](const HS &h, const FR &) { return static_cast<double>(h.n); }},
    {Group::Sample, "n_rac", nullptr, "rAC 可算行数", "[0, T]", "越大, <3 rAC 空", "%.0f",
     [](const HS &h, const FR &) { return static_cast<double>(h.n_rac); }},
};
constexpr bool grades_ok() {
  for (const Metric &m : kMetrics)
    if ((m.grade.kind == Grade::Line && m.grade.a == m.grade.b) || (m.grade.kind == Grade::Band && !(m.grade.a < m.grade.b)) ||
        (m.col && m.grade.kind != Grade::Line))
      return false;
  return true;
}
static_assert(grades_ok(), "着色区间: Line 两端不等, Band a < b, 主表列都须是 Line (截面渐变取它的好坏方向)");
constexpr int kNumMetrics = static_cast<int>(std::size(kMetrics));
constexpr int count_cols() {
  int n = 0;
  for (const Metric &m : kMetrics)
    n += m.col != nullptr;
  return n;
}
constexpr int kNumStatCols = count_cols();
// 主表第 i 个 Stat 列 ↔ kMetrics 下标
constexpr std::array<int, kNumStatCols> stat_col_metric() {
  std::array<int, kNumStatCols> a{};
  int i = 0;
  for (int m = 0; m < kNumMetrics; ++m)
    if (kMetrics[m].col)
      a[static_cast<size_t>(i++)] = m;
  return a;
}
constexpr std::array<int, kNumStatCols> kStatColMetric = stat_col_metric();

// 有值: 样本组照显; 其余看对应行数 ≥ 3 (lag 指标看 n_rac, 其余看 n)
bool has_value(const HS &h, const Metric &m) { return m.group == Group::Sample || (m.lag ? h.n_rac : h.n) >= 3; }

// 一格: 无值 → "-"; 否则按 fmt 打印, 可带色. r = h 所在行
void metric_cell(const HS *h, const Metric &m, const FR &r, const ImVec4 *color = nullptr) {
  if (!h || !has_value(*h, m))
    ImGui::TextDisabled("-");
  else if (color)
    ImGui::TextColored(*color, m.fmt, m.get(*h, r));
  else
    ImGui::Text(m.fmt, m.get(*h, r));
}
// 排序键: 无值的行排最前 (升序) / 最后 (降序)
double metric_key(const HS *h, const Metric &m, const FR &r) { return h ? m.get(*h, r) : -1e300; }

// ============================================================================
// 主表列模型: 固定列 (kFixedCols, 按 Fixed 枚举寻址) 与 Stat 列 (kMetrics 里 col 非空的, 同序) 穿插, 显示顺序 = kColLayout:
//   edit type name_en name_cn *h frame period status time cover% holds | mono LS% SR rIC rICIR rIC>0 rAC turn | layer~ buf~ ic~ alpha~ expr ops feats slots
// ============================================================================
enum Fixed : int { Edit,
                   Type,
                   NameEn,
                   NameCn,
                   HoldSrc,
                   Frame,
                   Period,
                   Status,
                   Time,
                   Cover,
                   HoldCmp,
                   Layers,
                   Buffer,
                   IcPdf,
                   AlphaPdf,
                   Expr,
                   Ops,
                   Feats,
                   Slots,
                   kNumFixed };
struct FixedCol {
  Fixed id; // 须 = 数组下标 (下方 static_assert)
  const char *name, *tip;
  bool sortable;
};
// 列提示只写用户要知道的; 细节:
//   name_en = 文件名主干 <因子目录>/<name_en>.json; name_cn 缺 / 不合 → BROKEN; 两列悬停 = note
//   *h: 父行 = 其代表权重的; 手填权重 = -; 与当前 Hold 同 → 绿, 否则红
//   frame: 标签取超额 (减截面均值); 只做多, 一组满仓 cap 只, 不足按只数/cap 建仓, 超出均分, 空组记 0; CS 根 = CsRank / CsNormRank / CsZ, TS 根 = TsRankRoll 5 日 (组可空 → long / flat)
//   period: 结束 = 所用库最近落盘日; 用了 lob.* 的只有 Lob 库建库以来的几个月
//   status BROKEN 原因: 文件 / type / name_cn / 表达式不合, 根非归一, 权重不是模板的实例, 组 id 不合; 文件不动, 手动处理
//   time = 子树全部算子节点之和 (共享节点算给每个用它的因子); CPU 全核 wall / GPU 纯 kernel
//   cover% = 覆盖组四项 (kMetrics 同序) 取整, 各自按 grade 着色; 每项右对齐到 3 位数字宽 (比例字体下逐行对齐)
//   layer~ = HoldStat::grp (组每期超额均值, 已定向), 按本行 max|·| 缩放 (看形状, 行间不比幅度); 排序键 = mono
//   buf~ = 调仓缓冲 (EvalStat::buf): 持仓率 × 缓冲率各本的满仓年化净多头 (Config 口径段与费率), 按本格截面名次上色; 排序键 = 有效本的最优净多头
//   ic~ / alpha~: KLL PDF 峰值归一; ic~ x 域 ±max|rIC| 0 居中; alpha~ 池内有效格截尾 ≈ [P0.4, P99.6], 与持有期无关; Run 时算, 落文件 stat
//   expr: 规范串 = 解析后重新序列化; 父行 / 未搜索行 = 模板, 子行 / 单权重行 = 具体串, 解析不过 = 文件原串 (红)
//   slots: 内存 / 显存 = slots × T·A × 5B
constexpr FixedCol kFixedCols[kNumFixed] = {
    {Edit, "edit", "勾选 = 载入上方构建器编辑 (同时只勾一个)", true},
    {Type, "type",
     "收益口径 (人定)\n"
     "• 超额: 组收益减截面均值, 评选股 (默认)\n"
     "• 绝对: 不减, 评能否赚绝对收益 (择时; CS 因子两口径近乎相同, 差别在 TS)\n"
     "• 点按钮切换: 确认后清空该因子的权重 / 搜索 / 统计, 按新口径重新 Search (本层各可搜持有期) + Run",
     true},
    {NameEn, "name_en", "英文名 (= 文件名); 悬停看备注", true},
    {NameCn, "name_cn", "中文名; 悬停看备注", true},
    {HoldSrc, "*h", "该权重是在哪个持有期下搜出来的 (绿 = 与当前 Hold 同, 红 = 不同)", true},
    {Frame, "frame",
     "口径\n"
     "• CS: 每期截面排序分 20 组, 多空对冲\n"
     "• TS: 按自身时序分位分 20 组",
     true},
    {Period, "period", "评估期长度 (= 所用特征库落盘日交集的最近 N 年, N 见页顶 Period)", true},
    {Status, "status",
     "• BROKEN: 文件有错, 悬停看原因\n"
     "• 未搜索: 模板含自由参数, 先 Search\n"
     "• 无权重: Search 过, 没有一个参数点算得出滚动窗\n"
     "• ok: 有 stat\n"
     "• ≠scope: stat 是别的池 / 别的评估年数算的 (整行标灰, 需重跑)\n"
     "• no stat: 还没评估\n"
     "• dup: 与另一行同持有期同表达式",
     false},
    {Time, "time", "评估耗时 (ms)", true},
    {Cover, "cover%",
     "覆盖 % {val, rank, trig, util} (当前 Hold; 红 = 差 → 绿 = 好)\n"
     "• val: 有效率, 池内格中因子有值的占比\n"
     "• rank: 可秩率, 并列不过多的格占比\n"
     "• trig: 触发率, 有持仓的行占比\n"
     "• util: 利用率, 每端平均只数 / 满仓只数 (≈ 100 最好)",
     false},
    {HoldCmp, "##holds", "点按钮: 全部持有期的 Stat 对比卡片", false}, // 表头留空 (列只有按钮宽)
    {Layers, "layer~", "终期分层: G1 → G20 各组每期超额均值 (当前 Hold; 红 > 0, 绿 < 0; 按本行最大幅度缩放); 悬停放大\n• 排序 = mono", true},
    {Buffer, "buf~",
     "调仓缓冲热力图 (当前 Hold; 只偏移型持有期): 横 = 持仓率 (多头交集 1~40% | 空头补集 60~99%), 纵 = 缓冲率 N (下 0 → 上 1)\n"
     "• 色 = 净多头 (扣 Config 费率与成本口径段) 在本格 60 本里的截面名次: 最好红 → 最差绿; 日均持仓不足 5 只暗灰; 涨跌停都不交易\n"
     "• 悬停放大 (带数值, 框 = 最优本); 排序 = 最优本的净多头",
     true},
    {IcPdf, "ic~", "rIC 分布 (当前 Hold; 红 > 0, 绿 < 0); 悬停放大", false},
    {AlphaPdf, "alpha~", "因子值分布 (归一前; 红 > 0, 绿 < 0); 悬停放大", false},
    {Expr, "expr", "表达式 (多权重因子的父行显示模板)", false},
    {Ops, "ops", "算子节点数", true},
    {Feats, "feats", "用到的特征数", true},
    {Slots, "slots", "峰值同时存活的中间量个数 (决定内存 / 显存)", true},
};
constexpr bool fixed_cols_ordered() {
  for (int i = 0; i < kNumFixed; ++i)
    if (kFixedCols[i].id != i)
      return false;
  return true;
}
static_assert(fixed_cols_ordered(), "kFixedCols 顺序须与 Fixed 枚举一致");
constexpr ImVec4 kEditColor(1.0f, 0.75f, 0.3f, 1.0f); // 编辑中的行 / 标题

// 显示顺序: Stat 列夹在 holds 与 layer~ 之间. 一列 = 固定列 (fixed ≥ 0) 或 Stat 列 (stat ≥ 0, 主表第 stat 个 Stat 列 → kMetrics[kStatColMetric[stat]])
struct ColRef {
  int fixed = -1, stat = -1;
};
constexpr int kStatInsertAfter = HoldCmp;
constexpr int kNumCols = kNumFixed + kNumStatCols;
constexpr std::array<ColRef, kNumCols> col_layout() {
  std::array<ColRef, kNumCols> a{};
  int c = 0;
  for (int f = 0; f <= kStatInsertAfter; ++f)
    a[static_cast<size_t>(c++)].fixed = f;
  for (int i = 0; i < kNumStatCols; ++i)
    a[static_cast<size_t>(c++)].stat = i;
  for (int f = kStatInsertAfter + 1; f < kNumFixed; ++f)
    a[static_cast<size_t>(c++)].fixed = f;
  return a;
}
constexpr std::array<ColRef, kNumCols> kColLayout = col_layout();
static_assert(kColLayout[0].fixed == Edit, "edit 列须在第 0 列 (行循环里单独画)");
// 表列号 ↔ 固定列 / 指标
constexpr int col_of(Fixed f) {
  for (int c = 0; c < kNumCols; ++c)
    if (kColLayout[static_cast<size_t>(c)].fixed == f)
      return c;
  return -1;
}
const Metric *col_metric(int c) {
  const int i = kColLayout[static_cast<size_t>(c)].stat;
  return i >= 0 ? &kMetrics[kStatColMetric[static_cast<size_t>(i)]] : nullptr;
}
const char *col_name(int c) {
  const ColRef &r = kColLayout[static_cast<size_t>(c)];
  return r.fixed >= 0 ? kFixedCols[r.fixed].name : col_metric(c)->col;
}
bool col_sortable(int c) {
  const ColRef &r = kColLayout[static_cast<size_t>(c)];
  return r.fixed >= 0 ? kFixedCols[r.fixed].sortable : true;
}
// 指标表里的一项 (组 + 组内短名; 不在表里 → assert)
const Metric &metric_of(Group g, std::string_view name) {
  for (const Metric &m : kMetrics)
    if (m.group == g && name == m.name)
      return m;
  assert(false && "指标不在 kMetrics");
  return kMetrics[0];
}
const Metric &kMono = metric_of(Group::Shape, "mono"); // 默认排序 / layer~ 列的排序键
// 默认排序列 = mono 降序 (分层是因子最要紧的)
bool col_default_sort(int c) { return col_metric(c) == &kMono; }
// 列提示: Stat 列由指标表拼 (只拼一次). 显示的是选定持有期的值, 样本 < 3 为空; 字色 = 本页截面渐变 (最差红 → 最好绿)
const std::string &col_tip(int c) {
  static const std::array<std::string, kNumCols> tips = [] {
    std::array<std::string, kNumCols> a;
    for (int i = 0; i < kNumCols; ++i) {
      const ColRef &r = kColLayout[static_cast<size_t>(i)];
      if (r.fixed >= 0) {
        a[static_cast<size_t>(i)] = kFixedCols[r.fixed].tip;
        continue;
      }
      const Metric &m = *col_metric(i);
      const GroupInfo &g = kGroupInfo[static_cast<size_t>(m.group)];
      a[static_cast<size_t>(i)] = std::string(m.desc) + "\n• 范围 " + m.range + ", 最优 " + m.best + "\n• 字色 = 本页截面: 最差红 → 最好绿" +
                                  (g.tip ? "\n• cover% 后的 … 按钮看全部持有期" : "");
    }
    return a;
  }();
  return tips[static_cast<size_t>(c)];
}

constexpr int kTipFixedCols = 2; // 卡片前置列: 指标 / 说明 (范围 / 最优在列头提示里)

// 好坏度 t ∈ [0, 1] → 红 → 文字色 → 绿 三段插值
ImVec4 bad_good(float t) {
  const ImVec4 bad = StatusColor(TaskStatus::Kind::Error), mid = ImGui::GetStyleColorVec4(ImGuiCol_Text), good = StatusColor(TaskStatus::Kind::Ready);
  return t < 0.5f ? ImLerp(bad, mid, t * 2.f) : ImLerp(mid, good, (t - 0.5f) * 2.f);
}
// 固定区间着色 (cover% / 卡片 / Inspect 面板): 值按 grade 映射到 [0, 1] (0 = 差端及以外, 1 = 好端及以外); 无区间 → 不着色 (nullopt)
double grade_t(const Grade &g, double v) {
  switch (g.kind) {
  case Grade::Line:
    return std::clamp((v - g.a) / (g.b - g.a), 0.0, 1.0);
  case Grade::Band:
    return std::clamp(1.0 - std::fabs(2.0 * v - g.a - g.b) / (g.b - g.a), 0.0, 1.0);
  case Grade::None:
    break;
  }
  assert(false);
  return 0.0;
}
std::optional<ImVec4> grade_color(const Metric &m, const HS *h, const FR &r) {
  if (m.grade.kind == Grade::None || !h || !has_value(*h, m))
    return std::nullopt;
  return bad_good(static_cast<float>(grade_t(m.grade, m.get(*h, r))));
}
// 本页截面渐变 (主表 Stat 列): [lo, hi] = 本页各行的值域, 好坏方向取 grade (Line); 值域退化 → 不着色
struct Spread {
  double lo = std::numeric_limits<double>::infinity(), hi = -std::numeric_limits<double>::infinity();
  void add(double v) { lo = std::min(lo, v), hi = std::max(hi, v); }
};
std::optional<ImVec4> spread_color(const Metric &m, const HS *h, const FR &r, const Spread &s) {
  if (!h || !has_value(*h, m) || !(s.lo < s.hi))
    return std::nullopt;
  const double t = (m.get(*h, r) - s.lo) / (s.hi - s.lo);
  return bad_good(static_cast<float>(m.grade.b > m.grade.a ? t : 1.0 - t));
}

// 持有期对比卡片: 精简头部 + 转置表 (行 = kMetrics 按组, 列 = 持有期), 有区间的指标按固定区间着色
void stat_card(const FactorRow &r, const FactorsUIContext &ctx) {
  ImGui::TextDisabled("%s%s | %s | %s %s %s..%s | 满仓 %.1f | %.3f ms", r.stat_from_file ? "文件" : "本轮",
                      !scope_matches(r, ctx) ? " (作用域≠当前, 需重跑)" : "", factor::stat::frame_name(r.frame), r.scope.pool.c_str(),
                      years_text(r.scope.years).c_str(), misc::dash(r.scope.start_date).c_str(), misc::dash(r.scope.end_date).c_str(), r.n_hold ? static_cast<double>(r.hold[0].cap) : 0.0,
                      r.eval_ms);
  if (!ImGui::BeginTable("HoldStatTip", kTipFixedCols + r.n_hold, ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerV | ImGuiTableFlags_RowBg))
    return;
  ImGui::TableSetupColumn("指标");
  ImGui::TableSetupColumn("说明");
  std::string names[kHoldCount];
  for (int k = 0; k < r.n_hold; ++k) {
    names[k] = hold_name(r.hold[k].hold);
    ImGui::TableSetupColumn(names[k].c_str());
  }
  ImGui::TableHeadersRow();
  Group cur = Group::kCount;
  for (const Metric &m : kMetrics) {
    if (!group_tip(m.group))
      continue;
    if (m.group != cur) { // 组标题行
      cur = m.group;
      const GroupInfo &g = kGroupInfo[static_cast<size_t>(cur)];
      ImGui::TableNextRow();
      ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, group_bg(cur));
      ImGui::TableNextColumn();
      ImGui::TextDisabled("%s", g.name);
      ImGui::TableNextColumn();
      ImGui::TextDisabled("%s", g.desc);
    }
    ImGui::TableNextRow();
    ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, group_bg(cur));
    ImGui::TableNextColumn();
    ImGui::Text("  %s", m.name);
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(m.desc);
    for (int k = 0; k < r.n_hold; ++k) {
      ImGui::TableNextColumn();
      const std::optional<ImVec4> c = grade_color(m, &r.hold[k], r);
      metric_cell(&r.hold[k], m, r, c ? &*c : nullptr);
    }
  }
  ImGui::EndTable();
}
// holds 列一格: 小按钮, 点开对比卡片 (弹窗, 头行首 ✕ 关); 无 stat → "-"
void hold_cmp_cell(const FactorRow &r, const FactorsUIContext &ctx) {
  if (!r.has_stat) {
    ImGui::TextDisabled("-");
    return;
  }
  ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(2.0f, 0.0f));
  if (ImGui::SmallButton("…"))
    ImGui::OpenPopup("holds");
  ImGui::PopStyleVar();
  if (ImGui::BeginPopup("holds")) {
    if (ImGui::SmallButton("✕"))
      ImGui::CloseCurrentPopup();
    ImGui::SameLine();
    stat_card(r, ctx);
    ImGui::EndPopup();
  }
}

// status 列: BROKEN / 未搜索 / 无权重 / … / running / no stat / ok / ≠scope (+ dup)
void status_cell(const FactorRow &r, const FactorsUIContext &ctx) {
  if (!r.error.empty()) {
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Error), "BROKEN");
    if (ImGui::IsItemHovered())
      tip("%s", r.error.c_str());
    return;
  }
  if (r.widx < 0) { // 无可评权重: 没搜过 / 搜过无权重
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Muted), r.searched.empty() ? "未搜索" : "无权重");
    return;
  }
  switch (r.status) {
  case RowState::Pending:
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Muted), "…");
    return;
  case RowState::Running:
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Busy), "running");
    return;
  case RowState::Done:
    break;
  }
  if (!r.has_stat) {
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Muted), "no stat");
  } else if (scope_matches(r, ctx)) {
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Ready), "ok");
  } else {
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "≠scope");
    if (ImGui::IsItemHovered())
      tip("统计算在 %s / %s 上, 当前是 %s / %s: 整行标灰, 重跑才换成当前作用域的", r.scope.pool.c_str(), years_text(r.scope.years).c_str(),
          ctx.pool.c_str(), years_text(ctx.years).c_str());
  }
  if (!r.dup_of.empty()) {
    ImGui::SameLine();
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "dup");
    if (ImGui::IsItemHovered())
      tip("与 %s 重复", r.dup_of.c_str());
  }
}

// 一行在选定持有期的目标分 (RowRoll 的中位窗目标; 只挑父行代表权重; hold = 0 即无)
struct ScoreCell {
  int hold = -1; // HoldId; −1 = 无
  double score = 0.0;
};

// 表的一行怎么画: 平铺 (单权重 / 文件级行) / 父 (多权重因子的代表权重, 表达式列显示模板) / 子 (展开后的一个权重, 名字列显示权重号)
enum class RowKind : uint8_t { Flat,
                               Parent,
                               Child };

// 分布小图一格 (ic~ / alpha~ 列): 点列两端补到含 0 (全表同口径; center = 补到 ±max|x|, 0 居中), 以 0 为界红绿; 悬停 ImPlot 放大 (同 Features Dist 列)
void mini_pdf_cell(const MiniPdf *p, const char *id, const char *title, bool center) {
  if (!p || !p->has()) {
    ImGui::TextDisabled("-");
    return;
  }
  const ImVec2 size(kSparkWidth, ImGui::GetTextLineHeight());
  if (!ImGui::IsRectVisible(size)) {
    ImGui::Dummy(size);
    return;
  }
  static std::vector<float> xs, ys; // GUI 单线程, 帧内复用
  xs.clear();
  ys.clear();
  const float m = std::max(-p->lo, p->hi);
  const float lo = center ? -m : std::min(p->lo, 0.f);
  const float hi = center ? m : std::max(p->hi, 0.f);
  if (p->lo > lo) {
    xs.push_back(lo);
    ys.push_back(0.f);
  }
  for (int i = 0; i < kMiniPdfPts; ++i) {
    xs.push_back(p->lo + (p->hi - p->lo) * static_cast<float>(i) / (kMiniPdfPts - 1));
    ys.push_back(p->y[i]);
  }
  if (p->hi < hi) {
    xs.push_back(hi);
    ys.push_back(0.f);
  }
  const int n = static_cast<int>(xs.size());
  if (!sparkline(id, xs.data(), ys.data(), n, size, kSparkPosColor, &kSparkNegColor))
    return;
  ImGui::BeginTooltip();
  ImGui::TextUnformatted(title);
  if (ImPlot::BeginPlot("##mini_pdf", ImVec2(360, 200), ImPlotFlags_NoLegend)) {
    ImPlot::SetupAxes(nullptr, "pdf / 峰", 0, ImPlotAxisFlags_AutoFit);
    ImPlot::SetupAxisLimits(ImAxis_X1, xs.front(), xs.back(), ImPlotCond_Always);
    int k = 0;
    while (k < n && xs[static_cast<size_t>(k)] < 0.f)
      ++k;
    if (k > 0) {
      ImPlot::SetNextLineStyle(kSparkNegColor, 2.0f);
      ImPlot::PlotLine("##neg", xs.data(), ys.data(), std::min(k + 1, n));
    }
    if (k < n) {
      ImPlot::SetNextLineStyle(kSparkPosColor, 2.0f);
      ImPlot::PlotLine("##pos", xs.data() + k, ys.data() + k, n - k);
    }
    ImPlot::EndPlot();
  }
  ImGui::EndTooltip();
}

// cover% 一格: {val,rank,trig,util} 取整, 各按 grade 着色, 每项右对齐到 3 位数字宽 (行间对齐); 无该持有期 → "-"
void cover_cell(const HS *h, const FR &r) {
  if (!h) {
    ImGui::TextDisabled("-");
    return;
  }
  const float slot = ImGui::CalcTextSize("000").x;
  ImGui::TextUnformatted("{");
  bool first = true;
  for (const Metric &m : kMetrics) {
    if (m.group != Group::Cover)
      continue;
    ImGui::SameLine(0, 0);
    if (!first) {
      ImGui::TextUnformatted(",");
      ImGui::SameLine(0, 0);
    }
    first = false;
    char buf[16] = "-";
    if (has_value(*h, m))
      std::snprintf(buf, sizeof(buf), "%.0f", m.get(*h, r));
    const ImVec2 p = ImGui::GetCursorScreenPos();
    ImGui::SetCursorScreenPos(ImVec2(p.x + std::max(0.f, slot - ImGui::CalcTextSize(buf).x), p.y));
    if (const std::optional<ImVec4> c = grade_color(m, h, r))
      ImGui::TextColored(*c, "%s", buf);
    else
      ImGui::TextDisabled("%s", buf);
  }
  ImGui::SameLine(0, 0);
  ImGui::TextUnformatted("}");
}

// layer~ 一格: 选定持有期 G1 → G20 每期超额均值 (HoldStat::grp) 的上下柱, 0 为界红绿; 悬停 ImPlot 放大 (bp/期)
void layers_cell(const HS *h, HoldId hold) {
  if (!h || !has_value(*h, kMono)) {
    ImGui::TextDisabled("-");
    return;
  }
  const ImVec2 size(kSparkWidth, ImGui::GetTextLineHeight());
  if (!ImGui::IsRectVisible(size)) {
    ImGui::Dummy(size);
    return;
  }
  if (!sparkbars("##layers", h->grp, factor::stat::kGroups, size, kSparkPosColor, kSparkNegColor))
    return;
  constexpr int K = factor::stat::kGroups;
  double xs[K], up[K], down[K];
  for (int k = 0; k < K; ++k) {
    const double v = 1e4 * h->grp[k];
    xs[k] = k + 1, up[k] = std::max(v, 0.0), down[k] = std::min(v, 0.0);
  }
  ImGui::BeginTooltip();
  ImGui::Text("终期分层 (%s, G1 → G20 每期超额均值; mono %+.3f)", hold_name(hold).c_str(), h->mono);
  if (ImPlot::BeginPlot("##layers", ImVec2(360, 200), ImPlotFlags_NoLegend)) {
    ImPlot::SetupAxes("组", "bp / 期", ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
    ImPlot::SetNextFillStyle(kSparkPosColor);
    ImPlot::PlotBars("##up", xs, up, K, 0.7);
    ImPlot::SetNextFillStyle(kSparkNegColor);
    ImPlot::PlotBars("##down", xs, down, K, 0.7);
    ImPlot::EndPlot();
  }
  ImGui::EndTooltip();
}

// buf~ 一格: 选定持有期的迷你热力图 (持仓率在横轴, 缓冲率在纵轴; 净多头的截面名次上色); 悬停放大 (持仓率在纵轴, 带数值) + 最优格
void buf_cell(const FactorRow &r, const HS *h, HoldId hold, const FactorsUIContext &ctx) {
  BufGrid g;
  const AmtId amt = buf_amt(r, ctx.amt);
  if (!h || !buf_grid(r, *h, ctx.fee, amt, g)) {
    ImGui::TextDisabled("-");
    return;
  }
  const ImVec2 size(kSparkWidth, ImGui::GetTextLineHeight());
  if (!ImGui::IsRectVisible(size)) {
    ImGui::Dummy(size);
    return;
  }
  buf_heat("##buf", g, BufMetric::Net, size, false, false);
  if (!ImGui::IsItemHovered())
    return;
  ImGui::BeginTooltip();
  const BufAt b = buf_best(g);
  ImGui::Text("调仓缓冲 (%s, 净多头 %%/年; 成本 %s)", hold_name(hold).c_str(), amt_name(amt).c_str());
  if (b.r >= 0)
    ImGui::Text("最优: %s  N=%g  →  %+.1f%%/年 (年换手 %.0f, 日均 %.1f 只)", buf_row_name(b.r).c_str(), factor::stat::buf_n(b.n), 100.0 * g[b.r][b.n].net,
                g[b.r][b.n].turn, g[b.r][b.n].hold);
  else
    ImGui::TextDisabled("无日均持仓 ≥ %.0f 只的本", kBufMinHold);
  buf_heat("##buf_big", g, BufMetric::Net, ImVec2(ImGui::GetFontSize() * 26, ImGui::GetFontSize() * 15), true, true);
  ImGui::EndTooltip();
}
// buf~ 排序键: 有效本里最优的净多头 (无 → -1e300)
double buf_sort_key(const FactorRow &r, const HS *h, const FactorsUIContext &ctx) {
  BufGrid g;
  if (!h || !buf_grid(r, *h, ctx.fee, buf_amt(r, ctx.amt), g))
    return -1e300;
  const BufAt b = buf_best(g);
  return b.r >= 0 ? g[b.r][b.n].net : -1e300;
}

// 固定列一格 (edit 列是勾选框, 在表循环里单独画); hold = 因子表选定持有期 (cover% / layer~ / ic~ 列)
void fixed_cell(Fixed c, const FactorRow &r, const FactorsUIContext &ctx, bool editing, RowKind kind, HoldId hold) {
  const bool ok = r.error.empty();
  const auto text = [&](const std::string &s, bool hi = false) {
    if (s.empty())
      ImGui::TextDisabled("-");
    else if (hi)
      ImGui::TextColored(kEditColor, "%s", s.c_str());
    else
      ImGui::TextUnformatted(s.c_str());
  };
  const auto num = [&](bool has, const char *fmt, auto v) {
    if (has)
      ImGui::Text(fmt, v);
    else
      ImGui::TextDisabled("-");
  };
  const auto named = [&](const std::string &s) { // 名字一格 + 悬停备注
    text(s, editing);
    if (!r.note.empty() && ImGui::IsItemHovered())
      tip("%s", r.note.c_str());
  };
  switch (c) {
  case Type: // 子行 / 文件解析前就坏了的行只显示 (可切的在表循环里画按钮)
    return r.tmpl.empty() ? ImGui::TextDisabled("-") : ImGui::TextDisabled("%s", factor::stat::ret_name(r.ret));
  case NameEn:
    if (kind == RowKind::Child) { // 子行: 权重号 (持有期见 *h 列)
      ImGui::TextDisabled("  #%d", r.widx);
      return;
    }
    return named(r.name_en);
  case NameCn:
    return kind == RowKind::Child ? ImGui::TextDisabled("") : named(r.name_cn);
  case HoldSrc:
    if (r.widx < 0 || r.hold_src < 0)
      return ImGui::TextDisabled("-");
    return ImGui::TextColored(StatusColor(r.hold_src == hold ? TaskStatus::Kind::Ready : TaskStatus::Kind::Error), "%s",
                              hold_name(static_cast<HoldId>(r.hold_src)).c_str());
  case Frame:
    return ok ? ImGui::TextUnformatted(factor::stat::frame_name(r.frame)) : ImGui::TextDisabled("-");
  case Period:
    return r.has_stat ? ImGui::TextUnformatted(period_text(r.scope.start_date, r.scope.end_date).c_str()) : ImGui::TextDisabled("-");
  case Status:
    return status_cell(r, ctx);
  case Time:
    return num(r.has_stat, "%.1f", r.eval_ms);
  case Cover:
    return cover_cell(hold_of(r, hold), r);
  case HoldCmp:
    return hold_cmp_cell(r, ctx);
  case Layers:
    return layers_cell(hold_of(r, hold), hold);
  case Buffer:
    return buf_cell(r, hold_of(r, hold), hold, ctx);
  case IcPdf: {
    const std::string title = "rIC 分布 (" + hold_name(hold) + ", 峰值归一)";
    return mini_pdf_cell(r.has_stat ? r.find_ic_pdf(hold) : nullptr, "##ic_pdf", title.c_str(), true);
  }
  case AlphaPdf:
    return mini_pdf_cell(r.has_stat ? &r.alpha_pdf : nullptr, "##alpha_pdf", "alpha 分布 (截尾, 峰值归一)", false);
  case Expr: // 父 / 文件级行 = 模板 (自由参数裸键名); 子 / 平铺权重 = 具体串 (反向权重后缀 · 取反); 模板解析不过 → 文件原串 (红)
    if (kind != RowKind::Parent && !r.expr.empty())
      ImGui::Text("%s%s", r.expr.c_str(), r.sign < 0 ? " · 取反" : "");
    else if (!r.tmpl.empty())
      ImGui::TextUnformatted(r.tmpl.c_str());
    else if (!r.expr_raw.empty())
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Error), "%s", r.expr_raw.c_str());
    else
      ImGui::TextDisabled("-");
    return;
  case Ops:
    return num(ok && !r.expr.empty(), "%d", r.n_ops);
  case Feats:
    return num(ok && !r.expr.empty(), "%d", r.n_feats);
  case Slots:
    return num(ok && !r.expr.empty(), "%d", r.n_slots);
  case Edit:
  case kNumFixed:
    break;
  }
  assert(false);
}

} // namespace

void DefaultHold(RunService &svc, FactorsUIState &ui, const FactorsUIContext &ctx) {
  if (ui.hold_defaulted)
    return;
  const Holds &hl = ctx.ft->y.holds;
  std::lock_guard<std::mutex> lock(svc.mutex);
  if (!(svc.current.scope.dir == ctx.dir))
    return;
  int cnt[kHoldCount] = {};
  for (const FactorRow &r : svc.rows)
    if (r.widx >= 0 && r.hold_src >= 0)
      ++cnt[r.hold_src];
  int best = -1;
  for (int i = 0; i < hl.n; ++i)
    if (cnt[hl.k[i]] > 0 && (best < 0 || cnt[hl.k[i]] > cnt[hl.k[best]]))
      best = i;
  if (best >= 0)
    ui.hold_idx = best;
  ui.hold_defaulted = true;
}

void DefaultView(RunService &svc, FactorsUIState &ui, const FactorsUIContext &ctx) {
  if (ui.view_defaulted || !ui.view_file.empty())
    return;
  const Holds &hl = ctx.ft->y.holds;
  const HoldId hold = hl.n == 0 ? kHoldT1 : hl.k[std::clamp(ui.hold_idx, 0, hl.n - 1)];
  std::lock_guard<std::mutex> lock(svc.mutex);
  if (!(svc.current.scope.dir == ctx.dir))
    return;
  const FactorRow *first = nullptr, *best = nullptr;
  for (const FactorRow &r : svc.rows) {
    if (!inspectable(r))
      continue;
    if (!first)
      first = &r;
    const factor::stat::HoldStat *h = r.has_stat ? r.find_hold(hold) : nullptr;
    if (h && h->n >= 3 && (!best || h->ric.mean > best->find_hold(hold)->ric.mean))
      best = &r;
  }
  if (const FactorRow *pick = best ? best : first) {
    ui.view_file = pick->key;
    ui.view_defaulted = true;
  }
}

// 短格式串 (缓冲热力图的格内数值 / 行名)
template <class... T>
std::string sfmt(const char *f, T... v) {
  char b[96];
  std::snprintf(b, sizeof(b), f, v...);
  return b;
}

bool buf_grid(const EvalStat &e, const factor::stat::HoldStat &h, const Fee &fee, AmtId amt, BufGrid &out) {
  assert(amt_in(e.lob, amt) && "口径段须 e 算得了 (buf_amt)");
  const BufStat &b = e.buf_of(h);
  if (!b.on || h.n < 3)
    return false;
  const double spy = factor::stat::span_per_year(h);
  for (int r = 0; r < factor::stat::kBufRowN; ++r)
    for (int n = 0; n < factor::stat::kBufs; ++n) {
      BufCell &c = out[r][n];
      c.gross = factor::stat::per_period(h, b.ret[r][n]) * spy;
      c.cost = factor::stat::cost_period(h, b.flow[r][n], amt, fee) * spy;
      c.net = c.gross - c.cost;
      c.turn = factor::stat::turn_annual(h, b.flow[r][n]);
      c.hold = b.hold[r][n];
    }
  return true;
}

BufAt buf_best(const BufGrid &g) {
  BufAt b;
  for (int r = 0; r < factor::stat::kBufRowN; ++r)
    for (int n = 0; n < factor::stat::kBufs; ++n)
      if (g[r][n].hold >= kBufMinHold && (b.r < 0 || g[r][n].net > g[b.r][b.n].net))
        b = {r, n};
  return b;
}

std::string buf_row_name(int r) {
  const factor::stat::BufRow &br = factor::stat::kBufRows[r];
  return sfmt("%s %g%%", br.mode == factor::stat::BufMode::A ? "交集" : "补集", br.ratio * 100.0);
}

BufAt buf_heat(const char *id, const BufGrid &g, BufMetric m, ImVec2 size, bool ratio_y, bool labels) {
  constexpr int R = factor::stat::kBufRowN, NB = factor::stat::kBufs;
  const auto value = [&](const BufCell &c) {
    switch (m) {
    case BufMetric::Turn:
      return -c.turn; // 越低越好
    case BufMetric::Gross:
      return c.gross;
    case BufMetric::Net:
      return c.net;
    case BufMetric::Hold:
      return c.hold;
    }
    return 0.0;
  };
  const auto shown = [&](const BufCell &c) -> std::string {
    switch (m) {
    case BufMetric::Turn:
      return sfmt("%.0f", c.turn);
    case BufMetric::Gross:
      return sfmt("%+.1f", 100.0 * c.gross);
    case BufMetric::Net:
      return sfmt("%+.1f", 100.0 * c.net);
    case BufMetric::Hold:
      return sfmt("%.1f", c.hold);
    }
    return {};
  };
  // 截面名次 ∈ [0, 1] (有效本; 同值按先后): score[r][n] < 0 = 无效
  double score[R][NB];
  std::vector<std::pair<double, int>> ok;
  for (int r = 0; r < R; ++r)
    for (int n = 0; n < NB; ++n)
      if (g[r][n].hold >= kBufMinHold)
        ok.push_back({value(g[r][n]), r * NB + n});
      else
        score[r][n] = -1.0;
  std::sort(ok.begin(), ok.end());
  for (size_t i = 0; i < ok.size(); ++i)
    score[ok[i].second / NB][ok[i].second % NB] = ok.size() > 1 ? static_cast<double>(i) / static_cast<double>(ok.size() - 1) : 0.5;
  const ImVec4 mid(0.30f, 0.30f, 0.30f, 1.f);
  const auto color = [&](double t) {
    if (t < 0)
      return ImGui::GetColorU32(ImVec4(0.14f, 0.14f, 0.14f, 1.f));
    return ImGui::GetColorU32(t < 0.5 ? ImLerp(kSparkNegColor, mid, static_cast<float>(t * 2)) : ImLerp(mid, kSparkPosColor, static_cast<float>(t * 2 - 1)));
  };
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::InvisibleButton(id, size);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  float lw = 0.f, th = 0.f; // 纵轴名列宽 / 横轴名行高
  if (labels) {
    if (ratio_y)
      for (int r = 0; r < R; ++r)
        lw = std::max(lw, ImGui::CalcTextSize(buf_row_name(r).c_str()).x);
    else
      lw = ImGui::CalcTextSize("N 1.0").x;
    lw += ImGui::GetStyle().ItemSpacing.x, th = ImGui::GetTextLineHeight();
  }
  const int nx = ratio_y ? NB : R, ny = ratio_y ? R : NB;
  const float cw = (size.x - lw) / nx, ch = (size.y - th) / ny;
  const auto rect = [&](int r, int n) {
    const int ix = ratio_y ? n : r, iy = ratio_y ? r : NB - 1 - n; // 迷你: N 自下而上
    const ImVec2 a(p0.x + lw + ix * cw, p0.y + th + iy * ch);
    return ImRect(a, ImVec2(a.x + cw, a.y + ch));
  };
  const BufAt best = buf_best(g);
  BufAt hit;
  const ImVec2 mouse = ImGui::GetMousePos();
  const bool hov = ImGui::IsItemHovered();
  for (int r = 0; r < R; ++r)
    for (int n = 0; n < NB; ++n) {
      const ImRect q = rect(r, n);
      dl->AddRectFilled(q.Min, ImVec2(q.Max.x - (labels ? 1.f : 0.f), q.Max.y - (labels ? 1.f : 0.f)), color(score[r][n]));
      if (labels) {
        const std::string t = g[r][n].hold >= kBufMinHold ? shown(g[r][n]) : sfmt("<%.0f只", kBufMinHold);
        const ImVec2 ts = ImGui::CalcTextSize(t.c_str());
        if (ts.x < cw - 2.f && ts.y < ch)
          dl->AddText(ImVec2(q.Min.x + (cw - ts.x) * 0.5f, q.Min.y + (ch - ts.y) * 0.5f), ImGui::GetColorU32(ImGuiCol_Text), t.c_str());
      }
      if (hov && q.Contains(mouse))
        hit = {r, n};
    }
  if (labels) {
    const ImU32 txt = ImGui::GetColorU32(ImGuiCol_TextDisabled);
    for (int r = 0; r < R; ++r) {
      const ImRect q = rect(r, 0);
      const std::string t = buf_row_name(r);
      if (ratio_y)
        dl->AddText(ImVec2(p0.x, q.Min.y + (ch - ImGui::GetTextLineHeight()) * 0.5f), txt, t.c_str());
      else
        dl->AddText(ImVec2(q.Min.x + 1.f, p0.y), txt, t.c_str());
    }
    for (int n = 0; n < NB; ++n) {
      const ImRect q = rect(0, n);
      const std::string t = sfmt("N %.1f", factor::stat::buf_n(n));
      if (ratio_y)
        dl->AddText(ImVec2(q.Min.x + (cw - ImGui::CalcTextSize(t.c_str()).x) * 0.5f, p0.y), txt, t.c_str());
      else
        dl->AddText(ImVec2(p0.x, q.Min.y + (ch - ImGui::GetTextLineHeight()) * 0.5f), txt, t.c_str());
    }
    if (best.r >= 0) {
      const ImRect q = rect(best.r, best.n);
      dl->AddRect(q.Min, q.Max, ImGui::GetColorU32(ImGuiCol_Text), 0.f, 0, 2.f);
    }
  }
  return hit;
}

void buf_cell_tip(const BufGrid &g, BufAt at) {
  const BufCell &c = g[at.r][at.n];
  const factor::stat::BufRow &br = factor::stat::kBufRows[at.r];
  const double N = factor::stat::buf_n(at.n);
  ImGui::Text("%s  N=%g%s", buf_row_name(at.r).c_str(), N, c.hold >= kBufMinHold ? "" : sfmt("  (日均不足 %.0f 只, 不参与名次)", kBufMinHold).c_str());
  if (br.mode == factor::stat::BufMode::A)
    ImGui::TextDisabled("持秩前 %g%%, 跌破分位 %.3f 才卖, 空位按秩补可买的", br.ratio * 100.0, (1.0 - br.ratio) * (1.0 - N / 2));
  else
    ImGui::TextDisabled("剔后 %g%%: 跌进即卖, 升过分位 %.3f 才买回; 持有者等权", (1.0 - br.ratio) * 100.0, 1.0 - br.ratio + N * br.ratio / 2);
  ImGui::Separator();
  ImGui::Text("毛多头 %+.2f%%/年   成本 %.2f%%/年   净多头 %+.2f%%/年", 100.0 * c.gross, 100.0 * c.cost, 100.0 * c.net);
  ImGui::Text("年换手 %.1f 倍 (单边)   日均持仓 %.1f 只", c.turn, c.hold);
  ImGui::TextDisabled("涨跌停都不交易; 收益口径同因子 type (超额 = 相对池等权)");
}

void hold_stat_panel(const EvalStat &e, const factor::stat::HoldStat &h) {
  assert(&h >= e.hold && &h < e.hold + e.n_hold);
  struct Cell {
    Group g;
    const char *name, *label; // name = kMetrics 组内短名; label = 面板上显示的名
  };
  struct Col {
    Group g; // 列头 = 组名, 列底色 = 组色
    Cell cells[3];
  };
  static constexpr Col kCols[] = {
      {Group::RIC, {{Group::RIC, "mean", "mean"}, {Group::RIC, "t", "t"}, {Group::RIC, "pos", "> 0"}}},
      {Group::LS, {{Group::LS, "LS%", "年化%"}, {Group::LS, "SR", "SR"}, {Group::LS, "β", "β"}}},
      {Group::Cover, {{Group::Cover, "val%", "val%"}, {Group::Cover, "trig%", "trig%"}, {Group::Cover, "util%", "util%"}}},
      {Group::Shape, {{Group::Shape, "mono", "mono"}, {Group::Turn, "turn", "turn"}, {Group::RAC, "mean", "rAC"}}},
  };
  constexpr int kRows = static_cast<int>(std::size(kCols[0].cells));
  ImGui::TextDisabled("%s  n=%d%s", hold_name(h.hold).c_str(), h.n, h.n >= 3 ? "" : "  (有效行不足)");
  if (!ImGui::BeginTable("##hold_stat", static_cast<int>(std::size(kCols)), ImGuiTableFlags_SizingStretchSame | ImGuiTableFlags_BordersInnerV))
    return;
  for (const Col &c : kCols)
    ImGui::TableSetupColumn(kGroupInfo[static_cast<size_t>(c.g)].name);
  ImGui::TableHeadersRow();
  const float gap = 2.f * ImGui::GetStyle().ItemSpacing.x;
  for (int r = 0; r < kRows; ++r) {
    ImGui::TableNextRow();
    for (const Col &c : kCols) {
      ImGui::TableNextColumn();
      ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, group_bg(c.g));
      float lw = 0.f; // 值列对齐: 本列最长指标名之后
      for (const Cell &k : c.cells)
        lw = std::max(lw, ImGui::CalcTextSize(k.label).x);
      const Cell &k = c.cells[r];
      const Metric &m = metric_of(k.g, k.name);
      const float x0 = ImGui::GetCursorScreenPos().x;
      ImGui::TextDisabled("%s", k.label);
      ImGui::SameLine();
      ImGui::SetCursorScreenPos(ImVec2(x0 + lw + gap, ImGui::GetCursorScreenPos().y));
      const std::optional<ImVec4> col = grade_color(m, &h, e);
      metric_cell(&h, m, e, col ? &*col : nullptr);
      if (ImGui::IsItemHovered())
        tip("%s\n• 范围 %s\n• 最优 %s", m.desc, m.range, m.best);
    }
  }
  ImGui::EndTable();
}

int RenderTabFactors(RunService &svc, SearchService &ss, FactorsUIState &ui, int &backend, PortfolioUIState &pui, const FactorsUIContext &ctx) {
  int action = 0;
  const Phase st = svc.phase.load(std::memory_order_acquire);
  const bool busy = svc.busy();
  const Phase sst = ss.phase.load(std::memory_order_acquire);
  const bool sbusy = ss.busy();              // Search 在跑: 它要写因子文件, Run 让路
  const bool queue_active = ui.search_n > 0; // Search 队列整轮 (含队列项之间的空闲帧与收尾 Run) 同样让路
  const FeatureTable &ft = *ctx.ft;
  const bool gpu_ok = factor::gpu::available();
  if (!gpu_ok)
    backend = 0;
  else if (backend < 0)
    backend = 1; // 有 GPU 默认 GPU
  ui.hold_idx = std::clamp(ui.hold_idx, 0, std::max(0, static_cast<int>(static_cast<size_t>(ft.y.holds.n)) - 1));
  const HoldId cur_hold = (ft.y.holds.n == 0) ? kHoldT1 : ft.y.holds.k[static_cast<size_t>(ui.hold_idx)];

  // ==========================================================================
  // 1. 作用域 + 后端 / Hold + Run / Cancel / Rescan + 状态 / 开清仓规则 / Search; 右侧 组合两小框 (TabLines)
  // ==========================================================================
  ImGui::BeginGroup();
  ImGui::TextColored(ImVec4(0.4f, 0.8f, 1.0f, 1.0f), "1. Scope:");
  ImGui::SameLine();
  ImGui::Text("%s  级别 %s", ctx.pool.c_str(), factor_level(ctx.lv).name);
  // 作用域 = 池 × 因子层 (所用特征的最细层; 叶写全名 档.层.列); 评估期按因子定 = 所用特征库落盘日交集; 门控 / 标签在因子池的 Bar 库 (截面 = 该库 cs_valid)
  if (ImGui::IsItemHovered())
    tip("因子目录 %s", ctx.dir.dir().c_str());
  ImGui::SameLine();
  ImGui::TextDisabled("|");
  ImGui::SameLine();
  ImGui::TextDisabled("Backend");
  ImGui::SameLine(0.f, 4.f);
  ImGui::SetNextItemWidth(70);
  {
    const char *items[] = {"CPU", "GPU"};
    if (ImGui::BeginCombo("##backend", items[backend])) {
      if (ImGui::Selectable("CPU", backend == 0))
        backend = 0;
      if (!gpu_ok)
        ImGui::BeginDisabled();
      if (ImGui::Selectable("GPU", backend == 1))
        backend = 1;
      if (!gpu_ok)
        ImGui::EndDisabled();
      ImGui::EndCombo();
    }
  }
  // 两端同走一张共享 DAG (跨因子公共子式只算一次). CPU: 每节点切满所有核 (CS / Point / Expand 按 t, Roll / Ema 按资产列块), 与单线程逐位一致;
  // GPU: 输入上传一次, 中间量常驻显存, Stat 走常驻会话
  if (ImGui::IsItemHovered()) {
    const char *g = factor::gpu::device_name();
    tip("评估后端 (结果一致, 只差速度)\n"
        "• GPU: %s",
        g ? g : "不可用 (无 CUDA 设备或未用 -DGPU_BACKEND=CUDA 编译)");
  }
  std::string search_range;
  for (int i = 0; i < kHoldCount; ++i)
    if (factor::search::search_hold(static_cast<HoldId>(i)))
      search_range += (search_range.empty() ? "" : " / ") + hold_name(static_cast<HoldId>(i));
  // 多权重因子的父行 = 该持有期下 score (中位窗目标, 同 Search) 最高的权重
  const auto hold_tip = [&] {
    tip("表格 Stat 列与 Search 用哪个持有期 (Run 一次算全部; Search 限 %s, Search all 不看它)\n"
        "%s",
        search_range.c_str(), kHoldRulesTip);
  };
  hold_cycler(ui.hold_idx, ft); // Hold .. Status 单独一行, 开 / 清仓写在其下一行
  if (ImGui::IsItemHovered())
    hold_tip();
  ImGui::SameLine();

  // 短锁拷快照 (Run / Search 的对象 = 选中行所在文件)
  static std::vector<FactorRow> s_rows;
  std::string message;
  {
    std::lock_guard<std::mutex> lock(svc.mutex);
    s_rows = svc.rows;
    message = svc.message;
  }
  const FactorRow *view_row = nullptr;
  for (const FactorRow &r : s_rows)
    if (r.key == ui.view_file)
      view_row = &r;
  // 多选恒含锚点: 锚点在别处换了 (Inspect 箭头 / 默认高光 / 换作用域清空) → 多选随之只剩它
  if (ui.view_file.empty())
    ui.picked.clear();
  else if (std::find(ui.picked.begin(), ui.picked.end(), ui.view_file) == ui.picked.end())
    ui.picked = {ui.view_file};
  // 批量对象: 选中行所在文件 (去重, 选序) → 可 Run 的文件 / 各文件首个可搜行
  const auto runnable = [](const FactorRow &r) { return r.error.empty() && !r.expr.empty(); };
  const auto searchable = [](const FactorRow &r) { return r.error.empty() && !r.tmpl.empty(); }; // 无自由参数的只评模板本身 (定方向)
  std::vector<std::string> pick_files;
  for (const std::string &k : ui.picked)
    for (const FactorRow &r : s_rows)
      if (r.key == k && std::find(pick_files.begin(), pick_files.end(), r.file) == pick_files.end())
        pick_files.push_back(r.file);
  // 批量先后 = 表的显示序 (上一帧画表时记下; 不在其中的排后)
  const auto shown_rank = [&](const std::string &f) { return std::find(ui.shown_files.begin(), ui.shown_files.end(), f) - ui.shown_files.begin(); };
  std::stable_sort(pick_files.begin(), pick_files.end(), [&](const std::string &a, const std::string &b) { return shown_rank(a) < shown_rank(b); });
  std::vector<std::string> run_files;
  std::vector<const FactorRow *> search_rows;
  for (const std::string &f : pick_files) {
    const auto in_file = [&](auto pred) { return std::find_if(s_rows.begin(), s_rows.end(), [&](const FactorRow &r) { return r.file == f && pred(r); }); };
    if (in_file(runnable) != s_rows.end())
      run_files.push_back(f);
    if (const auto it = in_file(searchable); it != s_rows.end())
      search_rows.push_back(&*it);
  }
  // 批量对象的说法: 一个 → 文件名, 多个 → 个数
  const auto picked_text = [](const auto &v, const std::string &one) { return v.size() == 1 ? one : "选中的 " + std::to_string(v.size()) + " 个因子"; };

  // Run (选中行所在文件) / Run all (整目录): 同一份评估, 对象不同
  const bool can_run_all = !busy && !sbusy && !queue_active && ctx.axis_ready && !(ft.y.holds.n == 0);
  const bool can_run = can_run_all && !run_files.empty();
  if (!can_run)
    ImGui::BeginDisabled();
  if (ImGui::Button("Run", ImVec2(60, 0))) {
    ui.run_files = run_files;
    action = 1;
  }
  if (!can_run)
    ImGui::EndDisabled();
  // 读特征库 → 共享 DAG eval → Stat, 结果回写各因子文件 stats[i], 其余文件不动
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled)) {
    if (!ctx.axis_ready)
      tip("资产轴未就绪: 先在 Database 页扫描");
    else if (pick_files.empty())
      tip("先在表格里点一行 (Ctrl 多选 / Shift 片选)");
    else if (run_files.empty())
      tip("%s 无可评权重 (BROKEN / 未搜索)", picked_text(pick_files, pick_files.front()).c_str());
    else
      tip("评估 %s, 结果写回文件", picked_text(run_files, run_files.front()).c_str());
  }
  ImGui::SameLine();
  if (!can_run_all)
    ImGui::BeginDisabled();
  if (ImGui::Button("Run all", ImVec2(70, 0)))
    action = 5;
  if (!can_run_all)
    ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled)) // 逐文件同 Run
    tip(ctx.axis_ready ? "评估整个目录 (未搜索的跳过)" : "资产轴未就绪: 先在 Database 页扫描");
  ImGui::SameLine();
  if (!busy)
    ImGui::BeginDisabled();
  if (ImGui::Button("Cancel", ImVec2(60, 0)))
    action = -1;
  if (!busy)
    ImGui::EndDisabled();
  ImGui::SameLine();
  if (busy || queue_active)
    ImGui::BeginDisabled();
  if (ImGui::Button("Rescan", ImVec2(60, 0)))
    action = 2;
  if (busy || queue_active)
    ImGui::EndDisabled();
  if (ImGui::IsItemHovered())
    tip("重新读取目录 (不评估)");

  ImGui::SameLine();
  ImGui::Text("Status:");
  ImGui::SameLine();
  const int done = static_cast<int>(svc.done.load(std::memory_order_relaxed)), total = static_cast<int>(svc.total.load(std::memory_order_relaxed)),
            broken = svc.broken();
  switch (st) {
  case Phase::Idle:
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Muted), "idle");
    break;
  case Phase::Scanning:
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Busy), "scanning");
    break;
  case Phase::Loading:
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Busy), "loading %d/%d days", done, total);
    break;
  case Phase::Running:
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Busy), "running %d/%d nodes", done, total);
    break;
  case Phase::Done:
    ImGui::TextColored(StatusColor(broken ? TaskStatus::Kind::Warn : TaskStatus::Kind::Ready), "done, %d BROKEN", broken);
    break;
  case Phase::Cancelled:
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "cancelled %d/%d", done, total);
    break;
  }

  if (!message.empty()) {
    ImGui::SameLine();
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "| %s", message.c_str());
  }
  if (!(ft.y.holds.n == 0)) {
    ImGui::BeginGroup();
    hold_points_line(hold_points(cur_hold, ft.lv));
    ImGui::EndGroup();
    if (ImGui::IsItemHovered())
      hold_tip();
  }

  // ---- Search: 对选中行所在文件的模板逐个搜全部自由参数, 只搜当前 Hold (限 Search/Config kSearchHolds), 目标 = 该 h 的中位窗目标
  //      (Stat/Roll.hpp); 结果替换文件里同 h 的 weights, 每个文件搜完 TaskAlpha 自动只 Run 它 (因子表从新 stat 算) ----
  // 本层可搜的各档 (标签组序; Search all / 换收益口径后的重搜同用)
  std::vector<HoldId> all_holds;
  std::string holds_desc;
  for (int li = 0; li < ft.y.holds.n; ++li)
    if (const HoldId lh = ft.y.holds.k[li]; factor::search::search_hold(lh)) {
      all_holds.push_back(lh);
      holds_desc += (holds_desc.empty() ? "" : " ") + hold_name(lh);
    }
  // 一个文件 × 本层各可搜档进 Search 队列 (首档 fresh: 该文件 weights 整份覆盖)
  const auto queue_file = [&](const FactorRow &r) {
    for (const HoldId h : all_holds)
      ui.search_queue.push_back(SearchJob{r, h, h == all_holds.front()});
  };
  {
    const bool hold_ok = !(ft.y.holds.n == 0) && factor::search::search_hold(cur_hold);
    const bool can_search = !busy && !sbusy && !queue_active && ctx.axis_ready && hold_ok && !search_rows.empty();
    ImGui::TextColored(ImVec4(0.4f, 0.8f, 1.0f, 1.0f), "   Search:");
    ImGui::SameLine();
    if (!can_search)
      ImGui::BeginDisabled();
    if (ImGui::Button("Search", ImVec2(70, 0))) {
      ui.search_queue.clear();
      for (const FactorRow *p : search_rows)
        ui.search_queue.push_back(SearchJob{*p, cur_hold, false});
      ui.search_n = static_cast<int>(ui.search_queue.size());
      action = 4;
    }
    if (!can_search)
      ImGui::EndDisabled();
    // 搜索细节 (Stat/Roll.hpp): 目标 = 中位窗 mono (滚动窗 = 评估期 / kRollParts, 每个交易日收尾一个窗, 取全部窗的中位;
    // 不看成本 / 多空, 不跨持有期比; 方向 = 正向中位窗目标的号, < 0 → 取反 sign = -1); 参数区间由已有常数 / 池内有效资产数推出, 阈值类按输入分位;
    // n_init(P) 个低差异点 (按槽数对数增长) 一趟评完, 中位窗目标最高的一个写成该 Hold 的权重 (没有一个点算得出窗 → 清掉该 Hold 的权重)
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled)) {
      if (!hold_ok)
        tip("Search 只搜 %s 档 (当前 Hold %s)", search_range.c_str(), (ft.y.holds.n == 0) ? "-" : hold_name(cur_hold).c_str());
      else if (pick_files.empty())
        tip("先在表格里点一行 (Ctrl 多选 / Shift 片选)");
      else if (search_rows.empty())
        tip("%s BROKEN, 不能搜", picked_text(pick_files, pick_files.front()).c_str());
      else
        tip("逐个搜 %s 的自由参数 (只搜当前 Hold %s; 无自由参数 = 只评模板本身定方向)\n"
            "• 目标 = 中位 %s: 滚动窗 (评估期 / %d) %s 的中位, 不看成本; 方向随它的号\n"
            "• %d × (1 + log2 自由参数个数) 个采样点里最高的一个替换该 Hold 的权重, 每个搜完立刻只 Run 该文件",
            picked_text(search_rows, search_rows.front()->file).c_str(), hold_name(cur_hold).c_str(), factor::stat::kTargetName, factor::stat::kRollParts,
            factor::stat::kTargetName, factor::search::kInit);
    }
    // Search all: 各文件首个可搜行 (按文件去重, 表的显示序) × 本层 kSearchHolds 内各档 (标签组序), 不看 Hold 选择
    std::vector<const FactorRow *> all_rows;
    for (const FactorRow &r : s_rows)
      if (searchable(r) && std::none_of(all_rows.begin(), all_rows.end(), [&](const FactorRow *p) { return p->file == r.file; }))
        all_rows.push_back(&r);
    std::stable_sort(all_rows.begin(), all_rows.end(), [&](const FactorRow *a, const FactorRow *b) { return shown_rank(a->file) < shown_rank(b->file); });
    const bool can_search_all = !busy && !sbusy && !queue_active && ctx.axis_ready && !all_holds.empty() && !all_rows.empty();
    ImGui::SameLine();
    if (!can_search_all)
      ImGui::BeginDisabled();
    if (ImGui::Button("Search all", ImVec2(90, 0))) {
      ui.search_queue.clear();
      for (const FactorRow *p : all_rows)
        queue_file(*p);
      ui.search_n = static_cast<int>(ui.search_queue.size());
      action = 4;
    }
    if (!can_search_all)
      ImGui::EndDisabled();
    // 各文件 weights 整份覆盖 (只剩本轮搜出的); 跳过 BROKEN; 一个文件的各档搜完即只 Run 该文件 (结果立刻进表);
    // Cancel = 取消在跑的 Search 并清空队列 (已写入的保留; 在跑的单文件 Run 照常跑完)
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      tip("逐个 Search 全部模板 (%d 个) × 持有期 (%s), 每个文件搜完立刻只 Run 该文件, 结果随即进表\n"
          "• 各文件 weights 整份覆盖: 只剩本轮搜出的",
          static_cast<int>(all_rows.size()), holds_desc.empty() ? ("本层无 " + search_range + " 档").c_str() : holds_desc.c_str());
    ImGui::SameLine();
    if (!sbusy && !queue_active)
      ImGui::BeginDisabled();
    if (ImGui::Button("Cancel##opt", ImVec2(60, 0))) {
      ui.search_queue.clear();
      ui.search_n = 0;
      action = -3;
    }
    if (!sbusy && !queue_active)
      ImGui::EndDisabled();
    if (queue_active) {
      ImGui::SameLine();
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Busy), "[%d/%d]", ui.search_n - static_cast<int>(ui.search_queue.size()), ui.search_n);
    }
    ImGui::SameLine();
    ImGui::Text("状态:");
    ImGui::SameLine();
    static SearchResult s_sr; // 短锁拷快照 (阶段结束才变)
    std::string s_msg;
    {
      std::lock_guard<std::mutex> lock(ss.mutex);
      s_sr = ss.result;
      s_msg = ss.message;
    }
    const int sdone = static_cast<int>(ss.done.load(std::memory_order_relaxed)), stotal = static_cast<int>(ss.total.load(std::memory_order_relaxed)),
              nc = ss.chunks();
    const int n_cand = static_cast<int>(s_sr.cands.size());
    const ImVec4 busy = StatusColor(TaskStatus::Kind::Busy);
    // 评估行: "<阶段>: N 候选 × C 块 (done/total)" (单块不写块数)
    const auto eval_line = [&](const std::string &phase) {
      const int cands = nc > 0 ? stotal / nc : 0;
      if (nc > 1)
        ImGui::TextColored(busy, "%s: %d 候选 × %d 块 (%d/%d)", phase.c_str(), cands, nc, sdone, stotal);
      else
        ImGui::TextColored(busy, "%s: %d 候选 (%d/%d)", phase.c_str(), cands, sdone, stotal);
    };
    switch (sst) {
    case Phase::Idle:
    case Phase::Scanning:
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Muted), "空闲");
      break;
    case Phase::Loading: {
      const int ci = ss.chunk();
      if (ss.stage() == SearchStage::Prepare && stotal > 0 && sdone >= stotal) {
        ImGui::TextColored(busy, "准备: 阈值分位表");
      } else if (ci < static_cast<int>(s_sr.chunk_plan.size())) {
        const SearchChunk &c = s_sr.chunk_plan[static_cast<size_t>(ci)];
        const double got = stotal > 0 ? c.mb * sdone / stotal : 0.0;
        ImGui::TextColored(busy, "装载: %d/%d (每块 %d asset × %d days) (%.0f/%.0fMB)", ci + 1, nc, s_sr.n_assets, c.days, got, c.mb);
      } else {
        ImGui::TextColored(busy, "准备: 定分块");
      }
      break;
    }
    case Phase::Running:
      eval_line("评估");
      break;
    case Phase::Done:
      if (s_sr.wrote && s_sr.n_weights > 0)
        ImGui::TextColored(StatusColor(TaskStatus::Kind::Ready), "完成: 写入 %d 个权重 (%d 候选, 中位 %s 最高 %+.4f, %.0fs)", s_sr.n_weights, n_cand,
                           factor::stat::kTargetName, s_sr.cands.front().roll.med, s_sr.seconds);
      else if (s_sr.wrote)
        ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "完成: %s (%d 候选, %.0fs)", s_msg.c_str(), n_cand, s_sr.seconds);
      else
        ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "未写入: %s", s_msg.c_str());
      break;
    case Phase::Cancelled:
      if (s_msg.empty())
        ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "已取消");
      else
        ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "中止: %s", s_msg.c_str());
      break;
    }
  }
  ImGui::EndGroup();
  {
    constexpr float kBoxesW = 250.0f + 380.0f; // = RenderPortfolioBoxes 两框宽 (框间再隔一个 ItemSpacing)
    ImGui::SameLine();
    const float pad = ImGui::GetContentRegionAvail().x - kBoxesW - ImGui::GetStyle().ItemSpacing.x;
    if (pad > 0.0f)
      ImGui::SetCursorPosX(ImGui::GetCursorPosX() + pad);
    Engine::RenderPortfolioBoxes(pui, view_row, ctx.pool, ctx.lv, cur_hold);
  }

  ImGui::Separator();

  // ==========================================================================
  // 2. 构建器: 根槽选算子 → 逐子槽往里选 (算子 / 特征), 参数手填 → 即时校验
  //    添加模式 (无选中行): Add 新文件 (名 / 规范串查重, 重了弹窗不加)
  //    编辑模式 (表格选中一行): Save 覆盖该文件 (弹窗确认) / 删除 (弹窗确认); 取消选定 → 回添加模式, 内容留作模板
  // ==========================================================================
  const FactorRow *edit_row = nullptr; // 勾选文件的首行 (模板 / 名字 / note 文件级, 任一行都一样); 重扫完没了 (外部删了) → 自动退出编辑模式 (忙时 rows 可能还是旧的, 不判)
  if (!ui.edit_file.empty()) {
    for (const FactorRow &r : s_rows)
      if (r.file == ui.edit_file && !edit_row)
        edit_row = &r;
    if (!edit_row && !busy)
      ui.edit_file.clear();
  }
  if (!ui.view_file.empty() && !busy) { // 高光行 / 多选同理 (按 key: 权重没了也退)
    const auto gone = [&](const std::string &k) { return std::none_of(s_rows.begin(), s_rows.end(), [&](const FactorRow &r) { return r.key == k; }); };
    std::erase_if(ui.picked, gone);
    if (gone(ui.view_file))
      ui.view_file = ui.picked.empty() ? std::string{} : ui.picked.back();
  }
  if (edit_row)
    ImGui::TextColored(kEditColor, "2. Edit %s:", ui.edit_file.c_str());
  else
    ImGui::TextColored(ImVec4(0.4f, 0.8f, 1.0f, 1.0f), "2. Add:");
  // 下拉换算子保留子槽 (叶自动进第一元); GROUP 域的组 id 槽只列整数列算子 + 特征; 取消勾选 = 回添加模式, 内容留作模板
  if (ImGui::IsItemHovered())
    tip("从根往里构建表达式\n"
        "• 根须是归一算子: CsRank / CsNormRank / CsZ (截面) 或 TsRankRoll (时序)\n"
        "• 下拉可打字过滤; ↑ 外面套一层, ✕ 去掉本层\n"
        "• 参数前的小框勾上 = 自由参数, 由 Search 搜\n"
        "• 勾表格首列 = 编辑该因子 (改了模板会丢掉已有权重)");
  ImGui::SameLine();
  if (edit_row) {
    if (ImGui::SmallButton("取消勾选")) {
      ui.edit_file.clear();
      ui.add_msg.clear();
    }
    ImGui::SameLine();
  }
  if (ImGui::SmallButton("Clear")) {
    ui.build = BuildNode{};
    ui.name_buf[0] = '\0';
    ui.name_cn_buf[0] = '\0';
    ui.note_buf[0] = '\0';
    ui.add_msg.clear();
  }
  render_node(ui.build, ft, ui.filter_buf, sizeof(ui.filter_buf), "root", factor::Dom::REAL);

  std::string src;
  bool complete = true;
  to_source(ui.build, src, complete);
  ui.add_err.clear();
  std::string canon;
  factor::stat::Frame frame = factor::stat::Frame::CS;
  bool is_tmpl = false; // 有自由参数 (Add / Save 后是"未搜索", 要 Search)
  if (complete) {
    factor::expr::Expr e;
    if (factor::expr::parse(src, ft.lookup(), ft.seg, e, ui.add_err) && ft.check_grid(e, ui.add_err) &&
        factor::expr::root_frame(e, ft.seg, frame, ui.add_err)) {
      canon = e.canon;
      is_tmpl = e.is_template();
    }
  }
  ImGui::AlignTextToFramePadding();
  ImGui::TextDisabled("expr:");
  ImGui::SameLine();
  if (ui.build.op < 0 && ui.build.feat.empty())
    ImGui::TextDisabled("(先选根槽)");
  else if (!complete)
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "%s   (有未选的槽)", src.c_str());
  else if (!ui.add_err.empty())
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Error), "%s   %s", src.c_str(), ui.add_err.c_str());
  else {
    ImGui::TextUnformatted(canon.c_str());
    ImGui::SameLine();
    ImGui::TextDisabled("[%s%s]", factor::stat::frame_name(frame), is_tmpl ? ", 模板" : "");
    if (ImGui::IsItemHovered())
      tip("%s%s", frame == factor::stat::Frame::CS ? "截面口径: 每期截面排序分 20 组" : "时序口径: 按自身时序分位分 20 组",
          is_tmpl ? "\n模板含自由参数: 写入后先 Search" : "");
  }

  // 两个名字: 非空且不合法 → 红字 (InputText 会改 buf, push/pop 必须用同一个判断结果)
  const auto name_input = [](const char *id, const char *hint, char *buf, size_t size, bool (*valid)(std::string_view), float width,
                             ImGuiInputTextFlags flags) {
    const bool red = buf[0] != '\0' && !valid(buf);
    if (red)
      ImGui::PushStyleColor(ImGuiCol_Text, StatusColor(TaskStatus::Kind::Error));
    ImGui::SetNextItemWidth(width);
    ImGui::InputTextWithHint(id, hint, buf, size, flags);
    if (red)
      ImGui::PopStyleColor();
  };
  name_input("##name", "name_en (必填, 文件名)", ui.name_buf, sizeof(ui.name_buf), ValidFactorName, 180, ImGuiInputTextFlags_CharsNoBlank);
  const bool name_ok = ValidFactorName(ui.name_buf);
  if (ImGui::IsItemHovered())
    tip("文件名: 仅 [A-Za-z0-9_], ≤63 字符");
  ImGui::SameLine();
  name_input("##name_cn", "name_cn (必填)", ui.name_cn_buf, sizeof(ui.name_cn_buf), ValidFactorNameCn, 150, ImGuiInputTextFlags_None);
  const bool name_cn_ok = ValidFactorNameCn(ui.name_cn_buf);
  if (ImGui::IsItemHovered())
    tip("中文名: 汉字 / ASCII 字母数字 / #, 1..10 字");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(std::max(200.0f, ImGui::GetContentRegionAvail().x - (edit_row ? 300.0f : 240.0f)));
  ImGui::InputTextWithHint("##note", "note (可选: 一句话说明, 落文件 note 键)", ui.note_buf, sizeof(ui.note_buf));
  ImGui::SameLine();
  const std::string new_file = std::string(ui.name_buf) + ".json";
  // 查重: 同名文件 / 同模板规范串的另一文件 (编辑模式下排除自己); 同一文件多行只报一次
  const auto conflict = [&](std::string &msg) {
    for (const FactorRow &r : s_rows) {
      if (edit_row && r.file == edit_row->file)
        continue;
      if (r.file == new_file) {
        msg = "已存在同名文件 " + r.file;
        return true;
      }
      if (!r.tmpl.empty() && r.tmpl == canon) {
        msg = "与 " + r.file + " 同一模板规范串:\n" + canon;
        return true;
      }
    }
    return false;
  };
  const bool can_write = !busy && complete && !canon.empty() && name_ok && name_cn_ok;
  if (!can_write)
    ImGui::BeginDisabled();
  if (edit_row) {
    if (ImGui::Button("Save", ImVec2(60, 0))) {
      std::string msg;
      if (conflict(msg)) {
        ui.popup = 3;
        ui.popup_msg = msg;
      } else {
        // 确认弹窗正文: 列出改动
        const bool expr_changed = edit_row->tmpl.empty() || edit_row->tmpl != canon;
        const bool name_changed = edit_row->file != new_file;
        const bool name_cn_changed = edit_row->name_cn != ui.name_cn_buf;
        const bool note_changed = edit_row->note != ui.note_buf;
        if (!expr_changed && !name_changed && !name_cn_changed && !note_changed) {
          ui.add_msg = "没有改动";
        } else {
          ui.popup_msg.clear();
          if (expr_changed)
            ui.popup_msg += "expr: " + (!edit_row->tmpl.empty() ? edit_row->tmpl : edit_row->expr_raw) + "\n   → " + canon +
                            (edit_row->widx >= 0 ? "\n   (文件里的 weights / stat 会被丢掉)" : "") + "\n";
          if (name_changed)
            ui.popup_msg += "name_en: " + edit_row->name_en + " → " + ui.name_buf + "\n";
          if (name_cn_changed)
            ui.popup_msg += "name_cn: " + edit_row->name_cn + " → " + ui.name_cn_buf + "\n";
          if (note_changed)
            ui.popup_msg += "note: " + edit_row->note + "\n   → " + ui.note_buf + "\n";
          ui.popup = 1;
        }
      }
    }
  } else if (ImGui::Button("Add", ImVec2(60, 0))) {
    std::string msg;
    if (conflict(msg)) {
      ui.popup = 3;
      ui.popup_msg = msg;
    } else {
      std::string err;
      const std::string file = AddFactorFile(ctx.dir, ft, ui.name_buf, ui.name_cn_buf, canon, ui.note_buf, err);
      if (file.empty()) { // 查重已过仍失败 = 目录被外部改了 (agent 加文件), 重扫即可
        ui.popup = 3;
        ui.popup_msg = err + " (目录有外部改动, 已重扫)";
        action = 2;
      } else {
        ui.add_msg = "已加 " + file + "  " + canon;
        ui.build = BuildNode{};
        ui.name_buf[0] = '\0';
        ui.name_cn_buf[0] = '\0';
        ui.note_buf[0] = '\0';
        action = 2;
      }
    }
  }
  if (!can_write)
    ImGui::EndDisabled();
  if (edit_row) {
    ImGui::SameLine();
    if (busy)
      ImGui::BeginDisabled();
    if (ImGui::Button("删除", ImVec2(60, 0)))
      ui.popup = 2;
    if (busy)
      ImGui::EndDisabled();
  }
  if (!ui.add_msg.empty()) {
    ImGui::SameLine();
    ImGui::TextDisabled("%s", ui.add_msg.c_str());
  }

  ImGui::Separator();

  // ==========================================================================
  // 3. 表
  // ==========================================================================
  // 目标分 (挑代表权重): 每行按选定持有期 (Hold) 取 stat 的中位窗目标 (RowRoll, 与 Search 同一份目标); 无 stat / 无该持有期 / 无窗 → hold = 0
  static std::vector<ScoreCell> s_score;
  s_score.assign(s_rows.size(), ScoreCell{});
  if (ft.y.holds.n > 0)
    for (size_t i = 0; i < s_rows.size(); ++i) {
      const factor::stat::Roll *rl = RowRoll(s_rows[i], cur_hold);
      if (!rl)
        continue;
      ScoreCell &oc = s_score[i];
      oc.hold = cur_hold;
      oc.score = factor::stat::score_of(*rl);
    }
  // 按文件分组 (rows 同文件连续): 代表行 = 当前 h 下 score 最高的有效权重 (无分 → 首个有效 → 首行); 有权重的文件可展开 (文件级行 widx −1 不可)
  struct Group {
    std::vector<int> kids; // s_rows 下标, 文件内按 widx
    int rep = -1;
  };
  std::vector<Group> groups;
  for (int i = 0; i < static_cast<int>(s_rows.size()); ++i) {
    if (groups.empty() || s_rows[static_cast<size_t>(groups.back().kids.front())].file != s_rows[static_cast<size_t>(i)].file)
      groups.emplace_back();
    groups.back().kids.push_back(i);
  }
  for (Group &g : groups) {
    int first_ok = -1;
    for (int i : g.kids) {
      const FactorRow &r = s_rows[static_cast<size_t>(i)];
      if (!r.error.empty() || r.expr.empty())
        continue;
      if (first_ok < 0)
        first_ok = i;
      const ScoreCell &oc = s_score[static_cast<size_t>(i)];
      if (oc.hold >= 0 && std::isfinite(oc.score) && (g.rep < 0 || oc.score > s_score[static_cast<size_t>(g.rep)].score))
        g.rep = i;
    }
    if (g.rep < 0)
      g.rep = first_ok >= 0 ? first_ok : g.kids.front();
  }
  int n_weights = 0;
  for (const FactorRow &r : s_rows)
    n_weights += r.widx >= 0;
  ImGui::TextColored(ImVec4(0.4f, 0.8f, 1.0f, 1.0f), "3. Factors:");
  ImGui::SameLine();
  ImGui::Text("%d 因子 / %d 权重 (%d BROKEN)", static_cast<int>(groups.size()), n_weights, broken);
  if (ImGui::IsItemHovered())
    tip("一行一权重; 多权重因子折成一行 (= 当前 Hold 下最好的权重), ▸ 展开\n"
        "• 点行选中 → Run / Search / Inspect 的对象; Ctrl 点 = 多选, Shift 点 = 片选 (Run / Search 批量跑选中的)\n"
        "• 勾首列 → 编辑\n"
        "• cover%% 后的 … 按钮看全部持有期; Stat 列字色 = 本页截面最差红 → 最好绿");
  ImGui::SameLine();
  ImGui::TextDisabled("Stat 列 = h %s (毛价格收益)", hold_name(cur_hold).c_str());

  {
    const uint64_t ep = svc.epoch.load(std::memory_order_acquire);
    const double now = ImGui::GetTime();
    if (ui.fit_epoch != ep && (now - ui.fit_last_time >= 0.5 || !busy)) {
      ui.fit_epoch = ep;
      ui.fit_last_time = now;
      ui.fit_frames = 2;
    }
  }

  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(4.0f, 2.0f));
  if (ImGui::BeginTable("FactorTable", kNumCols,
                        ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Borders | ImGuiTableFlags_RowBg | ImGuiTableFlags_ScrollY |
                            ImGuiTableFlags_ScrollX | ImGuiTableFlags_Resizable | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate |
                            ImGuiTableFlags_NoSavedSettings,
                        ImVec2(0, 0))) {
    for (int c = 0; c < kNumCols; ++c)
      ImGui::TableSetupColumn(col_name(c), ImGuiTableColumnFlags_WidthFixed | (col_sortable(c) ? 0 : ImGuiTableColumnFlags_NoSort) |
                                               (col_default_sort(c) ? ImGuiTableColumnFlags_DefaultSort | ImGuiTableColumnFlags_PreferSortDescending : 0));
    ImGui::TableSetupScrollFreeze(0, 1);
    if (ui.fit_frames > 0) {
      ui.fit_frames--;
      ImGuiTable *table = ImGui::GetCurrentTable();
      assert(table);
      ImGui::TableSetColumnWidthAutoAll(table);
    }
    ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
    for (int c = 0; c < kNumCols; ++c) {
      ImGui::TableSetColumnIndex(c);
      if (const Metric *m = col_metric(c); m && group_tip(m->group))
        ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, group_bg(m->group));
      ImGui::TableHeader(col_name(c));
      if (ImGui::IsItemHovered())
        tip("%s", col_tip(c).c_str());
    }

    if (ImGuiTableSortSpecs *specs = ImGui::TableGetSortSpecs(); specs && specs->SpecsDirty) {
      if (specs->SpecsCount > 0) {
        ui.sort_column = specs->Specs[0].ColumnIndex;
        ui.sort_ascending = specs->Specs[0].SortDirection == ImGuiSortDirection_Ascending;
      } else {
        ui.sort_column = -1;
      }
      specs->SpecsDirty = false;
    }
    // 显示序: 组按代表行排, 展开组的子行紧随其后按同一键排
    std::vector<int> gorder(groups.size());
    std::iota(gorder.begin(), gorder.end(), 0);
    const auto expandable = [&](const Group &g) { return s_rows[static_cast<size_t>(g.kids.front())].widx >= 0; };
    const auto is_expanded = [&](const Group &g) {
      return expandable(g) && std::find(ui.expanded.begin(), ui.expanded.end(), s_rows[static_cast<size_t>(g.kids.front())].file) != ui.expanded.end();
    };
    std::vector<std::vector<int>> korder(groups.size());
    for (size_t gi = 0; gi < groups.size(); ++gi)
      if (is_expanded(groups[gi]))
        korder[gi] = groups[gi].kids;
    if (ui.sort_column >= 0) {
      const int sc = ui.sort_column;
      // 文本列按串比; 其余按数值键 (无值 → -1 / -1e300, 升序排最前)
      const int sf = kColLayout[static_cast<size_t>(sc)].fixed; // 固定列号 (Stat 列 = -1)
      const auto text = [&](const FactorRow &r) -> const std::string * {
        if (sf == NameEn)
          return &r.name_en;
        if (sf == NameCn)
          return &r.name_cn;
        return nullptr;
      };
      const auto key = [&](const FactorRow &r) -> double {
        if (const Metric *m = col_metric(sc))
          return metric_key(hold_of(r, cur_hold), *m, r);
        switch (sf) {
        case Type:
          return static_cast<double>(r.ret);
        case HoldSrc:
          return r.widx >= 0 ? r.hold_src : -1.0;
        case Frame:
          return r.error.empty() ? static_cast<double>(r.frame) : -1.0;
        case Period:
          return r.has_stat ? static_cast<double>(r.scope.days) : -1.0;
        case Time:
          return r.has_stat ? r.eval_ms : -1.0;
        case Layers:
          return metric_key(hold_of(r, cur_hold), kMono, r);
        case Buffer:
          return buf_sort_key(r, hold_of(r, cur_hold), ctx);
        case Ops:
          return r.n_ops;
        case Feats:
          return r.n_feats;
        case Slots:
          return r.n_slots;
        default:
          return 0.0;
        }
      };
      const auto less = [&](int a, int b) {
        const FactorRow &ra = s_rows[static_cast<size_t>(a)], &rb = s_rows[static_cast<size_t>(b)];
        int cmp = 0;
        if (sf == Edit)
          cmp = a - b;
        else if (const std::string *ta = text(ra))
          cmp = ta->compare(*text(rb));
        else
          cmp = (key(ra) > key(rb)) - (key(ra) < key(rb));
        return ui.sort_ascending ? cmp < 0 : cmp > 0;
      };
      std::stable_sort(gorder.begin(), gorder.end(), [&](int a, int b) { return less(groups[static_cast<size_t>(a)].rep, groups[static_cast<size_t>(b)].rep); });
      for (std::vector<int> &ks : korder)
        std::stable_sort(ks.begin(), ks.end(), less);
    }
    struct Shown {
      int idx; // s_rows 下标
      RowKind kind;
      int n_kids; // 所在文件的权重数
    };
    std::vector<Shown> order;
    for (int gi : gorder) {
      const Group &g = groups[static_cast<size_t>(gi)];
      const int nk = static_cast<int>(g.kids.size());
      order.push_back({g.rep, expandable(g) ? RowKind::Parent : RowKind::Flat, nk});
      for (int k : korder[static_cast<size_t>(gi)])
        order.push_back({k, RowKind::Child, nk});
    }
    ui.shown_files.clear(); // 显示序 (按文件去重): 下一帧 Run / Search 的批量先后
    for (int gi : gorder)
      ui.shown_files.push_back(s_rows[static_cast<size_t>(groups[static_cast<size_t>(gi)].kids.front())].file);
    const auto is_picked = [&](const std::string &key) { return std::find(ui.picked.begin(), ui.picked.end(), key) != ui.picked.end(); };
    // key 在显示序的位置 (片选的锚点): 本行显示着 → 它; 藏在折叠的父行里 → 父行; 没有 → −1
    const auto shown_at = [&](const std::string &key) {
      const auto row_at = [&](auto pred) {
        for (size_t oi = 0; oi < order.size(); ++oi)
          if (pred(order[oi], s_rows[static_cast<size_t>(order[oi].idx)]))
            return static_cast<int>(oi);
        return -1;
      };
      const auto kit = std::find_if(s_rows.begin(), s_rows.end(), [&](const FactorRow &x) { return x.key == key; });
      const int at = row_at([&](const Shown &, const FactorRow &x) { return x.key == key; });
      return at >= 0 || kit == s_rows.end() ? at : row_at([&](const Shown &s, const FactorRow &x) { return s.kind == RowKind::Parent && x.file == kit->file; });
    };
    // Stat 列的本页截面值域: 显示着的行在当前 Hold 下的值 (≠scope 的灰行不计)
    std::array<Spread, kNumStatCols> spread;
    for (const Shown &s : order) {
      const FactorRow &r = s_rows[static_cast<size_t>(s.idx)];
      const HS *h = hold_of(r, cur_hold);
      if (!h || !scope_matches(r, ctx))
        continue;
      for (int i = 0; i < kNumStatCols; ++i)
        if (const Metric &m = kMetrics[kStatColMetric[static_cast<size_t>(i)]]; has_value(*h, m))
          spread[static_cast<size_t>(i)].add(m.get(*h, r));
    }

    for (size_t oi = 0; oi < order.size(); ++oi) {
      const auto [idx, kind, n_kids] = order[oi];
      const FactorRow &r = s_rows[static_cast<size_t>(idx)];
      const HS *h = hold_of(r, cur_hold);
      const bool editing = kind != RowKind::Child && ui.edit_file == r.file;
      const bool viewing = ui.view_file == r.key;
      // 折叠的父行: 选中的权重藏在里面 → 父行也亮 (点它 = 换成选中代表权重)
      bool group_picked = is_picked(r.key);
      if (kind == RowKind::Parent && !group_picked)
        for (const FactorRow &k : s_rows)
          group_picked = group_picked || (k.file == r.file && is_picked(k.key));
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(col_of(Edit));
      ImGui::PushID(static_cast<int>(oi));
      // 整行可点 (先提交, AllowOverlap 让后面的勾选框盖在上面): 单击 = 只选本行 (锚点 → Inspect 页的对象, Hold 切到它搜出来的持有期; 手填权重无, 不动),
      // 再点唯一选中的行 → 取消; Ctrl = 本行进出 (进 = 成为锚点; 出的是锚点 → 锚点退到最后选的); Shift = 锚点到本行片选, 锚点不动 (同按 Ctrl = 并进已选)
      const ImVec2 cell_pos = ImGui::GetCursorPos();
      if (ImGui::Selectable("##row", group_picked, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap)) {
        const ImGuiIO &io = ImGui::GetIO();
        const int anchor = io.KeyShift && !ui.view_file.empty() ? shown_at(ui.view_file) : -1;
        if (anchor >= 0) {
          if (!io.KeyCtrl)
            ui.picked = {ui.view_file};
          const size_t lo = std::min(static_cast<size_t>(anchor), oi), hi = std::max(static_cast<size_t>(anchor), oi);
          for (size_t i = lo; i <= hi; ++i)
            if (const std::string &k = s_rows[static_cast<size_t>(order[i].idx)].key; !is_picked(k))
              ui.picked.push_back(k);
        } else if (io.KeyCtrl) {
          if (const auto it = std::find(ui.picked.begin(), ui.picked.end(), r.key); it == ui.picked.end()) {
            ui.picked.push_back(r.key);
            ui.view_file = r.key;
          } else {
            ui.picked.erase(it);
            if (viewing)
              ui.view_file = ui.picked.empty() ? std::string{} : ui.picked.back();
          }
        } else {
          const bool only = viewing && ui.picked.size() == 1;
          ui.view_file = only ? std::string{} : r.key;
          ui.picked.clear();
          if (!only) {
            ui.picked.push_back(r.key);
            for (size_t i = 0; i < static_cast<size_t>(ft.y.holds.n); ++i)
              if (ft.y.holds.k[i] == r.hold_src)
                ui.hold_idx = static_cast<int>(i);
          }
        }
      }
      if (kind != RowKind::Child) {
        // 勾选框 = 编辑模式 (同时只勾一个文件): 勾 → 模板载入构建器; 取消勾 → 回添加模式 (内容留作模板); 勾另一行 → 切换
        // 无 FramePadding → 方框 = 字高, 行高不变; 回到格起点画 (Selectable 已占满整格宽)
        ImGui::SetCursorPos(cell_pos);
        bool check = editing;
        ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0.0f, 0.0f));
        if (ImGui::Checkbox("##edit", &check)) {
          if (!check) {
            ui.edit_file.clear();
          } else {
            ui.edit_file = r.file;
            ui.build = BuildNode{};
            if (!r.tmpl.empty()) // 模板规范串来自 scan 的 parse (根非归一的 BROKEN 行也有, 载入后套个根即可); 其他 BROKEN 行留空
              from_expr(ft.reparse(r.tmpl), 0, ft.seg, ui.build);
            std::snprintf(ui.name_buf, sizeof(ui.name_buf), "%s", r.name_en.c_str());
            std::snprintf(ui.name_cn_buf, sizeof(ui.name_cn_buf), "%s", r.name_cn.c_str());
            std::snprintf(ui.note_buf, sizeof(ui.note_buf), "%s", r.note.c_str());
          }
          ui.add_msg.clear();
        }
        ImGui::PopStyleVar();
      }
      const bool stale = r.has_stat && !scope_matches(r, ctx); // 统计不是当前作用域 (池 / 评估年数) 算的 → 整行标灰
      if (stale)
        ImGui::PushStyleVar(ImGuiStyleVar_Alpha, ImGui::GetStyle().Alpha * 0.4f);
      for (int c = 1; c < kNumCols; ++c) { // 0 = edit 列 (上面画过)
        ImGui::TableSetColumnIndex(c);
        const ColRef &cr = kColLayout[static_cast<size_t>(c)];
        if (cr.fixed >= 0) {
          if (cr.fixed == NameEn && kind == RowKind::Parent) { // 展开 / 折叠箭头 (多权重文件)
            const bool open = std::find(ui.expanded.begin(), ui.expanded.end(), r.file) != ui.expanded.end();
            ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0.0f, 0.0f));
            if (ImGui::ArrowButton("##exp", open ? ImGuiDir_Down : ImGuiDir_Right)) {
              if (open)
                ui.expanded.erase(std::find(ui.expanded.begin(), ui.expanded.end(), r.file));
              else
                ui.expanded.push_back(r.file);
            }
            ImGui::PopStyleVar();
            ImGui::SameLine(0, 2);
          }
          if (cr.fixed == Type && kind != RowKind::Child && !r.tmpl.empty()) { // 收益口径按钮: 点 → 确认弹窗 (EndTable 后开)
            ImGui::BeginDisabled(busy || sbusy || queue_active);
            ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(2.0f, 0.0f));
            if (ImGui::SmallButton(factor::stat::ret_name(r.ret))) {
              ui.type_row = r;
              ui.popup = 4;
            }
            ImGui::PopStyleVar();
            ImGui::EndDisabled();
            continue;
          }
          fixed_cell(static_cast<Fixed>(cr.fixed), r, ctx, editing, kind, cur_hold);
        } else {
          const Metric &m = *col_metric(c);
          if (group_tip(m.group))
            ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, group_bg(m.group));
          const std::optional<ImVec4> col = spread_color(m, h, r, spread[static_cast<size_t>(kColLayout[static_cast<size_t>(c)].stat)]);
          metric_cell(h, m, r, col ? &*col : nullptr);
        }
      }
      if (stale)
        ImGui::PopStyleVar();
      ImGui::PopID();
    }
    ImGui::EndTable();
  }
  ImGui::PopStyleVar();

  // ==========================================================================
  // 弹窗: 1 Save 确认 / 2 删除确认 / 3 不能加. 成功 → 重扫
  // ==========================================================================
  if (ui.popup == 1)
    ImGui::OpenPopup("保存改动");
  else if (ui.popup == 2)
    ImGui::OpenPopup("删除因子");
  else if (ui.popup == 3)
    ImGui::OpenPopup("不能添加");
  else if (ui.popup == 4)
    ImGui::OpenPopup("切换收益口径");
  ui.popup = 0;

  if (ImGui::BeginPopupModal("切换收益口径", nullptr, ImGuiWindowFlags_AlwaysAutoResize)) {
    const FactorRow &r = ui.type_row;
    const factor::stat::Ret to = r.ret == factor::stat::Ret::Excess ? factor::stat::Ret::Abs : factor::stat::Ret::Excess;
    ImGui::Text("%s: %s → %s ?", r.file.c_str(), factor::stat::ret_name(r.ret), factor::stat::ret_name(to));
    ImGui::TextDisabled("清掉全部权重 / 搜索结局 / 统计, 按%s口径重新 Search (%s) + Run", factor::stat::ret_name(to),
                        all_holds.empty() ? ("本层无 " + search_range + " 档, 只换口径").c_str() : holds_desc.c_str());
    const bool can = !busy && !sbusy && !queue_active;
    ImGui::BeginDisabled(!can);
    if (ImGui::Button("切换", ImVec2(80, 0))) {
      SetFactorType(ctx.dir, r.file, to);
      if (all_holds.empty() || !ctx.axis_ready) {
        action = 2;
      } else {
        FactorRow row = r;
        row.ret = to;
        ui.search_queue.clear();
        queue_file(row);
        ui.search_n = static_cast<int>(ui.search_queue.size());
        action = 4;
      }
      ImGui::CloseCurrentPopup();
    }
    ImGui::EndDisabled();
    ImGui::SameLine();
    if (ImGui::Button("取消", ImVec2(80, 0)))
      ImGui::CloseCurrentPopup();
    ImGui::EndPopup();
  }

  if (ImGui::BeginPopupModal("保存改动", nullptr, ImGuiWindowFlags_AlwaysAutoResize)) {
    ImGui::Text("覆盖 %s/%s:", ctx.dir.dir().c_str(), ui.edit_file.c_str());
    ImGui::TextUnformatted(ui.popup_msg.c_str());
    if (ImGui::Button("保存", ImVec2(80, 0))) {
      std::string err;
      const std::string file = UpdateFactorFile(ctx.dir, ft, ui.edit_file, ui.name_buf, ui.name_cn_buf, canon, ui.note_buf, err);
      if (file.empty()) { // 查重已过仍失败 = 目录被外部改了, 重扫即可
        ui.add_msg = "失败: " + err;
      } else {
        ui.add_msg = "已保存 " + file;
        ui.edit_file = file; // 改名后继续编辑新文件
      }
      action = 2;
      ImGui::CloseCurrentPopup();
    }
    ImGui::SameLine();
    if (ImGui::Button("取消", ImVec2(80, 0)))
      ImGui::CloseCurrentPopup();
    ImGui::EndPopup();
  }

  if (ImGui::BeginPopupModal("删除因子", nullptr, ImGuiWindowFlags_AlwaysAutoResize)) {
    ImGui::Text("删除 %s/%s ?", ctx.dir.dir().c_str(), ui.edit_file.c_str());
    ImGui::TextDisabled("文件直接删, 不可恢复; 构建器内容保留 (可当模板再 Add)");
    if (ImGui::Button("删除", ImVec2(80, 0))) {
      DeleteFactorFile(ctx.dir, ui.edit_file);
      ui.add_msg = "已删 " + ui.edit_file;
      ui.edit_file.clear();
      action = 2;
      ImGui::CloseCurrentPopup();
    }
    ImGui::SameLine();
    if (ImGui::Button("取消", ImVec2(80, 0)))
      ImGui::CloseCurrentPopup();
    ImGui::EndPopup();
  }

  if (ImGui::BeginPopupModal("不能添加", nullptr, ImGuiWindowFlags_AlwaysAutoResize)) {
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "%s", ui.popup_msg.c_str());
    if (ImGui::Button("OK", ImVec2(80, 0)))
      ImGui::CloseCurrentPopup();
    ImGui::EndPopup();
  }
  return action;
}

} // namespace GUI::Alpha