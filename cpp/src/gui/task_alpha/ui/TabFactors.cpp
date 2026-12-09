// Tab Factors — 见头文件
#include "gui/task_alpha/ui/TabFactors.hpp"
#include "factor/Check.hpp"                 // default_d / set_k: 构建器选中算子时的参数默认值 (与 Operators 页同一张表)
#include "factor/GpuRun.hpp"                // available / device_name
#include "factor/Search/Config.hpp"         // kSearchHolds
#include "factor/Stat/Roll.hpp"             // score_of: 父行代表权重
#include "gui/Tasks.hpp"                    // StatusColor / TextProgress
#include "gui/engine/ui/PortfolioBoxes.hpp" // RenderPortfolioBoxes
#include "gui/util/Sparkline.hpp"           // ic~ / alpha~ / layer~ / buf~ 列迷你图

#include "gui/util/Tip.hpp"
#include "imgui.h"
#include "imgui_internal.h" // TableSetColumnWidthAutoAll
#include "implot.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <iterator>
#include <limits>
#include <mutex>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace GUI::Alpha {

namespace {

namespace fe = factor::expr;
using M = MetricId;

template <class T>
bool contains(const std::vector<T> &v, const T &x) { return std::find(v.begin(), v.end(), x) != v.end(); }

// ============================================================================
// 构建器 (从外到内): 每个槽一个下拉 (过滤框 + 算子段 + 特征段), 选了算子就在下面缩进画它的子槽 + 参数.
// 结构编辑局部化: 换算子 / 套一层 / 拆一层 都只动本节点, 子树原样保留 (中间插删一个算子不必重选下面的)
// ============================================================================

const char *kSlotNames[3] = {"x", "y", "z"};
const char *kNaryNames[factor::kLrN] = {"x1", "x2", "x3", "x4", "x5", "x6", "x7"};
// 第 a 元的槽名: 组 id / N 元 x1.. / 定元 x y z
const char *slot_name(const fe::OpInfo &o, size_t a) {
  return fe::in_of(o, static_cast<int>(a)) == factor::Dom::INT ? "组 id" : fe::nary(o) ? kNaryNames[a]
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
  const fe::OpInfo &o = fe::kOps[op];
  args.resize(fe::nary(o) ? std::clamp(args.size(), size_t{2}, size_t{factor::kLrN}) : static_cast<size_t>(o.arity));
  n = BuildNode{.op = op, .args = std::move(args)};
  n.p.d = factor::check::default_d(o.name);
  factor::check::set_k(o.name, n.p, seg);
  if (fe::declares(o.params, "h")) {
    n.p.h = kHoldT1;
    n.free = fe::kFreeH;
  }
  if (fe::declares(o.params, "w")) {
    std::fill(n.p.w, n.p.w + factor::kLrN, 1.f);
    n.free = fe::kFreeW;
  }
}

// 外面套一层: 本节点整体成为新算子的第一元 (新算子有元, 列表已过滤)
void wrap_op(BuildNode &n, int op, int seg) {
  assert(fe::kOps[op].arity != 0);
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

void set_feat(BuildNode &n, const std::string &code) { n = BuildNode{.feat = code}; }

// 树 → 表达式源串 (与规范串同格式, 参数段同一份 params_text); 有未选槽 → complete = false (源串里留 "?")
void to_source(const BuildNode &n, std::string &s, bool &complete) {
  if (n.op < 0) {
    complete = complete && !n.feat.empty();
    s += n.feat.empty() ? "?" : n.feat;
    return;
  }
  const fe::OpInfo &o = fe::kOps[n.op];
  s += o.name;
  s += '(';
  bool first = true;
  for (const BuildNode &a : n.args) {
    fe::detail::sep(s, first);
    to_source(a, s, complete);
  }
  fe::params_text(o, n.p, n.free, n.tag, static_cast<int>(n.args.size()), s, first);
  s += ')';
}

// Expr 树 → 构建器 (表格行勾选载入模板); 自由参数处的占位值换成默认表值 (取消自由时有个像样的起点)
void from_expr(const fe::Expr &e, int i, int seg, BuildNode &n) {
  const fe::Node &x = e.nodes[static_cast<size_t>(i)];
  if (x.op < 0) {
    set_feat(n, x.feat);
    return;
  }
  set_op(n, x.op, seg); // 参数 = 默认表
  if (!(x.free & fe::kFreeD))
    n.p.d = x.p.d;
  if (!(x.free & fe::kFreeK))
    n.p.k = x.p.k;
  if (!(x.free & fe::kFreeK2))
    n.p.k2 = x.p.k2;
  if (!(x.free & fe::kFreeH))
    n.p.h = x.p.h;
  if (!(x.free & fe::kFreeW))
    std::copy(x.p.w, x.p.w + x.n_args, n.p.w);
  n.free = x.free;
  std::copy(std::begin(x.tag), std::end(x.tag), n.tag);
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
  for (int i = 0; i < fe::kOpCount; ++i) {
    const fe::OpInfo &o = fe::kOps[i];
    if ((wrap && o.arity == 0) || fe::layer_ok(o, ft.seg) || (factor::dom_strict(need) && !factor::dom_sub(o.out, need)) || (!contains_ci(o.name, f) && !contains_ci(o.c_name, f)))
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
  const char *preview = n.op >= 0 ? fe::kOps[n.op].name : (n.feat.empty() ? "<选择>" : n.feat.c_str());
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
    const fe::OpInfo &o = fe::kOps[n.op];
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
        if (ImGui::Selectable((std::string(slot_name(o, a)) + ": " + src).c_str())) {
          unwrap_op(n, a);
          break; // n 已变, 不再迭代旧 args
        }
      }
      ImGui::EndPopup();
    }
  }
  if (n.op >= 0) {
    const fe::OpInfo &o = fe::kOps[n.op];
    // 每个声明的参数同一形: [☐ 搜] [输入 (自由时禁用)]; 勾上 = 自由参数 (源串打裸键名, 由 Search 搜). 序 d → k → k2 → h → w (同规范串)
    const auto param = [&](const char *key, float width, const char *hint, auto &&input) {
      if (!fe::declares(o.params, key))
        return;
      const uint8_t bit = fe::free_bit(key);
      ImGui::PushID(key);
      ImGui::SameLine();
      bool f = (n.free & bit) != 0;
      ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0.0f, ImGui::GetStyle().FramePadding.y));
      if (ImGui::Checkbox("##free", &f))
        n.free = static_cast<uint8_t>(f ? (n.free | bit) : (n.free & ~bit));
      ImGui::PopStyleVar();
      if (ImGui::IsItemHovered())
        tip("%s", hint);
      ImGui::SameLine(0, 2);
      ImGui::SetNextItemWidth(width);
      ImGui::BeginDisabled(f);
      input();
      ImGui::EndDisabled();
      ImGui::PopID();
    };
    constexpr const char *kFreeHint = "勾上 = 自由参数, 由 Search 搜";
    param("d", 70, kFreeHint, [&] {
      ImGui::InputInt("d", &n.p.d, 0);
      if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
        tip("窗长 / 滞后 (本层行), 1..%d", factor::kMaxD);
    });
    param("k", 70, kFreeHint, [&] { ImGui::InputFloat("k", &n.p.k, 0.f, 0.f, "%g"); });
    param("k2", 70, kFreeHint, [&] { ImGui::InputFloat("k2", &n.p.k2, 0.f, 0.f, "%g"); });
    param("h", 90, "勾上 = h 随所搜持有期", [&] {
      if (ImGui::BeginCombo("h", hold_name(n.p.h).c_str())) {
        for (int li = 0; li < ft.y.holds.n; ++li)
          if (const HoldId lh = ft.y.holds.k[li]; ImGui::Selectable(hold_name(lh).c_str(), lh == n.p.h))
            n.p.h = lh;
        ImGui::EndCombo();
      }
      if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
        tip("回归目标: 该持有期做多收益的截面秩");
    });
    param("w", 50, "勾上 = 各元的权都由 Search 搜", [&] {
      for (size_t a = 0; a < n.args.size(); ++a) {
        ImGui::PushID(static_cast<int>(a));
        if (a) {
          ImGui::SameLine(0, 4);
          ImGui::SetNextItemWidth(50);
        }
        ImGui::InputFloat("##w", &n.p.w[a], 0.f, 0.f, "%g");
        if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
          tip("%s 的权", kNaryNames[a]);
        ImGui::PopID();
      }
      ImGui::SameLine(0, 2);
      ImGui::TextUnformatted("w");
    });
    if (fe::nary(o)) {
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
      render_node(n.args[a], ft, filter, filter_cap, slot_name(o, a), fe::in_of(o, static_cast<int>(a)));
    ImGui::Unindent(24.0f);
  }
  ImGui::PopID();
}

// ============================================================================
// 表: 列模型 = 一张 kCols (显示序 = Col 枚举序), Stat 列指向指标表 kMetrics 的一项 (定义 / 格式 / 着色同一份)
// ============================================================================

// 该行选定持有期的汇总; 没有 → nullptr
const HS *hold_of(const FactorRow &r, HoldId hold) { return r.has_stat ? r.find_hold(hold) : nullptr; }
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

struct ColInfo {
  Col id;           // 须 = 下标 (下方 static_assert)
  const char *name; // 列头
  const char *tip;  // 列提示 (只写用户要知道的); Stat 列 nullptr = 由指标拼
  bool sortable;
  MetricId metric = MetricId::kCount; // Stat 列的指标; kCount = 固定列
  constexpr bool stat() const { return metric != MetricId::kCount; }
};
// 列提示的细节:
//   name_en = 文件名主干 <因子目录>/<name_en>.json; name_cn 缺 / 不合 → BROKEN; 两列悬停 = 表达式卡片 (父行 / 未搜索行 = 模板, 子行 / 单权重行 = 具体串,
//     模板解析不过 = 文件原串 (红)) + note
//   *h: 父行 = 其代表权重的; 文件级行 = -; 与当前 Hold 同 → 绿, 否则红
//   frame: 标签取超额 (减截面均值); 只做多, 一组满仓 cap 只, 不足按只数/cap 建仓, 超出均分, 空组记 0; CS 根 = CsRank / CsNormRank / CsZ, TS 根 = TsRankRoll 5 日 (组可空 → long / flat)
//   period: 结束 = 所用库最近落盘日; 用了 lob.* 的只有 Lob 库建库以来的几个月
//   status BROKEN 原因: 文件 / type / name_cn / 表达式不合, 根非归一, 权重不是模板的实例, 组 id 不合; 文件不动, 手动处理
//   time = 子树全部算子节点之和 (共享节点算给每个用它的因子); CPU 全核 wall / GPU 纯 kernel
//   cover% = 覆盖组四项 (kMetrics 同序) 取整, 各自按 grade 着色; 每项右对齐到 3 位数字宽 (比例字体下逐行对齐)
//   layer~ = HoldStat::grp (组每期超额均值, 已定向), 按本行 max|·| 缩放 (看形状, 行间不比幅度); 排序键 = mono
//   buf~ = 调仓缓冲 (EvalStat::buf): 持仓率 (秩前 M) × 缓冲率各本的满仓年化净多头 (Config 口径段与费率), 按值上色 (±10% 饱和); 排序键 = 有效本的最优净多头
//   ic~ / alpha~: KLL PDF 峰值归一; ic~ x 域 ±max|rIC| 0 居中; alpha~ 池内有效格截尾 ≈ [P0.4, P99.6], 与持有期无关; Run 时算, 落文件 stat
//   slots: 内存 / 显存 = slots × T·A × 5B
constexpr ColInfo kCols[kColN] = {
    {Edit, "edit", "勾选 = 载入上方构建器编辑 (同时只勾一个)", false},
    {Type, "type",
     "收益口径 (人定)\n"
     "• 超额: 组收益减截面均值, 评选股 (默认)\n"
     "• 绝对: 不减, 评能否赚绝对收益 (择时; CS 因子两口径近乎相同, 差别在 TS)\n"
     "• 点按钮切换: 确认后清空该因子在各池的权重 / 搜索 / 统计, 本池按新口径重新 Search (本池搜索目标) + Run",
     true},
    {NameEn, "name_en", "英文名 (= 文件名); 悬停看表达式 (多权重因子的父行是模板) + 备注", true},
    {NameCn, "name_cn", "中文名; 悬停看表达式 (多权重因子的父行是模板) + 备注", true},
    {HoldSrc, "*h", "该权重是在哪个持有期下搜出来的 (绿 = 与当前 Hold 同, 红 = 不同)", true},
    {Frame, "frame",
     "口径\n"
     "• CS: 每期截面排序分 20 组, 多空对冲\n"
     "• TS: 按自身时序分位分 20 组",
     true},
    {Period, "period", "评估期长度 (= 所用特征库落盘日交集的最近 N 年, N 见页顶 Period)", true},
    {Status, "status",
     "• BROKEN: 因子基有错, 悬停看原因\n"
     "• 缺库: 本池没有该基所用的特征库 (如 lob 叶而池无 Lob 库), 不评不搜\n"
     "• 未搜索: 模板含自由参数, 本池还没有权重, 先 Search\n"
     "• 无权重: Search 过, 没有一个参数点算得出滚动窗\n"
     "• ok: 有 stat\n"
     "• ≠scope: stat 是别的池 / 别的评估年数算的 (整行标灰, 需重跑)\n"
     "• no stat: 还没评估\n"
     "• dup: 与另一行同持有期同表达式\n"
     "• 未搜 <持有期>: 本池搜索目标里该基还没搜过的持有期",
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
    {Mono, "mono", nullptr, true, M::Mono},
    {LsAnn, "LS%", nullptr, true, M::LsAnn},
    {LsSr, "SR", nullptr, true, M::LsSr},
    {Ric, "rIC", nullptr, true, M::RicMean},
    {RicIr, "rICIR", nullptr, true, M::RicIr},
    {RicPos, "rIC>0", nullptr, true, M::RicPos},
    {Rac, "rAC", nullptr, true, M::RacMean},
    {Turn, "turn", nullptr, true, M::Turn},
    {Layers, "layer~", "终期分层: G1 → G20 各组每期超额均值 (当前 Hold; 红 > 0, 绿 < 0; 按本行最大幅度缩放); 悬停放大\n• 排序 = mono", true},
    {Buffer, "buf~",
     "调仓缓冲热力图 (当前 Hold; 锚点型 close / T+1O 不交接, 各列同一份; 版式同 Inspect): 横 = 缓冲率 N (左 0 → 右 1), 纵 = 持仓率 (持秩前 1 / 2 / 5 / 10 / 20%, 自上而下)\n"
     "• 色 = 净多头 (扣 Config 费率与成本口径段) 的值: 年化 ≥ +10% 全红, ≤ −10% 全绿, 0 灰; 日均持仓不足 3 只暗灰; 涨跌停都不交易\n"
     "• 悬停放大 (带数值, 框 = 最优本); 排序 = 最优本的净多头",
     true},
    {IcPdf, "ic~", "rIC 分布 (当前 Hold; 红 > 0, 绿 < 0); 悬停放大", false},
    {AlphaPdf, "alpha~", "因子值分布 (归一前; 红 > 0, 绿 < 0); 悬停放大", false},
    {Ops, "ops", "算子节点数", true},
    {Feats, "feats", "用到的特征数", true},
    {Slots, "slots", "峰值同时存活的中间量个数 (决定内存 / 显存)", true},
};
constexpr bool cols_ok() {
  for (int c = 0; c < kColN; ++c)
    if (kCols[c].id != c || (kCols[c].tip == nullptr) != kCols[c].stat())
      return false;
  return true;
}
static_assert(cols_ok(), "kCols 顺序须与 Col 枚举一致; 固定列有提示, Stat 列由指标拼");
constexpr ImVec4 kEditColor(1.0f, 0.75f, 0.3f, 1.0f);                                                 // 编辑中的行 / 标题
constexpr const char *kPopupTitles[] = {nullptr, "保存改动", "删除因子", "不能添加", "切换收益口径"}; // [Popup]

// 列提示 (只拼一次): Stat 列 = 指标说明 + 范围 / 最优; 显示的是选定持有期的值, 样本 < 3 为空; 字色 = 本页截面渐变 (最差红 → 最好绿)
const std::string &col_tip(Col c) {
  static const std::array<std::string, kColN> tips = [] {
    std::array<std::string, kColN> a;
    for (int i = 0; i < kColN; ++i) {
      if (!kCols[i].stat()) {
        a[static_cast<size_t>(i)] = kCols[i].tip;
        continue;
      }
      const Metric &m = metric(kCols[i].metric);
      assert(m.grade.kind == Grade::Line && "Stat 列须是 Line (截面渐变取它的好坏方向)");
      a[static_cast<size_t>(i)] = std::string(m.desc) + "\n• 范围 " + m.range + ", 最优 " + m.best + "\n• 字色 = 本页截面: 最差红 → 最好绿\n• cover% 后的 … 按钮看全部持有期";
    }
    return a;
  }();
  return tips[static_cast<size_t>(c)];
}

// 排序键: 文本列 (name_en / name_cn) 按串, 其余按数值 (无值 → -1 / kNone, 升序排最前)
constexpr double kNone = -1e300;
bool col_is_text(Col c) { return c == NameEn || c == NameCn; }
const std::string &col_text(Col c, const FactorRow &r) { return c == NameEn ? r.name_en : r.name_cn; }
double col_key(Col c, const FactorRow &r, HoldId hold, const FactorsUIContext &ctx) {
  const HS *h = hold_of(r, hold);
  if (kCols[c].stat())
    return h ? metric(kCols[c].metric).get(*h, r) : kNone;
  switch (c) {
  case Type:
    return static_cast<double>(r.ret);
  case HoldSrc:
    return r.hold_src;
  case Frame:
    return r.error.empty() ? static_cast<double>(r.frame) : -1.0;
  case Period:
    return r.has_stat ? static_cast<double>(r.scope.days) : -1.0;
  case Time:
    return r.has_stat ? r.eval_ms : -1.0;
  case Layers:
    return h ? metric(M::Mono).get(*h, r) : kNone;
  case Buffer: {
    BufGrid g;
    if (!h || !buf_grid(r, *h, ctx.fee, ctx.amt, g))
      return kNone;
    const BufAt b = buf_best(g);
    return b.r >= 0 ? g.at(b).net : kNone;
  }
  case Ops:
    return r.n_ops;
  case Feats:
    return r.n_feats;
  case Slots:
    return r.n_slots;
  default:
    assert(false && "不可排序的列");
    return 0.0;
  }
}

// 过滤字段: Stat 列 / Search 目标 med / cover% 四项 = 指标值 (与表里显示同单位); buf~ = 最优本净多头 (%/年); 规模 ops / feats / slots
struct FilterField {
  const char *name;
  MetricId m;    // ≠ kCount: 该指标的值
  Col c = kColN; // 否则: 该列
};
constexpr FilterField kFilterFields[] = {
    {"mono", M::Mono},
    {"med", M::Med},
    {"LS%", M::LsAnn},
    {"SR", M::LsSr},
    {"rIC", M::RicMean},
    {"rICIR", M::RicIr},
    {"rIC>0", M::RicPos},
    {"rAC", M::RacMean},
    {"turn", M::Turn},
    {"val%", M::Val},
    {"rank%", M::Rank},
    {"trig%", M::Trig},
    {"util%", M::Util},
    {"buf~", M::kCount, Buffer},
    {"ops", M::kCount, Ops},
    {"feats", M::kCount, Feats},
    {"slots", M::kCount, Slots},
};
const FilterField *filter_field(std::string_view name) {
  const auto it = std::find_if(std::begin(kFilterFields), std::end(kFilterFields), [&](const FilterField &f) { return name == f.name; });
  return it == std::end(kFilterFields) ? nullptr : it;
}
const char *filter_desc(const FilterField &f) {
  return f.m != M::kCount ? metric(f.m).desc : f.c == Buffer ? "调仓缓冲: 有效本里最优的满仓年化净多头 (%/年)"
                                                             : kCols[f.c].tip;
}
// 该行在持有期 hold 下的字段值; 无值 → nullopt
std::optional<double> filter_value(const FilterField &f, const FactorRow &r, HoldId hold, const FactorsUIContext &ctx) {
  if (f.m != M::kCount) {
    const HS *h = hold_of(r, hold);
    return h && has_value(*h, metric(f.m)) ? std::optional<double>(metric(f.m).get(*h, r)) : std::nullopt;
  }
  if (f.c == Buffer) {
    const double k = col_key(Buffer, r, hold, ctx);
    return k > kNone ? std::optional<double>(100.0 * k) : std::nullopt;
  }
  return r.error.empty() && !r.expr.empty() ? std::optional<double>(col_key(f.c, r, hold, ctx)) : std::nullopt;
}
// 全部条件都过 (无条件 = 过; 无值 = 不过)
bool filter_pass(const std::vector<FactorFilter> &fs, const FactorRow &r, HoldId hold, const FactorsUIContext &ctx) {
  for (const FactorFilter &x : fs) {
    const FilterField *f = filter_field(x.field);
    assert(f && "过滤字段须认得 (载入时已校验)");
    const std::optional<double> v = filter_value(*f, r, hold, ctx);
    if (!v || (x.ge ? *v < x.v : *v > x.v))
      return false;
  }
  return true;
}

// 显示序 (SyncFactors / 表头点排序当帧同用): 按文件分组 (rows 同文件连续), 代表行 = 当前 Hold 下 score (中位窗目标, 同 Search) 最高的有效权重
// (无分 → 首个有效 → 首行); 有权重的文件可展开 (文件级行 hold_src −1 不可). 组按代表行排, 展开组的子行紧随按同一键排.
// 过滤 (ui.filters): 只有过的行进组 (代表行在过的里挑, 子行只列过的), 一行不过的文件不显示
void build_order(FactorView &v, const FactorsUIState &ui, const FactorsUIContext &ctx) {
  const std::vector<FactorRow> &rows = v.rows;
  const HoldId hold = v.hold(*ctx.ft);
  struct FileRows {
    int b, e, rep; // rows [b, e) / 代表行 (−1 = 一行不过)
  };
  std::vector<uint8_t> pass(rows.size());
  for (size_t i = 0; i < rows.size(); ++i)
    pass[i] = filter_pass(ui.filters, rows[i], hold, ctx);
  std::vector<FileRows> files;
  for (int i = 0; i < static_cast<int>(rows.size()); ++i) {
    if (files.empty() || rows[static_cast<size_t>(files.back().b)].file != rows[static_cast<size_t>(i)].file)
      files.push_back({i, i, -1});
    files.back().e = i + 1;
  }
  for (FileRows &f : files) {
    int first = -1, first_ok = -1;
    double best = 0.0;
    for (int i = f.b; i < f.e; ++i) {
      const FactorRow &r = rows[static_cast<size_t>(i)];
      if (!pass[static_cast<size_t>(i)])
        continue;
      if (first < 0)
        first = i;
      if (!inspectable(r))
        continue;
      if (first_ok < 0)
        first_ok = i;
      if (const factor::stat::Roll *rl = RowRoll(r, hold))
        if (const double s = factor::stat::score_of(*rl); std::isfinite(s) && (f.rep < 0 || s > best))
          f.rep = i, best = s;
    }
    if (f.rep < 0)
      f.rep = first_ok >= 0 ? first_ok : first;
  }
  std::erase_if(files, [](const FileRows &f) { return f.rep < 0; });
  const bool sorted = ui.sort_col >= 0;
  const Col sc = static_cast<Col>(std::max(ui.sort_col, 0));
  const bool by_text = col_is_text(sc);
  std::vector<double> key(sorted && !by_text ? rows.size() : 0); // 数值键每行算一次 (buf~ 要建一张 BufGrid)
  for (size_t i = 0; i < key.size(); ++i)
    key[i] = col_key(sc, rows[i], hold, ctx);
  const auto less = [&](int a, int b) {
    const size_t ia = static_cast<size_t>(a), ib = static_cast<size_t>(b);
    const int cmp = by_text ? col_text(sc, rows[ia]).compare(col_text(sc, rows[ib])) : (key[ia] > key[ib]) - (key[ia] < key[ib]);
    return ui.sort_asc ? cmp < 0 : cmp > 0;
  };
  std::vector<int> fo(files.size());
  std::iota(fo.begin(), fo.end(), 0);
  if (sorted)
    std::stable_sort(fo.begin(), fo.end(), [&](int a, int b) { return less(files[static_cast<size_t>(a)].rep, files[static_cast<size_t>(b)].rep); });
  v.order.clear();
  for (const int fi : fo) {
    const FileRows &f = files[static_cast<size_t>(fi)];
    const FactorRow &head = rows[static_cast<size_t>(f.b)];
    const bool expandable = head.hold_src >= 0;
    v.order.push_back({f.rep, expandable ? RowKind::Parent : RowKind::Flat});
    if (!expandable || !contains(ui.expanded, head.file))
      continue;
    std::vector<int> kids;
    for (int i = f.b; i < f.e; ++i)
      if (pass[static_cast<size_t>(i)])
        kids.push_back(i);
    if (sorted)
      std::stable_sort(kids.begin(), kids.end(), less);
    for (const int k : kids)
      v.order.push_back({k, RowKind::Child});
  }
}

// 本页截面渐变 (Stat 列): [lo, hi] = 本页各行的值域, 好坏方向取 grade (Line); 值域退化 → 不着色
struct Spread {
  double lo = std::numeric_limits<double>::infinity(), hi = -std::numeric_limits<double>::infinity();
  void add(double v) { lo = std::min(lo, v), hi = std::max(hi, v); }
  std::optional<ImVec4> color(const Metric &m, const HS *h, const EvalStat &e) const {
    if (!h || !has_value(*h, m) || !(lo < hi))
      return std::nullopt;
    const double t = (m.get(*h, e) - lo) / (hi - lo);
    return bad_good(static_cast<float>(m.grade.b > m.grade.a ? t : 1.0 - t));
  }
};

// 持有期对比卡片: 精简头部 + 转置表 (行 = kMetrics 按组, 列 = 持有期), 有区间的指标按固定区间着色
void stat_card(const FactorRow &r, const FactorsUIContext &ctx) {
  ImGui::TextDisabled("%s%s | %s %s %s..%s | 满仓 %.1f | %.3f ms", factor::stat::frame_name(r.frame),
                      !scope_matches(r, ctx) ? " (作用域≠当前, 需重跑)" : "", r.scope.pool.c_str(),
                      years_text(r.scope.years).c_str(), misc::dash(r.scope.start_date).c_str(), misc::dash(r.scope.end_date).c_str(), r.n_hold ? static_cast<double>(r.hold[0].cap) : 0.0,
                      r.eval_ms);
  if (!ImGui::BeginTable("HoldStatTip", 2 + r.n_hold, ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerV | ImGuiTableFlags_RowBg))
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
    if (!group_info(m.group).card)
      continue;
    if (m.group != cur) { // 组标题行
      cur = m.group;
      ImGui::TableNextRow();
      ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, group_bg(cur));
      ImGui::TableNextColumn();
      ImGui::TextDisabled("%s", group_info(cur).name);
      ImGui::TableNextColumn();
      ImGui::TextDisabled("%s", group_info(cur).desc);
    }
    ImGui::TableNextRow();
    ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, group_bg(cur));
    ImGui::TableNextColumn();
    ImGui::Text("  %s", m.name);
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(m.desc);
    for (int k = 0; k < r.n_hold; ++k) {
      ImGui::TableNextColumn();
      metric_cell(&r.hold[k], m, r, grade_color(m, &r.hold[k], r));
    }
  }
  ImGui::EndTable();
}

// 迷你图一格的可见判定: 不可见 → 占位 Dummy, 返回 false
bool spark_visible(const ImVec2 &size) {
  if (ImGui::IsRectVisible(size))
    return true;
  ImGui::Dummy(size);
  return false;
}
ImVec2 spark_size() { return ImVec2(kSparkWidth, ImGui::GetTextLineHeight()); }

// 分布小图一格 (ic~ / alpha~ 列): 点列两端补到含 0 (全表同口径; center = 补到 ±max|x|, 0 居中), 以 0 为界红绿; 悬停 ImPlot 放大 (同 Features Dist 列)
void mini_pdf_cell(const MiniPdf *p, const char *id, const char *title, bool center) {
  if (!p || !p->has()) {
    ImGui::TextDisabled("-");
    return;
  }
  const ImVec2 size = spark_size();
  if (!spark_visible(size))
    return;
  static std::vector<float> xs, ys; // GUI 单线程, 帧内复用
  xs.clear();
  ys.clear();
  const float m = std::max(-p->lo, p->hi);
  const float lo = center ? -m : std::min(p->lo, 0.f);
  const float hi = center ? m : std::max(p->hi, 0.f);
  if (p->lo > lo)
    xs.push_back(lo), ys.push_back(0.f);
  for (int i = 0; i < kMiniPdfPts; ++i)
    xs.push_back(p->lo + (p->hi - p->lo) * static_cast<float>(i) / (kMiniPdfPts - 1)), ys.push_back(p->y[i]);
  if (p->hi < hi)
    xs.push_back(hi), ys.push_back(0.f);
  const int n = static_cast<int>(xs.size());
  if (!sparkline(id, xs.data(), ys.data(), n, size, kSparkPosColor, &kSparkNegColor))
    return;
  ImGui::BeginTooltip();
  ImGui::TextUnformatted(title);
  if (ImPlot::BeginPlot("##mini_pdf", ImVec2(360, 200), ImPlotFlags_NoLegend)) {
    ImPlot::SetupAxes(nullptr, "pdf / 峰", 0, ImPlotAxisFlags_AutoFit);
    ImPlot::SetupAxisLimits(ImAxis_X1, xs.front(), xs.back(), ImPlotCond_Always);
    const int k = static_cast<int>(std::lower_bound(xs.begin(), xs.end(), 0.f) - xs.begin());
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
void cover_cell(const HS *h, const FactorRow &r) {
  if (!h) {
    ImGui::TextDisabled("-");
    return;
  }
  const float slot = ImGui::CalcTextSize("000").x;
  ImGui::TextUnformatted("{");
  for (const MetricId id : {M::Val, M::Rank, M::Trig, M::Util}) {
    const Metric &m = metric(id);
    ImGui::SameLine(0, 0);
    if (id != M::Val) {
      ImGui::TextUnformatted(",");
      ImGui::SameLine(0, 0);
    }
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
  if (!h || !has_value(*h, metric(M::Mono))) {
    ImGui::TextDisabled("-");
    return;
  }
  const ImVec2 size = spark_size();
  if (!spark_visible(size) || !sparkbars("##layers", h->grp, factor::stat::kGroups, size, kSparkPosColor, kSparkNegColor))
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

// buf~ 一格: 选定持有期的迷你热力图 (版式同 Inspect: 横 = 缓冲率, 纵 = 持仓率; 净多头按值上色, ±10% 饱和); 悬停放大 (带数值) + 最优格
void buf_cell(const FactorRow &r, const HS *h, HoldId hold, const FactorsUIContext &ctx) {
  BufGrid g;
  if (!h || !buf_grid(r, *h, ctx.fee, ctx.amt, g)) {
    ImGui::TextDisabled("-");
    return;
  }
  const ImVec2 size = spark_size();
  if (!spark_visible(size))
    return;
  buf_heat("##buf", g, BufMetric::Net, size, false, kBufColorSpan);
  if (!ImGui::IsItemHovered())
    return;
  ImGui::BeginTooltip();
  ImGui::Text("调仓缓冲 (%s, 净多头 %%/年; 成本 %s)", hold_name(hold).c_str(), amt_name(g.amt).c_str());
  if (const BufAt b = buf_best(g); b.r >= 0)
    ImGui::Text("最优: %s  N=%g  →  %+.1f%%/年 (年换手 %.0f, 日均 %.1f 只)", buf_row_name(b.r).c_str(), factor::stat::buf_n(b.n), 100.0 * g.at(b).net, g.at(b).turn, g.at(b).hold);
  else
    ImGui::TextDisabled("无日均持仓 ≥ %.0f 只的本", kBufMinHold);
  buf_heat("##buf_big", g, BufMetric::Net, ImVec2(ImGui::GetFontSize() * 20, ImGui::GetFontSize() * 14), true, kBufColorSpan);
  ImGui::EndTooltip();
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

// 本池搜索目标里该基还没搜过的持有期 (空 = 都搜过 / 不可搜): status 列后缀 "未搜 t5 t20"
void unsearched_tag(const FactorRow &r, const FactorsUIContext &ctx) {
  const Holds miss = Unsearched(r, ctx.goal);
  if (miss.n == 0)
    return;
  std::string s = "未搜";
  for (int i = 0; i < miss.n; ++i)
    s += " " + hold_name(miss.k[i]);
  ImGui::SameLine();
  ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "%s", s.c_str());
  if (ImGui::IsItemHovered())
    tip("本池搜索目标 (Hold 旁的 目标 勾选) 里这些持有期还没 Search 过; Search 未搜 补齐");
}

// status 列: BROKEN / 缺库 / 未搜索 / 无权重 / no stat / ok / ≠scope (+ dup) (+ 未搜 <目标里没搜过的持有期>)
void status_cell(const FactorRow &r, const FactorsUIContext &ctx) {
  const auto say = [](TaskStatus::Kind k, const char *s) { ImGui::TextColored(StatusColor(k), "%s", s); };
  if (!r.error.empty()) {
    say(TaskStatus::Kind::Error, "BROKEN");
    if (ImGui::IsItemHovered())
      tip("%s", r.error.c_str());
    return;
  }
  if (!r.lack.empty()) {
    say(TaskStatus::Kind::Muted, "缺库");
    if (ImGui::IsItemHovered())
      tip("本池%s: 用不了这个因子基 (不评不搜)", r.lack.c_str());
    return;
  }
  if (r.hold_src < 0) { // 无可评权重: 没搜过 / 搜过无权重
    say(TaskStatus::Kind::Muted, r.searched.empty() ? "未搜索" : "无权重");
    return unsearched_tag(r, ctx);
  }
  if (!r.has_stat) {
    say(TaskStatus::Kind::Muted, "no stat");
  } else if (scope_matches(r, ctx)) {
    say(TaskStatus::Kind::Ready, "ok");
  } else {
    say(TaskStatus::Kind::Warn, "≠scope");
    if (ImGui::IsItemHovered())
      tip("统计算在 %s / %s 上, 当前是 %s / %s: 整行标灰, 重跑才换成当前作用域的", r.scope.pool.c_str(), years_text(r.scope.years).c_str(),
          ctx.pool.c_str(), years_text(ctx.years).c_str());
  }
  if (!r.dup_of.empty()) {
    ImGui::SameLine();
    say(TaskStatus::Kind::Warn, "dup");
    if (ImGui::IsItemHovered())
      tip("与 %s 重复", r.dup_of.c_str());
  }
  unsearched_tag(r, ctx);
}

// 名字格的悬停: 表达式卡片 (父 / 文件级行 = 模板, 自由参数裸键名; 子 / 平铺权重 = 具体串, 反向前导 '-') + 备注.
// 只有规范串进卡片 (模板解析过 / 权重无错); 解析不过的原串标红
void expr_tip(const FactorRow &r, RowKind kind) {
  const bool weight = kind != RowKind::Parent && !r.expr.empty();
  const std::string &raw = weight ? r.expr : r.expr_raw;
  const auto wrapped = [](const ImVec4 &c, const std::string &s) {
    ImGui::PushTextWrapPos(ImGui::GetCursorPosX() + ImGui::GetFontSize() * kTipWrapEm);
    ImGui::TextColored(c, "%s", s.c_str());
    ImGui::PopTextWrapPos();
  };
  ImGui::BeginTooltip();
  if (weight)
    ImGui::TextDisabled("权重 (搜自 h %s)", hold_name(static_cast<HoldId>(r.hold_src)).c_str());
  else
    ImGui::TextDisabled("模板");
  if (weight ? r.error.empty() : !r.tmpl.empty())
    expr_card(weight ? r.expr : r.tmpl, false);
  else if (!raw.empty())
    wrapped(StatusColor(TaskStatus::Kind::Error), raw);
  else
    ImGui::TextDisabled("-");
  if (!r.note.empty()) {
    ImGui::Separator();
    wrapped(ImGui::GetStyleColorVec4(ImGuiCol_Text), r.note);
  }
  ImGui::EndTooltip();
}

// 固定列一格 (edit 列是勾选框 / type 列可切时是按钮 / 父行 name_en 前的展开箭头, 都在表循环里画); hold = 选定持有期 (cover% / layer~ / buf~ / ic~ 列)
void fixed_cell(Col c, const FactorRow &r, const FactorsUIContext &ctx, bool editing, RowKind kind, HoldId hold) {
  const bool ok = r.error.empty();
  const auto num = [](bool has, const char *fmt, auto v) {
    if (has)
      ImGui::Text(fmt, v);
    else
      ImGui::TextDisabled("-");
  };
  const auto named = [&](const std::string &s) { // 名字一格 (编辑中高亮) + 悬停表达式卡片
    if (s.empty())
      ImGui::TextDisabled("-");
    else if (editing)
      ImGui::TextColored(kEditColor, "%s", s.c_str());
    else
      ImGui::TextUnformatted(s.c_str());
    if (ImGui::IsItemHovered())
      expr_tip(r, kind);
  };
  const HS *h = hold_of(r, hold);
  switch (c) {
  case Type: // 子行 / 文件解析前就坏了的行只显示
    return r.tmpl.empty() ? ImGui::TextDisabled("-") : ImGui::TextDisabled("%s", factor::stat::ret_name(r.ret));
  case NameEn: // 子行: 权重的档
    if (kind != RowKind::Child)
      return named(r.name_en);
    ImGui::TextDisabled("  #%s", hold_name(static_cast<HoldId>(r.hold_src)).c_str());
    if (ImGui::IsItemHovered())
      expr_tip(r, kind);
    return;
  case NameCn:
    return kind == RowKind::Child ? ImGui::TextDisabled("") : named(r.name_cn);
  case HoldSrc:
    if (r.hold_src < 0)
      return ImGui::TextDisabled("-");
    return ImGui::TextColored(StatusColor(r.hold_src == hold ? TaskStatus::Kind::Ready : TaskStatus::Kind::Error), "%s", hold_name(static_cast<HoldId>(r.hold_src)).c_str());
  case Frame:
    return ok ? ImGui::TextUnformatted(factor::stat::frame_name(r.frame)) : ImGui::TextDisabled("-");
  case Period:
    return r.has_stat ? ImGui::TextUnformatted(period_text(r.scope.start_date, r.scope.end_date).c_str()) : ImGui::TextDisabled("-");
  case Status:
    return status_cell(r, ctx);
  case Time:
    return num(r.has_stat, "%.1f", r.eval_ms);
  case Cover:
    return cover_cell(h, r);
  case HoldCmp:
    return hold_cmp_cell(r, ctx);
  case Layers:
    return layers_cell(h, hold);
  case Buffer:
    return buf_cell(r, h, hold, ctx);
  case IcPdf:
    return mini_pdf_cell(r.has_stat ? r.find_ic_pdf(hold) : nullptr, "##ic_pdf", ("rIC 分布 (" + hold_name(hold) + ", 峰值归一)").c_str(), true);
  case AlphaPdf:
    return mini_pdf_cell(r.has_stat ? &r.alpha_pdf : nullptr, "##alpha_pdf", "alpha 分布 (截尾, 峰值归一)", false);
  case Ops:
    return num(ok && !r.expr.empty(), "%d", r.n_ops);
  case Feats:
    return num(ok && !r.expr.empty(), "%d", r.n_feats);
  case Slots:
    return num(ok && !r.expr.empty(), "%d", r.n_slots);
  default:
    assert(false && "edit / Stat 列不在这里画");
  }
}

} // namespace

bool FilterFieldOk(std::string_view field) { return filter_field(field) != nullptr; }

void SyncFactors(FactorsService &svc, FactorView &v, const FactorsUIState &ui, const FactorsUIContext &ctx) {
  const Holds &hl = ctx.ft->y.holds;
  const bool busy = svc.busy();
  if (!(v.scope == ctx.dir)) {
    v.scope = ctx.dir;
    v.epoch = ~0ull;
    v.defaulted = false;
    v.anchor.clear();
    v.picked.clear();
  }
  if (const uint64_t ep = svc.epoch.load(std::memory_order_acquire); ep != v.epoch) {
    std::lock_guard<std::mutex> lock(svc.mutex);
    v.epoch = ep;
    v.rows = svc.rows;
    v.dir = svc.current.scope.dir;
  }
  v.hold_idx = std::clamp(v.hold_idx, 0, std::max(0, hl.n - 1));
  if (!v.defaulted && !busy && v.dir == ctx.dir) {
    int cnt[kHoldCount] = {}, best = -1;
    for (const FactorRow &r : v.rows)
      if (r.hold_src >= 0)
        ++cnt[r.hold_src];
    for (int i = 0; i < hl.n; ++i)
      if (cnt[hl.k[i]] > 0 && (best < 0 || cnt[hl.k[i]] > cnt[hl.k[best]]))
        best = i;
    if (best >= 0)
      v.hold_idx = best;
    const HoldId hold = v.hold(*ctx.ft);
    const FactorRow *first = nullptr, *top = nullptr;
    for (const FactorRow &r : v.rows) {
      if (!inspectable(r))
        continue;
      first = first ? first : &r;
      if (const HS *h = hold_of(r, hold); h && h->n >= 3 && (!top || h->ric.mean > hold_of(*top, hold)->ric.mean))
        top = &r;
    }
    if (const FactorRow *p = top ? top : first; p && v.anchor.empty())
      v.anchor = v.hold_for = p->key;
    v.defaulted = true;
  }
  if (!busy) {
    const auto gone = [&](const std::string &k) { return !v.find(k); };
    std::erase_if(v.picked, gone);
    if (!v.anchor.empty() && gone(v.anchor))
      v.anchor = v.picked.empty() ? std::string{} : v.picked.back();
  }
  if (v.anchor.empty())
    v.picked.clear();
  else if (!contains(v.picked, v.anchor))
    v.picked = {v.anchor};
  if (v.hold_for != v.anchor) {
    v.hold_for = v.anchor;
    if (const FactorRow *r = v.find(v.anchor); r && r->hold_src >= 0)
      if (const int i = hl.at(static_cast<HoldId>(r->hold_src)); i >= 0)
        v.hold_idx = i;
  }
  build_order(v, ui, ctx);
}

std::optional<FactorsSpec> RenderTabFactors(FactorsService &svc, FactorView &v, FactorsUIState &ui, int &backend, PortfolioUIState &pui, const FactorsUIContext &ctx) {
  std::optional<FactorsSpec> act;
  const bool busy = svc.busy(); // 有请求在跑: 它要写因子文件, 改文件 / 发新请求都让路
  const FeatureTable &ft = *ctx.ft;
  const std::vector<FactorRow> &rows = v.rows;
  const bool gpu_ok = factor::gpu::available();
  if (!gpu_ok)
    backend = 0;
  else if (backend < 0)
    backend = 1; // 有 GPU 默认 GPU
  const HoldId cur_hold = v.hold(ft);

  // ==========================================================================
  // 1. 作用域 + 后端 / Hold + Run / Cancel / Rescan + 状态 / 开清仓规则 / Search; 右侧 组合两小框 (TabLines)
  // ==========================================================================
  ImGui::BeginGroup();
  ImGui::TextColored(kColHead, "1. Scope:");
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
      ImGui::BeginDisabled(!gpu_ok);
      if (ImGui::Selectable("GPU", backend == 1))
        backend = 1;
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
    tip("表格 Stat 列 / Search / Inspect 各图用哪个持有期 (Run 一次算全部; Search 限 %s, Search all 不看它)\n"
        "%s",
        search_range.c_str(), kHoldRulesTip);
  };
  hold_cycler(v.hold_idx, ft); // Hold .. Status 单独一行, 开 / 清仓写在其下一行
  if (ImGui::IsItemHovered())
    hold_tip();
  ImGui::SameLine();
  { // 当前 Hold 是否在本池本层的搜索目标里 (Search all / Search 未搜 / 未搜标记只看目标)
    const bool can_goal = ft.y.holds.n > 0 && factor::search::search_hold(cur_hold);
    bool on = can_goal && ctx.goal.has(cur_hold);
    ImGui::BeginDisabled(!can_goal || busy);
    if (ImGui::Checkbox("目标", &on)) {
      Holds g;
      for (int i = 0; i < ctx.goal.n; ++i)
        if (ctx.goal.k[i] != cur_hold)
          g = g.with(ctx.goal.k[i]);
      ctx.targets->set(ctx.pool, ft, on ? g.with(cur_hold) : g);
    }
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled)) {
      std::string gs;
      for (int i = 0; i < ctx.goal.n; ++i)
        gs += (gs.empty() ? "" : " ") + hold_name(ctx.goal.k[i]);
      tip("本池本层的搜索目标 (现为 %s): 因子基在本池要有哪些持有期的权重\n"
          "• 表里 未搜 <持有期> = 目标里该基还没搜过的; Search 未搜 补齐, Search all 整份重搜目标\n"
          "• 只能勾可搜档 (%s)",
          gs.empty() ? "空" : gs.c_str(), search_range.c_str());
    }
  }
  ImGui::SameLine();

  std::string message, step;
  {
    std::lock_guard<std::mutex> lock(svc.mutex);
    message = svc.message;
    step = svc.step;
  }
  const int broken = static_cast<int>(std::count_if(rows.begin(), rows.end(), [](const FactorRow &r) { return !r.error.empty(); }));
  // 批量对象 (按文件去重, 表的显示序): 选中行所在文件 / 全部文件 → 可 Run (有有效权重) / 可 Search (模板解析过) 的
  std::vector<std::string> picked_files, pick_files, all_files;
  for (const std::string &k : v.picked)
    if (const FactorRow *r = v.find(k))
      picked_files.push_back(r->file);
  const auto add_file = [&](const std::string &f) {
    all_files.push_back(f);
    if (contains(picked_files, f))
      pick_files.push_back(f);
  };
  for (const Shown &s : v.order) // 同文件的行在显示序里连续
    if (const std::string &f = rows[static_cast<size_t>(s.idx)].file; all_files.empty() || all_files.back() != f)
      add_file(f);
  const size_t n_shown = all_files.size(); // 过滤后显示的因子数
  if (!ui.filters.empty())                 // 过滤掉的接在后面: 批量 (Run all / Search all / 未搜) 不看过滤
    for (const FactorRow &r : rows)
      if (!contains(all_files, r.file))
        add_file(r.file);
  const auto files_with = [&](const std::vector<std::string> &fs, bool (*pred)(const FactorRow &)) {
    std::vector<std::string> out;
    for (const std::string &f : fs)
      if (std::any_of(rows.begin(), rows.end(), [&](const FactorRow &r) { return r.file == f && pred(r); }))
        out.push_back(f);
    return out;
  };
  const std::vector<std::string> run_pick = files_with(pick_files, inspectable), run_all = files_with(all_files, inspectable);
  const std::vector<std::string> search_pick = files_with(pick_files, searchable), search_all = files_with(all_files, searchable);
  // 本池本层的搜索目标 (标签组序; Search all / 换收益口径后的重搜同用)
  std::string holds_desc;
  for (int li = 0; li < ctx.goal.n; ++li)
    holds_desc += (holds_desc.empty() ? "" : " ") + hold_name(ctx.goal.k[li]);
  // 文件 × 档 → 作业表
  const auto jobs = [](const std::vector<std::string> &fs, Holds hs, bool prune) {
    FactorsSpec s;
    for (const std::string &f : fs)
      s.jobs.push_back({f, hs, prune});
    return s;
  };
  // 目标里还没搜过的 (文件, 持有期): Search 未搜 (不动别的档)
  FactorsSpec unsearched;
  int n_miss = 0;
  for (const std::string &f : search_all) {
    const auto r = std::find_if(rows.begin(), rows.end(), [&](const FactorRow &x) { return x.file == f && searchable(x); });
    if (const Holds miss = Unsearched(*r, ctx.goal); miss.n > 0) {
      unsearched.jobs.push_back({f, miss, false});
      n_miss += miss.n;
    }
  }
  // 批量对象的说法: 一个 → 文件名, 多个 → 个数
  const auto picked_text = [](const std::vector<std::string> &fs) { return fs.size() == 1 ? fs.front() : "选中的 " + std::to_string(fs.size()) + " 个因子"; };
  const bool can_eval = !busy && ctx.axis_ready && ft.y.holds.n > 0; // 可发评估作业

  // Run (选中行所在文件) / Run all (整目录): 同一份评估, 对象不同
  ImGui::BeginDisabled(!can_eval || run_pick.empty());
  if (ImGui::Button("Run", ImVec2(60, 0)))
    act = jobs(run_pick, Holds{}, false);
  ImGui::EndDisabled();
  // 读特征库 → 共享 DAG eval → Stat, 结果回写各权重文件 holds[档].stat, 其余文件不动
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled)) {
    if (!ctx.axis_ready)
      tip("资产轴未就绪: 先在 Database 页扫描");
    else if (pick_files.empty())
      tip("先在表格里点一行 (Ctrl 多选 / Shift 片选)");
    else if (run_pick.empty())
      tip("%s 无可评权重 (BROKEN / 未搜索)", picked_text(pick_files).c_str());
    else
      tip("评估 %s, 结果写回文件", picked_text(run_pick).c_str());
  }
  ImGui::SameLine();
  ImGui::BeginDisabled(!can_eval || run_all.empty());
  if (ImGui::Button("Run all", ImVec2(70, 0)))
    act = jobs(run_all, Holds{}, false);
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled)) // 逐文件同 Run
    tip(ctx.axis_ready ? "评估整个目录 (未搜索的跳过)" : "资产轴未就绪: 先在 Database 页扫描");
  ImGui::SameLine();
  ImGui::BeginDisabled(!busy);
  if (ImGui::Button("Cancel", ImVec2(60, 0)))
    svc.RequestCancel();
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("取消整个请求 (已写回的文件保留)");
  ImGui::SameLine();
  ImGui::BeginDisabled(busy);
  if (ImGui::Button("Rescan", ImVec2(60, 0)))
    act = FactorsSpec{};
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered())
    tip("重新读取目录 (不评估)");

  ImGui::SameLine();
  ImGui::Text("Status:");
  ImGui::SameLine();
  if (svc.phase.load(std::memory_order_acquire) == Phase::Done)
    ImGui::TextColored(StatusColor(broken ? TaskStatus::Kind::Warn : TaskStatus::Kind::Ready), "done, %d BROKEN", broken);
  else
    TextProgress(svc);
  if (!step.empty()) {
    ImGui::SameLine();
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Busy), "%s", step.c_str());
  }
  if (!message.empty()) {
    ImGui::SameLine();
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "| %s", message.c_str());
  }
  if (ft.y.holds.n > 0) {
    ImGui::BeginGroup();
    hold_points_line(hold_points(cur_hold, ft.lv));
    ImGui::EndGroup();
    if (ImGui::IsItemHovered())
      hold_tip();
  }

  // ---- Search: 对选中行所在文件的模板逐个搜全部自由参数, 只搜当前 Hold (限 Search/Config kSearchHolds), 目标 = 该 h 的中位窗目标
  //      (Stat/Roll.hpp); 结果替换权重文件里该档一项, 每个文件搜完即只 Run 它 (因子表从新 stat 算) ----
  {
    const bool hold_ok = ft.y.holds.n > 0 && factor::search::search_hold(cur_hold);
    ImGui::TextColored(kColHead, "   Search:");
    ImGui::SameLine();
    ImGui::BeginDisabled(!can_eval || !hold_ok || search_pick.empty());
    if (ImGui::Button("Search", ImVec2(70, 0)))
      act = jobs(search_pick, Holds::of({cur_hold}), false);
    ImGui::EndDisabled();
    // 搜索细节 (Stat/Roll.hpp): 目标 = 中位窗 mono (滚动窗 = 评估期 / kRollParts, 每个交易日收尾一个窗, 取全部窗的中位;
    // 不看成本 / 多空, 不跨持有期比; 方向 = 正向中位窗目标的号, < 0 → 权重规范串前导 '-'); 参数区间由已有常数 / 池内有效资产数推出, 阈值类按输入分位;
    // n_init(P) 个低差异点 (按槽数对数增长) 一趟评完, 中位窗目标最高的一个写成该 Hold 的权重 (没有一个点算得出窗 → 清掉该 Hold 的权重)
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled)) {
      if (!hold_ok)
        tip("Search 只搜 %s 档 (当前 Hold %s)", search_range.c_str(), ft.y.holds.n == 0 ? "-" : hold_name(cur_hold).c_str());
      else if (pick_files.empty())
        tip("先在表格里点一行 (Ctrl 多选 / Shift 片选)");
      else if (search_pick.empty())
        tip("%s BROKEN, 不能搜", picked_text(pick_files).c_str());
      else
        tip("逐个搜 %s 的自由参数 (只搜当前 Hold %s; 无自由参数 = 只评模板本身定方向)\n"
            "• 目标 = 中位 %s: 滚动窗 (评估期 / %d) %s 的中位, 不看成本; 方向随它的号 (负 = 权重前导 -)\n"
            "• %d × (1 + log2 自由参数个数) 个采样点里最高的一个替换该 Hold 的权重, 每个搜完立刻只 Run 该文件",
            picked_text(search_pick).c_str(), hold_name(cur_hold).c_str(), factor::stat::kTargetName, factor::stat::kRollParts, factor::stat::kTargetName,
            factor::search::kInit);
    }
    ImGui::SameLine();
    ImGui::BeginDisabled(!can_eval || ctx.goal.n == 0 || search_all.empty());
    if (ImGui::Button("Search all", ImVec2(90, 0)))
      act = jobs(search_all, ctx.goal, true);
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      tip("逐个 Search 全部模板 (%d 个) × 本池搜索目标 (%s), 每个文件搜完立刻只 Run 该文件, 结果随即进表\n"
          "• 本池各权重文件先裁到这几档: 只剩本轮搜出的",
          static_cast<int>(search_all.size()), holds_desc.empty() ? "空: 先在 Hold 旁勾 目标" : holds_desc.c_str());
    ImGui::SameLine();
    ImGui::BeginDisabled(!can_eval || unsearched.jobs.empty());
    if (ImGui::Button("Search 未搜", ImVec2(100, 0)))
      act = unsearched;
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      tip("只搜本池搜索目标 (%s) 里还没搜过的: %d 个因子基共 %d 档, 已有的权重不动",
          holds_desc.empty() ? "空" : holds_desc.c_str(), static_cast<int>(unsearched.jobs.size()), n_miss);
  }
  ImGui::EndGroup();
  {
    constexpr float kBoxesW = 250.0f + 380.0f; // = RenderPortfolioBoxes 两框宽 (框间再隔一个 ItemSpacing)
    ImGui::SameLine();
    const float pad = ImGui::GetContentRegionAvail().x - kBoxesW - ImGui::GetStyle().ItemSpacing.x;
    if (pad > 0.0f)
      ImGui::SetCursorPosX(ImGui::GetCursorPosX() + pad);
    Engine::RenderPortfolioBoxes(pui, v.find(v.anchor), ctx.pool, ctx.lv, cur_hold);
  }

  ImGui::Separator();

  // ==========================================================================
  // 2. 构建器: 根槽选算子 → 逐子槽往里选 (算子 / 特征), 参数手填 → 即时校验
  //    添加模式 (无选中行): Add 新文件 (名 / 规范串查重, 重了弹窗不加)
  //    编辑模式 (表格选中一行): Save 覆盖该文件 (弹窗确认) / 删除 (弹窗确认); 取消选定 → 回添加模式, 内容留作模板
  // ==========================================================================
  // 勾选文件的首行 (模板 / 名字 / note 文件级, 任一行都一样); 重扫完没了 (外部删了) → 自动退出编辑模式 (忙时 rows 可能还是旧的, 不判)
  const auto file_it = std::find_if(rows.begin(), rows.end(), [&](const FactorRow &r) { return !ui.edit_file.empty() && r.file == ui.edit_file; });
  const FactorRow *edit_row = file_it == rows.end() ? nullptr : &*file_it;
  if (!edit_row && !busy)
    ui.edit_file.clear();
  if (edit_row)
    ImGui::TextColored(kEditColor, "2. Edit %s:", ui.edit_file.c_str());
  else
    ImGui::TextColored(kColHead, "2. Add:");
  // 下拉换算子保留子槽 (叶自动进第一元); GROUP 域的组 id 槽只列整数列算子 + 特征; 取消勾选 = 回添加模式, 内容留作模板
  if (ImGui::IsItemHovered())
    tip("从根往里构建表达式\n"
        "• 根须是归一算子: CsRank / CsNormRank / CsZ (截面) 或 TsRankRoll (时序)\n"
        "• 下拉可打字过滤; ↑ 外面套一层, ✕ 去掉本层\n"
        "• 参数前的小框勾上 = 自由参数, 由 Search 搜\n"
        "• 勾表格首列 = 编辑该因子基 (各池共享; 改了模板会丢掉各池已有权重)");
  ImGui::SameLine();
  const auto clear_inputs = [&] {
    ui.build = BuildNode{};
    ui.name_buf[0] = ui.name_cn_buf[0] = ui.note_buf[0] = '\0';
  };
  if (edit_row) {
    if (ImGui::SmallButton("取消勾选")) {
      ui.edit_file.clear();
      ui.add_msg.clear();
    }
    ImGui::SameLine();
  }
  if (ImGui::SmallButton("Clear")) {
    clear_inputs();
    ui.add_msg.clear();
  }
  render_node(ui.build, ft, ui.filter_buf, sizeof(ui.filter_buf), "root", factor::Dom::REAL);

  std::string src, err, canon;
  bool complete = true;
  to_source(ui.build, src, complete);
  factor::stat::Frame frame = factor::stat::Frame::CS;
  bool is_tmpl = false; // 有自由参数 (Add / Save 后是"未搜索", 要 Search)
  if (complete) {
    fe::Expr e;
    if (fe::parse(src, ft.lookup(), ft.seg, e, err) && ft.check_grid(e, err) && fe::root_frame(e, ft.seg, frame, err)) {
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
  else if (!err.empty())
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Error), "%s   %s", src.c_str(), err.c_str());
  else {
    ImGui::TextUnformatted(canon.c_str());
    ImGui::SameLine();
    ImGui::TextDisabled("[%s%s]", factor::stat::frame_name(frame), is_tmpl ? ", 模板" : "");
    if (ImGui::IsItemHovered())
      tip("%s%s", frame == factor::stat::Frame::CS ? "截面口径: 每期截面排序分 20 组" : "时序口径: 按自身时序分位分 20 组",
          is_tmpl ? "\n模板含自由参数: 写入后先 Search" : "");
  }

  // 两个名字: 非空且不合法 → 红字 (InputText 会改 buf, push/pop 必须用同一个判断结果)
  const auto name_input = [](const char *id, const char *hint, char *buf, size_t size, bool (*valid)(std::string_view), float width, ImGuiInputTextFlags flags) {
    const bool red = buf[0] != '\0' && !valid(buf);
    if (red)
      ImGui::PushStyleColor(ImGuiCol_Text, StatusColor(TaskStatus::Kind::Error));
    ImGui::SetNextItemWidth(width);
    ImGui::InputTextWithHint(id, hint, buf, size, flags);
    if (red)
      ImGui::PopStyleColor();
  };
  name_input("##name", "name_en (必填, 文件名)", ui.name_buf, sizeof(ui.name_buf), ValidFactorName, 180, ImGuiInputTextFlags_CharsNoBlank);
  if (ImGui::IsItemHovered())
    tip("文件名: 仅 [A-Za-z0-9_], ≤63 字符");
  ImGui::SameLine();
  name_input("##name_cn", "name_cn (必填)", ui.name_cn_buf, sizeof(ui.name_cn_buf), ValidFactorNameCn, 150, ImGuiInputTextFlags_None);
  if (ImGui::IsItemHovered())
    tip("中文名: 汉字 / ASCII 字母数字 / #, 1..10 字");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(std::max(200.0f, ImGui::GetContentRegionAvail().x - (edit_row ? 300.0f : 240.0f)));
  ImGui::InputTextWithHint("##note", "note (可选: 一句话说明, 落文件 note 键)", ui.note_buf, sizeof(ui.note_buf));
  ImGui::SameLine();
  const std::string new_file = std::string(ui.name_buf) + ".json";
  // 查重: 同名文件 / 同模板规范串的另一文件 (编辑模式下排除自己); 冲突 → Refuse 弹窗, 返回 true
  const auto refused = [&] {
    for (const FactorRow &r : rows) {
      if (edit_row && r.file == edit_row->file)
        continue;
      if (r.file == new_file || (!r.tmpl.empty() && r.tmpl == canon)) {
        ui.popup = Popup::Refuse;
        ui.popup_msg = r.file == new_file ? "已存在同名文件 " + r.file : "与 " + r.file + " 同一模板规范串:\n" + canon;
        return true;
      }
    }
    return false;
  };
  ImGui::BeginDisabled(busy || canon.empty() || !ValidFactorName(ui.name_buf) || !ValidFactorNameCn(ui.name_cn_buf));
  if (edit_row) {
    if (ImGui::Button("Save", ImVec2(60, 0)) && !refused()) {
      // 确认弹窗正文: 列出改动
      std::string &msg = ui.popup_msg;
      msg.clear();
      if (edit_row->tmpl.empty() || edit_row->tmpl != canon)
        msg += "expr: " + (!edit_row->tmpl.empty() ? edit_row->tmpl : edit_row->expr_raw) + "\n   → " + canon + "\n   (各池的权重 / stat 会被丢掉)" + "\n";
      if (edit_row->file != new_file)
        msg += "name_en: " + edit_row->name_en + " → " + ui.name_buf + "\n";
      if (edit_row->name_cn != ui.name_cn_buf)
        msg += "name_cn: " + edit_row->name_cn + " → " + ui.name_cn_buf + "\n";
      if (edit_row->note != ui.note_buf)
        msg += "note: " + edit_row->note + "\n   → " + ui.note_buf + "\n";
      if (msg.empty())
        ui.add_msg = "没有改动";
      else
        ui.popup = Popup::Save;
    }
  } else if (ImGui::Button("Add", ImVec2(60, 0)) && !refused()) {
    std::string add_err;
    const std::string file = AddFactorFile(ctx.dir, ft, ui.name_buf, ui.name_cn_buf, canon, ui.note_buf, add_err);
    if (file.empty()) { // 查重已过仍失败 = 目录被外部改了 (agent 加文件), 重扫即可
      ui.popup = Popup::Refuse;
      ui.popup_msg = add_err + " (目录有外部改动, 已重扫)";
    } else {
      ui.add_msg = "已加 " + file + "  " + canon;
      clear_inputs();
    }
    act = FactorsSpec{};
  }
  ImGui::EndDisabled();
  if (edit_row) {
    ImGui::SameLine();
    ImGui::BeginDisabled(busy);
    if (ImGui::Button("删除", ImVec2(60, 0)))
      ui.popup = Popup::Delete;
    ImGui::EndDisabled();
  }
  if (!ui.add_msg.empty()) {
    ImGui::SameLine();
    ImGui::TextDisabled("%s", ui.add_msg.c_str());
  }

  ImGui::Separator();

  // ==========================================================================
  // 3. 表 (显示序 = v.order, SyncFactors 已按上帧的排序 / 展开排好; 本帧点了排序当帧重排)
  // ==========================================================================
  const int n_weights = static_cast<int>(std::count_if(rows.begin(), rows.end(), [](const FactorRow &r) { return r.hold_src >= 0; }));
  ImGui::TextColored(kColHead, "3. Factors:");
  ImGui::SameLine();
  ImGui::Text("%d 因子 / %d 权重 (%d BROKEN)", static_cast<int>(all_files.size()), n_weights, broken);
  if (ImGui::IsItemHovered())
    tip("一行一权重; 多权重因子折成一行 (= 当前 Hold 下最好的权重), ▸ 展开\n"
        "• 点行选中 → Run / Search / Inspect 的对象; Ctrl 点 = 多选, Shift 点 = 片选 (Run / Search 批量跑选中的)\n"
        "• 勾首列 → 编辑\n"
        "• cover%% 后的 … 按钮看全部持有期; Stat 列字色 = 本页截面最差红 → 最好绿");
  ImGui::SameLine();
  ImGui::TextDisabled("Stat 列 = h %s (毛价格收益)", hold_name(cur_hold).c_str());

  // ---- 过滤行: [字段 ▾] [≥ / ≤] [值] [+] 气泡… (点气泡 = 删; 改了当帧重排, 任务落盘) ----
  {
    FactorFilter &d = ui.filter_draft;
    bool changed = false;
    ImGui::AlignTextToFramePadding();
    ImGui::TextDisabled("过滤");
    if (ImGui::IsItemHovered())
      tip("只显示全部条件都过的权重行 (值取当前 Hold, 无值的行不过); 一条一个气泡, 点气泡删掉\n"
          "• 多权重因子: 代表行在过的权重里挑, 展开只列过的; 一行不过的因子不显示\n"
          "• Run all / Search all / Search 未搜 不看过滤");
    ImGui::SameLine();
    ImGui::SetNextItemWidth(80);
    if (ImGui::BeginCombo("##filter_field", d.field.c_str())) {
      for (const FilterField &f : kFilterFields) {
        if (ImGui::Selectable(f.name, d.field == f.name))
          d.field = f.name;
        if (ImGui::IsItemHovered())
          tip("%s", filter_desc(f));
      }
      ImGui::EndCombo();
    }
    ImGui::SameLine(0.f, 2.f);
    if (ImGui::Button(d.ge ? "≥##filter_op" : "≤##filter_op", ImVec2(ImGui::GetFrameHeight(), 0)))
      d.ge = !d.ge;
    ImGui::SameLine(0.f, 2.f);
    ImGui::SetNextItemWidth(70);
    const bool enter = ImGui::InputDouble("##filter_v", &d.v, 0.0, 0.0, "%g", ImGuiInputTextFlags_EnterReturnsTrue);
    ImGui::SameLine(0.f, 2.f);
    if (ImGui::Button("+##filter_add") || enter) {
      ui.filters.push_back(d);
      changed = true;
    }
    if (ImGui::IsItemHovered())
      tip("加这一条 (值框里回车同)");
    ImGui::PushStyleVar(ImGuiStyleVar_FrameRounding, ImGui::GetFrameHeight() * 0.5f);
    ImGui::PushStyleColor(ImGuiCol_Button, ImVec4(0.30f, 0.50f, 0.85f, 0.35f));
    for (size_t i = 0; i < ui.filters.size(); ++i) {
      const FactorFilter &x = ui.filters[i];
      char label[64];
      std::snprintf(label, sizeof(label), "%s %s %g  ×##chip%zu", x.field.c_str(), x.ge ? "≥" : "≤", x.v, i);
      ImGui::SameLine();
      if (ImGui::SmallButton(label)) {
        ui.filters.erase(ui.filters.begin() + static_cast<std::ptrdiff_t>(i));
        changed = true;
        break;
      }
      if (ImGui::IsItemHovered())
        tip("点击删掉这一条");
    }
    ImGui::PopStyleColor();
    ImGui::PopStyleVar();
    if (!ui.filters.empty()) {
      ImGui::SameLine();
      ImGui::TextDisabled("显示 %zu / %zu 因子", n_shown, all_files.size());
    }
    if (changed) {
      ui.filters_dirty = true;
      build_order(v, ui, ctx);
    }
  }

  if (const uint64_t ep = svc.epoch.load(std::memory_order_acquire); ui.fit_epoch != ep && (ImGui::GetTime() - ui.fit_last_time >= 0.5 || !busy)) {
    ui.fit_epoch = ep;
    ui.fit_last_time = ImGui::GetTime();
    ui.fit_frames = 2;
  }

  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(4.0f, 2.0f));
  if (ImGui::BeginTable("FactorTable", kColN,
                        ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Borders | ImGuiTableFlags_RowBg | ImGuiTableFlags_ScrollY | ImGuiTableFlags_ScrollX |
                            ImGuiTableFlags_Resizable | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate | ImGuiTableFlags_NoSavedSettings,
                        ImVec2(0, 0))) {
    for (const ColInfo &c : kCols) // 默认排序 = mono 降序 (= FactorsUIState 初值)
      ImGui::TableSetupColumn(c.name, ImGuiTableColumnFlags_WidthFixed | (c.sortable ? 0 : ImGuiTableColumnFlags_NoSort) |
                                          (c.id == Mono ? ImGuiTableColumnFlags_DefaultSort | ImGuiTableColumnFlags_PreferSortDescending : 0));
    ImGui::TableSetupScrollFreeze(0, 1);
    if (ui.fit_frames > 0) {
      ui.fit_frames--;
      ImGui::TableSetColumnWidthAutoAll(ImGui::GetCurrentTable());
    }
    ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
    for (const ColInfo &c : kCols) {
      ImGui::TableSetColumnIndex(c.id);
      if (c.stat())
        ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, group_bg(metric(c.metric).group));
      ImGui::TableHeader(c.name);
      if (ImGui::IsItemHovered())
        tip("%s", col_tip(c.id).c_str());
    }
    if (ImGuiTableSortSpecs *specs = ImGui::TableGetSortSpecs(); specs && specs->SpecsDirty) {
      ui.sort_col = specs->SpecsCount > 0 ? specs->Specs[0].ColumnIndex : -1;
      ui.sort_asc = specs->SpecsCount > 0 && specs->Specs[0].SortDirection == ImGuiSortDirection_Ascending;
      specs->SpecsDirty = false;
      build_order(v, ui, ctx);
    }
    const auto is_picked = [&](const std::string &key) { return contains(v.picked, key); };
    // Stat 列的本页截面值域: 显示着的行在当前 Hold 下的值 (≠scope 的灰行不计)
    std::array<Spread, kColN> spread;
    for (const Shown &s : v.order) {
      const FactorRow &r = rows[static_cast<size_t>(s.idx)];
      const HS *h = hold_of(r, cur_hold);
      if (!h || !scope_matches(r, ctx))
        continue;
      for (const ColInfo &c : kCols)
        if (c.stat() && has_value(*h, metric(c.metric)))
          spread[c.id].add(metric(c.metric).get(*h, r));
    }

    for (size_t oi = 0; oi < v.order.size(); ++oi) {
      const auto [idx, kind] = v.order[oi];
      const FactorRow &r = rows[static_cast<size_t>(idx)];
      const HS *h = hold_of(r, cur_hold);
      const bool editing = kind != RowKind::Child && ui.edit_file == r.file;
      const bool anchored = v.anchor == r.key;
      // 折叠的父行: 选中的权重藏在里面 → 父行也亮 (点它 = 换成选中代表权重)
      const bool lit = kind == RowKind::Parent ? contains(picked_files, r.file) : is_picked(r.key);
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(Edit);
      ImGui::PushID(static_cast<int>(oi));
      // 整行可点 (先提交, AllowOverlap 让后面的勾选框盖在上面): 单击 = 只选本行 (成为锚点 → Inspect 页的对象, Hold 随之切到它搜出来的持有期),
      // 再点唯一选中的行 → 取消; Ctrl = 本行进出 (进 = 成为锚点; 出的是锚点 → 锚点退到最后选的); Shift = 锚点到本行片选, 锚点不动 (同按 Ctrl = 并进已选)
      const ImVec2 cell_pos = ImGui::GetCursorPos();
      if (ImGui::Selectable("##row", lit, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap)) {
        const ImGuiIO &io = ImGui::GetIO();
        if (const int from = io.KeyShift ? v.at(v.anchor) : -1; from >= 0) {
          if (!io.KeyCtrl)
            v.picked = {v.anchor};
          for (size_t i = std::min(static_cast<size_t>(from), oi); i <= std::max(static_cast<size_t>(from), oi); ++i)
            if (const std::string &k = rows[static_cast<size_t>(v.order[i].idx)].key; !is_picked(k))
              v.picked.push_back(k);
        } else if (io.KeyCtrl) {
          if (const auto it = std::find(v.picked.begin(), v.picked.end(), r.key); it == v.picked.end()) {
            v.picked.push_back(r.key);
            v.anchor = r.key;
          } else {
            v.picked.erase(it);
            if (anchored)
              v.anchor = v.picked.empty() ? std::string{} : v.picked.back();
          }
        } else {
          const bool only = anchored && v.picked.size() == 1;
          v.anchor = only ? std::string{} : r.key;
          v.picked = only ? std::vector<std::string>{} : std::vector<std::string>{r.key};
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
      for (int c = Edit + 1; c < kColN; ++c) {
        ImGui::TableSetColumnIndex(c);
        if (const ColInfo &ci = kCols[c]; ci.stat()) {
          const Metric &m = metric(ci.metric);
          ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, group_bg(m.group));
          metric_cell(h, m, r, spread[c].color(m, h, r));
          continue;
        }
        if (c == NameEn && kind == RowKind::Parent) { // 展开 / 折叠箭头 (多权重文件)
          const auto it = std::find(ui.expanded.begin(), ui.expanded.end(), r.file);
          ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0.0f, 0.0f));
          if (ImGui::ArrowButton("##exp", it != ui.expanded.end() ? ImGuiDir_Down : ImGuiDir_Right)) {
            if (it != ui.expanded.end())
              ui.expanded.erase(it);
            else
              ui.expanded.push_back(r.file);
          }
          ImGui::PopStyleVar();
          ImGui::SameLine(0, 2);
        }
        if (c == Type && kind != RowKind::Child && !r.tmpl.empty()) { // 收益口径按钮: 点 → 确认弹窗 (EndTable 后开)
          ImGui::BeginDisabled(busy);
          ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(2.0f, 0.0f));
          if (ImGui::SmallButton(factor::stat::ret_name(r.ret))) {
            ui.popup = Popup::Ret;
            ui.ret_file = r.file;
            ui.ret_from = r.ret;
          }
          ImGui::PopStyleVar();
          ImGui::EndDisabled();
          continue;
        }
        fixed_cell(static_cast<Col>(c), r, ctx, editing, kind, cur_hold);
      }
      if (stale)
        ImGui::PopStyleVar();
      ImGui::PopID();
    }
    ImGui::EndTable();
  }
  ImGui::PopStyleVar();

  // ==========================================================================
  // 弹窗: Save 确认 / 删除确认 / 不能加 / 换收益口径确认. 成功 → 重扫
  // ==========================================================================
  if (ui.popup != Popup::None)
    ImGui::OpenPopup(kPopupTitles[static_cast<size_t>(ui.popup)]);
  ui.popup = Popup::None;
  // 弹窗一个: 正文 + [确认] [取消] (确认空 = 只有 OK)
  const auto modal = [](Popup p, auto &&body, const char *ok, bool ok_enabled, auto &&on_ok) {
    if (!ImGui::BeginPopupModal(kPopupTitles[static_cast<size_t>(p)], nullptr, ImGuiWindowFlags_AlwaysAutoResize))
      return;
    body();
    ImGui::BeginDisabled(!ok_enabled);
    if (ImGui::Button(ok, ImVec2(80, 0))) {
      on_ok();
      ImGui::CloseCurrentPopup();
    }
    ImGui::EndDisabled();
    if (p != Popup::Refuse) {
      ImGui::SameLine();
      if (ImGui::Button("取消", ImVec2(80, 0)))
        ImGui::CloseCurrentPopup();
    }
    ImGui::EndPopup();
  };

  const factor::stat::Ret ret_to = ui.ret_from == factor::stat::Ret::Excess ? factor::stat::Ret::Abs : factor::stat::Ret::Excess;
  modal(
      Popup::Ret,
      [&] {
        ImGui::Text("%s: %s → %s ?", ui.ret_file.c_str(), factor::stat::ret_name(ui.ret_from), factor::stat::ret_name(ret_to));
        ImGui::TextDisabled("清掉各池全部权重 / 搜索结局 / 统计, 本池按%s口径重新 Search (%s) + Run", factor::stat::ret_name(ret_to),
                            ctx.goal.n == 0 ? "本池搜索目标空, 只换口径" : holds_desc.c_str());
      },
      "切换", !busy,
      [&] {
        SetFactorType(ctx.dir, ui.ret_file, ret_to);
        act = ctx.goal.n == 0 || !ctx.axis_ready ? FactorsSpec{} : jobs({ui.ret_file}, ctx.goal, true);
      });
  modal(
      Popup::Save,
      [&] {
        ImGui::Text("覆盖 %s:", ctx.dir.path(ui.edit_file).c_str());
        ImGui::TextUnformatted(ui.popup_msg.c_str());
      },
      "保存", true,
      [&] {
        std::string save_err;
        const std::string file = UpdateFactorFile(ctx.dir, ft, ui.edit_file, ui.name_buf, ui.name_cn_buf, canon, ui.note_buf, save_err);
        if (file.empty()) { // 查重已过仍失败 = 目录被外部改了, 重扫即可
          ui.add_msg = "失败: " + save_err;
        } else {
          ui.add_msg = "已保存 " + file;
          ui.edit_file = file; // 改名后继续编辑新文件
        }
        act = FactorsSpec{};
      });
  modal(
      Popup::Delete,
      [&] {
        ImGui::Text("删除 %s/%s ?", ctx.dir.dir().c_str(), ui.edit_file.c_str());
        ImGui::TextDisabled("文件直接删, 不可恢复; 构建器内容保留 (可当模板再 Add)");
      },
      "删除", true,
      [&] {
        DeleteFactorFile(ctx.dir, ui.edit_file);
        ui.add_msg = "已删 " + ui.edit_file;
        ui.edit_file.clear();
        act = FactorsSpec{};
      });
  modal(
      Popup::Refuse, [&] { ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "%s", ui.popup_msg.c_str()); }, "OK", true, [] {});
  return act;
}

} // namespace GUI::Alpha
