#include "alpha/gui/widget/FactorView.hpp"
#include "alpha/engine/factors/model/Table.hpp"
#include "imgui_internal.h" // ImRect / ImLerp
#include "lib/base/text/Format.hpp"
#include "shared/gui/chart/Sparkline.hpp" // spark_hover; 经 Palette.hpp: kUp / kDn (热力图色)
#include "shared/gui/table/Columns.hpp"   // head_row
#include "shared/gui/task/Task.hpp"       // status_color
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Tip.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <iterator>
#include <limits>
#include <string>
#include <vector>

namespace alpha::gui {

rule::HoldId FactorView::hold(const FeatureTable &ft) const { return ft.y.holds.n ? ft.y.holds.k[hold_idx] : rule::kHoldT1; }

// ============================================================================
// 共看态
// ============================================================================
const FactorRow *FactorView::find(std::string_view key) const {
  const auto it = std::find_if(rows.begin(), rows.end(), [&](const FactorRow &r) { return r.key == key; });
  return it == rows.end() ? nullptr : &*it;
}

int FactorView::at(std::string_view key) const {
  const FactorRow *r = find(key);
  if (!r)
    return -1;
  int parent = -1;
  for (size_t i = 0; i < order.size(); ++i) {
    const FactorRow &x = rows[static_cast<size_t>(order[i].idx)];
    if (x.key == key)
      return static_cast<int>(i);
    if (order[i].kind == RowKind::Parent && x.file == r->file)
      parent = static_cast<int>(i);
  }
  return parent;
}

// ============================================================================
// 指标表
// ============================================================================
constexpr GroupInfo kGroupInfo[static_cast<size_t>(Group::Count)] = {
    {"覆盖", "有效 / 可秩 / 触发 / 利用", ImVec4(), false},
    {"形态", "分层单调", ImVec4(0.70f, 0.45f, 0.95f, 0.10f), true},
    {"目标", "Search 打分: 滚动窗 mono 的中位", ImVec4(0.95f, 0.85f, 0.30f, 0.10f), true},
    {"LS", "顶底多空超额 ½ (做多 G20 − 做多 G1)", ImVec4(0.35f, 0.85f, 0.45f, 0.10f), true},
    {"rIC", "因子秩 × 标签秩 截面相关 (rank IC)", ImVec4(0.35f, 0.65f, 1.00f, 0.10f), true},
    {"rAC", "因子秩 lag=h 截面自相关 (rank AC)", ImVec4(1.00f, 0.65f, 0.25f, 0.10f), true},
    {"换手", "LS 年换手 (整组两端单边均, 同 Inspect 图例)", ImVec4(0.95f, 0.40f, 0.65f, 0.10f), true},
    {"样本", "有效 t 行数", ImVec4(0.60f, 0.60f, 0.60f, 0.08f), true},
};

ImU32 group_bg(Group g) { return ImGui::GetColorU32(group_info(g).bg); }

namespace {
constexpr Grade line(double bad, double good) { return {Grade::kLine, bad, good}; }
constexpr Grade band(double a, double b) { return {Grade::kBand, a, b}; }
} // namespace

// 各指标的精确定义 (UI 只写一句话):
//   覆盖四项逐级收窄, 前项的分子即后项的分母 (格 → 格 → 行 → 只):
//     val%   有值格 / 在池格      有值 = 根平面有效位; 全评估期合计求比
//     rank%  可秩格 / 有值格      可秩 = 所在并列块 ≤ ⌈有值数/20⌉ 只 (不超一组, 不把整块挤进中间组); 逐行求比再行均
//     trig%  有仓行 / 可评行      可评 = ok 行; 有仓 = G20 / G1 至少一端真持有 ≥ 1 只
//     util%  每端只数 / 满仓只数  有仓行上两端平均真持有只数 / cap, 不封顶 (一端常空 ≈ 50)
//   mono  组均值对组号 Spearman;  turn  两端均 Σ Δw⁺ / 行数 × 每年满仓轮数 (单边)
//   LS% / SR  日净值 LS 的复利年化 / Sharpe: LS = ½ (做多 G20 − 做多 G1), 不触发记 0, 每批 1/h̄, 全日平均满仓;  LS 组 mean .. β 都只统计 ok 行
using M = MetricId;
using G = Group;
using FR = EvalStat;
namespace st = factor::stat;
constexpr Metric kMetrics[kMetricN] = {
    {M::Val, G::Cover, "val%", "有效率: 有值格 / 在池格", "[0, 100]", "越大", "%.1f", [](const HS &, const FR &r) { return static_cast<double>(r.valid_pct); }, line(90, 100)},
    {M::Rank, G::Cover, "rank%", "可秩率: 可秩格 / 有值格 (并列不超一组)", "[0, 100]", "越大", "%.1f", [](const HS &, const FR &r) { return static_cast<double>(r.rank_pct); }, line(60, 90)},
    {M::Trig, G::Cover, "trig%", "触发率: 有仓行 / 可评行", "[0, 100]", "越大", "%.1f", [](const HS &h, const FR &) { return 100.0 * st::trigger_of(h); }, line(80, 90)},
    {M::Util, G::Cover, "util%", "利用率: 每端只数 / 满仓只数", "[0, ∞)", "≈ 100", "%.1f", [](const HS &h, const FR &) { return 100.0 * st::util_of(h); }, band(80, 120)},
    {M::Mono, G::Shape, "mono", "分层单调性", "[-1, 1]", "越大, 1 严格单调", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.mono); }, line(0.9, 1)},
    {M::Med, G::Score, "med", "滚动窗 mono 的中位 (窗 = 评估期 / 10; 挑父行代表权重)", "[-1, 1]", "越大", "%+.4f", [](const HS &h, const FR &) { return h.roll.med; }, line(0.5, 0.8)},
    {M::LsAnn, G::Ls, "LS%", "日净值多空复利年化 %", "(-∞, ∞)", "越大", "%+.1f", [](const HS &h, const FR &) { return 100.0 * h.ann; }, line(10, 50)},
    {M::LsSr, G::Ls, "SR", "日净值多空 Sharpe", "(-∞, ∞)", "越大", "%+.2f", [](const HS &h, const FR &) { return static_cast<double>(h.sharpe); }, line(5, 10)},
    {M::LsMean, G::Ls, "mean", "每期多空 均值", "(-∞, ∞)", "越大", "%+.5f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.mean); }},
    {M::LsSd, G::Ls, "sd", "每期多空 标准差", "[0, ∞)", "越小", "%.5f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.sd); }},
    {M::LsIr, G::Ls, "IR", "每期多空 均值 / 标准差", "(-∞, ∞)", "越大", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.ir); }},
    {M::LsT, G::Ls, "t", "每期多空 t 值", "(-∞, ∞)", "越大, |t|>2 显著", "%+.2f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.t); }},
    {M::LsPos, G::Ls, "pos", "每期多空 > 0 占比", "[0, 1]", "越大, 0.5 无信号", "%.2f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.pos); }},
    {M::LsBeta, G::Ls, "β", "每期多空 对市场 β", "(-∞, ∞)", "越近 0", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.beta); }},
    {M::Top, G::Ls, "G20%", "做多 G20 的满仓年化超额 %", "(-∞, ∞)", "越大", "%+.1f", [](const HS &h, const FR &) { return 100.0 * st::end_period(h, st::kTop) * st::span_per_year(h); }},
    {M::Bot, G::Ls, "G1%", "做多 G1 的满仓年化超额 %", "(-∞, ∞)", "越小", "%+.1f", [](const HS &h, const FR &) { return 100.0 * st::end_period(h, st::kBot) * st::span_per_year(h); }},
    {M::RicMean, G::Ric, "mean", "rIC 均值", "[-1, 1]", "越大", "%+.4f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.mean); }, line(0.03, 0.05)},
    {M::RicSd, G::Ric, "sd", "rIC 标准差", "[0, 1]", "越小", "%.4f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.sd); }},
    {M::RicIr, G::Ric, "IR", "rIC 均值 / 标准差", "(-∞, ∞)", "越大", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.ir); }, line(0, 0.3)},
    {M::RicT, G::Ric, "t", "rIC t 值", "(-∞, ∞)", "越大, |t|>2 显著", "%+.2f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.t); }},
    {M::RicPos, G::Ric, "pos", "rIC > 0 占比", "[0, 1]", "越大, 0.5 无信号", "%.2f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.pos); }, line(0.5, 0.7)},
    {M::RacMean, G::Rac, "mean", "rAC 均值", "[-1, 1]", "越大", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.rac.mean); }, line(0.8, 1), true},
    {M::RacSd, G::Rac, "sd", "rAC 标准差", "[0, 1]", "越小", "%.4f", [](const HS &h, const FR &) { return static_cast<double>(h.rac.sd); }, {}, true},
    {M::Turn, G::Turn, "turn", "LS 年化单边换手 (倍/年)", "[0, ∞)", "越小", "%.0f", [](const HS &h, const FR &) { return st::turn_ann(h, h.turn.lv[0]); }, line(1000, 100)},
    {M::N, G::Sample, "n", "有效行数", "[0, T]", "越大, <3 标签侧空", "%.0f", [](const HS &h, const FR &) { return static_cast<double>(h.n); }},
    {M::NRac, G::Sample, "n_rac", "rAC 可算行数", "[0, T]", "越大, <3 rAC 空", "%.0f", [](const HS &h, const FR &) { return static_cast<double>(h.n_rac); }},
};
constexpr bool metrics_ok() {
  for (int i = 0; i < kMetricN; ++i) {
    const Metric &m = kMetrics[i];
    if (static_cast<int>(m.id) != i || (m.grade.kind == Grade::kLine && m.grade.a == m.grade.b) || (m.grade.kind == Grade::kBand && !(m.grade.a < m.grade.b)))
      return false;
  }
  return true;
}
static_assert(metrics_ok(), "kMetrics 顺序须与 MetricId 一致; 着色区间: Line 两端不等, Band a < b");

bool has_value(const HS &h, const Metric &m) { return m.group == Group::Sample || (m.lag ? h.n_rac : h.n) >= 3; }

ImVec4 bad_good(float t) {
  const ImVec4 bad = kit::status_color(state::TaskStatus::Kind::Error), mid = ImGui::GetStyleColorVec4(ImGuiCol_Text), good = kit::status_color(state::TaskStatus::Kind::Ready);
  return t < 0.5f ? ImLerp(bad, mid, t * 2.f) : ImLerp(mid, good, (t - 0.5f) * 2.f);
}

std::optional<ImVec4> grade_color(const Metric &m, const HS *h, const EvalStat &e) {
  if (m.grade.kind == Grade::kNone || !h || !has_value(*h, m))
    return std::nullopt;
  const Grade &g = m.grade;
  const double v = m.get(*h, e);
  const double t = g.kind == Grade::kLine ? (v - g.a) / (g.b - g.a) : 1.0 - std::fabs(2.0 * v - g.a - g.b) / (g.b - g.a);
  return bad_good(static_cast<float>(std::clamp(t, 0.0, 1.0)));
}

void metric_cell(const HS *h, const Metric &m, const EvalStat &e, std::optional<ImVec4> color) {
  if (!h || !has_value(*h, m))
    ImGui::TextDisabled("%s", base::kNa);
  else if (color)
    ImGui::TextColored(*color, m.fmt, m.get(*h, e));
  else
    ImGui::Text(m.fmt, m.get(*h, e));
}

void hold_stat_panel(const EvalStat &e, const HS &h) {
  struct Cell {
    MetricId m;
    const char *label; // 面板上显示的名
  };
  struct Col {
    Group g; // 列头 = 组名, 列底色 = 组色
    Cell cells[3];
  };
  static constexpr Col kCols[] = {
      {G::Ric, {{M::RicMean, "mean"}, {M::RicT, "t"}, {M::RicPos, "> 0"}}},
      {G::Ls, {{M::LsAnn, "年化%"}, {M::LsSr, "SR"}, {M::LsBeta, "β"}}},
      {G::Cover, {{M::Val, "val%"}, {M::Trig, "trig%"}, {M::Util, "util%"}}},
      {G::Shape, {{M::Mono, "mono"}, {M::Turn, "turn"}, {M::RacMean, "rAC"}}},
  };
  constexpr int kRows = static_cast<int>(std::size(kCols[0].cells));
  ImGui::TextDisabled("%s  n=%d%s", hold_name(h.hold).c_str(), h.n, h.n >= 3 ? "" : "  (有效行不足)");
  if (!ImGui::BeginTable("##hold_stat", static_cast<int>(std::size(kCols)), ImGuiTableFlags_SizingStretchSame))
    return;
  for (const Col &c : kCols)
    ImGui::TableSetupColumn(group_info(c.g).name);
  kit::head_row();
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
      const Metric &m = metric(k.m);
      const float x0 = ImGui::GetCursorScreenPos().x;
      ImGui::TextDisabled("%s", k.label);
      ImGui::SameLine();
      ImGui::SetCursorScreenPos(ImVec2(x0 + lw + gap, ImGui::GetCursorScreenPos().y));
      metric_cell(&h, m, e, grade_color(m, &h, e));
      if (ImGui::IsItemHovered())
        kit::tip("%s\n• 范围 %s\n• 最优 %s", m.desc, m.range, m.best);
    }
  }
  ImGui::EndTable();
}

// ============================================================================
// 调仓缓冲本
// ============================================================================
namespace {
using base::strf;
std::string buf_text(const BufCell &c, BufMetric m) {
  const double v = c.value(m);
  return m == BufMetric::Turn || m == BufMetric::Hold ? strf("%.0f", v) : strf("%+.0f", 100.0 * v);
}
} // namespace

std::string buf_row_name(int r) { return strf("前 %g%%", st::kBufRatios[r] * 100.0); }

BufAt buf_heat(const BufGrid &g, BufMetric m, ImVec2 size, bool labels) {
  constexpr int R = st::kBufRowN, NB = st::kBufs;
  // 毛 / 净多头: 以 0 为中性 ±kBufColorSpan 饱和 (负绿 → 中灰 → 正红) ⇄ 年换手 / 持仓只数: 恒正, 中灰 → 红按本图有效本的最大值
  const bool sym = m == BufMetric::Gross || m == BufMetric::Net;
  const auto val = [&](const BufCell &c) { return c.value(m); };
  double top = 0.0;
  for (int r = 0; r < R; ++r)
    for (int n = 0; n < NB; ++n)
      if (g.c[r][n].ok())
        top = std::max(top, val(g.c[r][n]));
  const ImVec4 mid(0.30f, 0.30f, 0.30f, 1.f);
  const auto color = [&](const BufCell &c) {
    if (!c.ok())
      return ImGui::GetColorU32(ImVec4(0.14f, 0.14f, 0.14f, 1.f));
    if (!sym)
      return ImGui::GetColorU32(ImLerp(mid, kit::kUp, top > 0.0 ? static_cast<float>(val(c) / top) : 0.f));
    const double x = std::clamp(val(c) / kBufColorSpan, -1.0, 1.0);
    return ImGui::GetColorU32(x < 0 ? ImLerp(mid, kit::kDn, static_cast<float>(-x)) : ImLerp(mid, kit::kUp, static_cast<float>(x)));
  };
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  const bool hover = kit::spark_hover(size);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  // 版式恒一: 横 = 缓冲率 (左 N = 0 … 右 N = 1), 纵 = 持仓率行 (上 前 1% … 下 前 80%); labels: 上一行 = N, 左一列 = 持仓率
  const float lh = ImGui::GetTextLineHeight();
  float lw = 0.f;
  if (labels)
    for (int r = 0; r < R; ++r)
      lw = std::max(lw, ImGui::CalcTextSize(buf_row_name(r).c_str()).x + ImGui::GetStyle().ItemSpacing.x);
  const float th = labels ? lh : 0.f, cw = (size.x - lw) / NB, ch = (size.y - th) / R;
  const auto rect = [&](int r, int n) {
    const ImVec2 a(p0.x + lw + n * cw, p0.y + th + r * ch);
    return ImRect(a, ImVec2(a.x + cw, a.y + ch));
  };
  BufAt hit;
  const ImVec2 mouse = ImGui::GetMousePos();
  const float inset = labels ? 1.f : 0.f;
  for (int r = 0; r < R; ++r)
    for (int n = 0; n < NB; ++n) {
      const ImRect q = rect(r, n);
      dl->AddRectFilled(q.Min, ImVec2(q.Max.x - inset, q.Max.y - inset), color(g.c[r][n]));
      if (labels) {
        const std::string s = g.c[r][n].ok() ? buf_text(g.c[r][n], m) : strf("<%.0f", kBufMinHold);
        const ImVec2 ts = ImGui::CalcTextSize(s.c_str());
        if (ts.x < cw - 2.f && ts.y < ch)
          dl->AddText(ImVec2(q.Min.x + (cw - ts.x) * 0.5f, q.Min.y + (ch - ts.y) * 0.5f), ImGui::GetColorU32(ImGuiCol_Text), s.c_str());
      }
      if (hover && q.Contains(mouse))
        hit = {r, n};
    }
  if (labels) {
    const ImU32 text = ImGui::GetColorU32(ImGuiCol_TextDisabled);
    for (int r = 0; r < R; ++r)
      dl->AddText(ImVec2(p0.x, rect(r, 0).Min.y + (ch - lh) * 0.5f), text, buf_row_name(r).c_str());
    for (int n = 0; n < NB; ++n) {
      const ImRect q = rect(0, n);
      const std::string s = strf("N %g", st::buf_n(n));
      dl->AddText(ImVec2(q.Min.x + (cw - ImGui::CalcTextSize(s.c_str()).x) * 0.5f, p0.y), text, s.c_str());
    }
    if (const BufAt best = g.best(); best.valid()) {
      const ImRect q = rect(best.r, best.n);
      dl->AddRect(q.Min, q.Max, ImGui::GetColorU32(ImGuiCol_Text), 0.f, 0, 2.f);
    }
  }
  return hit;
}

void buf_cell_tip(const BufGrid &g, BufAt at) {
  const BufCell &c = g.at(at);
  const double M = at.in(), N = st::buf_n(at.n);
  ImGui::Text("%s  N %g", buf_row_name(at.r).c_str(), N);
  ImGui::BulletText("满仓: %g%% 池内只数; 留仓优先占位, 过线的不足即部分空仓", M * 100.0);
  ImGui::BulletText("建仓: 秩进前 %g%%, 按秩补空位", M * 100.0);
  ImGui::BulletText("清仓: 秩跌出前 %.0f%%", 100.0 * at.out());
  ImGui::BulletText("留仓随价漂移, 偏离目标权超过总仓位 %g%% 才调回 (超配减 / 欠配补)", rule::kRebalBand * 100.0);
  ImGui::BulletText("封板不买也不卖");
  ImGui::Separator();
  if (!c.ok())
    ImGui::TextDisabled("日均 %.1f 只 (< %.0f, 不比较)", c.hold, kBufMinHold);
  ImGui::Text("毛 %+.1f  成本 %.1f  净 %+.1f  (%%/年)", 100.0 * c.pnl.gross * c.pnl.ppy, 100.0 * c.pnl.cost * c.pnl.ppy, 100.0 * c.pnl.ann());
  ImGui::Text("换手 %.0f 倍/年  日均 %.1f 只", c.pnl.turn(), c.hold);
}

// ============================================================================
// 持有期控件
// ============================================================================
constexpr ImVec4 kColHoldAt(0.45f, 0.75f, 1.f, 1.f), kColHoldPx(1.f, 0.78f, 0.40f, 1.f); // 开 / 清仓: 时点 / 价

float hold_pts_line(const HoldPts &p, bool draw) {
  constexpr float kSep = 4.f;
  struct Piece {
    const char *s;
    const ImVec4 *c; // nullptr = 灰字
    float gap;       // 与前一段的间距
  };
  const Piece ps[] = {{"开仓:", nullptr, 0.f}, {p.open.at.c_str(), &kColHoldAt, kSep}, {"@", nullptr, kSep}, {p.open.price.c_str(), &kColHoldPx, kSep}, {", 清仓:", nullptr, 0.f}, {p.close.at.c_str(), &kColHoldAt, kSep}, {"@", nullptr, kSep}, {p.close.price.c_str(), &kColHoldPx, kSep}};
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
  const int n = ft.y.holds.n;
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

void hold_help(const FeatureTable &ft, rule::HoldId cur) {
  ImGui::AlignTextToFramePadding();
  ImGui::TextDisabled("(?)");
  if (!ImGui::IsItemHovered())
    return;
  const auto tint = [](float a) { return ImGui::GetColorU32(ImVec4(kit::theme::kAcc.x, kit::theme::kAcc.y, kit::theme::kAcc.z, a)); };
  const auto center = [](const char *s) { ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.f, ImGui::GetContentRegionAvail().x - ImGui::CalcTextSize(s).x) * 0.5f); };
  static constexpr const char *kOn = "✓", *kOff = "—"; // 同 Market 状态行的路由表
  const auto mark = [](bool ok) { ImGui::TextColored(kit::status_color(ok ? state::TaskStatus::Kind::Ready : state::TaskStatus::Kind::Muted), "%s", ok ? kOn : kOff); };
  ImGui::BeginTooltip();
  ImGui::TextUnformatted("信号频率 vs 持有频率");
  if (ImGui::BeginTable("##hold_matrix", 1 + rule::kHoldCount, ImGuiTableFlags_SizingFixedFit)) {
    ImGui::TableSetupColumn("层");
    std::string names[rule::kHoldCount];
    for (int h = 0; h < rule::kHoldCount; ++h) {
      names[h] = hold_name(static_cast<rule::HoldId>(h));
      ImGui::TableSetupColumn(names[h].c_str());
    }
    kit::head_row();
    for (const FactorLevel &l : kFactorLevels) {
      const bool row = l.id == ft.lv;
      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      if (row)
        ImGui::TextColored(kit::theme::kAcc, "%s", l.name);
      else
        ImGui::TextUnformatted(l.name);
      for (int h = 0; h < rule::kHoldCount; ++h) {
        ImGui::TableNextColumn();
        const bool col = h == cur;
        if (row || col)
          ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, tint(row && col ? 0.35f : 0.10f));
        const bool ok = hold_ok(static_cast<rule::HoldId>(h), l.geo());
        center(ok ? kOn : kOff);
        mark(ok);
      }
    }
    ImGui::EndTable();
  }
  mark(true);
  ImGui::SameLine();
  ImGui::TextDisabled("支持 (有标签, 能评能搜)");
  mark(false);
  ImGui::SameLine();
  ImGui::TextDisabled("不支持 (分钟型短于行长 / 日层无 close / T+2 起须行长 ≥ %dm)", rule::kMultiRowMin);
  ImGui::EndTooltip();
}

} // namespace alpha::gui
