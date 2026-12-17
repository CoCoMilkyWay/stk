// FactorView — 见头文件
#include "gui/task_alpha/ui/FactorView.hpp"
#include "factor/Expr.hpp"        // kOps / op_index (表达式着色)
#include "features/TimeIndex.hpp" // 日内轴 (L_1min 分钟 → 钟点)
#include "gui/Tasks.hpp"          // StatusColor
#include "gui/util/Sparkline.hpp" // kSparkPosColor / kSparkNegColor (热力图色)
#include "gui/util/Tip.hpp"
#include "imgui_internal.h" // ImRect / ImLerp

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <iterator>
#include <limits>
#include <string>
#include <vector>

namespace GUI::Alpha {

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

ImU32 group_bg(Group g) { return ImGui::GetColorU32(group_info(g).bg); }

namespace {
constexpr Grade line(double bad, double good) { return {Grade::Line, bad, good}; }
constexpr Grade band(double a, double b) { return {Grade::Band, a, b}; }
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
namespace fs = factor::stat;
constexpr Metric kMetrics[kMetricN] = {
    {M::Val, G::Cover, "val%", "有效率: 有值格 / 在池格", "[0, 100]", "越大", "%.1f", [](const HS &, const FR &r) { return static_cast<double>(r.valid_pct); }, line(90, 100)},
    {M::Rank, G::Cover, "rank%", "可秩率: 可秩格 / 有值格 (并列不超一组)", "[0, 100]", "越大", "%.1f", [](const HS &, const FR &r) { return static_cast<double>(r.rank_pct); }, line(60, 90)},
    {M::Trig, G::Cover, "trig%", "触发率: 有仓行 / 可评行", "[0, 100]", "越大", "%.1f", [](const HS &h, const FR &) { return 100.0 * fs::trigger_of(h); }, line(80, 90)},
    {M::Util, G::Cover, "util%", "利用率: 每端只数 / 满仓只数", "[0, ∞)", "≈ 100", "%.1f", [](const HS &h, const FR &) { return 100.0 * fs::util_of(h); }, band(80, 120)},
    {M::Mono, G::Shape, "mono", "分层单调性", "[-1, 1]", "越大, 1 严格单调", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.mono); }, line(0.9, 1)},
    {M::Med, G::Score, "med", "滚动窗 mono 的中位 (窗 = 评估期 / 10; 挑父行代表权重)", "[-1, 1]", "越大", "%+.4f", [](const HS &h, const FR &r) { return r.roll_of(h).med; }, line(0.5, 0.8)},
    {M::LsAnn, G::LS, "LS%", "日净值多空复利年化 %", "(-∞, ∞)", "越大", "%+.1f", [](const HS &h, const FR &) { return 100.0 * h.ann; }, line(10, 50)},
    {M::LsSr, G::LS, "SR", "日净值多空 Sharpe", "(-∞, ∞)", "越大", "%+.2f", [](const HS &h, const FR &) { return static_cast<double>(h.sharpe); }, line(5, 10)},
    {M::LsMean, G::LS, "mean", "每期多空 均值", "(-∞, ∞)", "越大", "%+.5f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.mean); }},
    {M::LsSd, G::LS, "sd", "每期多空 标准差", "[0, ∞)", "越小", "%.5f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.sd); }},
    {M::LsIr, G::LS, "IR", "每期多空 均值 / 标准差", "(-∞, ∞)", "越大", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.ir); }},
    {M::LsT, G::LS, "t", "每期多空 t 值", "(-∞, ∞)", "越大, |t|>2 显著", "%+.2f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.t); }},
    {M::LsPos, G::LS, "pos", "每期多空 > 0 占比", "[0, 1]", "越大, 0.5 无信号", "%.2f", [](const HS &h, const FR &) { return static_cast<double>(h.ls.pos); }},
    {M::LsBeta, G::LS, "β", "每期多空 对市场 β", "(-∞, ∞)", "越近 0", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.beta); }},
    {M::Top, G::LS, "G20%", "做多 G20 的满仓年化超额 %", "(-∞, ∞)", "越大", "%+.1f", [](const HS &h, const FR &) { return 100.0 * fs::end_period(h, fs::kTop) * fs::span_per_year(h); }},
    {M::Bot, G::LS, "G1%", "做多 G1 的满仓年化超额 %", "(-∞, ∞)", "越小", "%+.1f", [](const HS &h, const FR &) { return 100.0 * fs::end_period(h, fs::kBot) * fs::span_per_year(h); }},
    {M::RicMean, G::RIC, "mean", "rIC 均值", "[-1, 1]", "越大", "%+.4f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.mean); }, line(0.03, 0.05)},
    {M::RicSd, G::RIC, "sd", "rIC 标准差", "[0, 1]", "越小", "%.4f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.sd); }},
    {M::RicIr, G::RIC, "IR", "rIC 均值 / 标准差", "(-∞, ∞)", "越大", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.ir); }, line(0, 0.3)},
    {M::RicT, G::RIC, "t", "rIC t 值", "(-∞, ∞)", "越大, |t|>2 显著", "%+.2f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.t); }},
    {M::RicPos, G::RIC, "pos", "rIC > 0 占比", "[0, 1]", "越大, 0.5 无信号", "%.2f", [](const HS &h, const FR &) { return static_cast<double>(h.ric.pos); }, line(0.5, 0.7)},
    {M::RacMean, G::RAC, "mean", "rAC 均值", "[-1, 1]", "越大", "%+.3f", [](const HS &h, const FR &) { return static_cast<double>(h.rac.mean); }, line(0.8, 1), true},
    {M::RacSd, G::RAC, "sd", "rAC 标准差", "[0, 1]", "越小", "%.4f", [](const HS &h, const FR &) { return static_cast<double>(h.rac.sd); }, {}, true},
    {M::Turn, G::Turn, "turn", "LS 年化单边换手 (倍/年)", "[0, ∞)", "越小", "%.0f", [](const HS &h, const FR &r) { return fs::turn_annual(h, r.turn_of(h).lv[0]); }, line(1000, 100)},
    {M::N, G::Sample, "n", "有效行数", "[0, T]", "越大, <3 标签侧空", "%.0f", [](const HS &h, const FR &) { return static_cast<double>(h.n); }},
    {M::NRac, G::Sample, "n_rac", "rAC 可算行数", "[0, T]", "越大, <3 rAC 空", "%.0f", [](const HS &h, const FR &) { return static_cast<double>(h.n_rac); }},
};
constexpr bool metrics_ok() {
  for (int i = 0; i < kMetricN; ++i) {
    const Metric &m = kMetrics[i];
    if (static_cast<int>(m.id) != i || (m.grade.kind == Grade::Line && m.grade.a == m.grade.b) || (m.grade.kind == Grade::Band && !(m.grade.a < m.grade.b)))
      return false;
  }
  return true;
}
static_assert(metrics_ok(), "kMetrics 顺序须与 MetricId 一致; 着色区间: Line 两端不等, Band a < b");

bool has_value(const HS &h, const Metric &m) { return m.group == Group::Sample || (m.lag ? h.n_rac : h.n) >= 3; }

ImVec4 bad_good(float t) {
  const ImVec4 bad = StatusColor(TaskStatus::Kind::Error), mid = ImGui::GetStyleColorVec4(ImGuiCol_Text), good = StatusColor(TaskStatus::Kind::Ready);
  return t < 0.5f ? ImLerp(bad, mid, t * 2.f) : ImLerp(mid, good, (t - 0.5f) * 2.f);
}

std::optional<ImVec4> grade_color(const Metric &m, const HS *h, const EvalStat &e) {
  if (m.grade.kind == Grade::None || !h || !has_value(*h, m))
    return std::nullopt;
  const Grade &g = m.grade;
  const double v = m.get(*h, e);
  const double t = g.kind == Grade::Line ? (v - g.a) / (g.b - g.a) : 1.0 - std::fabs(2.0 * v - g.a - g.b) / (g.b - g.a);
  return bad_good(static_cast<float>(std::clamp(t, 0.0, 1.0)));
}

void metric_cell(const HS *h, const Metric &m, const EvalStat &e, std::optional<ImVec4> color) {
  if (!h || !has_value(*h, m))
    ImGui::TextDisabled("-");
  else if (color)
    ImGui::TextColored(*color, m.fmt, m.get(*h, e));
  else
    ImGui::Text(m.fmt, m.get(*h, e));
}

void hold_stat_panel(const EvalStat &e, const HS &h) {
  assert(&h >= e.hold && &h < e.hold + e.n_hold);
  struct Cell {
    MetricId m;
    const char *label; // 面板上显示的名
  };
  struct Col {
    Group g; // 列头 = 组名, 列底色 = 组色
    Cell cells[3];
  };
  static constexpr Col kCols[] = {
      {G::RIC, {{M::RicMean, "mean"}, {M::RicT, "t"}, {M::RicPos, "> 0"}}},
      {G::LS, {{M::LsAnn, "年化%"}, {M::LsSr, "SR"}, {M::LsBeta, "β"}}},
      {G::Cover, {{M::Val, "val%"}, {M::Trig, "trig%"}, {M::Util, "util%"}}},
      {G::Shape, {{M::Mono, "mono"}, {M::Turn, "turn"}, {M::RacMean, "rAC"}}},
  };
  constexpr int kRows = static_cast<int>(std::size(kCols[0].cells));
  ImGui::TextDisabled("%s  n=%d%s", hold_name(h.hold).c_str(), h.n, h.n >= 3 ? "" : "  (有效行不足)");
  if (!ImGui::BeginTable("##hold_stat", static_cast<int>(std::size(kCols)), ImGuiTableFlags_SizingStretchSame))
    return;
  for (const Col &c : kCols)
    ImGui::TableSetupColumn(group_info(c.g).name);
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
      const Metric &m = metric(k.m);
      const float x0 = ImGui::GetCursorScreenPos().x;
      ImGui::TextDisabled("%s", k.label);
      ImGui::SameLine();
      ImGui::SetCursorScreenPos(ImVec2(x0 + lw + gap, ImGui::GetCursorScreenPos().y));
      metric_cell(&h, m, e, grade_color(m, &h, e));
      if (ImGui::IsItemHovered())
        tip("%s\n• 范围 %s\n• 最优 %s", m.desc, m.range, m.best);
    }
  }
  ImGui::EndTable();
}

// ============================================================================
// 调仓缓冲本
// ============================================================================
namespace {
// 短格式串 (热力图的格内数值 / 行名)
template <class... T>
std::string sfmt(const char *f, T... v) {
  char b[96];
  std::snprintf(b, sizeof(b), f, v...);
  return b;
}
// 本 c 在指标 m 上的分 (越大越好: 年换手取负)
double buf_score(const BufCell &c, BufMetric m) {
  switch (m) {
  case BufMetric::Turn:
    return -c.turn;
  case BufMetric::Gross:
    return c.gross;
  case BufMetric::Net:
    return c.net;
  case BufMetric::Hold:
    return c.hold;
  }
  assert(false);
  return 0.0;
}
// 本 c 在指标 m 上的格内数值
std::string buf_text(const BufCell &c, BufMetric m) {
  switch (m) {
  case BufMetric::Turn:
    return sfmt("%.0f", c.turn);
  case BufMetric::Gross:
    return sfmt("%+.0f", 100.0 * c.gross);
  case BufMetric::Net:
    return sfmt("%+.0f", 100.0 * c.net);
  case BufMetric::Hold:
    return sfmt("%.0f", c.hold);
  }
  assert(false);
  return {};
}
bool buf_ok(const BufCell &c) { return c.hold >= kBufMinHold; }
} // namespace

bool buf_grid(const EvalStat &e, const HS &h, const Fee &fee, AmtId amt, BufGrid &out) {
  if (h.n < 3)
    return false;
  const BufStat &b = e.buf_of(h);
  out.amt = amt;
  for (int r = 0; r < fs::kBufRowN; ++r)
    for (int n = 0; n < fs::kBufs; ++n) {
      BufCell &c = out.c[r][n];
      const fs::Pnl p = fs::pnl(h, fs::per_period(h, b.ret[r][n]), b.flow[r][n], amt, fee);
      c.gross = p.gross * p.ppy, c.cost = p.cost * p.ppy, c.net = p.ann(), c.turn = p.turn();
      c.hold = b.hold[r][n];
    }
  return true;
}

BufAt buf_best(const BufGrid &g, BufMetric by) {
  BufAt b;
  for (int r = 0; r < fs::kBufRowN; ++r)
    for (int n = 0; n < fs::kBufs; ++n)
      if (buf_ok(g.c[r][n]) && (b.r < 0 || buf_score(g.c[r][n], by) > buf_score(g.at(b), by)))
        b = {r, n};
  return b;
}

std::string buf_row_name(int r) { return sfmt("前 %g%%", fs::kBufRatios[r] * 100.0); }

BufAt buf_heat(const BufGrid &g, BufMetric m, ImVec2 size, bool labels) {
  constexpr int R = fs::kBufRowN, NB = fs::kBufs;
  // 毛 / 净多头: 以 0 为中性 ±kBufColorSpan 饱和 (负绿 → 中灰 → 正红) ⇄ 年换手 / 持仓只数: 恒正, 中灰 → 红按本图有效本的最大值
  const bool sym = m == BufMetric::Gross || m == BufMetric::Net;
  const auto val = [&](const BufCell &c) { return m == BufMetric::Turn ? c.turn : buf_score(c, m); };
  double top = 0.0;
  for (int r = 0; r < R; ++r)
    for (int n = 0; n < NB; ++n)
      if (buf_ok(g.c[r][n]))
        top = std::max(top, val(g.c[r][n]));
  const ImVec4 mid(0.30f, 0.30f, 0.30f, 1.f);
  const auto color = [&](const BufCell &c) {
    if (!buf_ok(c))
      return ImGui::GetColorU32(ImVec4(0.14f, 0.14f, 0.14f, 1.f));
    if (!sym)
      return ImGui::GetColorU32(ImLerp(mid, kSparkPosColor, top > 0.0 ? static_cast<float>(val(c) / top) : 0.f));
    const double x = std::clamp(val(c) / kBufColorSpan, -1.0, 1.0);
    return ImGui::GetColorU32(x < 0 ? ImLerp(mid, kSparkNegColor, static_cast<float>(-x)) : ImLerp(mid, kSparkPosColor, static_cast<float>(x)));
  };
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  const bool hov = spark_hover(size);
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
        const std::string s = buf_ok(g.c[r][n]) ? buf_text(g.c[r][n], m) : sfmt("<%.0f", kBufMinHold);
        const ImVec2 ts = ImGui::CalcTextSize(s.c_str());
        if (ts.x < cw - 2.f && ts.y < ch)
          dl->AddText(ImVec2(q.Min.x + (cw - ts.x) * 0.5f, q.Min.y + (ch - ts.y) * 0.5f), ImGui::GetColorU32(ImGuiCol_Text), s.c_str());
      }
      if (hov && q.Contains(mouse))
        hit = {r, n};
    }
  if (labels) {
    const ImU32 txt = ImGui::GetColorU32(ImGuiCol_TextDisabled);
    for (int r = 0; r < R; ++r)
      dl->AddText(ImVec2(p0.x, rect(r, 0).Min.y + (ch - lh) * 0.5f), txt, buf_row_name(r).c_str());
    for (int n = 0; n < NB; ++n) {
      const ImRect q = rect(0, n);
      const std::string s = sfmt("N %g", fs::buf_n(n));
      dl->AddText(ImVec2(q.Min.x + (cw - ImGui::CalcTextSize(s.c_str()).x) * 0.5f, p0.y), txt, s.c_str());
    }
    if (const BufAt best = buf_best(g); best.r >= 0) {
      const ImRect q = rect(best.r, best.n);
      dl->AddRect(q.Min, q.Max, ImGui::GetColorU32(ImGuiCol_Text), 0.f, 0, 2.f);
    }
  }
  return hit;
}

void buf_cell_tip(const BufGrid &g, BufAt at) {
  const BufCell &c = g.at(at);
  const double M = fs::kBufRatios[at.r], N = fs::buf_n(at.n);
  ImGui::Text("%s  N %g", buf_row_name(at.r).c_str(), N);
  ImGui::BulletText("满仓: %g%% 池内只数; 留仓优先占位, 过线的不足即部分空仓", M * 100.0);
  ImGui::BulletText("建仓: 秩进前 %g%%, 按秩补空位", M * 100.0);
  ImGui::BulletText("清仓: 秩跌出前 %.0f%%", 100.0 * (1.0 - (1.0 - M) * (1.0 - N / 2)));
  ImGui::BulletText("留仓随价漂移, 偏离目标权超过总仓位 %g%% 才调回 (超配减 / 欠配补)", kRebalBand * 100.0);
  ImGui::BulletText("封板不买也不卖");
  ImGui::Separator();
  if (!buf_ok(c))
    ImGui::TextDisabled("日均 %.1f 只 (< %.0f, 不比较)", c.hold, kBufMinHold);
  ImGui::Text("毛 %+.1f  成本 %.1f  净 %+.1f  (%%/年)", 100.0 * c.gross, 100.0 * c.cost, 100.0 * c.net);
  ImGui::Text("换手 %.0f 倍/年  日均 %.1f 只", c.turn, c.hold);
}

// ============================================================================
// 持有期控件
// ============================================================================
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

void hold_help(const FeatureTable &ft, HoldId cur) {
  ImGui::AlignTextToFramePadding();
  ImGui::TextDisabled("(?)");
  if (!ImGui::IsItemHovered())
    return;
  const auto tint = [](float a) { return ImGui::GetColorU32(ImVec4(kColHead.x, kColHead.y, kColHead.z, a)); };
  const auto center = [](const char *s) { ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.f, ImGui::GetContentRegionAvail().x - ImGui::CalcTextSize(s).x) * 0.5f); };
  static constexpr const char *kOn = "✓", *kOff = "—"; // 同 Market 状态行的路由表
  const auto mark = [](bool ok) { ImGui::TextColored(StatusColor(ok ? TaskStatus::Kind::Ready : TaskStatus::Kind::Muted), "%s", ok ? kOn : kOff); };
  ImGui::BeginTooltip();
  ImGui::TextUnformatted("信号频率 vs 持有频率");
  if (ImGui::BeginTable("##hold_matrix", 1 + kHoldCount, ImGuiTableFlags_SizingFixedFit)) {
    ImGui::TableSetupColumn("层");
    std::string names[kHoldCount];
    for (int h = 0; h < kHoldCount; ++h) {
      names[h] = hold_name(static_cast<HoldId>(h));
      ImGui::TableSetupColumn(names[h].c_str());
    }
    ImGui::TableHeadersRow();
    for (const FactorLevel &l : kFactorLevels) {
      const bool row = l.id == ft.lv;
      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      if (row)
        ImGui::TextColored(kColHead, "%s", l.name);
      else
        ImGui::TextUnformatted(l.name);
      for (int h = 0; h < kHoldCount; ++h) {
        ImGui::TableNextColumn();
        const bool col = h == cur;
        if (row || col)
          ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, tint(row && col ? 0.35f : 0.10f));
        const bool ok = hold_ok(static_cast<HoldId>(h), l.geo());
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
  ImGui::TextDisabled("不支持 (分钟型短于行长 / 日层无 close / T+2 起须行长 ≥ %dm)", kMultiRowMin);
  ImGui::EndTooltip();
}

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
constexpr ImVec4 kExFeatPre(0.38f, 0.58f, 0.66f, 1.f), kExFeatCol(0.45f, 0.85f, 0.95f, 1.f);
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
    tip("整体取反: 因子值越低越做多 (以下各图都按此方向, G20 恒是做多端)");
}
void ex_op(ExPen &p, std::string_view name) {
  const int oi = factor::expr::op_index(name);
  ImVec4 c = StatusColor(TaskStatus::Kind::Error);
  if (oi >= 0) {
    const factor::expr::OpInfo &o = factor::expr::kOps[oi];
    c = o.a == factor::A::ALL ? kExOpCs : o.a == factor::A::GROUP ? kExOpGroup
                                      : o.t == factor::T::POINT   ? kExOpPoint
                                                                  : kExOpRoll;
  }
  if (p.put(name, c) && oi >= 0)
    tip("%s  %s\n%s", factor::expr::kOps[oi].name, factor::expr::kOps[oi].c_name, factor::expr::kOps[oi].note);
}
void ex_feat(ExPen &p, std::string_view f) {
  const size_t dot = f.rfind('.');
  if (dot == std::string_view::npos) {
    p.put(f, kExFeatCol);
    return;
  }
  p.put(f.substr(0, dot + 1), kExFeatPre);
  p.put(f.substr(dot + 1), kExFeatCol);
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
          tip("自由参数 %.*s: 值待 Search 定", static_cast<int>(key.size()), key.data());
        else
          tip("绑定的自由参数 %.*s%.*s: 同名各处是同一个搜索维, 值待 Search 定", static_cast<int>(key.size()), key.data(), static_cast<int>(tag.size()),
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
      tip("%.*s = %s\n(复用的子式, 定义见「其中」)", static_cast<int>(x.name.size()), x.name.data(), def.c_str());
    }
    return;
  }
  if (!x.op) {
    ex_feat(p, x.name);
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
      tip("复用的子式: 式中各处写此名的都是这一式");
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
  const bool hov = ImGui::IsItemHovered();
  const ImVec2 max_size(std::numeric_limits<float>::max(), ImGui::GetMainViewport()->WorkSize.y * 0.8f);
  if (hov) {
    ImGui::SetMouseCursor(ImGuiMouseCursor_Hand);
    if (ImGui::IsMouseClicked(ImGuiMouseButton_Left))
      ImGui::OpenPopup(kCard);
  }
  if (hov && !ImGui::IsPopupOpen(kCard)) {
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

// ============================================================================
// 日内轴
// ============================================================================

namespace {
constexpr double kAmEnd = MORNING_END_MIN, kPmStart = AFTERNOON_START_MIN; // 11:30 / 13:00
// L_1min 第 m 分钟的起始钟点 (分钟)
double clock_of(int m) {
  const ClockTime c = L_1min_to_Clock(static_cast<size_t>(m));
  return c.hour * 60.0 + c.minute;
}
} // namespace

double tod_x(double c) {
  if (c <= kAmEnd)
    return c;
  return c >= kPmStart ? c - (kPmStart - kAmEnd) + kTodLunch : kAmEnd + (c - kAmEnd) / (kPmStart - kAmEnd) * kTodLunch;
}
double tod_clock(double x) { return x <= kAmEnd ? x : x >= kAmEnd + kTodLunch ? x - kTodLunch + (kPmStart - kAmEnd)
                                                                              : kAmEnd; }
double tod_lo() { return tod_x(MORNING_START_MIN); }
double tod_hi() { return tod_x(clock_of(kSegMax - 1) + 1.0); }
TodSpan tod_span(const Geo &g, int t0, int t1) { return {tod_x(clock_of(t0 ? g.minute(t0 - 1) + 1 : 0)), tod_x(clock_of(g.minute(t1)) + 1.0)}; }

} // namespace GUI::Alpha
