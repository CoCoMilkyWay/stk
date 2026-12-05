// FactorView — 见头文件
#include "gui/task_alpha/ui/FactorView.hpp"
#include "gui/Tasks.hpp"          // StatusColor
#include "gui/util/Sparkline.hpp" // kSparkPosColor / kSparkNegColor (热力图色)
#include "gui/util/Tip.hpp"
#include "imgui_internal.h" // ImRect / ImLerp

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <iterator>
#include <utility>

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
  if (!ImGui::BeginTable("##hold_stat", static_cast<int>(std::size(kCols)), ImGuiTableFlags_SizingStretchSame | ImGuiTableFlags_BordersInnerV))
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
  const double spy = fs::span_per_year(h);
  out.amt = amt_in(e.lob, amt) ? amt : kAmtFixed;
  for (int r = 0; r < fs::kBufRowN; ++r)
    for (int n = 0; n < fs::kBufs; ++n) {
      BufCell &c = out.c[r][n];
      c.gross = fs::per_period(h, b.ret[r][n]) * spy;
      c.cost = fs::cost_period(h, b.flow[r][n], out.amt, fee) * spy;
      c.net = c.gross - c.cost;
      c.turn = fs::turn_annual(h, b.flow[r][n]);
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

BufAt buf_heat(const char *id, const BufGrid &g, BufMetric m, ImVec2 size, bool labels, double span) {
  assert(span == 0.0 || m == BufMetric::Gross || m == BufMetric::Net);
  constexpr int R = fs::kBufRowN, NB = fs::kBufs;
  // 色位 ∈ [0, 1] (有效本; 名次同值按先后): t[r][n] < 0 = 无效
  double t[R][NB];
  std::vector<std::pair<double, int>> ok;
  for (int r = 0; r < R; ++r)
    for (int n = 0; n < NB; ++n)
      if (buf_ok(g.c[r][n]))
        ok.push_back({buf_score(g.c[r][n], m), r * NB + n});
      else
        t[r][n] = -1.0;
  std::sort(ok.begin(), ok.end());
  for (size_t i = 0; i < ok.size(); ++i)
    t[ok[i].second / NB][ok[i].second % NB] = span > 0.0      ? std::clamp(0.5 + 0.5 * ok[i].first / span, 0.0, 1.0)
                                              : ok.size() > 1 ? static_cast<double>(i) / static_cast<double>(ok.size() - 1)
                                                              : 0.5;
  const ImVec4 mid(0.30f, 0.30f, 0.30f, 1.f);
  const auto color = [&](double x) {
    if (x < 0)
      return ImGui::GetColorU32(ImVec4(0.14f, 0.14f, 0.14f, 1.f));
    return ImGui::GetColorU32(x < 0.5 ? ImLerp(kSparkNegColor, mid, static_cast<float>(x * 2)) : ImLerp(mid, kSparkPosColor, static_cast<float>(x * 2 - 1)));
  };
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::InvisibleButton(id, size);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  // 版式恒一: 横 = 缓冲率 (左 N = 0 … 右 N = 1), 纵 = 持仓率行 (上 前 1% … 下 前 20%); labels: 上一行 = N, 左一列 = 持仓率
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
  const bool hov = ImGui::IsItemHovered();
  const float inset = labels ? 1.f : 0.f;
  for (int r = 0; r < R; ++r)
    for (int n = 0; n < NB; ++n) {
      const ImRect q = rect(r, n);
      dl->AddRectFilled(q.Min, ImVec2(q.Max.x - inset, q.Max.y - inset), color(t[r][n]));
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

} // namespace GUI::Alpha
