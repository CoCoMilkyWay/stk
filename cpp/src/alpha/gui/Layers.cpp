#include "alpha/gui/Layers.hpp"
#include "lib/kit/chart/DayAxis.hpp" // kit::DayAxis (日轴刻度); 经 Chart.hpp: kit::ThinPlot

#include "implot_internal.h" // GImPlot (按 ID 查上帧 item 的显隐)
#include "lib/factor/stat/Contract.hpp"
#include "lib/kit/chart/Palette.hpp"
#include "lib/kit/theme/Theme.hpp"
#include "lib/math/stat/Stat.hpp"
#include "lib/rule/Annual.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <limits>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

namespace alpha::gui::layers {

namespace {

constexpr int K = factor::stat::kGroups;
using alpha::factors::kTails;
using alpha::factors::layer_tail;
using factor::stat::end_group;
using factor::stat::kBot;
using factor::stat::kEnds;
using factor::stat::kTop;
// 组 k 是多空两端之一 (G20 / G1; LS 图例项 hover 时高亮)
constexpr bool is_end(int k) { return k == end_group(kTop) || k == end_group(kBot); }

constexpr ImVec4 kColNeutral(0.50f, 0.50f, 0.52f, 1.f);         // 中段
constexpr float kTailLayerWeight[kTails] = {1.0f, 0.75f, 0.5f}; // 尾部分层线宽 (组线 1.2): 越极端越细
constexpr float kTailLsWeight[kTails] = {2.0f, 1.5f, 1.0f};     // 尾部 LS 线宽 (LS 2.5): 同上
constexpr float kTailFillAlpha[kTails] = {0.08f, 0.15f, 0.24f}; // 相邻尾部分层线间色带 alpha: 越极端越重, 但不盖线
constexpr float kColEdge = 2.f;                                 // 两端各留几组显色
constexpr float kColGain = 8.f;                                 // tanh 增益: 越大台阶越陡 (8 → 台阶上相邻组 ~0.84 / ~0.5 / ~0.16)
constexpr float kColRamp = 0.3f;                                // 线性底坡占比: 中段色度 ≈ kColRamp·|s|, 中心灰起渐变

// y 范围: 显示中的分层簇 (簇 0 = 20 组恒显 + 开着的尾部级) 与显示中的 LS 线同一口径, 合并 min / max 加边; show[i] = LS 线 i 显示 (i ≥ 1 同管簇 i)
struct LayerRange {
  float y_lo, y_hi;
};
LayerRange layer_range(const LayerDerived &d, const bool *show) {
  float lo = d.lay_lo[0], hi = d.lay_hi[0];
  for (int i = 0; i < kLsLines; ++i)
    if (show[i]) {
      lo = std::min(lo, d.ls_lo[i]), hi = std::max(hi, d.ls_hi[i]);
      if (i)
        lo = std::min(lo, d.lay_lo[i]), hi = std::max(hi, d.lay_hi[i]);
    }
  const float margin = (hi > lo ? hi - lo : 1.f) * 0.03f;
  return {lo - margin, hi + margin};
}

// 截面柱 / 分布两栏的槽位 (同一份, 两栏逐槽对齐): 20 组在共享 y 范围里均匀排 (G1 下 … G20 上);
// 开着的尾部级 (show[1 + j]) 两端各加一槽: 底端排 G1 之下, 顶端排 G20 之上, 越极端越靠外; hover[i] = 左图图例项 i hover → 该项的槽描白边
struct Slot {
  int line; // 分层线下标 (lay_ann / box)
  ImVec4 col;
  float w; // 柱宽系数
  bool hl;
  char tag[24];
};
int section_slots(const bool *show, const bool *hover, Slot *s) {
  int ns = 0;
  const auto tail = [&](int e, int j) {
    Slot &t = s[ns++];
    t = Slot{layer_tail(e, j), e == kTop ? kColTop : kColBottom, kTailLayerWeight[j], hover[1 + j], {}};
    std::snprintf(t.tag, sizeof(t.tag), "G%d 尾 %g%%", end_group(e) + 1, static_cast<double>(factor::stat::tail_frac(j)) * 100.0);
  };
  for (int j = kTails - 1; j >= 0; --j)
    if (show[1 + j])
      tail(kBot, j);
  for (int k = 0; k < K; ++k) {
    Slot &t = s[ns++];
    t = Slot{k, group_color(k), 1.f, hover[0] && is_end(k), {}};
    std::snprintf(t.tag, sizeof(t.tag), "G%d", k + 1);
  }
  for (int j = 0; j < kTails; ++j)
    if (show[1 + j])
      tail(kTop, j);
  return ns;
}

constexpr ImPlotAxisFlags kSlotAxis = ImPlotAxisFlags_NoTickLabels | ImPlotAxisFlags_NoTickMarks; // 两栏的轴: 无刻度 (读数看悬停)

// 双击复位 = 回默认视野: 各图的件都落在默认视野 [x_lo, x_hi] × 共享 y 范围内, 补它的两角作拟合点, 拟合 (FitPadding 0) 即恰回默认;
// 三图 y 经 LinkRows 同一份, 在哪张图上双击都不把别的图挤出视野. 本图 Setup 之后调
void fit_default(double x_lo, double x_hi, const LayerRange &year) {
  if (!ImPlot::BeginItem("##fit"))
    return;
  if (ImPlot::FitThisFrame()) {
    ImPlot::FitPoint(ImPlotPoint(x_lo, year.y_lo));
    ImPlot::FitPoint(ImPlotPoint(x_hi, year.y_hi));
  }
  ImPlot::EndItem();
}

// 鼠标所在的槽 (−1 = 不在本图)
int hovered_slot(const LayerRange &year, int ns) {
  if (!ImPlot::IsPlotHovered())
    return -1;
  return std::clamp(static_cast<int>(std::floor((ImPlot::GetPlotMousePos().y - year.y_lo) / (year.y_hi - year.y_lo) * ns)), 0, ns - 1);
}

// 两栏共用的悬停卡 (同一槽在哪栏悬停都一样): 头 = 组名 (组色) · 窗口年化 · 窗口; 下 = 窗口内日收益的读数, 两对一行
void slot_tip(const LayerDerived &d, const Slot &s, int cursor_day) {
  const LayerBox &b = d.box[s.line];
  const float ann = d.lay_ann[s.line][static_cast<size_t>(cursor_day)];
  const auto signed_col = [](float v) { return v > 0.f ? kit::kUp : v < 0.f ? kit::kDn
                                                                            : kit::theme::kText; };
  ImGui::BeginTooltip();
  ImGui::TextColored(s.col, "%s", s.tag);
  ImGui::SameLine();
  if (std::isnan(ann))
    ImGui::TextColored(kit::kDn, "爆仓");
  else
    ImGui::TextColored(signed_col(ann), "年化 %+.1f%%", ann);
  ImGui::SameLine();
  if (cursor_day == d.days && d.win == d.days)
    ImGui::TextDisabled("全段");
  else
    ImGui::TextDisabled("光标前 %d 日", std::min(cursor_day, d.win));
  if (b.n) {
    ImGui::Separator();
    ImGui::TextDisabled("日收益");
    ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(ImGui::GetFontSize() * 0.5f, 1.f));
    if (ImGui::BeginTable("##slot_tip", 4, ImGuiTableFlags_SizingFixedFit)) {
      const auto cell = [&](const char *k, float v, bool pct) {
        char t[24];
        std::snprintf(t, sizeof(t), pct ? "%+.2f%%" : "%+.2f", v);
        ImGui::TableNextColumn();
        ImGui::TextColored(kit::theme::kDim, "%s", k);
        ImGui::TableNextColumn();
        ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.f, ImGui::GetContentRegionAvail().x - ImGui::CalcTextSize(t).x));
        ImGui::TextColored(pct ? signed_col(v) : kit::theme::kText, "%s", t);
      };
      cell("均值", b.mean, true), cell("中位", b.q[3], true);
      cell("P5", b.q[1], true), cell("P95", b.q[5], true);
      cell("P1", b.q[0], true), cell("P99", b.q[6], true);
      cell("最差", b.lo, true), cell("最好", b.hi, true);
      cell("偏度", b.skew, false), cell("超额峰度", b.kurt, false);
      ImGui::EndTable();
    }
    ImGui::PopStyleVar();
  }
  ImGui::EndTooltip();
}

// 中栏: 光标日截面 = 各分层线在光标日的值 (与左图同一量) 的横柱; 柱色按组号, 柱长非单调即分层破绽. 须在 plot_layers 的子图内调 (y 由 LinkRows 跟左图)
void plot_section(const LayerDerived &d, const LayerRange &year, const bool *show, const bool *hover, int cursor_day) {
  if (!ImPlot::BeginPlot("##section", ImVec2(), ImPlotFlags_NoMenus | ImPlotFlags_NoLegend))
    return;
  ImPlot::SetupAxes(nullptr, nullptr, kSlotAxis | ImPlotAxisFlags_NoGridLines, kSlotAxis);
  Slot s[kLayerLines];
  const int ns = section_slots(show, hover, s);
  float v[kLayerLines], v_lo = 0.f, v_hi = 0.f; // 含 0 (柱从 0 起)
  for (int i = 0; i < ns; ++i) {
    v[i] = d.lay_ann[s[i].line][static_cast<size_t>(cursor_day)];
    v_lo = std::min(v_lo, v[i]), v_hi = std::max(v_hi, v[i]);
  }
  const float margin = (v_hi > v_lo ? v_hi - v_lo : 1.f) * 0.03f;
  follow_limits(ImAxis_X1, v_lo - margin, v_hi + margin);
  fit_default(v_lo - margin, v_hi + margin, year);
  const double zero = 0.0;
  ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
  ImPlot::PlotInfLines("##zero", &zero, 1);
  const double slot = (year.y_hi - year.y_lo) / ns; // y 范围均分 ns 槽
  for (int i = 0; i < ns; ++i) {                    // 逐线一柱: PlotBars 一次只能一色; 已爆仓的线无柱
    if (std::isnan(v[i]))
      continue;
    const double x = v[i], y = year.y_lo + (i + 0.5) * slot;
    ImPlot::SetNextFillStyle(s[i].col);
    if (s[i].hl)
      ImPlot::SetNextLineStyle(kColLS, kHiScale);
    char id[16];
    std::snprintf(id, sizeof(id), "##b%d", s[i].line);
    ImPlot::PlotBars(id, &x, &y, 1, slot * 0.8 * s[i].w, ImPlotBarsFlags_Horizontal);
  }
  if (const int i = hovered_slot(year, ns); i >= 0)
    slot_tip(d, s[i], cursor_day);
  ImPlot::EndPlot();
}

constexpr double kBoxQs[kBoxQn] = {0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99};

// 各分层线在光标日窗口 [max(0, c − win), c) 内的日收益分布 (%; 与截面柱同一区间, 窗口拉满 + 光标在末日 = 全段)
void box_layers(LayerDerived &d, int cursor_day) {
  if (d.box_day == cursor_day && d.box_win == d.win)
    return;
  d.box_day = cursor_day, d.box_win = d.win;
  const size_t c = static_cast<size_t>(cursor_day), w = static_cast<size_t>(d.win), a = c < w ? 0 : c - w;
  std::vector<double> v;
  for (int i = 0; i < kLayerLines; ++i) {
    LayerBox &b = d.box[i];
    b = LayerBox{};
    const float *r = d.lay_ret[i].data();
    v.assign(r + a, r + c);
    if (v.empty())
      continue;
    for (double &x : v)
      x *= 100.0;
    std::sort(v.begin(), v.end());
    b.n = static_cast<int>(v.size());
    for (int j = 0; j < kBoxQn; ++j)
      b.q[j] = static_cast<float>(math::quantile_sorted(std::span<const double>(v), kBoxQs[j]));
    b.lo = static_cast<float>(v.front()), b.hi = static_cast<float>(v.back());
    double s = 0.0;
    for (const double x : v)
      s += x;
    const double mu = s / static_cast<double>(v.size());
    double m2 = 0.0, m3 = 0.0, m4 = 0.0;
    for (const double x : v) {
      const double e = x - mu, e2 = e * e;
      m2 += e2, m3 += e2 * e, m4 += e2 * e2;
    }
    m2 /= static_cast<double>(v.size()), m3 /= static_cast<double>(v.size()), m4 /= static_cast<double>(v.size());
    b.mean = static_cast<float>(mu);
    if (m2 > 0.0)
      b.skew = static_cast<float>(m3 / (m2 * std::sqrt(m2))), b.kurt = static_cast<float>(m4 / (m2 * m2) - 3.0);
  }
}

// 右栏: 光标日窗口内各分层线的日收益分布 (%), 槽位与截面柱逐槽对齐; 一线一条横向箱须:
//   细须 P1–P99, 粗须 P5–P95, 箱 P25–P75 (组色), 白竖线 = 中位, 白圈 = 均值; x 视野 0 恒居中, 半宽盖住各槽 P1–P99 (左右尾长短直接可比); 极值只进悬停卡
void plot_dist(const LayerDerived &d, const LayerRange &year, const bool *show, const bool *hover, int cursor_day) {
  if (!ImPlot::BeginPlot("##dist", ImVec2(), ImPlotFlags_NoMenus | ImPlotFlags_NoLegend))
    return;
  ImPlot::SetupAxes(nullptr, nullptr, kSlotAxis | ImPlotAxisFlags_NoGridLines, kSlotAxis);
  Slot s[kLayerLines];
  const int ns = section_slots(show, hover, s);
  float x_lo = 0.f, x_hi = 0.f;
  for (int i = 0; i < ns; ++i)
    if (const LayerBox &b = d.box[s[i].line]; b.n)
      x_lo = std::min(x_lo, b.q[0]), x_hi = std::max(x_hi, b.q[kBoxQn - 1]);
  const double half = std::max(std::max(-x_lo, x_hi), 1e-3f) * 1.03; // 0 恒居中: 半宽 = 最远的 P1 / P99 + 边
  follow_centered(ImAxis_X1, half);
  fit_default(-half, half, year);
  const double zero = 0.0;
  ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
  ImPlot::PlotInfLines("##zero", &zero, 1);
  const double slot = (year.y_hi - year.y_lo) / ns;
  if (ImPlot::BeginItem("##box")) {
    ImDrawList *dl = ImPlot::GetPlotDrawList();
    const ImU32 white = ImGui::GetColorU32(kColLS);
    for (int i = 0; i < ns; ++i) {
      const LayerBox &b = d.box[s[i].line];
      if (!b.n)
        continue;
      const double y = year.y_lo + (i + 0.5) * slot;
      const float yc = ImPlot::PlotToPixels(0.0, y).y, ht = std::max(1.f, 0.5f * std::abs(ImPlot::PlotToPixels(0.0, y + slot * 0.8 * s[i].w).y - yc));
      const auto px = [](float x) { return ImPlot::PlotToPixels(static_cast<double>(x), 0.0).x; };
      const ImU32 col = ImGui::ColorConvertFloat4ToU32(s[i].col), faint = ImGui::ColorConvertFloat4ToU32(ImVec4(s[i].col.x, s[i].col.y, s[i].col.z, 0.5f));
      dl->AddLine(ImVec2(px(b.q[0]), yc), ImVec2(px(b.q[6]), yc), faint, 1.f);
      dl->AddLine(ImVec2(px(b.q[1]), yc), ImVec2(px(b.q[5]), yc), col, 2.f);
      dl->AddRectFilled(ImVec2(px(b.q[2]), yc - ht), ImVec2(px(b.q[4]), yc + ht), col);
      if (s[i].hl)
        dl->AddRect(ImVec2(px(b.q[2]) - 1.f, yc - ht - 1.f), ImVec2(px(b.q[4]) + 1.f, yc + ht + 1.f), white, 0.f, 0, kHiScale);
      dl->AddLine(ImVec2(px(b.q[3]), yc - ht), ImVec2(px(b.q[3]), yc + ht), white, 1.5f);
      dl->AddCircle(ImVec2(px(b.mean), yc), 2.5f, white, 0, 1.f);
    }
    ImPlot::EndItem();
  }
  if (const int i = hovered_slot(year, ns); i >= 0)
    slot_tip(d, s[i], cursor_day);
  ImPlot::EndPlot();
}

} // namespace

ImVec4 lerp_color(float t) {
  constexpr float mid = 1.f - kColEdge * 2.f / static_cast<float>(K - 1); // 台阶中心 = 从边数第 kColEdge + 1 组的 |s|
  const auto step = [](float a) { return 0.5f * (1.f + std::tanh(kColGain * (a - mid))); };
  const float s = (t - 0.5f) * 2.f, a = std::abs(s);
  const float w = kColRamp * a + (1.f - kColRamp) * (step(a) - step(0.f)) / (step(1.f) - step(0.f));
  const ImVec4 &c = s < 0.f ? kColBottom : kColTop;
  return ImVec4(kColNeutral.x + (c.x - kColNeutral.x) * w, kColNeutral.y + (c.y - kColNeutral.y) * w, kColNeutral.z + (c.z - kColNeutral.z) * w, 1.f);
}
ImVec4 group_color(int k) { return lerp_color(static_cast<float>(k) / static_cast<float>(K - 1)); }

CompactLegend::CompactLegend() {
  ImPlot::PushStyleVar(ImPlotStyleVar_LegendPadding, ImVec2(4.f, 2.f));
  ImPlot::PushStyleVar(ImPlotStyleVar_LegendInnerPadding, ImVec2(2.f, 2.f));
  ImPlot::PushStyleVar(ImPlotStyleVar_LegendSpacing, ImVec2(2.f, 0.f));
}
CompactLegend::~CompactLegend() { ImPlot::PopStyleVar(3); }

void follow_limits(ImAxis ax, double lo, double hi) {
  static std::unordered_map<ImGuiID, ImPlotRange> last;
  assert(GImPlot->CurrentPlot);
  ImPlotRange &r = last[ImHashData(&ax, sizeof(ax), GImPlot->CurrentPlot->ID)];
  const bool changed = r.Min != lo || r.Max != hi;
  r = ImPlotRange(lo, hi);
  ImPlot::SetupAxisLimits(ax, lo, hi, changed ? ImPlotCond_Always : ImPlotCond_Once);
}

void follow_centered(ImAxis ax, double half) {
  struct Lim {
    double target, lo, hi;
  };
  static std::unordered_map<ImGuiID, Lim> last; // 节点式容器: 元素地址跨 rehash 不变, 可作 link 指针
  assert(GImPlot->CurrentPlot && half > 0.0);
  Lim &l = last[ImHashData(&ax, sizeof(ax), GImPlot->CurrentPlot->ID)];
  const double h = l.target != half ? half : std::max(std::abs(l.lo), std::abs(l.hi));
  l = Lim{half, -h, h};
  ImPlot::SetupAxisLinks(ax, &l.lo, &l.hi);
}

bool plot_changed(const char *title, ImGuiID key) {
  static std::unordered_map<ImGuiID, ImGuiID> last;
  if (ImPlotPlot *p = ImPlot::GetPlot(title)) // 首帧还没这张图 → 只看数据键
    for (int i = 0; i < p->Items.GetItemCount(); ++i) {
      const ImPlotItem &it = *p->Items.GetItemByIndex(i);
      key = ImHashData(&it.Show, sizeof(it.Show), ImHashData(&it.ID, sizeof(it.ID), key));
    }
  const auto [it, fresh] = last.try_emplace(ImGui::GetID(title), key);
  if (!fresh && it->second == key)
    return false;
  it->second = key;
  return true;
}

void fit_on_change(const char *title, ImGuiID key, std::initializer_list<ImAxis> axes) {
  if (plot_changed(title, key))
    for (const ImAxis ax : axes)
      ImPlot::SetNextAxisToFit(ax);
}

void empty_plot(const char *title, const ImVec2 &size, const char *hint) {
  kit::ThinPlot tp;
  if (ImPlot::BeginPlot(title, size, ImPlotFlags_NoLegend | ImPlotFlags_NoMenus)) {
    ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_NoDecorations, ImPlotAxisFlags_NoDecorations);
    ImPlot::SetupAxesLimits(0, 1, 0, 1, ImPlotCond_Always);
    kit::thin_setup();
    ImPlot::PlotText(hint, 0.5, 0.5);
    kit::thin_end();
  }
}

// 前缀对数和 cum[c] = Σ_{d<c} ln(1 + r_d); 某日 r_d ≤ −100% (单只级尾部 / LS 空头暴涨) = 爆仓, 该线此后 NaN 不画; LS Sharpe = 日收益 Daily (lib/rule/Annual.hpp, 全仓同一口径)
void derive_layers(LayerDerived &d, std::vector<base::Ymd> dates, const float *const *lay, const float *const *ls, const float *turn) {
  d = LayerDerived{};
  d.days = static_cast<int>(dates.size());
  assert(d.days >= 1);
  d.dates = std::move(dates);
  d.x_day.resize(static_cast<size_t>(d.days) + 1);
  for (int i = 0; i <= d.days; ++i)
    d.x_day[static_cast<size_t>(i)] = static_cast<float>(i);
  const auto cum_of = [&](const float *v, std::vector<double> &cum) {
    cum.assign(static_cast<size_t>(d.days) + 1, 0.0);
    for (int day = 0; day < d.days; ++day) {
      assert(!std::isnan(v[day]) && "日收益 NaN");
      if (v[day] <= -1.f) {
        std::fill(cum.begin() + day + 1, cum.end(), std::numeric_limits<double>::quiet_NaN());
        return;
      }
      cum[static_cast<size_t>(day) + 1] = cum[static_cast<size_t>(day)] + std::log1p(static_cast<double>(v[day]));
    }
  };
  for (int i = 0; i < kLayerLines; ++i) {
    d.lay_ret[i].assign(lay[i], lay[i] + d.days);
    cum_of(lay[i], d.lay_cum[i]);
  }
  for (int i = 0; i < kLsLines; ++i) {
    cum_of(ls[i], d.ls_cum[i]);
    d.ls_turn[i] = turn[i];
    rule::Daily m;
    for (int day = 0; day < d.days; ++day)
      m.add(ls[i][day]);
    d.ls_sharpe[i] = static_cast<float>(m.sharpe());
  }
}

// 第 c 日 = 窗 [max(0, c − win), c) 对数和按 win 日复利年化 × 100 % (ann_log; 起点前不足 win 日按 0 补, 全部线同一折算; win = days 即从起点累计)
void roll_layers(LayerDerived &d, int win) {
  assert(d.days >= 1 && win >= 1 && win <= d.days);
  if (d.win == win)
    return;
  d.win = win;
  const size_t n = static_cast<size_t>(d.days) + 1, w = static_cast<size_t>(win);
  const auto roll = [&](const std::vector<double> &cum, std::vector<float> &ann, float &lo, float &hi) {
    ann.resize(n);
    for (size_t c = 0; c < n; ++c) {
      const float v = static_cast<float>(100.0 * rule::ann_log(cum[c] - cum[c < w ? 0 : c - w], win));
      ann[c] = v;
      lo = std::min(lo, v), hi = std::max(hi, v); // NaN (爆仓) 不进极值
    }
  };
  std::fill(std::begin(d.lay_lo), std::end(d.lay_lo), 0.f);
  std::fill(std::begin(d.lay_hi), std::end(d.lay_hi), 0.f);
  std::fill(std::begin(d.ls_lo), std::end(d.ls_lo), 0.f);
  std::fill(std::begin(d.ls_hi), std::end(d.ls_hi), 0.f);
  for (int k = 0; k < K; ++k)
    roll(d.lay_cum[k], d.lay_ann[k], d.lay_lo[0], d.lay_hi[0]);
  for (int j = 0; j < kTails; ++j)
    for (int e = 0; e < kEnds; ++e)
      roll(d.lay_cum[layer_tail(e, j)], d.lay_ann[layer_tail(e, j)], d.lay_lo[1 + j], d.lay_hi[1 + j]);
  for (int i = 0; i < kLsLines; ++i)
    roll(d.ls_cum[i], d.ls_ann[i], d.ls_lo[i], d.ls_hi[i]);
}

// 左 3/4 时序: 20 组 + 尾部 2 × kTails 条 + 相邻尾部线间色带 + LS 系 (顶底 + kTails 条尾部), 同一 y 轴 (layer_range 按图例状态, 开关图例下一帧即重贴);
//   win < days 时先画光标日窗口 [光标 − win, 光标] 的淡色竖带 (= 右侧截面柱的取值区间); 一级尾部一个图例项 (默认隐藏) 管该级分层 + 色带 + LS + 右图截面柱;
//   光标 DragLineX 锚在交易日 (cursor_day ∈ [0, days], 整数吸附; 双击落点; 越界 → 末日); 中栏 = plot_section(光标日), 右栏 = plot_dist(光标日窗口)
void plot_layers(LayerDerived &d, bool absolute, int &cursor_day, const ImVec2 &size) {
  assert(d.win >= 1 && "先 roll_layers");
  if (cursor_day < 0 || cursor_day > d.days)
    cursor_day = d.days;
  char title[128];
  const char *mode = absolute ? "(绝对: lv)" : "(超额: lv − mkt)";
  if (d.win < d.days)
    std::snprintf(title, sizeof(title), "分层滚动 %d 日对数累计 %s###ts", d.win, mode);
  else
    std::snprintf(title, sizeof(title), "分层对数累计 %s###ts", mode);
  const int n = d.days + 1;
  float col_ratios[3] = {5.f, 1.f, 1.f};
  LayerRange year{};
  bool show[kLsLines] = {}, hover[kLsLines] = {};
  kit::ThinPlot tp;
  ImPlot::PushStyleVar(ImPlotStyleVar_PlotPadding, ImVec2(0.f, ImPlot::GetStyle().PlotPadding.y)); // 各子图横向无缝相接
  if (ImPlot::BeginSubplots("##layers", 1, 3, size, ImPlotSubplotFlags_NoTitle | ImPlotSubplotFlags_NoMenus | ImPlotSubplotFlags_NoResize | ImPlotSubplotFlags_LinkRows,
                            nullptr, col_ratios)) {
    ImVec4 legend_bg = ImPlot::GetStyleColorVec4(ImPlotCol_LegendBg); // 图例压在线上: 底色更透
    legend_bg.w *= 0.4f;
    ImPlot::PushStyleColor(ImPlotCol_LegendBg, legend_bg);
    if (ImPlot::BeginPlot(title, ImVec2(), ImPlotFlags_NoMenus)) {
      CompactLegend cl;
      { // 图例状态 → y 范围. item 按 "###id" 查 (与下面 Plot 的 label 同 ID); 不存在 = 首帧, 取默认显隐.
        // ImPlot 在 SetupFinish 才 PushOverrideID(Items.ID) 作 item 哈希种子, 这里还在 Setup 阶段, GetItem(label) 会用错种子 → 直接按同一种子哈希
        // hover = 上帧 EndPlot 记的 LegendHovered (ImPlot 自己 BeginItem 加粗同名线也读它); ImPlot 只管同名 item 的线, 组线 / 色带 / 右图截面柱按 hover 自己高亮
        ImPlotItemGroup &items = *GImPlot->CurrentItems;
        const auto look = [&](const char *id, bool dflt, bool &sh, bool &hv) {
          const ImPlotItem *it = items.GetItem(ImHashStr(id, 0, items.ID));
          sh = it ? it->Show : dflt;
          hv = it && it->Show && it->LegendHovered;
        };
        look("###ls", true, show[0], hover[0]);
        for (int j = 0; j < kTails; ++j) {
          char id[16];
          std::snprintf(id, sizeof(id), "###tls%d", j);
          look(id, false, show[1 + j], hover[1 + j]);
        }
        year = layer_range(d, show);
      }
      ImPlot::SetupAxes(nullptr, nullptr, kit::kAxisThin, kit::kAxisThin);
      kit::DayAxis day_ax{d.dates, 1.0, 0.0, {}, [&d](double v) { return kit::when_at(d.dates, std::lround(v) - 1); }}; // 日 i 的日界 = 前一日收 x = i; 读数 = 最近的日末
      setup_day_axis(day_ax);
      const double x_hi = std::max(1, d.days) * (1.0 + kCursorPad);
      follow_limits(ImAxis_X1, 0, x_hi);
      follow_limits(ImAxis_Y1, year.y_lo, year.y_hi);
      ImPlot::SetupLegend(ImPlotLocation_SouthWest, ImPlotLegendFlags_None);
      kit::thin_setup();
      fit_default(0.0, x_hi, year);
      if (d.win < d.days) { // 光标日窗口带 (先画, 不遮线)
        const ImPlotRect lim = ImPlot::GetPlotLimits();
        ImPlot::PushPlotClipRect();
        const ImVec2 p0 = ImPlot::PlotToPixels(static_cast<double>(std::max(0, cursor_day - d.win)), lim.Y.Max),
                     p1 = ImPlot::PlotToPixels(static_cast<double>(cursor_day), lim.Y.Min);
        ImPlot::GetPlotDrawList()->AddRectFilled(p0, p1, ImGui::GetColorU32(kit::theme::fade(kit::kCursor, kit::kCursorBandA)));
        ImPlot::PopPlotClipRect();
      }
      ImPlot::PushStyleVar(ImPlotStyleVar_LineWeight, 1.2f);
      for (int k = 0; k < K; ++k) { // 顶底组线 = 顶底 LS 的分层: 随 LS 图例项高亮
        const bool hl = hover[0] && is_end(k);
        ImPlot::SetNextLineStyle(group_color(k), hl ? 1.2f * kHiScale : IMPLOT_AUTO);
        char id[16];
        std::snprintf(id, sizeof(id), "##g%d", k);
        ImPlot::PlotLine(id, d.x_day.data(), d.lay_ann[k].data(), n);
      }
      ImPlot::PopStyleVar();
      // 图例 (对仗 Portfolio, 等宽字体逐列定宽): "LS <tag:4>  年化=<+8.2f>%  夏普=<+6.2f>  年换手=<7.1f>倍", 值恒为全段 (不随窗口):
      // ann_log(ls_cum 末点, days) / ls_sharpe / ls_turn; tag = 占组比例 (顶底 = 100%, 整组); 末点 NaN = 爆仓 (某日收益 ≤ −100%)
      char ll[128];
      const auto ls_label = [&](const char *tag, int i, const char *id) {
        const double a = 100.0 * rule::ann_log(d.ls_cum[i].back(), d.days);
        if (std::isnan(a))
          std::snprintf(ll, sizeof(ll), "LS %4s  年化=  爆仓    夏普=%+6.2f  年换手=%7.1f倍###%s", tag, d.ls_sharpe[i], d.ls_turn[i], id);
        else
          std::snprintf(ll, sizeof(ll), "LS %4s  年化=%+8.2f%%  夏普=%+6.2f  年换手=%7.1f倍###%s", tag, a, d.ls_sharpe[i], d.ls_turn[i], id);
      };
      ls_label("100%", 0, "ls");
      ImPlot::SetNextLineStyle(kColLS, 2.5f);
      ImPlot::PlotLine(ll, d.x_day.data(), d.ls_ann[0].data(), n);
      const ImVec4 end_col[kEnds] = {kColTop, kColBottom};
      for (int j = 0; j < kTails; ++j) { // 尾部: 一级一个图例项 (默认隐藏) 同时管该级的色带 + 两端分层线 + LS (同名 = 同一 item, 一起显隐; 图例色 = 最后画的 LS 白)
        char tag[8], id[8];
        std::snprintf(tag, sizeof(tag), "%g%%", static_cast<double>(factor::stat::tail_frac(j)) * 100.0);
        std::snprintf(id, sizeof(id), "tls%d", j);
        ls_label(tag, 1 + j, id);
        ImPlot::HideNextItem(true, ImPlotCond_Once);
        for (int e = 0; e < kEnds; ++e) { // 色带: 本级线与上一级线 (j = 0 时是该端的组线) 之间, 越极端越重
          const float *inner = (j ? d.lay_ann[layer_tail(e, j - 1)] : d.lay_ann[end_group(e)]).data();
          ImPlot::SetNextFillStyle(end_col[e], kTailFillAlpha[j] * (hover[1 + j] ? kHiScale : 1.f));
          ImPlot::PlotShaded(ll, d.x_day.data(), inner, d.lay_ann[layer_tail(e, j)].data(), n);
        }
        for (int e = 0; e < kEnds; ++e) { // 分层: 饱和顶 / 底色, 越极端越细
          ImPlot::SetNextLineStyle(end_col[e], kTailLayerWeight[j]);
          ImPlot::PlotLine(ll, d.x_day.data(), d.lay_ann[layer_tail(e, j)].data(), n);
        }
        ImPlot::SetNextLineStyle(kColLS, kTailLsWeight[j]); // LS: 同色, 越极端越细
        ImPlot::PlotLine(ll, d.x_day.data(), d.ls_ann[1 + j].data(), n);
      }
      { // 光标 (对仗 OrderFlow 的锚): 拖动跟手并吸附整日, 双击落点; 标注光标日期 + LS 线在该日的值
        double cx = cursor_day;
        if (ImPlot::DragLineX(0, &cx, kit::kCursor, 2.f))
          cursor_day = std::clamp(static_cast<int>(std::lround(cx)), 0, d.days);
        else if (ImPlot::IsPlotHovered() && ImGui::IsMouseDoubleClicked(0))
          cursor_day = std::clamp(static_cast<int>(std::lround(ImPlot::GetPlotMousePos().x)), 0, d.days);
        const float ls_c = d.ls_ann[0][static_cast<size_t>(cursor_day)];
        const std::string when = cursor_day ? base::dense(d.dates[static_cast<size_t>(cursor_day) - 1]) : "起点";
        if (std::isnan(ls_c))
          ImPlot::Annotation(static_cast<double>(cursor_day), year.y_lo, kit::kCursor, ImVec2(5, -15), true, "%s  LS 爆仓", when.c_str());
        else
          ImPlot::Annotation(static_cast<double>(cursor_day), ls_c, kit::kCursor, ImVec2(5, -15), true, "%s  LS %+.2f", when.c_str(), ls_c);
      }
      kit::thin_end();
    }
    ImPlot::PopStyleColor();
    box_layers(d, cursor_day);
    plot_section(d, year, show, hover, cursor_day);
    plot_dist(d, year, show, hover, cursor_day);
    ImPlot::EndSubplots();
  }
  ImPlot::PopStyleVar();
}

} // namespace alpha::gui::layers
