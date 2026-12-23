#include "beta/gui/risk/Common.hpp"
#include "lib/kit/chart/Sparkline.hpp" // spark_visible / spark_hover

#include <algorithm>
#include <cmath>
#include <initializer_list>

namespace beta::gui::detail {

namespace {

constexpr const char *kGrossName = "毛 (理想)", *kNetName = "净 (最优卖法)";
constexpr const char *kFillNames[] = {"可卖", "封跌停", "停牌"};

// ---- 迷你期限图 (横轴 = 持有期对数刻度 (T+1开 落在 0.5 日), 刻度竖线): 格内一字高 (同因子表), 悬停放大到 spark_tip_size 同一画法 + 读数表 ----
constexpr int kTicks[] = {1, 2, 3, 5, 10, 20, 50, 100, 250};       // 刻度 = 期限下标 (T+N 的下标 = N)
constexpr int kTipTerms[] = {0, 1, 2, 3, 5, 10, 20, 50, 100, 250}; // 悬停表列出的期限
constexpr float kPad = 2.0f;                                       // 图内左右留白 [px]
// 期限 h 的横坐标: x0 + w · log(1 + 日数) / log(1 + kMaxDays) (T+1开 = 0.5 日)
float term_x(int h, float x0, float w) {
  const float d = h == 0 ? 0.5f : static_cast<float>(risk::kTerms[static_cast<size_t>(h)].n);
  return x0 + w * std::log1p(d) / std::log1p(static_cast<float>(risk::kMaxDays));
}
// 格内一张: 不可见只占位; draw(p0, size) 画; 返回是否悬停
template <class Draw>
bool spark_cell(const Draw &draw) {
  const ImVec2 size = spark_size();
  if (!kit::spark_visible(size))
    return false;
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  const bool hot = kit::spark_hover(size);
  draw(p0, size);
  return hot;
}
// 悬停放大 (悬停卡里): draw(p0, size) 画在 spark_tip_size 上, 下沿标刻度日数
template <class Draw>
void spark_zoom(const Draw &draw) {
  const ImVec2 size = kit::spark_tip_size(), p0 = ImGui::GetCursorScreenPos();
  ImGui::Dummy(ImVec2(size.x, size.y + ImGui::GetTextLineHeight()));
  draw(p0, size);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  for (const int h : kTicks) {
    const std::string s = std::to_string(h);
    dl->AddText(ImVec2(term_x(h, p0.x + kPad, size.x - 2.0f * kPad) - 0.5f * ImGui::CalcTextSize(s.c_str()).x, p0.y + size.y), ImGui::GetColorU32(ImGuiCol_TextDisabled), s.c_str());
  }
}
// 收益期限图 ([kH] 各一条): 毛 g = 自零线起的面积 (涨红跌绿) · 净 f (最优卖法; nullptr = 不画) = 细线 + 毛 → 净 的损耗 = 淡红带; 纵轴铺满其线与零 (各图自己的尺)
void ret_draw(ImVec2 p0, ImVec2 size, const float *g, const float *f) {
  const ImVec2 p1(p0.x + size.x, p0.y + size.y);
  float lo = 0.0f, hi = 0.0f;
  for (const float *ln : {g, f})
    for (int h = 0; ln && h < kH; ++h)
      if (std::isfinite(ln[h]))
        lo = std::min(lo, ln[h]), hi = std::max(hi, ln[h]);
  const float m = std::max(hi - lo, 1e-3f) * 0.06f;
  lo -= m, hi += m;
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const auto px = [&](int h) { return term_x(h, p0.x + kPad, size.x - 2.0f * kPad); };
  const auto py = [&](float v) { return p0.y + 1.0f + (size.y - 2.0f) * (1.0f - (v - lo) / (hi - lo)); };
  const auto alpha = [](ImVec4 c, float a) { return ImGui::GetColorU32(ImVec4(c.x, c.y, c.z, a)); };
  dl->AddRectFilled(p0, p1, ImGui::GetColorU32(kit::theme::kFrame));
  for (const int h : kTicks)
    dl->AddLine(ImVec2(px(h), p0.y), ImVec2(px(h), p1.y), ImGui::GetColorU32(kit::theme::kLineFaint));
  const float y0 = py(0.0f);
  for (int h = 0; h + 1 < kH; ++h) {
    const float xa = px(h), xb = px(h + 1);
    if (!std::isfinite(g[h]) || !std::isfinite(g[h + 1]))
      continue;
    // 毛的面积 (段色 = 段中点的正负)
    dl->AddQuadFilled(ImVec2(xa, y0), ImVec2(xa, py(g[h])), ImVec2(xb, py(g[h + 1])), ImVec2(xb, y0), alpha(g[h] + g[h + 1] >= 0.0f ? kit::kUp : kit::kDn, 0.35f));
    if (f && std::isfinite(f[h]) && std::isfinite(f[h + 1]) && f[h] + f[h + 1] < g[h] + g[h + 1]) // 损耗带
      dl->AddQuadFilled(ImVec2(xa, py(g[h])), ImVec2(xa, py(f[h])), ImVec2(xb, py(f[h + 1])), ImVec2(xb, py(g[h + 1])), alpha(kLimitCol, 0.45f));
  }
  dl->AddLine(ImVec2(p0.x, y0), ImVec2(p1.x, y0), ImGui::GetColorU32(kit::kRefLine));
  if (!f)
    return;
  const ImU32 col = ImGui::GetColorU32(kNetCol);
  for (int h = 0; h + 1 < kH; ++h)
    if (std::isfinite(f[h]) && std::isfinite(f[h + 1]))
      dl->AddLine(ImVec2(px(h), py(f[h])), ImVec2(px(h + 1), py(f[h + 1])), col, 1.0f);
}
// 卖出占比柱 (横轴同 ret_draw; 期 h 的柱跨到与相邻期的中点; 纵轴 0–100%, 底起 可卖 / 封跌停 / 停牌)
void fill_draw(ImVec2 p0, ImVec2 size, const float *ok, const float *halt) {
  const ImVec2 p1(p0.x + size.x, p0.y + size.y);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const auto px = [&](int h) { return term_x(h, p0.x + kPad, size.x - 2.0f * kPad); };
  const auto py = [&](float v) { return p1.y - 1.0f - (size.y - 2.0f) * v; };
  dl->AddRectFilled(p0, p1, ImGui::GetColorU32(kit::theme::kFrame));
  const ImU32 cols[3] = {ImGui::GetColorU32(kOkCol), ImGui::GetColorU32(kLimitCol), ImGui::GetColorU32(kHaltCol)};
  for (int h = 0; h < kH; ++h) {
    if (!std::isfinite(ok[h]))
      continue;
    const float xa = h > 0 ? 0.5f * (px(h - 1) + px(h)) : px(h) - 0.5f * (px(h + 1) - px(h)), xb = h + 1 < kH ? 0.5f * (px(h) + px(h + 1)) : px(h);
    const float cut[4] = {0.0f, ok[h], 1.0f - halt[h], 1.0f};
    for (int k = 0; k < 3; ++k)
      if (cut[k + 1] > cut[k])
        dl->AddRectFilled(ImVec2(xa, py(cut[k + 1])), ImVec2(std::max(xb, xa + 1.0f), py(cut[k])), cols[k]);
  }
  for (const int h : kTicks)
    dl->AddLine(ImVec2(px(h), p0.y), ImVec2(px(h), p1.y), ImGui::GetColorU32(kit::theme::kLineFaint));
}
// 迷你图的悬停卡: 标题 + 放大图 (draw 同格内) + 读数表 (行 = 刻度期限 kTipTerms, 列 = heads, 格 = cell(列, 期限下标) 画一格)
template <class Draw, class Cell>
void term_tip(const std::string &title, const Draw &draw, std::initializer_list<const char *> heads, const Cell &cell) {
  ImGui::BeginTooltip();
  ImGui::TextColored(kit::theme::kHi, "%s", title.c_str());
  spark_zoom(draw);
  const int n = static_cast<int>(heads.size());
  if (ImGui::BeginTable("##term_tip", n + 1, ImGuiTableFlags_SizingFixedFit | kit::kSheetFlags)) {
    ImGui::TableSetupColumn("期限");
    for (const char *h : heads)
      ImGui::TableSetupColumn(h);
    ImGui::TableHeadersRow();
    for (const int h : kTipTerms) {
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(0);
      ImGui::TextUnformatted(term_name(h).c_str());
      for (int k = 0; k < n; ++k) {
        ImGui::TableSetColumnIndex(k + 1);
        cell(k, h);
      }
    }
    ImGui::EndTable();
  }
  ImGui::EndTooltip();
}

} // namespace

ImVec4 ret_col(float x) { return std::isfinite(x) ? kit::tint(x, 0.0) : kit::theme::kDim; }

void ret_text(float x) {
  if (std::isfinite(x))
    ImGui::TextColored(ret_col(x), "%+.2f%%", 100.0 * x);
  else
    ImGui::TextDisabled("%s", base::kNa);
}

ImVec2 spark_size() { return ImVec2(kit::spark_width() * 4.0f / 3.0f, ImGui::GetTextLineHeight()); }

void condition_terms(const risk::CondStat &cs, size_t c, int ret_col, int fill_col) {
  // 毛 + 净 (最优卖法; 无 = 只画毛): 中位曲线, 图上平滑 (统计时算好的 CondStat::curve), 悬停原值
  const int nl = net_line(cs);
  const auto med = [&](int k, int hh) { return k == 0 ? cs.d[risk::kGross][hh].med : nl < 0 ? risk::kNaN
                                                                                            : cs.d[nl][hh].med; };
  const auto ret_at = [&](ImVec2 p, ImVec2 sz) { ret_draw(p, sz, cs.curve[0], nl < 0 ? nullptr : cs.curve[1]); };
  ImGui::TableSetColumnIndex(ret_col);
  if (spark_cell(ret_at))
    term_tip(std::string(kConds[c].name) + "  ·  超额收益的中位", ret_at, {kGrossName, kNetName, "事件"}, [&](int k, int hh) {
      if (k < 2)
        ret_text(med(k, hh));
      else
        ImGui::Text("%u", cs.d[risk::kGross][hh].n);
    });
  const auto fill_at = [&](ImVec2 p, ImVec2 sz) { fill_draw(p, sz, cs.ok, cs.halt); };
  ImGui::TableSetColumnIndex(fill_col);
  if (spark_cell(fill_at))
    term_tip(std::string(kConds[c].name) + "  ·  名义价点的成交", fill_at, {kFillNames[0], kFillNames[1], kFillNames[2]}, [&](int k, int hh) {
      const float x = k == 0 ? cs.ok[hh] : k == 2 ? cs.halt[hh]
                                                  : 1.0f - cs.ok[hh] - cs.halt[hh];
      ImGui::TextUnformatted(share(x).c_str());
    });
}

void event_terms(const risk::Path &w, int nl, const risk::Event &x, const data::asset::Info &info) {
  const float *net = nl < 0 ? nullptr : w.y[nl];
  const auto ret_at = [&](ImVec2 p, ImVec2 sz) { ret_draw(p, sz, w.y[risk::kGross], net); };
  if (spark_cell(ret_at))
    term_tip(name_of(info, x.id) + "  " + base::dash(x.d) + "  ·  超额收益", ret_at, {kGrossName, kNetName, "名义价点"}, [&](int kk, int hh) {
      if (kk == 0)
        ret_text(w.y[risk::kGross][hh]);
      else if (kk == 1)
        ret_text(net ? net[hh] : risk::kNaN);
      else if (w.fill[hh] == risk::kFillNa)
        ImGui::TextDisabled("%s", base::kNa);
      else
        ImGui::TextColored(w.fill[hh] == risk::kFillOk ? kOkCol : w.fill[hh] == risk::kFillHalt ? kHaltCol
                                                                                                : kLimitCol,
                           "%s", kFillNames[static_cast<size_t>(w.fill[hh])]);
    });
}

} // namespace beta::gui::detail
