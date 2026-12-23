#include "shared/gui/chart/Chart.hpp"
#include "shared/gui/theme/Theme.hpp"

namespace kit {

float end_tags_width(const std::vector<EndTag> &tags, float scale) {
  ImFont *font = ImGui::GetFont();
  const float fs = ImGui::GetFontSize() * scale;
  float w = 0.0f;
  for (const EndTag &t : tags)
    w = std::max(w, font->CalcTextSizeA(fs, FLT_MAX, 0.0f, t.text.c_str()).x);
  return w + 2.0f * kTagGap;
}

void draw_end_tags(std::vector<EndTag> &tags, float scale, float right, float tick) {
  std::sort(tags.begin(), tags.end(), [](const EndTag &a, const EndTag &b) { return a.at.y < b.at.y; });
  ImFont *font = ImGui::GetFont();
  const float fs = ImGui::GetFontSize() * scale, bottom = ImPlot::GetPlotPos().y + ImPlot::GetPlotSize().y, off = tick > 0.0f ? tick + kTagGap : 0.0f;
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  ImPlot::PushPlotClipRect();
  if (tick > 0.0f)
    for (const EndTag &t : tags) {
      const float x0 = t.at.x + kTagGap, y = std::round(t.at.y);
      dl->AddLine(ImVec2(x0, y), ImVec2(x0 + tick, y), ImGui::GetColorU32(ImGuiCol_Text), 2.0f);
    }
  for (size_t i = 1; i < tags.size(); ++i)
    tags[i].at.y = std::max(tags[i].at.y, tags[i - 1].at.y + fs);
  for (size_t i = tags.size(); i-- > 0;)
    tags[i].at.y = std::min(tags[i].at.y, i + 1 < tags.size() ? tags[i + 1].at.y - fs : bottom - 0.5f * fs);
  for (const EndTag &t : tags) {
    const ImVec2 size = font->CalcTextSizeA(fs, FLT_MAX, 0.0f, t.text.c_str());
    dl->AddText(font, fs, ImVec2(std::min(t.at.x + kTagGap + off, right - size.x), t.at.y - 0.5f * size.y), t.col, t.text.c_str());
  }
  ImPlot::PopPlotClipRect();
}

void dash(ImDrawList *dl, ImVec2 a, const ImVec2 &b, ImU32 col) {
  const float len = std::abs(b.x - a.x) + std::abs(b.y - a.y);
  const ImVec2 u((b.x - a.x) / len, (b.y - a.y) / len);
  for (float t = 0; t < len; t += kDashOn + kDashOff) {
    const float e = std::min(t + kDashOn, len);
    dl->AddLine(ImVec2(a.x + u.x * t, a.y + u.y * t), ImVec2(a.x + u.x * e, a.y + u.y * e), col);
  }
}

float now_cross_width(const NowCross &c, float scale) {
  return ImGui::GetFont()->CalcTextSizeA(ImGui::GetFontSize() * scale, FLT_MAX, 0.f, c.y.c_str()).x + 2 * kCrossPad.x;
}

void draw_now_cross(const NowCross &c, float scale, float right) {
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  ImFont *font = ImGui::GetFont();
  const float fs = ImGui::GetFontSize() * scale;
  const ImVec2 pos = ImPlot::GetPlotPos(), psz = ImPlot::GetPlotSize();
  const float top = pos.y, bottom = pos.y + psz.y, px = std::round(c.at.x) + 0.5f, py = std::round(c.at.y) + 0.5f;
  const ImU32 ink = ImGui::GetColorU32(theme::kInk);
  ImPlot::PushPlotClipRect();
  dash(dl, ImVec2(pos.x, py), ImVec2(pos.x + psz.x, py), c.col);
  dash(dl, ImVec2(px, top), ImVec2(px, bottom), c.col);
  const auto label = [&](const std::string &s, float x, float y) { // (x, y) = 底框左上角
    const ImVec2 size = font->CalcTextSizeA(fs, FLT_MAX, 0.f, s.c_str());
    dl->AddRectFilled(ImVec2(x, y), ImVec2(x + size.x + 2 * kCrossPad.x, y + size.y + 2 * kCrossPad.y), c.col);
    dl->AddText(font, fs, ImVec2(x + kCrossPad.x, y + kCrossPad.y), ink, s.c_str());
  };
  const float bw = now_cross_width(c, scale), bh = fs + 2 * kCrossPad.y;
  label(c.y, right - bw, std::clamp(py - bh * 0.5f, top, bottom - bh));
  const float tw = font->CalcTextSizeA(fs, FLT_MAX, 0.f, c.x.c_str()).x + 2 * kCrossPad.x;
  label(c.x, std::clamp(px - tw * 0.5f, pos.x, pos.x + psz.x - tw), bottom - bh);
  ImPlot::PopPlotClipRect();
}

void pin_axis(ImAxis ax, std::initializer_list<const char *> samples) {
  const ImVec2 pad = ImPlot::GetStyle().AnnotationPadding;
  ImPlotTicker &t = ImPlot::GetCurrentPlot()->Axes[ax].Ticker;
  for (const char *s : samples) {
    const ImVec2 text = ImGui::CalcTextSize(s);
    t.OverrideSizeLate(ImVec2(text.x + 2 * pad.x, text.y + 2 * pad.y));
  }
}

void plot_hint(const char *s) {
  const ImVec2 p = ImPlot::GetPlotPos(), size = ImPlot::GetPlotSize(), t = ImGui::CalcTextSize(s);
  ImPlot::PushPlotClipRect();
  ImPlot::GetPlotDrawList()->AddText(ImVec2(p.x + 0.5f * (size.x - t.x), p.y + 0.5f * (size.y - t.y)), ImGui::GetColorU32(ImGuiCol_TextDisabled), s);
  ImPlot::PopPlotClipRect();
}

ImU32 inside_backdrop() {
  const ImVec4 w = ImGui::GetStyleColorVec4(ImGuiCol_WindowBg), p = ImPlot::GetStyleColorVec4(ImPlotCol_PlotBg);
  return ImGui::ColorConvertFloat4ToU32(ImVec4(w.x + (p.x - w.x) * p.w, w.y + (p.y - w.y) * p.w, w.z + (p.z - w.z) * p.w, kBackdropAlpha));
}

void inside_text(ImDrawList &dl, ImVec2 at, ImU32 bg, ImU32 col, const char *text, const ImVec2 &size) {
  dl.AddRectFilled(ImVec2(at.x - 1.0f, at.y), ImVec2(at.x + size.x + 1.0f, at.y + size.y), bg);
  dl.AddText(at, col, text);
}

void x_ticks_inside(bool center) {
  const ImPlotAxis &a = ImPlot::GetCurrentPlot()->Axes[ImAxis_X1];
  const float yb = ImPlot::GetPlotPos().y + ImPlot::GetPlotSize().y;
  const ImU32 bg = inside_backdrop();
  ImDrawList &dl = *ImPlot::GetPlotDrawList();
  ImPlot::PushPlotClipRect();
  for (int t = 0; t < a.Ticker.TickCount(); ++t)
    if (const ImPlotTick &k = a.Ticker.Ticks[t]; k.ShowLabel && k.TextOffset >= 0)
      inside_text(dl, ImVec2(center ? k.PixelPos - 0.5f * k.LabelSize.x : k.PixelPos + 3.0f, yb - k.LabelSize.y - 1.0f), bg, a.ColorTxt, a.Ticker.GetText(t), k.LabelSize);
  ImPlot::PopPlotClipRect();
}

void y_ticks_inside(ImAxis ax, ImU32 col, bool left) {
  const ImPlotAxis &a = ImPlot::GetCurrentPlot()->Axes[ax];
  const float xl = ImPlot::GetPlotPos().x, xr = xl + ImPlot::GetPlotSize().x;
  const ImU32 bg = inside_backdrop();
  ImDrawList &dl = *ImPlot::GetPlotDrawList();
  ImPlot::PushPlotClipRect();
  for (int t = 0; t < a.Ticker.TickCount(); ++t)
    if (const ImPlotTick &k = a.Ticker.Ticks[t]; k.ShowLabel && k.TextOffset >= 0)
      inside_text(dl, ImVec2(ax == ImAxis_Y1 && !left ? xr - k.LabelSize.x - 3.0f : xl + 3.0f, k.PixelPos - k.LabelSize.y - 1.0f), bg, col ? col : a.ColorTxt, a.Ticker.GetText(t),
                  k.LabelSize);
  ImPlot::PopPlotClipRect();
}

void thin_setup() {
  ThinFont f;
  ImPlot::SetupFinish();
}

void thin_end() {
  ThinFont f;
  ImPlot::EndPlot();
}

} // namespace kit
