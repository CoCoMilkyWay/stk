// Features → OrderFlow 页: 图2 —— 分钟 K + 事件道
#include "features/gui/tab/order_flow/Common.hpp"
#include "shared/app/SharedData.hpp"

#include "shared/gui/chart/Chart.hpp"
#include "shared/gui/chart/DayAxis.hpp"
#include "shared/gui/chart/Palette.hpp"
#include "shared/gui/chart/TodAxis.hpp"

namespace features::gui::detail {

// ============================================================================
// Event Lanes (图2 时间轴事件标注, 数据见 data/engine/asset/Event.hpp / OrderFlow::EventMarks)
//   一组一行, 自底向上贴 X 轴 (隐藏组不占行); 单点 / 区间同一画法: 衬底圆 + 彩色单字落在首日中点,
//   区间另在本行画细色带至末日. 同行重叠按重要程度叠画 (kEventRank 大者在上); hover 列出本行鼠标处 (字形 / 色带) 的全部事件
// ============================================================================

// 重要程度: 同行 (同组) 内比较, 大者后画压在上面; 同级按时间序
constexpr uint8_t kEventRank[] = {
    4, // List
    5, // Delist
    2, // Suspend
    3, // Risk
    0, // Rename
    1, // Industry
    1, // ExDiv
    2, // Allot
    0, // Capital
    0, // LimitUp
    0, // LimitDn
    1, // Dragon
    1, // Report
    3, // Forecast
    2, // Express
    0, // Holder
    4, // Alert
};
static_assert(std::size(kEventRank) == data::asset::kEventKinds, "kEventRank 与 ASSET_EVENT_KINDS 逐行对齐");

ImU32 event_color(data::asset::EventKind k) { return kEventColor[static_cast<size_t>(k)]; }
uint8_t event_rank(data::asset::EventKind k) { return kEventRank[static_cast<size_t>(k)]; }

// 区间色带: Risk 按等级 v1 分色 (1=ST 2=*ST 3=退市整理期), 其余同种类色
constexpr ImU32 kRiskBandColor[] = {
    IM_COL32(255, 140, 0, 255), // ST
    IM_COL32(255, 40, 40, 255), // *ST
    IM_COL32(170, 0, 120, 255), // 退市整理期
};
ImU32 event_band_color(const data::asset::Event &e) {
  if (e.kind != data::asset::EventKind::Risk)
    return event_color(e.kind);
  const size_t level = static_cast<size_t>(e.v[1]);
  assert(level >= 1 && level <= std::size(kRiskBandColor) && "Risk 等级须为 1 / 2 / 3");
  return kRiskBandColor[level - 1];
}

// hover 明细 (日期之后的载荷; 无载荷 = 空串). 源单位 → 展示单位只在这里换
// evs = 选中资产全部事件 (d0 升序), i = 本事件下标 (改名回溯曾用名用)
void event_detail(std::span<const data::asset::Event> evs, size_t i, const data::asset::Events &src, char *buf, size_t n) {
  const data::asset::Event &e = evs[i];
  const auto &v = e.v;
  const char *t = src.texts[e.text].c_str();
  switch (e.kind) {
  case data::asset::EventKind::List:
    if (e.text)
      std::snprintf(buf, n, "上市简称 %s", t);
    else
      buf[0] = '\0';
    return;
  case data::asset::EventKind::Delist:
  case data::asset::EventKind::LimitUp:
  case data::asset::EventKind::LimitDn:
    buf[0] = '\0';
    return;
  case data::asset::EventKind::Suspend:
    std::snprintf(buf, n, "%.0f 个交易日  %s", v[0], t);
    return;
  case data::asset::EventKind::Risk:
    std::snprintf(buf, n, "%s  %.0f 个交易日", v[1] == 1.0f ? "ST" : (v[1] == 2.0f ? "*ST" : "退市整理期"), v[0]);
    return;
  case data::asset::EventKind::Rename: { // 曾用名 = 前一条改名的新名, 首次改名 = 上市简称 (无 = ?)
    uint32_t prev = 0;
    for (size_t j = i; j-- > 0;)
      if (evs[j].kind == data::asset::EventKind::Rename || evs[j].kind == data::asset::EventKind::List) {
        prev = evs[j].text;
        break;
      }
    std::snprintf(buf, n, "%s → %s", prev ? src.texts[prev].c_str() : "?", t);
    return;
  }
  case data::asset::EventKind::Industry:
    std::snprintf(buf, n, "申万一级: %s", t);
    return;
  case data::asset::EventKind::ExDiv: { // 每 10 股 (A 股惯例); 缺项不列
    char pay[32] = "", bonus[32] = "", conv[32] = "";
    if (v[0] > 0.0f)
      std::snprintf(pay, sizeof(pay), " 派%.2f元", v[0] * 10.0f);
    if (v[1] > 0.0f)
      std::snprintf(bonus, sizeof(bonus), " 送%.2g", v[1] * 10.0f);
    if (v[2] > 0.0f)
      std::snprintf(conv, sizeof(conv), " 转%.2g", v[2] * 10.0f);
    std::snprintf(buf, n, "每10股%s%s%s (税前)", pay, bonus, conv);
    return;
  }
  case data::asset::EventKind::Allot:
    std::snprintf(buf, n, "每10股配%.2g股  配股价 %.2f元", v[1] * 10.0f, v[0]);
    return;
  case data::asset::EventKind::Capital:
    std::snprintf(buf, n, "总股本 %.2f亿股  流通A %.2f亿股  原因码 %s", v[0] / 1e8f, v[1] / 1e8f, t);
    return;
  case data::asset::EventKind::Dragon:
    std::snprintf(buf, n, "净买 %+.0f万  涨跌 %+.2f%%  %s", v[0] / 1e4f, v[1], t);
    return;
  case data::asset::EventKind::Report:
    std::snprintf(buf, n, "报告期 %s", base::dash(e.ref).c_str());
    return;
  case data::asset::EventKind::Forecast:
    if (std::isnan(v[0]) || std::isnan(v[1]))
      std::snprintf(buf, n, "报告期 %s  %s", base::dash(e.ref).c_str(), t);
    else
      std::snprintf(buf, n, "报告期 %s  %s  净利变动 %+.0f%% ~ %+.0f%%", base::dash(e.ref).c_str(), t, v[0], v[1]);
    return;
  case data::asset::EventKind::Express:
    if (v[2] > 0.0f)
      std::snprintf(buf, n, "报告期 %s  营收 %.2f亿  净利 %.2f亿  同比 %+.1f%%", base::dash(e.ref).c_str(), v[0] / 1e8f,
                    v[1] / 1e8f, (v[1] / v[2] - 1.0f) * 100.0f);
    else
      std::snprintf(buf, n, "报告期 %s  营收 %.2f亿  净利 %.2f亿", base::dash(e.ref).c_str(), v[0] / 1e8f, v[1] / 1e8f);
    return;
  case data::asset::EventKind::Holder:
    if (std::isnan(v[1]))
      std::snprintf(buf, n, "截止 %s  %.0f户", base::dash(e.ref).c_str(), v[0]);
    else
      std::snprintf(buf, n, "截止 %s  %.0f户  环比 %+.1f%%", base::dash(e.ref).c_str(), v[0], v[1] * 100.0f);
    return;
  case data::asset::EventKind::Alert:
    std::snprintf(buf, n, "%s", t);
    return;
  }
  assert(false && "event_detail: 未知事件种类");
}

void plot_event_lanes(const app::OrderFlow::EventMarks &em, const data::asset::Events &src, unsigned groups) {
  if (em.events.empty())
    return;
  const std::span<const data::asset::Event> evs = em.events;
  const float r = ImGui::GetFontSize() * 0.6f; // 衬底圆半径
  const float lane_h = 2.0f * r + 2.0f;
  const double half_day = 0.5 * static_cast<double>(app::orderflow::kMinCap);
  const ImVec2 pos = ImPlot::GetPlotPos(), size = ImPlot::GetPlotSize();
  const ImVec2 mouse = ImGui::GetMousePos();
  const bool hovered = ImPlot::IsPlotHovered();
  struct Vis {
    uint32_t ev;
    float px0, px1, cx; // 色带两端 / 字形中心 (像素)
  };
  static std::vector<uint32_t> hits; // GUI 单线程, 帧内复用
  static std::vector<Vis> vis;
  hits.clear();

  ImPlot::PushPlotClipRect();
  ImDrawList *dl = ImPlot::GetPlotDrawList();
  float y1 = pos.y + size.y; // 当前行下沿
  for (size_t g = data::asset::kEventGroups; g-- > 0;) {
    if (!(groups >> g & 1u))
      continue;
    const float y0 = y1 - lane_h, yc = 0.5f * (y0 + y1);
    const bool in_lane = hovered && mouse.y >= y0 && mouse.y < y1;
    dl->AddRectFilled(ImVec2(pos.x, y0), ImVec2(pos.x + size.x, y1), IM_COL32(0, 0, 0, 90));

    // 可见事件 (hover 命中按时间序收集)
    vis.clear();
    for (const app::OrderFlow::EventMarks::Mark &m : em.lane[g]) {
      const bool span = event_def(evs[m.ev].kind).shape == data::asset::EventShape::Span;
      const float px0 = ImPlot::PlotToPixels(m.x0, 0.0).x, px1 = ImPlot::PlotToPixels(m.x1, 0.0).x;
      const float cx = ImPlot::PlotToPixels(m.x0 + half_day, 0.0).x;
      const float right = span ? std::max(cx + r, px1) : cx + r;
      if (right < pos.x || std::min(px0, cx - r) > pos.x + size.x)
        continue;
      if (in_lane && mouse.x >= cx - r && mouse.x <= right)
        hits.push_back(m.ev);
      vis.push_back({m.ev, px0, px1, cx});
    }
    // 叠画序: 重要程度升序 (大者后画在上), 同级保持时间序
    std::stable_sort(vis.begin(), vis.end(),
                     [&](const Vis &a, const Vis &b) { return event_rank(evs[a.ev].kind) < event_rank(evs[b.ev].kind); });

    // 色带先画, 字形压在上面
    for (const Vis &v : vis) {
      const data::asset::Event &e = evs[v.ev];
      if (event_def(e.kind).shape != data::asset::EventShape::Span)
        continue;
      const ImU32 band = (event_band_color(e) & ~IM_COL32_A_MASK) | (140u << IM_COL32_A_SHIFT);
      dl->AddRectFilled(ImVec2(v.px0, yc - 2.0f), ImVec2(std::max(v.px1, v.px0 + 1.0f), yc + 2.0f), band);
    }

    for (const Vis &v : vis) {
      const data::asset::Event &e = evs[v.ev];
      const data::asset::EventKindDef &def = event_def(e.kind);
      const float cx = v.cx;
      const ImU32 col = event_color(e.kind);
      dl->AddCircleFilled(ImVec2(cx, yc), r, IM_COL32(24, 24, 28, 235));
      dl->AddCircle(ImVec2(cx, yc), r, col, 0, 1.5f);
      const ImVec2 ts = ImGui::CalcTextSize(def.glyph);
      dl->AddText(ImVec2(cx - 0.5f * ts.x, yc - 0.5f * ts.y), col, def.glyph);
    }
    y1 = y0;
  }
  ImPlot::PopPlotClipRect();

  if (hits.empty())
    return;
  constexpr size_t kMaxLines = 12;
  char buf[512];
  ImGui::BeginTooltip();
  for (size_t i = 0; i < std::min(hits.size(), kMaxLines); ++i) {
    const data::asset::Event &e = evs[hits[i]];
    const data::asset::EventKindDef &def = event_def(e.kind);
    ImGui::TextColored(ImGui::ColorConvertU32ToFloat4(event_color(e.kind)), "%s", def.glyph);
    ImGui::SameLine();
    const std::string day = def.shape == data::asset::EventShape::Span ? base::dash(e.d0) + " ~ " + base::dash(e.d1) : base::dash(e.d0);
    ImGui::Text("%s  %s", def.name, day.c_str());
    event_detail(evs, hits[i], src, buf, sizeof(buf));
    if (buf[0]) {
      ImGui::SameLine();
      ImGui::TextDisabled("%s", buf);
    }
  }
  if (hits.size() > kMaxLines)
    ImGui::TextDisabled("… 另 %zu 条", hits.size() - kMaxLines);
  ImGui::EndTooltip();
}

// ============================================================================
// L_1min Plot Renderer (图2: Min 已发布前缀)
// ============================================================================

void render_min_plot(state::SharedData &data, const app::Preview &pv, app::OrderFlow::UI::MinView &v, const app::OrderFlow::Min &mn, float height) {
  using Min = app::OrderFlow::Min;
  // 发布代追上请求代 = 数组前缀可读 (未就绪: 计数归零, 旧代计数不可用于本帧)
  const base::PrefixPub::Prefix pre = mn.prefix(v.want.gen);

  // 换代在途 (拖动资产): 照画空图, 轴与视野原样留着 —— 撤掉整张图会闪.
  // 只有 dates 正在重扫 (库集变了 / 首帧) 时连 X 域和刻度都读不出来, 才出提示
  if (!pre.ready && (v.rescan || v.x_max <= 0.0)) {
    ImGui::TextDisabled("K 线流准备中…");
    return;
  }
  if (pre.ready) {
    if (mn.dates.empty()) {
      ImGui::TextDisabled("无特征日期");
      return;
    }
    v.x_max = Min::day_x(mn.dates.size());
  }
  // overlay 列 = 已发布代实际渲染的列 (refs 在本代发布期间稳定; 未就绪 = 不画)
  const app::OrderFlow::Overlay &ov = mn.feature;
  static const std::vector<ColRef> kNone;
  static std::vector<FeatureCat> cats; // GUI 单线程, 帧内复用
  collect_feature_cats(data.feature, pv, pre.ready ? ov.refs : kNone, cats);

  // Y1: 发布范围变化 (换代 / 流式追加) 或上帧 X 视野变了 → 按可见 X 区间内的 K 线贴合 (RangeFit); 只动 Y 轴不重贴
  if ((pre.pts > 0 && v.fit_days != pre.days) || v.fit_y)
    ImPlot::SetNextAxisToFit(ImAxis_Y1);
  v.fit_y = false;

  if (ImPlot::BeginPlot("##KLine", ImVec2(-1, height))) {
    ImPlot::SetupAxes(nullptr, nullptr, 0, ImPlotAxisFlags_RangeFit);
    // X: 固定域 (0 ~ 全部特征日), 只在域本身变了 (重扫日期) 才复位 → 换资产 / 流式追加都不动视野
    const bool x_domain_changed = v.x_applied != v.x_max;
    v.x_applied = v.x_max;
    ImPlot::SetupAxisLimits(ImAxis_X1, 0.0, std::max(v.x_max, 1.0), x_domain_changed ? ImPlotCond_Always : ImPlotCond_Once);
    // 读数带分钟 (非重扫期 dates 稳定; 255 → 15:00 日右边界); 日界 = 日首 x = day_x(日)
    kit::DayAxis day_ax{mn.dates, static_cast<double>(app::orderflow::kMinCap), 0.0, {}, [&mn](double gx) {
                          if (gx < 0)
                            return kit::When{};
                          const size_t m = std::min(static_cast<size_t>(gx) % app::orderflow::kMinCap, kTradeMinutesPerDay);
                          return kit::when_at(mn.dates, std::min(static_cast<long>(Min::day_of(gx)), static_cast<long>(mn.dates.size()) - 1), kit::kTodMin.clock(static_cast<double>(m)) / 60);
                        }};
    kit::setup_day_axis(day_ax);
    setup_price_axis();
    if (pre.ready)
      v.fit_days = pre.days;

    // 特征 overlay 的右轴 (按 Cat2 分流; price 类直接借主图 Y1, 不开轴)
    setup_overlay_axes(ov, cats);

    {
      const ImPlotRange xr = ImPlot::GetPlotLimits().X;
      v.fit_y = xr.Min != v.view_x0 || xr.Max != v.view_x1;
      v.view_x0 = xr.Min;
      v.view_x1 = xr.Max;
    }

    // ------------------------------------------------------------------------
    // K线 (已发布前缀) + 特征 overlay (多选, legend = 中文名 (cat2) 库 层)
    // ------------------------------------------------------------------------

    // 缺失日竖条: 已发布前缀里该资产无 K 线的日 → 淡黄色竖 stripe (alpha 0.1) 打底, 画在 K 线之前以免遮挡.
    // 缓存键 (请求代, 已发布日数): 流式追加 / 换资产 / 重扫日期都使键变 → 自动失效.
    // 只在单库日轴时画 (多库叠加 = 并集日轴, 各库自己画自己有的日, 缺日不标)
    if (pre.ready && pre.days > 0 && lib_popcount(v.want.key->libs) == 1) {
      v.missing.update({v.want.gen, pre.days}, [&](app::OrderFlow::MissingDays &m) { m.build(mn, pre); });
      if (!v.missing.val.days.empty()) {
        ImPlot::PushPlotClipRect();
        ImDrawList *draw_list = ImPlot::GetPlotDrawList();
        const ImPlotRect limits = ImPlot::GetPlotLimits();
        constexpr ImU32 col = IM_COL32(255, 240, 170, 26); // 淡黄, alpha 0.1
        for (const size_t d : v.missing.val.days)
          draw_list->AddRectFilled(ImPlot::PlotToPixels(Min::day_x(d), limits.Y.Min), ImPlot::PlotToPixels(Min::day_x(d + 1), limits.Y.Max), col);
        ImPlot::PopPlotClipRect();
      }
    }

    kit::plot_candles("K 线", std::span<const double>(mn.x.data(), pre.pts), mn.half_width, [&](size_t i) { // 已发布前缀
      const kit::Ohlc b{mn.ohlc[Min::kOpen][i], mn.ohlc[Min::kHigh][i], mn.ohlc[Min::kLow][i], mn.ohlc[Min::kClose][i]};
      return kit::Stick{b, kit::rise_col(b)};
    });
    // 双击复位 X = 全日轴 (与初始视野同口径); K 线 FitPoint 只到本资产有 K 线的日
    if (ImPlot::FitThisFrame()) {
      ImPlot::FitPointX(0.0);
      ImPlot::FitPointX(std::max(v.x_max, 1.0));
    }

    plot_overlay(data.feature, ov, cats);

    // 事件标注: (请求代, 事件构建代) 变了才重建 (dates 只在 ready 时可读)
    if (pre.ready) {
      const data::asset::Events &events = data.asset_info.events;
      v.events.update({v.want.gen, events.seq}, [&](app::OrderFlow::EventMarks &e) {
        e.build(mn.dates, events.of[data.asset.items[v.want.key->asset].asset_id]);
      });
      plot_event_lanes(v.events.val, events, v.event_groups);
    }

    // ------------------------------------------------------------------------
    // Anchor: 吸附日起点 → 驱动图1 (day, asset) 请求
    // ------------------------------------------------------------------------
    {
      const auto snap = [&](double gx) {
        v.anchor_x = Min::day_x(Min::day_of(std::max(0.0, gx)));
        v.anchor_date = mn.date_of(v.anchor_x);
      };
      double anchor_x = v.anchor_x;
      const bool drag_changed = ImPlot::DragLineX(0, &anchor_x, kit::kCursor, 2.0f);
      const bool drag_active = ImGui::IsItemActive();
      if (drag_changed) { // 拖动中跟手, 不动 anchor_date (释放才吸附日起点 → 触发图1 重放)
        if (drag_active)
          v.anchor_x = std::max(0.0, anchor_x);
        else
          snap(anchor_x);
      }
      // 单击 (左键未拖动即释放) 切锚点; 双击 = 复位视野 (ImPlot Fit), 不动锚点 →
      // 单击过了双击判定窗才落, 双击的两下都不算单击
      if (ImPlot::IsPlotHovered()) {
        if (ImGui::IsMouseDoubleClicked(0)) {
          v.click_time = -1.0;
        } else if (ImGui::IsMouseReleased(0) && !ImGui::IsMouseDragPastThreshold(0) &&
                   ImGui::GetIO().MouseClickedLastCount[0] == 1) {
          v.click_x = ImPlot::GetPlotMousePos().x;
          v.click_time = ImGui::GetTime();
        }
      }
      if (v.click_time >= 0.0 && ImGui::GetTime() - v.click_time > ImGui::GetIO().MouseDoubleClickTime) {
        v.click_time = -1.0;
        snap(v.click_x);
      }

      if (v.anchor_date && pre.pts > 0) {
        const auto end = mn.x.begin() + static_cast<long>(pre.pts);
        const auto it = std::lower_bound(mn.x.begin(), end, v.anchor_x);
        const double anchor_y = it != end ? mn.ohlc[Min::kClose][static_cast<size_t>(it - mn.x.begin())] : 0.0;
        char date_buf[16];
        kit::ymd_text(date_buf, sizeof(date_buf), v.anchor_date);
        ImPlot::Annotation(v.anchor_x, anchor_y, kit::kCursor, ImVec2(5, -15), false, "%s", date_buf);
      }
    }

    ImPlot::EndPlot();
  }
}

} // namespace features::gui::detail
