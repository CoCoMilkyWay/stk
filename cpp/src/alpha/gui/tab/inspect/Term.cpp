// Alpha → Inspect 页: 右下 —— 期限结构 + 调仓缓冲
#include "alpha/gui/tab/inspect/Common.hpp"

#include "lib/math/fit/Pchip.hpp"
#include "shared/gui/chart/Chart.hpp"
#include "shared/gui/widget/Tip.hpp"

namespace alpha::gui::detail {
namespace {

// 期限结构的就近命中: 悬停时收可见数据点 (线 c × 金额段 q × 持有期 i), 留离鼠标最近且 ≤ kPick 像素的那个; BeginPlot 之后构造
struct Pick {
  static constexpr float kPick = 10.f;
  const bool hovered = ImPlot::IsPlotHovered();
  const ImVec2 mouse = ImGui::GetMousePos();
  float d2 = kPick * kPick;
  int c = -1, q = 0, i = 0; // c < 0 = 未命中
  ImVec2 px;
  void offer(double x, double y, int c_, int q_, int i_) {
    const ImVec2 p = ImPlot::PlotToPixels(x, y);
    const float dx = p.x - mouse.x, dy = p.y - mouse.y;
    if (dx * dx + dy * dy < d2)
      d2 = dx * dx + dy * dy, c = c_, q = q_, i = i_, px = p;
  }
  void ring(const ImVec4 &col) const { // 命中点高亮圈
    ImPlot::PushPlotClipRect();
    ImPlot::GetPlotDrawList()->AddCircle(px, 6.f, ImGui::ColorConvertFloat4ToU32(col), 0, 2.f);
    ImPlot::PopPlotClipRect();
  }
};

struct TermPlot {
  static constexpr int kLs = 0, kBuf = 1, kIdx = 2;
  static constexpr int n_tier = rule::kAmtCount + 1;
  static constexpr const char *rows[kIdx + 1] = {"多空", "缓冲多头", "池均"};
  const HoldEval *hs;
  const float *pool_ann;
  const rule::Fee &fee;
  int n_hold, n_row;
  std::vector<double> pos;
  std::vector<std::string> names, tier_names;
  std::vector<const char *> labels;
  // 每个金额段只建一次格表。毛收益与金额无关, 与首段共用格表。
  struct BufNode {
    BufAt b;
    double ann = 0;
    void select(const BufGrid &g, BufMetric metric) {
      b = g.best(metric);
      if (b.valid())
        ann = g.at(b).value(metric);
    }
  };
  std::vector<BufNode> bufs;
  BufNode &buf_at(int i, int q) { return bufs[static_cast<size_t>(i * n_tier + q)]; }
  static rule::AmountId amount_of(int q) { return static_cast<rule::AmountId>(q - 1); }

  TermPlot(const EvalStat &e, const float *pool, const rule::Fee &cost)
      : hs(e.by_hold.data()), pool_ann(pool), fee(cost), n_hold(e.n_hold()), n_row(pool ? kIdx + 1 : kIdx),
        pos(static_cast<size_t>(n_hold)), names(pos.size()), tier_names(n_tier), labels(pos.size()), bufs(pos.size() * n_tier) {
    for (int i = 0; i < n_hold; ++i) {
      pos[static_cast<size_t>(i)] = i;
      names[static_cast<size_t>(i)] = hold_name(hs[i].hold);
      labels[static_cast<size_t>(i)] = names[static_cast<size_t>(i)].c_str();
    }
    tier_names[0] = "无冲击";
    for (int q = 1; q < n_tier; ++q)
      tier_names[static_cast<size_t>(q)] = amount_name(static_cast<rule::AmountId>(q - 1));
    for (int i = 0; i < n_hold; ++i) {
      if (hs[i].n < 3)
        continue;
      for (int q = 1; q < n_tier; ++q) {
        const BufGrid g = hs[i].grid(amount_of(q), fee);
        buf_at(i, q).select(g, BufMetric::Net);
        if (q == 1)
          buf_at(i, 0).select(g, BufMetric::Gross);
      }
    }
  }

  // 线 c 在持有期 i 的节点 (满仓年化 %, 跨持有期可比): 每期均值 × 每年满仓轮数 (n < 3 的持有期不作节点); 池均 = pool_ann (与因子无关的绝对基准, 全部持有期作节点)
  std::optional<double> node(int c, int q, int i) {
    const HoldEval &h = hs[i];
    if (c == kIdx)
      return 100.0 * pool_ann[i];
    if (h.n < 3)
      return std::nullopt;
    if (c == kLs)
      return 100.0 * (q ? h.ls_pnl(amount_of(q), fee).ann() : factor::stat::ls_period(h) * factor::stat::span_per_year(h));
    const BufNode &x = buf_at(i, q);
    return x.b.valid() ? std::optional(100.0 * x.ann) : std::nullopt;
  }

  static bool shown_default(int c, int q) { return c == kBuf && q <= 1; }
  // 上帧悬停的图例格, -1 表示整列或整行。
  inline static bool s_hl = false;
  inline static int s_hl_c = -1, s_hl_q = -1;
  static bool highlit(int c, int q) { return s_hl && (s_hl_c < 0 || s_hl_c == c) && (s_hl_q < 0 || s_hl_q == q); }
  bool has_cell(int c, int q) const { return c < n_row && (c < kIdx || q == 0); }
  void line_name(int c, int q, char (&buf)[64]) const {
    std::snprintf(buf, sizeof(buf), "%s %s", rows[c], tier_names[static_cast<size_t>(q)].c_str());
  }
  static ImVec4 line_col(int c, int q) {
    const ImVec4 cols[kIdx] = {layers::kColLS, kColBuf};
    const auto fade_of = [](int q) { return 0.4f + 0.6f * static_cast<float>(q) / static_cast<float>(n_tier - 1); }; // 无冲击最淡, 金额段越大越深
    return c == kIdx ? ImVec4(kColIndex.x, kColIndex.y, kColIndex.z, 1.f)                                            // 与 K 线叠加的指数同色相, 这里是前景线: 不透明
                     : ImVec4(cols[c].x, cols[c].y, cols[c].z, fade_of(q));
  }

  Pick draw(int sel_hold) {
    // 各线的节点与圆滑折线 (先算: y 轴半幅按可见线定, 须在 Setup 之前)
    struct Curve {
      int c, q;
      std::vector<double> xk, yk, xs, ys;
    };
    std::vector<Curve> curves;
    double span = 0.0; // 可见线节点的 |年化| 最大
    for (int c = 0; c < n_row; ++c)
      for (int q = 0; q < n_tier; ++q) {
        if (!has_cell(c, q))
          continue;
        Curve &cv = curves.emplace_back(Curve{c, q, {}, {}, {}, {}});
        for (int i = 0; i < n_hold; ++i)
          if (const std::optional<double> y = node(c, q, i))
            cv.xk.push_back(i), cv.yk.push_back(*y);
        math::pchip_dense(cv.xk, cv.yk, cv.xs, cv.ys);
        char name[64];
        line_name(c, q, name);
        const ImPlotItem *it = ImPlot::GetItem(name); // 上帧的显隐 (首帧没有 = 默认)
        if (it ? it->Show : shown_default(c, q))
          for (const double y : cv.yk)
            span = std::max(span, std::fabs(y));
      }
    const double half = std::clamp(span * 1.1, 1.0, kTermSpan);
    ImPlot::SetupAxes(nullptr, nullptr, kit::kAxisThin, kit::kAxisThin);
    ImPlot::SetupAxisLimits(ImAxis_Y1, -half, half, ImPlotCond_Always); // 0 轴恒居中
    ImPlot::SetupAxisTicks(ImAxis_X1, pos.data(), n_hold, labels.data());
    layers::follow_limits(ImAxis_X1, -0.6, n_hold - 0.4);
    kit::thin_setup();
    if (sel_hold >= 0 && sel_hold < n_hold) { // 选定 Hold: 淡竖线 (先画, 垫在线下)
      const double xs_sel = sel_hold;
      ImPlot::SetNextLineStyle(ImVec4(0.4f, 0.8f, 1.0f, 0.35f), 1.5f);
      ImPlot::PlotInfLines("##sel", &xs_sel, 1, ImPlotItemFlags_NoFit);
    }
    Pick pk;
    for (const Curve &cv : curves) {
      const int c = cv.c, q = cv.q;
      const ImVec4 col = line_col(c, q);
      const float hl = highlit(c, q) ? layers::kHiScale : 1.f;
      char name[64];
      line_name(c, q, name);
      if (!shown_default(c, q))
        ImPlot::HideNextItem(true, ImPlotCond_Once);
      ImPlot::SetNextLineStyle(col, (c == kIdx ? 1.5f : 2.5f) * (0.5f + 0.5f * col.w) * hl);
      ImPlot::PlotLine(name, cv.xs.data(), cv.ys.data(), static_cast<int>(cv.xs.size()));
      ImPlot::SetNextMarkerStyle(c == kIdx ? ImPlotMarker_Square : c == kBuf ? ImPlotMarker_Diamond
                                                                             : ImPlotMarker_Circle,
                                 3.f * hl, col, IMPLOT_AUTO, col);
      ImPlot::PlotScatter(name, cv.xk.data(), cv.yk.data(), static_cast<int>(cv.xk.size())); // 同名 → 同一图例项, 一起显隐
      const ImPlotItem *item = ImPlot::GetItem(name);                                        // 刚 Plot 过, 必在池里
      assert(item);
      if (pk.hovered && item->Show)
        for (size_t k = 0; k < cv.xk.size(); ++k)
          pk.offer(cv.xk[k], cv.yk[k], c, q, static_cast<int>(cv.xk[k]));
    }
    return pk;
  }

  bool legend() const {
    constexpr float kFontScale = 0.75f; // 小字 + 窄列距: 少挡绘图区
    ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kFontScale);
    const ImPlotStyle &ps = ImPlot::GetStyle();
    const ImVec2 inner = ps.LegendInnerPadding;
    const float th = ImGui::GetFontSize(), sw = th * 0.6f, gx = th * 0.35f;
    float w_head = 0.f;
    for (int c = 0; c < n_row; ++c)
      w_head = std::max(w_head, ImGui::CalcTextSize(rows[c]).x);
    std::vector<float> w_col(static_cast<size_t>(n_tier)), x_col(static_cast<size_t>(n_tier));
    float w_box = 2.f * inner.x + w_head;
    for (int q = 0; q < n_tier; ++q) {
      w_col[static_cast<size_t>(q)] = std::max(ImGui::CalcTextSize(tier_names[static_cast<size_t>(q)].c_str()).x, sw);
      w_box += gx + w_col[static_cast<size_t>(q)];
    }
    const float h_box = 2.f * inner.y + static_cast<float>(n_row + 1) * th;
    const ImVec2 p0 = ImPlot::GetPlotPos(), ps0 = ImPlot::GetPlotSize();
    const ImVec2 o(p0.x + ps0.x - ps.LegendPadding.x - w_box, p0.y + ps0.y - ps.LegendPadding.y - h_box); // 右下角
    float x = o.x + inner.x + w_head;
    for (int q = 0; q < n_tier; ++q) {
      x_col[static_cast<size_t>(q)] = x + gx;
      x = x_col[static_cast<size_t>(q)] + w_col[static_cast<size_t>(q)];
    }
    const ImRect box(o, ImVec2(o.x + w_box, o.y + h_box));
    const auto y_row = [&](int c) { return box.Min.y + inner.y + static_cast<float>(c + 1) * th; }; // c = −1 → 列头行
    const auto btn = [&](const ImRect &r, const char *id, bool &hover) {
      bool held = false;
      const ImGuiID gid = ImGui::GetID(id);
      ImGui::KeepAliveID(gid);
      return ImGui::ButtonBehavior(r, gid, &hover, &held, ImGuiButtonFlags_AllowOverlap | ImGuiButtonFlags_PressedOnClick);
    };
    const auto item_of = [&](int c, int q) {
      char nm[64];
      line_name(c, q, nm);
      ImPlotItem *it = ImPlot::GetItem(nm); // 本帧刚 Plot 过, 必在池里
      assert(it);
      return it;
    };
    // 集合 (c0, q0) 的各线 (c / q = −1 = 不限; 行头 (c, −1) / 列头 (−1, q) / 格 (c, q) 同一种集合)
    const auto each = [&](int c0, int q0, auto &&fn) {
      for (int c = 0; c < n_row; ++c)
        for (int q = 0; q < n_tier; ++q)
          if (has_cell(c, q) && (c0 < 0 || c == c0) && (q0 < 0 || q == q0))
            fn(item_of(c, q));
    };
    const auto shown = [&](int c0, int q0) {
      bool any = false;
      each(c0, q0, [&](const ImPlotItem *it) { any = any || it->Show; });
      return any;
    };
    bool bg_hover = false;
    btn(box, "##term_legend", bg_hover);
    ImDrawList &dl = *ImPlot::GetPlotDrawList();
    ImPlot::PushPlotClipRect();
    dl.AddRectFilled(box.Min, box.Max, ImPlot::GetStyleColorU32(ImPlotCol_LegendBg));
    dl.AddRect(box.Min, box.Max, ImPlot::GetStyleColorU32(ImPlotCol_LegendBorder));
    const ImU32 c_text = ImGui::GetColorU32(ImGuiCol_Text), c_dis = ImGui::GetColorU32(ImGuiCol_TextDisabled), c_hover = ImGui::GetColorU32(ImGuiCol_PlotLinesHovered);
    bool hl = false;
    int hl_c = -1, hl_q = -1;
    // 一个键 (行头 / 列头 / 格): 点 = 切集合 (有显示的 → 全隐, 否则全显; 格即单线翻转), 悬停 = 集合加粗 (下帧); 返回是否悬停
    const auto key = [&](const ImRect &r, int c0, int q0) {
      char id[48];
      std::snprintf(id, sizeof(id), "##term_lg_%d_%d", c0, q0);
      bool hover = false;
      if (btn(r, id, hover)) {
        const bool any = shown(c0, q0);
        each(c0, q0, [&](ImPlotItem *it) { it->Show = !any; });
      }
      if (hover)
        hl = true, hl_c = c0, hl_q = q0;
      return hover;
    };
    const auto head_col = [&](bool hover, int c0, int q0) { return hover ? c_hover : shown(c0, q0) ? c_text
                                                                                                   : c_dis; };
    for (int q = 0; q < n_tier; ++q) { // 列头
      const float xq = x_col[static_cast<size_t>(q)], wq = w_col[static_cast<size_t>(q)];
      const ImRect r(ImVec2(xq, y_row(-1)), ImVec2(xq + wq, y_row(-1) + th));
      const char *t = tier_names[static_cast<size_t>(q)].c_str();
      const bool hover = key(r, -1, q);
      dl.AddText(ImVec2(xq + (wq - ImGui::CalcTextSize(t).x) * 0.5f, r.Min.y), head_col(hover, -1, q), t);
    }
    for (int c = 0; c < n_row; ++c) {
      const float yc = y_row(c);
      const ImRect rh(ImVec2(box.Min.x + inner.x, yc), ImVec2(box.Min.x + inner.x + w_head, yc + th)); // 行头
      const bool hover_h = key(rh, c, -1);
      dl.AddText(rh.Min, head_col(hover_h, c, -1), rows[c]);
      for (int q = 0; q < n_tier; ++q) {
        if (!has_cell(c, q))
          continue;
        const float xq = x_col[static_cast<size_t>(q)], wq = w_col[static_cast<size_t>(q)];
        const ImVec2 sq(xq + (wq - sw) * 0.5f, yc + (th - sw) * 0.5f);
        const bool hover = key(ImRect(ImVec2(xq, yc), ImVec2(xq + wq, yc + th)), c, q);
        const ImPlotItem *it = item_of(c, q);
        ImVec4 lc = line_col(c, q);
        lc.w = std::max(lc.w, 0.4f) * (hover ? 0.75f : 1.f);
        if (it->Show)
          dl.AddRectFilled(sq, ImVec2(sq.x + sw, sq.y + sw), ImGui::ColorConvertFloat4ToU32(lc));
        else
          dl.AddRect(sq, ImVec2(sq.x + sw, sq.y + sw), hover ? ImGui::ColorConvertFloat4ToU32(lc) : c_dis);
      }
    }
    ImPlot::PopPlotClipRect();
    ImGui::PopFont();
    s_hl = hl, s_hl_c = hl_c, s_hl_q = hl_q;
    return bg_hover;
  }

  void tooltip(const Pick &pk, bool on_legend) {
    // 端 s 的毛每期均值 (多空的两本): 多头 = 做多端组超额, 空头 = 做空端组 (−其做多超额)
    const auto end_gross = [&](int s, int i) { return s == kTop ? end_period(hs[i], kTop) : -end_period(hs[i], kBot); };
    const int pc = pk.c, pq = pk.q, pi = pk.i;
    if (pc >= 0) {
      ImVec4 col = line_col(pc, pq);
      col.w = 1.f;
      pk.ring(col);
    }
    if (pc == kIdx) {
      char idx_name[64];
      line_name(kIdx, 0, idx_name);
      char ann[32];
      std::snprintf(ann, sizeof(ann), "%+.2f %%", 100.0 * pool_ann[pi]);
      kit::Card{.title = std::string(idx_name) + "  h=" + labels[static_cast<size_t>(pi)]}
          .row("年化", ann)
          .note("池内全部成分等权做多 (可买才建仓), 每批 1/h̄, 不扣成本; 全期逐行收益和 / 天数 × " + std::to_string(rule::kDaysPerYear))
          .show();
    } else if (pc >= 0) {
      // 账 (bp/期): 线的本 = 多空本 (毛 ls_period, 流水 = 两端均) · 缓冲多头 该段最优本 → 每期账目 pnl; 净 × 期数 = 画的 y
      constexpr double bp = 1e4;
      const HoldEval &h = hs[pi];
      const BufStat &bs = h.buf;
      const BufAt b = pc == kBuf ? buf_at(pi, pq).b : BufAt{};
      const rule::TurnFlow &f = pc == kBuf ? bs.at(b).flow : h.turn.lv[0];
      const rule::AmountId amount = amount_of(pq ? pq : 1);
      const factor::stat::Pnl p = pc == kLs ? h.ls_pnl(amount, fee) : h.buf_pnl(b, amount, fee);
      const double gross = p.gross, ppy = p.ppy;
      const char *tier = tier_names[static_cast<size_t>(pq)].c_str();
      // 一行一项, 三列定位 (SameLine 绝对 x, 不靠 printf 补空格 —— 中文字节宽 ≠ 字形宽): 名目 | 数值 | 注
      constexpr float kXVal = 90.f, kXNote = 230.f;
      const auto row = [&](const char *name, const char *value, const char *note) {
        ImGui::TextUnformatted(name);
        ImGui::SameLine(kXVal);
        ImGui::TextUnformatted(value);
        ImGui::SameLine(kXNote);
        ImGui::TextDisabled("%s", note);
      };
      char v[64], note[192];
      ImGui::BeginTooltip();
      ImGui::Text("%s %s  h=%s", rows[pc], tier, labels[static_cast<size_t>(pi)]);
      ImGui::Separator();
      std::snprintf(v, sizeof(v), "%+.2f bp/期", gross * bp);
      if (pc == kLs)
        std::snprintf(note, sizeof(note), "½ (多头 %+.2f + 空头 %+.2f)", end_gross(kTop, pi) * bp, end_gross(kBot, pi) * bp);
      else
        std::snprintf(note, sizeof(note), "前 %g%% · N %g, 日均 %.1f 只 (满仓 %.0f)", b.in() * 100.0, factor::stat::buf_n(b.n), bs.at(b).hold, b.cap(h.cap));
      row("毛", v, note);
      double net = gross;
      if (pq > 0) {
        const char *both = pc == kLs ? "两端均" : "";
        net = p.net();
        ImGui::Spacing();
        // 买 / 卖费率 = 该侧量加权的 (冲击 + 税佣); 年换手 = 单边 Σ Δw⁺ / 全部行 × 每年满仓轮数 (同一时刻交接的只算差额);
        // 均摊成本 = 两侧 Σ 量 × 费率 / 全部行
        for (int s = 0; s < rule::kSideCount; ++s) {
          std::snprintf(v, sizeof(v), "%.2f bp", fee.rate(f, amount, static_cast<rule::Side>(s)) * bp);
          row(s == rule::kBuy ? "买入费率" : "卖出费率", v, s == rule::kBuy ? "冲击 + 佣金" : "冲击 + 佣金 + 印花");
        }
        std::snprintf(v, sizeof(v), "%.1f 倍/年", p.turn());
        row("年换手", v, both);
        std::snprintf(v, sizeof(v), "%.2f bp/期", p.cost * bp);
        row("均摊成本", v, both);
      }
      ImGui::Spacing();
      if (pq > 0) {
        std::snprintf(v, sizeof(v), "%+.2f bp/期", net * bp);
        row("净", v, "= 毛 − 成本");
      }
      std::snprintf(v, sizeof(v), "%+.2f %%", net * ppy * 100.0);
      std::snprintf(note, sizeof(note), "= %s × %.0f 期/年", pq > 0 ? "净" : "毛", ppy);
      row("年化", v, note);
      ImGui::EndTooltip();
    } else if (pk.hovered && !on_legend) {
      kit::tip("横轴 = 持有期, 纵轴 = 满仓年化均值超额 (%%, 0 轴居中)\n悬停节点看该点的账");
    }
  }
};

} // namespace

// 右下: 期限结构 = 全部持有期的 多空 (= ½ (做多端组超额 + 做空端组的 −做多超额)) / 缓冲多头 (该持有期净多头最优的调仓缓冲本)
//   均值, PCHIP 圆滑折线 + 节点圆点. 两线 × (毛 + 全部金额段) 一次画全 (无冲击最淡, 金额段越大线越粗越深), 成本只在这张图出现; 默认只显 无冲击 + 首个金额段.
// 另一条池均线 (池等权做多的绝对年化, 与因子无关; 不扣成本 = "池均 无冲击"): 看池本身在各持有期的漂移, 与超额线同轴对照.
// y 轴 0 恒居中: 半幅 = 可见线节点的 |年化| 最大 (留边, 夹在 kTermSpan 内).
// 图例 = 自绘矩阵 (ImPlot 图例只能单列 / 单行), 右下: 行 = 线 (多空 / 缓冲多头 / 池均), 列 = 金额段 (无冲击 / 各金额), 格 = 该线色块;
//   点格切该线, 点行头 / 列头切整行 / 整列 (有显示的 → 全隐, 否则全显); 悬停格 / 头 → 对应线加粗 (下帧)
// 口径 = Stat 契约【持仓口径】的每期真实收益 (所评方向; 端 = end_period = HoldStat::group 两端; ls_period = Σ ls / 全部行, 不触发行记 0).
// 净线 = 毛 − 该本该持有期均摊换手成本 (Stat 账集流水 (lib/factor/stat/model/Pnl.hpp) pnl(本, 金额段), 含税佣与冲击 (Fee); 成本都使线下移;
// 多空本的流水 = 两端均): 纯派生, 现算. 均摊成本随 h 变 (交接与否 / 每期换手量随 h 变), 所以每 h 一份流水 (各金额段同一份量).
//   毛 多空 的样本是 J ∧ ok 行, 成本的样本是端成员 ∧ 标签有效格 (与组计数同口径)
// 缓冲多头: 每个 (持有期, 金额段) 一张 BufGrid (与因子表 buf~ / 左侧热力图同一份), 挑该段净多头最优的本 (best; 毛列按毛挑); 锚点型从不交接, 即持仓率前 M 整建整平
// e.by_hold = 各持有期的毛统计、流水与调仓缓冲。n < 3 的持有期不作节点.
// pool_ann[n_hold] = 池等权指数各持有期的算术年化 (InspectResult::pool_ann, 绝对口径; 与因子无关); nullptr = 不画 (Factors 表 stat 无此项)
// 悬停: 就近命中一个可见数据点 (线 × 金额段 × 持有期, Pick) → 高亮圈 + 该点的账 (bp/期): 毛 → 费率 / 换手 → 均摊 → 净 → × 期数 = 画的年化
void plot_term(const EvalStat &e, const float *pool_ann, const rule::Fee &fee, int sel_hold, const char *src, const ImVec2 &size) {
  assert(e.n_hold() >= 1);
  char title[128];
  std::snprintf(title, sizeof(title), "期限结构(%s)###term", src);
  kit::ThinPlot tp;
  if (!ImPlot::BeginPlot(title, size, ImPlotFlags_NoMenus | ImPlotFlags_NoLegend))
    return;
  layers::CompactLegend cl;
  TermPlot plot(e, pool_ann, fee);
  const Pick pick = plot.draw(sel_hold);
  const bool on_legend = plot.legend();
  plot.tooltip(pick, on_legend);
  kit::thin_end();
}

// 右下左半: 调仓缓冲热力图 = 选定 Hold 的全部本 (横 = 缓冲率 N, 纵 = 持仓率: 持秩前 1 / 2 / 5 / 10 / 20 / 40 / 60 / 80%, 自上而下; grid, 与因子表 buf~ 同一份;
//   成本 = Config 口径段). 指标四选一 (头行紧凑单选按钮); 色 = 毛 / 净多头以 0 为中性 (±30% 饱和, 正红负绿), 年换手 / 持仓只数 (恒正) 中性 → 红 (按本图最大值), 日均持仓不足 kBufMinHold 只暗灰,
//   框 = 最优本 (净多头); 悬停格 → 该本的账 (锚点型从不交接, 各列同一份). 选定 Hold 有效行不足 → 空图带原因
void plot_buf(const EvalStat &e, const rule::Fee &fee, rule::AmountId amount, int sel_hold, BufMetric &metric, const ImVec2 &size) {
  assert(sel_hold >= 0 && sel_hold < e.n_hold());
  const HoldEval &h = e.by_hold[static_cast<size_t>(sel_hold)];
  const std::string hname = hold_name(h.hold);
  if (h.n < 3) {
    const std::string why = hname + ": 有效行不足 3";
    layers::empty_plot("调仓缓冲###buf", size, why.c_str());
    return;
  }
  const BufGrid g = h.grid(amount, fee);
  // 定尺寸子窗: 头行再长也不撑宽本格 (右侧两图不被挤出)
  ImGui::BeginChild("##buf_box", size, ImGuiChildFlags_None, ImGuiWindowFlags_NoScrollbar | ImGuiWindowFlags_NoScrollWithMouse);
  for (int i = 0; i < kBufMetrics; ++i) { // 指标单选: 紧凑按钮, 选中的高亮
    if (i)
      ImGui::SameLine(0.f, 2.f);
    const bool on = metric == static_cast<BufMetric>(i);
    if (on)
      ImGui::PushStyleColor(ImGuiCol_Button, ImGui::GetStyleColorVec4(ImGuiCol_ButtonActive));
    if (ImGui::SmallButton(kBufMetricNames[i]))
      metric = static_cast<BufMetric>(i);
    if (on)
      ImGui::PopStyleColor();
  }
  const ImVec2 avail = ImGui::GetContentRegionAvail();
  const BufAt at = buf_heat(g, metric, ImVec2(avail.x, std::max(40.f, avail.y)), true);
  if (at.valid()) {
    ImGui::BeginTooltip();
    buf_cell_tip(g, at);
    ImGui::EndTooltip();
  }
  ImGui::EndChild();
}

// 锚点在表显示序里 dir 方向的相邻有效权重行 (绕一圈; 锚点藏在折叠父行里 → 从父行起); 没有 → nullptr

} // namespace alpha::gui::detail
