// Alpha → Inspect 页: 下面 2×2 图 (左上分层 / 右上资产轴 + K 线 / 左下分布 / 右下调仓缓冲 + 期限结构 + 日内 rIC)
#include "alpha/engine/factors/model/Table.hpp"
#include "alpha/gui/tab/inspect/Common.hpp"

#include "shared/gui/widget/Tip.hpp"

namespace alpha::gui::detail {

void grid(TabInspectState &ui, app::KlineService &ksvc, const app::InspectResult *res, const FactorRow &row, int k_sub, int sel_hold, rule::HoldId cur_hold, bool busy,
          const FactorViewContext &ctx) {
  const int n_hold = ctx.ft->y.holds.n;
  // ---- 2×2 图 ----
  const ImVec2 avail = ImGui::GetContentRegionAvail();
  const float sp = ImGui::GetStyle().ItemSpacing.x;
  const ImVec2 cell(std::max(100.f, (avail.x - sp) * 0.5f), std::max(100.f, (avail.y - ImGui::GetStyle().ItemSpacing.y) * 0.5f));
  const char *wait_hint = busy ? "计算中…" : "重算后可见";

  HoldDer &der = ui.by_hold.val;
  if (res) {
    roll_layers(der, ui.window > 0 ? std::min(ui.window, der.days) : der.days);
    plot_layers(der, ui.absolute, ui.cursor_day, cell);
  } else
    layers::empty_plot("分层对数累计###layers", cell, wait_hint);
  ImGui::SameLine();
  // 右上: 头行 (◂ ▸ 步进 + 资产轴条) + K 线
  if (res && k_sub >= 0) {
    ImGui::BeginGroup();
    const DayDer &ax = ui.by_day.val;
    const int n = static_cast<int>(ax.order.size());
    int pos = -1; // 选中资产在光标日序里的位置 (-1 = 当日无值)
    for (int i = 0; i < n; ++i)
      if (ax.order[static_cast<size_t>(i)] == k_sub) {
        pos = i;
        break;
      }
    char name[96];
    asset_label(ctx, ui.asset_gid, name, sizeof(name));
    bool moved = false;
    const float row_x0 = ImGui::GetCursorPosX();
    ImGui::BeginDisabled(pos <= 0);
    if (ImGui::ArrowButton("##prev_asset", ImGuiDir_Left)) // 沿光标日序步进 (#1 = G20 侧)
      --pos, moved = true;
    ImGui::EndDisabled();
    ImGui::SameLine(0.f, 2.f);
    ImGui::BeginDisabled(pos < 0 || pos + 1 >= n);
    if (ImGui::ArrowButton("##next_asset", ImGuiDir_Right))
      ++pos, moved = true;
    ImGui::EndDisabled();
    ImGui::SameLine();
    const ImGuiStyle &st = ImGui::GetStyle();
    const float strip_w = std::max(50.f, cell.x - (ImGui::GetCursorPosX() - row_x0) - ImGui::CalcTextSize("(?)").x - st.ItemSpacing.x);
    if (plot_asset_axis(ui, ctx, pos, ImVec2(strip_w, ImGui::GetFrameHeight())))
      moved = true;
    ImGui::SameLine();
    ImGui::AlignTextToFramePadding();
    ImGui::TextDisabled("(?)");
    // R(t) = r16(x) / kRankMax (CS 截面秩 / TS 自身分位), 与组号同向; 池 = 截面门控 g, 出池段秩不入评估 (K 线用不看池的秩淡色显示);
    // 选中沿资产粘住: 拖光标只换序, K 线不重载, 换池轴才重选.
    // 青线 line_t = EMA_L(个股)_{t−L} · exp(EMA_S(log(I_t / EMA_L(I)_{t−L}))), L = kRefDays 交易日行数, S = kRefSmooth 行:
    //   基准 = L 行前的 EMA_L (当前价不进基准), 指数偏移再 EMA_S 压分钟噪声; 个股 close 无成交分钟前值填充, 跨日连续算; 线从首根蜡烛 + L 起有值
    // 黄线每帧按视野内首根蜡烛重锚, 带着全区间历史, 长视野下与个股渐行渐远; 青 / 黄两线只在绝对口径 (超额口径下指数按定义恒平)
    if (ImGui::IsItemHovered())
      kit::tip("资产条 = 光标日池内全部资产按因子值排序 (左 = 因子值最高, G20 侧), 格色 = 组色\n"
               "• 换资产: ◂ ▸ / 在条上按下选中, 按住拖动连续换\n"
               "K 线 (前复权, 末日 = 原价; 口径随控件行开关)\n"
               "• 超额: 个股 ÷ 池等权逐行指数 (末根 = 前复权价), 蜡烛涨跌 = 相对池的涨跌\n"
               "• 绝对: 原价走势\n"
               "• 蜡烛色 = 持仓组色: 上一根收尾时的因子组 (G1 蓝 → G20 橙; 淡 = 池外, 暗灰 = 无值)\n"
               "• 青线 (绝对) = 个股跟着指数近期走势应在的价; 蜡烛 − 青线 = 相对指数的偏移\n"
               "• 黄线 (绝对) = 池等权指数 (默认隐藏)\n"
               "• 累计 rIC (右轴) = 当前 Hold 的逐行 rIC 累计; 斜率 = 该段因子有效性; 蓝 = 新高, 回撤越深越红");
    const float sp_y = st.ItemSpacing.y;
    if (moved && pos >= 0 && pos < n)
      ui.asset_gid = ax.gid[static_cast<size_t>(pos)];
    char title[160];
    std::snprintf(title, sizeof(title), "分钟K %s  %s###kline", name, ui.absolute ? "绝对" : "超额 (÷ 池等权)");
    const float kh = std::max(60.f, cell.y - ImGui::GetFrameHeight() - sp_y);
    plot_kline(ui, *res, ksvc.stream(), ui.cursor_day, title, ImVec2(cell.x, kh));
    ImGui::EndGroup();
  } else {
    layers::empty_plot("资产 K 线###kline", cell, wait_hint);
  }

  if (res) { // 左下一格分两半: rIC 分布 | 因子分布
    const ImVec2 half(std::max(50.f, (cell.x - sp) * 0.5f), cell.y);
    plot_ic(*res, der, sel_hold, half);
    ImGui::SameLine();
    plot_alpha(*res, half);
  } else
    layers::empty_plot("IC 分布###ic", cell, wait_hint);
  ImGui::SameLine();
  // 右下一格分两半: 调仓缓冲热力图 | 期限结构 + 日内 rIC (上下). 缓冲 / 期限结构同一份 stat: Inspect 结果优先 (另带池指数), 否则 Factors 表的
  const ImVec2 half(std::max(50.f, (cell.x - sp) * 0.5f), cell.y);
  const ImVec2 half_v(half.x, std::max(50.f, (half.y - ImGui::GetStyle().ItemSpacing.y) * 0.5f));
  const EvalStat *ev = res ? static_cast<const EvalStat *>(res) : row.has_stat && row.n_hold() == n_hold ? static_cast<const EvalStat *>(&row)
                                                                                                         : nullptr;
  const char *src = res ? "Inspect" : "Factors Run";
  constexpr const char *kNoStat = "无 stat (Factors 页 Run 或此处重算)";
  if (ev)
    plot_buf(*ev, ctx.fee, ctx.amount, sel_hold, ui.buf_metric, half);
  else
    layers::empty_plot("调仓缓冲###buf", half, kNoStat);
  ImGui::SameLine();
  ImGui::BeginGroup();
  if (ev)
    plot_term(*ev, res ? res->pool_ann : nullptr, ctx.fee, sel_hold, src, half_v);
  else
    layers::empty_plot("期限结构###term", half_v, kNoStat);
  if (res) { // 择时口径: 点柱钉 / 解钉当前 Hold 的调仓时刻 (进请求 key, 自动重算)
    int16_t &pin = ui.pin.r[cur_hold];
    if (const int r = plot_tod(der, ui.by_res.val, timed(res->frame, factor_level(res->lv).seg), pin, half_v); r >= 0)
      pin = static_cast<int16_t>(r == pin ? -1 : r);
  } else
    layers::empty_plot("日内 rIC###tod", half_v, wait_hint);
  ImGui::EndGroup();
}

} // namespace alpha::gui::detail
