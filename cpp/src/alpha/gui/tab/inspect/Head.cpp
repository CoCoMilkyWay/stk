// Alpha → Inspect 页: 左上头部 = 头信息行 / 控件行 / 作用域行 + 状态行
#include "alpha/engine/factors/model/Table.hpp"
#include "alpha/gui/tab/inspect/Common.hpp"
#include "alpha/gui/widget/ExprCard.hpp"
#include "features/engine/store/file/Pools.hpp"

#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Tip.hpp"
#include "shared/gui/widget/Widget.hpp"

namespace alpha::gui::detail {

namespace {

// 按表的显示序循环到 dir 侧相邻的有效权重行; 无 → nullptr
const FactorRow *neighbor(const FactorView &v, int dir) {
  const int n = static_cast<int>(v.order.size()), at = v.at(v.anchor);
  for (int step = 1; at >= 0 && step < n; ++step)
    if (const FactorRow &r = v.rows[static_cast<size_t>(v.order[static_cast<size_t>(((at + dir * step) % n + n) % n)].idx)]; inspectable(r))
      return &r;
  return nullptr;
}

} // namespace

bool factor_line(FactorView &v, const FactorRow &sel, const FactorRow &row) {
  const bool switching = row.key != sel.key;
  // 不切页换权重: 按表的显示序循环到相邻有效权重行 (自动起算随之)
  const FactorRow *prev = neighbor(v, -1), *next = neighbor(v, +1);
  ImGui::BeginDisabled(!prev);
  if (ImGui::ArrowButton("##prev_factor", ImGuiDir_Left))
    v.anchor = prev->key;
  ImGui::EndDisabled();
  ImGui::SameLine(0.f, 2.f);
  ImGui::BeginDisabled(!next);
  if (ImGui::ArrowButton("##next_factor", ImGuiDir_Right))
    v.anchor = next->key;
  ImGui::EndDisabled();
  ImGui::SameLine();
  ImGui::Text("%s  %s  #%s", row.name_cn.c_str(), row.name_en.c_str(), hold_name(static_cast<rule::HoldId>(row.hold_src)).c_str());
  if (ImGui::IsItemHovered())
    kit::tip("%s  (搜自 h %s)\n◂ ▸ 切到表里相邻的权重", row.file.c_str(), hold_name(static_cast<rule::HoldId>(row.hold_src)).c_str());
  if (switching) {
    ImGui::SameLine();
    if (sel.error.empty())
      ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Busy), "→ %s  %s (计算中…)", sel.name_cn.c_str(), sel.name_en.c_str());
    else
      ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "→ %s BROKEN: %s", sel.name_en.c_str(), sel.error.c_str());
  }
  ImGui::SameLine();
  ImGui::TextDisabled("|");
  ImGui::SameLine();
  if (!row.error.empty()) {
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "BROKEN: %s", row.error.c_str());
    return false;
  }
  ImGui::Text("[%s]", factor::stat::frame_name(row.frame));
  if (ImGui::IsItemHovered())
    kit::tip("表达式按语法着色; 悬停表达式看整式卡片 (缩进树), 点击常驻\n"
             "• 前导 - (红) = 整体取反\n"
             "• 算子: 紫 = 逐点, 绿 = 时序窗, 橙 = 截面, 粉 = 组截面 (常驻卡片里悬停看说明)\n"
             "• 特征: 青 (前缀 档.层. 淡)\n"
             "• 参数: 黄 = d= / k= / h= 及其值, 品红 = 自由参数 (待 Search)\n"
             "• 括号按嵌套层轮换色\n"
             "• 蓝 $1 $2 … = 复用的子式 (各处只写名, 定义列在卡片「其中」)");
  ImGui::SameLine();
  expr_line(row.expr);
  if (!row.note.empty())
    ImGui::TextDisabled("%s", row.note.c_str());
  return true;
}

rule::HoldId controls(FactorView &v, TabInspectState &ui, const app::InspectResult *res, const FactorViewContext &ctx) {
  // ---- 控件行 = Hold + 开清仓 [+ 调仓时刻] / 分层 / 窗口 (只改怎么画; 级别见页顶; 各切换控件之间留间隔, 不然 "▸ 分层 ◂" 连成一片; 窗口滑条吃剩余宽, 不越出左栏) ----
  const FeatureTable &ft = *ctx.ft;
  const int n_hold = ft.y.holds.n;
  ImGui::AlignTextToFramePadding();
  hold_help(ft, v.hold(ft));
  ImGui::SameLine(0.f, 4.f);
  ImGui::BeginGroup(); // Hold 周期名 + 开 / 清仓 (时点 / 价分色; 占位 = 各持有期最宽一条, 后面的控件不随 Hold 跳)
  hold_cycler(v.hold_idx, ft);
  const rule::HoldId cur_hold = v.hold(ft);
  if (n_hold) {
    float w_max = 0.f;
    for (int i = 0; i < n_hold; ++i)
      w_max = std::max(w_max, hold_pts_line(hold_pts(ft.y.holds.k[static_cast<size_t>(i)], ft.lv), false));
    ImGui::SameLine(0.f, kCtlGap * 0.5f);
    const float x0 = ImGui::GetCursorPosX();
    hold_pts_line(hold_pts(cur_hold, ft.lv));
    ImGui::SameLine(0.f, 0.f);
    ImGui::Dummy(ImVec2(std::max(0.f, x0 + w_max - ImGui::GetCursorPosX()), 0.f));
  }
  ImGui::EndGroup();
  // 调仓时刻 (择时口径) = "调仓 ◂ HH:MM 手点|自动 ▸": ◂ ▸ 钉到前 / 后一个日内 rIC 有值的行 (自动重算); 钉住时点时刻 = 解钉回自动; 显示的是要算的 (钉了即换, 不等结果)
  if (const int hi = res ? res->index_of(cur_hold) : -1; hi >= 0 && res->by_hold[hi].row >= 0) {
    ImGui::SameLine(0.f, kCtlGap);
    int16_t &pin = ui.pin.r[cur_hold];
    const bool pinned = pin >= 0;
    const int S = factor_level(res->lv).seg, at = pinned ? pin : res->by_hold[hi].row;
    const float *tod = res->tod_at(hi);
    const int prev = tod_step(tod, S, at, -1), next = tod_step(tod, S, at, +1);
    const std::vector<std::string> clk = row_clocks(ft.lv);
    ImGui::BeginGroup();
    ImGui::AlignTextToFramePadding();
    ImGui::TextDisabled("调仓");
    ImGui::SameLine(0.f, 4.f);
    ImGui::BeginDisabled(prev < 0);
    if (ImGui::ArrowButton("##tod_prev", ImGuiDir_Left))
      pin = static_cast<int16_t>(prev);
    ImGui::EndDisabled();
    ImGui::SameLine(0.f, 2.f);
    char label[48];
    std::snprintf(label, sizeof(label), "%s %s###tod_at", clk[static_cast<size_t>(at)].c_str(), pinned ? "手点" : "自动");
    ImGui::PushStyleColor(ImGuiCol_Text, pinned ? kColPin : layers::kColTop);
    if (ImGui::Button(label, ImVec2(ImGui::CalcTextSize("00:00 手点").x + 2.f * ImGui::GetStyle().FramePadding.x, 0.f)) && pinned)
      pin = -1;
    ImGui::PopStyleColor();
    ImGui::SameLine(0.f, 2.f);
    ImGui::BeginDisabled(next < 0);
    if (ImGui::ArrowButton("##tod_next", ImGuiDir_Right))
      pin = static_cast<int16_t>(next);
    ImGui::EndDisabled();
    ImGui::EndGroup();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("择时口径 (CS 因子 × 日内层): 每天只在这一行开仓; 自动 = 该持有期全部开仓行里日内 rIC 均值最高的一行 (右下日内 rIC 的红柱)\n"
               "• ◂ ▸ = 钉到前 / 后一个日内 rIC 有值的行; 或直接点日内 rIC 的柱 (光标吸附到行); 钉住的柱黄, 自动会回到的那柱描红边\n"
               "• 钉住时点时刻 / 再点钉住的柱 = 解钉回自动; 改了即自动重算\n"
               "• 整页各图与 stat 都按它 (每日一批, 资金口径 h̄ 照协议表)\n"
               "• Search 打分 / Agent 判优 / 组合 / 实盘仍按每行一批");
  }
  ImGui::SameLine(0.f, kCtlGap);
  {
    static const char *const kModes[2] = {"超额", "绝对"};
    int abs_idx = ui.absolute ? 1 : 0;
    if (cycler("口径", abs_idx, kModes, 2))
      ui.absolute = abs_idx == 1;
  }
  // 标签一律毛价格收益, 成本只进期限结构; 超额 = 组均 (lv − market), 绝对 = 组均 lv; LS = top(lv) + bottom(sv) 市场中性, 两口径同一条.
  // 尾部 = G20 / G1 内更极端的 50% / 20% / 5% (= 整截面 2.5% / 1% / 0.25%): 每级一条分层线 + 一条 LS, 右侧截面同步加柱, 越极端越细
  // K 线同一开关: 超额 = 个股 ÷ 池等权逐行指数, 绝对 = 前复权原价 + 指数线
  if (ImGui::IsItemHovered())
    kit::tip("左上分层与右上 K 线的口径\n"
             "分层: 窗口内日收益对数累计 × 一年 / 窗口天数 (全部线同一系数)\n"
             "• 超额: 减去市场, 看形状\n"
             "• 绝对: 含市场\n"
             "• 点图例 \"LS 50%%\" 等可看更极端的尾部\n"
             "K 线 (前复权):\n"
             "• 超额: 个股 ÷ 池等权逐行指数, 蜡烛走势 = 相对池的收益 (CS 因子秩预测的那部分)\n"
             "• 绝对: 原价走势 + 池等权指数 / 青线");
  ImGui::SameLine(0.f, kCtlGap);
  {
    const bool can_win = res != nullptr;
    const int days = can_win ? res->scope.days : 1;
    int w = ui.window > 0 ? std::min(ui.window, days) : days;
    ImGui::SetNextItemWidth(std::clamp(ImGui::GetContentRegionAvail().x, 90.f, 160.f));
    ImGui::BeginDisabled(!can_win);
    if (ImGui::SliderInt("##window", &w, 1, days, w >= days ? "窗口 全段" : "窗口 %d 天", ImGuiSliderFlags_Logarithmic | ImGuiSliderFlags_AlwaysClamp))
      ui.window = w >= days ? 0 : w;
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("分层图的滚动窗口 (交易日, 对数刻度): 每点 = 该日前 W 日的对数累计 × 一年 / W\n"
               "• 拉满 = 全段: 从起点的对数累计, 末点 = 全段对数年化\n"
               "• 起点前不足 W 日按 0 补\n"
               "• 右侧截面柱 = 光标日的窗口值, 分布 = 该窗口内的日收益, 图上淡色带 = 该窗口\n"
               "• 图例的对数年化 / 夏普 / 年换手恒为全段");
  }
  return cur_hold;
}

void scope_row(app::InspectService &isvc, TabInspectState &ui, const FactorRow &sel, const FactorRow &row, const std::shared_ptr<const app::InspectResult> &snap, const std::string &key,
               const FactorViewContext &ctx, std::optional<app::InspectAsk> &ask) {
  std::string msg;
  {
    std::lock_guard<std::mutex> lock(isvc.mutex);
    msg = isvc.msg;
  }
  const bool busy = isvc.busy();
  const int n_hold = ctx.ft->y.holds.n;
  const app::InspectResult *res = snap && snap->error.empty() ? snap.get() : nullptr;
  // ---- 作用域行 (样本内 / 外切换 + 作用域 + Recompute / Cancel) + 状态行 (左栏末) + 选定持有期的 stat 面板 (右栏) ----
  // match = 结果就是当前请求 (选中行 + 作用域); 否则仍整页画旧结果 (服务不清旧 result), 新结果发布一次性换; 头部显示行 row 已随结果
  const bool match = res && res->key == key;
  assert(!res || res->row == row.key || row.key == sel.key); // 显示行 = 结果权重 (结果权重已不在表里时退回选中行)
  ImGui::AlignTextToFramePadding();
  if (kit::toggle_btn(ui.oos ? "样本外###oos" : "样本内###oos", true, false, ui.oos ? &kit::theme::kWarn : &kit::theme::kAcc))
    ui.oos = !ui.oos;
  if (ImGui::IsItemHovered()) {
    const SearchMark *m = inspectable(sel) ? &search_mark(sel) : nullptr;
    kit::tip("点击切换样本内 / 外\n"
             "• 样本内 = 页顶近 N 年\n"
             "• 样本外 = 评估期取全期里训练期之前的一段 (不看页顶年数)\n"
             "• 训练期 = 该权重所在档 Search 时的评估期: %s..%s\n"
             "• 整段装不下内存时起点逐年后移 (留紧挨训练期的一段), 实际区间见右侧\n"
             "• 进请求, 切了自动重算",
             m ? base::dash(m->start_date).c_str() : "?", m ? base::dash(m->end_date).c_str() : "?");
  }
  ImGui::SameLine(0.f, kCtlGap);
  if (snap && !snap->error.empty()) {
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "算不了: %s", snap->error.c_str());
  } else if (res) {
    const StatScope &sc = res->scope;
    ImGui::TextDisabled("%s  %s..%s  %d 天 × %d 资产%s", features::store::pool_def(sc.pool).name_cn.c_str(), base::dash(sc.start_date).c_str(),
                        base::dash(sc.end_date).c_str(), sc.days, sc.A, match ? "" : "  (旧结果, 新请求计算中…)");
    if (ImGui::IsItemHovered())
      kit::tip("池 %s\n满仓 %.1f 只\n有效率 %.1f%%  可秩率 %.1f%%\n耗时 %.0f ms (%s, %s)", sc.pool.c_str(), res->n_hold() ? static_cast<double>(res->by_hold[static_cast<size_t>(0)].cap) : 0.0,
               res->valid_pct, res->rank_pct, res->eval_ms, sc.backend.c_str(), sc.time.c_str());
  } else {
    ImGui::TextDisabled("%s", busy ? "计算中…" : (ctx.axis_ready ? "尚未计算 (自动起算 / 重算)" : "资产轴未就绪, 先在 Data 页扫描"));
  }
  ImGui::SameLine(0.f, kCtlGap);
  const bool can_run = !busy && ctx.axis_ready && n_hold > 0 && sel.error.empty();
  // 手动起算 (算的是锚点行): 自动起算在 auto_inspect (两页都每帧调), 记下 key 免它重起
  const auto ask_sel = [&](app::InspectAsk a) {
    ask = std::move(a);
    ui.last_key = key;
  };
  ImGui::BeginDisabled(!can_run);
  if (kit::primary("重算", kit::btn_size()))
    ask_sel({.row = sel, .pin = ui.pin, .reload = true, .oos = ui.oos});
  ImGui::EndDisabled();
  // 重读特征库 → eval (CPU) → Stat; 留毛口径一级 Row[H][T] + 二级 + 各金额段组均冲击 (期限结构净线). 换因子自动起算只补缺的特征
  if (ImGui::IsItemHovered())
    kit::tip(ctx.axis_ready ? "弃缓存重算 (换因子会自动算, 一般不用点)" : "资产轴未就绪: 先在 Data 页扫描");
  ImGui::SameLine();
  ImGui::BeginDisabled(!busy);
  if (kit::tone("停止", kit::theme::kBad, kit::btn_size()))
    isvc.request_cancel();
  ImGui::EndDisabled();
  ImGui::SameLine(0.f, kCtlGap);
  kit::text_progress(isvc);
  if (!msg.empty()) { // 长消息在左栏内折行, 不伸进右栏
    ImGui::SameLine();
    ImGui::PushTextWrapPos(0.f);
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "· %s", msg.c_str());
    ImGui::PopTextWrapPos();
  }
}

} // namespace alpha::gui::detail
