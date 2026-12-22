// TabInspect — 内部件见 inspect/Common.hpp
#include "alpha/gui/TabInspect.hpp"

#include "alpha/gui/inspect/Common.hpp"
#include "lib/kit/theme/Theme.hpp"
#include "lib/kit/widget/Tip.hpp"
#include "lib/kit/widget/Widget.hpp"

namespace alpha::gui {

using namespace detail;

namespace {

const FactorRow *neighbor(const FactorView &v, int dir) {
  const int n = static_cast<int>(v.order.size()), at = v.at(v.anchor);
  for (int step = 1; at >= 0 && step < n; ++step)
    if (const FactorRow &r = v.rows[static_cast<size_t>(v.order[static_cast<size_t>(((at + dir * step) % n + n) % n)].idx)]; inspectable(r))
      return &r;
  return nullptr;
}

// 该行在当前作用域下的请求 key (与 make_inspect_req 产出的一致, 含钉住的调仓时刻 / 样本外); 锚点行 / 池 / 层换了先清钉住的
std::string request_key(const FactorRow &row, const FactorsUIContext &ctx, TabInspectState &ui) {
  if (std::string of = row.key + "|" + row.expr + "|" + ctx.pool + "|" + factor_level(ctx.lv).name; of != ui.pin_of)
    ui.pin = {}, ui.pin_of = std::move(of);
  FactorRef f = factor_ref(row);
  f.at = ui.pin;
  return app::inspect_key(ctx.lv, ctx.pool, ctx.years, ui.oos && inspectable(row) ? app::oos_end(row) : 0, row.key, f);
}

} // namespace

std::optional<app::InspectAsk> auto_inspect(app::InspectService &isvc, const FactorView &v, TabInspectState &ui, const FactorsUIContext &ctx) {
  const FactorRow *row = v.find(v.anchor);
  if (!row || !inspectable(*row) || !ctx.axis_ready || ctx.ft->y.holds.n == 0 || isvc.busy())
    return std::nullopt;
  const std::string key = request_key(*row, ctx, ui);
  if (ui.last_key == key) // 取消过 / 已发过的 key 不反复起 (Recompute 手动)
    return std::nullopt;
  if (const std::shared_ptr<const app::InspectResult> res = base::latest(isvc); res && res->key == key)
    return std::nullopt;
  ui.last_key = key;
  return alpha::app::InspectAsk{.row = *row, .pin = ui.pin, .oos = ui.oos};
}

std::optional<app::InspectAsk> render_tab_inspect(app::InspectService &isvc, app::KlineService &ksvc, FactorView &v, TabInspectState &ui, const FactorsUIContext &ctx) {
  std::optional<app::InspectAsk> ask;
  // 左键 = 框选缩放 (K 线 / 分层图手动 zoom), 右键 = 平移 (对仗 OrderFlow); 全局, 但本页与 OrderFlow 同向, 不冲突
  ImPlot::MapInputReverse();
  // 顶部 2:1 两栏: 左 = 头信息 + 控件 + 作用域, 右 = 选定持有期的 stat 面板
  if (!ImGui::BeginTable("##inspect_top", 2, ImGuiTableFlags_SizingStretchProp))
    return ask;
  ImGui::TableSetupColumn("##head", ImGuiTableColumnFlags_WidthStretch, 2.f);
  ImGui::TableSetupColumn("##stat", ImGuiTableColumnFlags_WidthStretch, 1.f);
  ImGui::TableNextRow();
  ImGui::TableNextColumn();
  ImGui::TextColored(kit::theme::kAcc, "因子");
  ImGui::SameLine();
  // sel = 锚点行 (◂ ▸ / 自动起算 / 重算的对象); row = 显示行 = 现结果的权重 (切换期间整页继续画旧的, 新结果到了一次性换),
  // 无结果 (或结果权重已不在表里) 时 = sel
  const FactorRow *sel = v.find(v.anchor);
  if (!sel) {
    if (v.anchor.empty())
      ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Muted), "(无) 在 Factors 页点一行高光");
    else
      ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "%s (重扫中 / 已不在)", v.anchor.c_str());
    ImGui::EndTable();
    return ask;
  }
  const std::shared_ptr<const app::InspectResult> snap = base::latest(isvc);          // 现结果快照 (持锁只拷指针, 之后无锁读)
  const app::InspectResult *res = snap && snap->error.empty() ? snap.get() : nullptr; // 可画的结果
  const FactorRow *shown = res ? v.find(res->row) : nullptr;
  const FactorRow &row = shown ? *shown : *sel;
  const bool switching = row.key != sel->key;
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
    if (sel->error.empty())
      ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Busy), "→ %s  %s (计算中…)", sel->name_cn.c_str(), sel->name_en.c_str());
    else
      ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "→ %s BROKEN: %s", sel->name_en.c_str(), sel->error.c_str());
  }
  ImGui::SameLine();
  ImGui::TextDisabled("|");
  ImGui::SameLine();
  if (!row.error.empty()) {
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "BROKEN: %s", row.error.c_str());
    ImGui::EndTable();
    return ask;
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

  // ---- 控件行 = Hold + 开清仓 [+ 调仓时刻] / 分层 / 窗口 (只改怎么画; 级别见页顶; 各切换控件之间留间隔, 不然 "▸ 分层 ◂" 连成一片; 窗口滑条吃剩余宽, 不越出左栏) ----
  constexpr float kCtlGap = 14.f;
  const FeatureTable &ft = *ctx.ft;
  const bool busy = isvc.busy();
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
  if (const factor::stat::HoldStat *hs = res ? res->find_hold(cur_hold) : nullptr; hs && hs->row >= 0) {
    ImGui::SameLine(0.f, kCtlGap);
    int16_t &pin = ui.pin.r[cur_hold];
    const bool pinned = pin >= 0;
    const int S = factor_level(res->lv).seg, at = pinned ? pin : hs->row;
    const float *tod = res->tod_at(static_cast<int>(hs - res->hold));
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

  // ---- 结果派生 (四级 Stage; 资产级换代即发 K 线请求) ----
  const std::string key = request_key(*sel, ctx, ui);
  const int sel_hold = v.hold_idx;
  std::string msg;
  {
    std::lock_guard<std::mutex> lock(isvc.mutex);
    msg = isvc.msg;
  }
  int k_sub = -1; // 右上选中资产 (结果 A 轴下标); -1 = 无
  if (res) {
    assert(res->n_hold == n_hold && "Inspect 与 FeatureTable 的标签组不一致");
    const uint64_t g = res->gen;
    ui.by_res.update(g, [&](ResDer &o) { derive_res(*res, o); });
    ui.by_hold.update({g, sel_hold, ui.absolute}, [&](HoldDer &d) { derive_hold(*res, sel_hold, ui.absolute, d); });
    if (ui.cursor_day < 0 || ui.cursor_day > res->scope.days)
      ui.cursor_day = res->scope.days;
    const int day = std::max(ui.cursor_day, 1) - 1; // 起点 (0) 也按首日排
    ui.by_day.update({g, day}, [&](DayDer &a) { derive_day(*res, day, a); });
    const data::fund::PoolAxis &axis = res->read_scope.axis;
    size_t sub = axis.sub_of(ui.asset_gid); // 未选 / 不在本池轴内 → 光标日 R 最高者 (光标日无池内资产 → 全区间有效刻最多者), 结果一到就有 K 线
    if (sub >= axis.size()) {
      const int pick = !ui.by_day.val.order.empty() ? ui.by_day.val.order.front() : ui.by_res.val.fallback;
      if (pick >= 0) {
        sub = static_cast<size_t>(pick);
        ui.asset_gid = axis.global(sub);
      }
    }
    if (sub < axis.size()) {
      k_sub = static_cast<int>(sub);
      if (ui.by_asset.update({g, k_sub}, [&](AssetDer &a) { derive_asset(*res, k_sub, a); })) // 换结果 / 换资产 → 新代从头流
        ksvc.request(kline_req(*res, k_sub, ui.by_asset.gen));
    }
  }

  // ---- 作用域行 (样本内 / 外切换 + 作用域 + Recompute / Cancel) + 状态行 (左栏末) + 选定持有期的 stat 面板 (右栏) ----
  // match = 结果就是当前请求 (选中行 + 作用域); 否则仍整页画旧结果 (服务不清旧 result), 新结果发布一次性换; 头部显示行 row 已随结果
  const bool match = res && res->key == key;
  assert(!res || res->row == row.key || row.key == sel->key); // 显示行 = 结果权重 (结果权重已不在表里时退回选中行)
  ImGui::AlignTextToFramePadding();
  if (kit::toggle_btn(ui.oos ? "样本外###oos" : "样本内###oos", true, false, ui.oos ? &kit::theme::kWarn : &kit::theme::kAcc))
    ui.oos = !ui.oos;
  if (ImGui::IsItemHovered()) {
    const SearchMark *m = inspectable(*sel) ? &search_mark(*sel) : nullptr;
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
      kit::tip("池 %s\n满仓 %.1f 只\n有效率 %.1f%%  可秩率 %.1f%%\n耗时 %.0f ms (%s, %s)", sc.pool.c_str(), res->n_hold ? static_cast<double>(res->hold[0].cap) : 0.0,
               res->valid_pct, res->rank_pct, res->eval_ms, sc.backend.c_str(), sc.time.c_str());
  } else {
    ImGui::TextDisabled("%s", busy ? "计算中…" : (ctx.axis_ready ? "尚未计算 (自动起算 / 重算)" : "资产轴未就绪, 先在 Data 页扫描"));
  }
  ImGui::SameLine(0.f, kCtlGap);
  const bool can_run = !busy && ctx.axis_ready && n_hold > 0 && sel->error.empty();
  // 手动起算 (算的是锚点行): 自动起算在 auto_inspect (两页都每帧调), 记下 key 免它重起
  const auto ask_sel = [&](app::InspectAsk a) {
    ask = std::move(a);
    ui.last_key = key;
  };
  ImGui::BeginDisabled(!can_run);
  if (kit::primary("重算", kit::btn_size()))
    ask_sel({.row = *sel, .pin = ui.pin, .reload = true, .oos = ui.oos});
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
  ImGui::TableNextColumn();
  if (res)
    hold_stat_panel(*res, res->hold[sel_hold]);
  ImGui::EndTable();
  ImGui::Spacing();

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
  const EvalStat *ev = res ? static_cast<const EvalStat *>(res) : row.has_stat && row.n_hold == n_hold ? static_cast<const EvalStat *>(&row)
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
  return ask;
}

} // namespace alpha::gui
