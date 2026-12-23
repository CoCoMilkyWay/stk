#include "beta/gui/tab/risk/Common.hpp"
#include "beta/gui/widget/RiskBadge.hpp"
#include "imgui_internal.h" // TableFindByID (条件表内容宽)
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <algorithm>
#include <cmath>
#include <string_view>

namespace beta::gui::detail {

namespace {

constexpr float kCondPadX = 0.5f; // 条件表格内横边距 / 缺省 (紧凑)

constexpr uint32_t kFewEvents = 50; // 计入的事件少于它 = 数量标红 (读数不稳)

// ---- 条件表 ----
enum CondCol : int { kCMark,
                     kCName,
                     kCEvents,
                     kCStrength,
                     kCDrop,
                     kCRelease,
                     kCSevere,
                     kCBest,
                     kCExpect,
                     kCRet,
                     kCFill,
                     kCCols };
// 分类的显示: 格里只写档, 读数在悬停
constexpr float kWeakAlpha = 0.35f; // 弱利空的行整行淡出
// 卖出格: 时点 (左对齐, 占最宽的 "T+20收"; 字色 col) + " @" + 超额 (整数 %, 跌绿涨红, 右对齐) ⇒ 整列的 @ 与 % 各自对齐
void exit_cell(const std::string &when, float ret, const ImVec4 &col = kit::theme::kText) {
  const float x0 = ImGui::GetCursorPosX();
  ImGui::TextColored(col, "%s", when.c_str());
  ImGui::SameLine(0, 0);
  ImGui::SetCursorPosX(x0 + ImGui::CalcTextSize("T+20收").x);
  ImGui::TextDisabled(" @");
  ImGui::SameLine(0, 0);
  kit::text_right(ImGui::CalcTextSize("+99%").x, ret_col(ret), pct0(ret));
}
// 卖出方案的悬停: 逐日 开盘 / 收盘 两列, 格 = 两种卖法里较好的净超额中位, 最优标亮
void plan_tip(const std::string &title, const risk::CondStat &cs) {
  ImGui::BeginTooltip();
  ImGui::TextColored(kit::theme::kHi, "%s", title.c_str());
  ImGui::TextDisabled("名义在第 d 日 开盘 / 收盘 卖, 卖不出按卖法顺延 (两种取较好); 净超额的中位 (减卖出税佣); 最优 = 最高");
  if (ImGui::BeginTable("##plan_tip", 3, ImGuiTableFlags_SizingFixedFit | kit::kSheetFlags)) {
    ImGui::TableSetupColumn("日");
    ImGui::TableSetupColumn("开盘");
    ImGui::TableSetupColumn("收盘");
    ImGui::TableHeadersRow();
    for (int d = 1; d <= risk::kPlanDays; ++d) {
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(0);
      ImGui::Text("T+%d", d);
      for (int k = 0; k < 2; ++k) {
        const int q = 4 * (d - 1) + 2 * k; // 该格两种卖法 q / q + 1 (plan_line)
        const float a = cs.plan[q], b = cs.plan[q + 1];
        ImGui::TableSetColumnIndex(k + 1);
        if (cs.best == q || cs.best == q + 1)
          ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, ImGui::GetColorU32(kit::theme::kSel));
        ret_text(!std::isfinite(a) || b > a ? b : a);
      }
    }
    ImGui::EndTable();
  }
  ImGui::EndTooltip();
}

void cond_tip(const risk::CondStat &cs, size_t c) {
  const risk::CondDef &d = kConds[c];
  std::string years;
  for (const auto &[y, n] : cs.years)
    years += base::strf("%s%d: %u", years.empty() ? "" : " · ", y, n);
  kit::Card card{.title = std::string(d.name) + "  ·  " + d.group};
  card.row("情形", d.clause).row("标记日", base::strf("%d 个交易日 (当风控用时事件反应日起回避这么久)", d.hold));
  if (d.gate != risk::Gate::None)
    card.row("联合条件", "开盘前已知 · 基准日非 ST、无预警、上市满 365 日 · 此前 N 日不含基准日");
  if (d.fact == risk::Fact::Title)
    card.row("进入词", std::string(d.any)).row("排除词", d.none.empty() ? std::string(base::kNa) : std::string(d.none));
  else
    card.row("源", "数据条件 (beta/engine/risk/Fact.hpp): 每次触发合成一篇, 标题 = 读数");
  card.row("库外事件", std::to_string(cs.outside));
  overlap_rows(card, cs);
  card.note(years.empty() ? "无事件" : "按年: " + years);
  card.show();
}
// 条件 c 合检索 q (空 = 都合): 条件名 / 组 / 关键词 / 情形含之
bool cond_match(size_t c, const std::string &q) {
  const risk::CondDef &d = kConds[c];
  return q.empty() || std::string_view(d.name).find(q) != std::string_view::npos || std::string_view(d.group).find(q) != std::string_view::npos ||
         std::string_view(d.clause).find(q) != std::string_view::npos || d.any.find(q) != std::string_view::npos || d.none.find(q) != std::string_view::npos;
}

} // namespace

void condition_sheet(TabRiskState &ui, const app::RiskResult &r) {
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_ScrollX | ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate |
                                     ImGuiTableFlags_NoSavedSettings | kit::kSheetFlags;
  const ImVec2 pad = ImGui::GetStyle().CellPadding;
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(pad.x * kCondPadX, pad.y)); // 紧凑: 列间距收窄
  const bool open = ImGui::BeginTable("##risk_conds", kCCols, kFlags);
  ImGui::PopStyleVar();
  if (!open)
    return;
  ImGui::TableSetupScrollFreeze(2, 1);
  for (int c = 0; c < kCCols; ++c) // 排序一律跌幅为本: 数值列先降序, ▼ = 跌得最多 / 最差 (强 / 深 / 晚解除 / 难卖 / 卖得差) 在前
    ImGui::TableSetupColumn("##c", c == kCRet || c == kCFill ? ImGuiTableColumnFlags_NoSort | ImGuiTableColumnFlags_WidthFixed : c == kCName   ? ImGuiTableColumnFlags_None
                                                                                                                             : c == kCStrength ? ImGuiTableColumnFlags_DefaultSort | ImGuiTableColumnFlags_PreferSortDescending
                                                                                                                                               : ImGuiTableColumnFlags_PreferSortDescending,
                            c == kCRet || c == kCFill ? spark_size().x : 0.0f);
  ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kHeadFont); // 表头小一号
  kit::head_row(kCCols, [&](int c) -> kit::Head {
    switch (c) {
    case kCMark:
      return {"标", "风控标志 (Board / NAV 的标的前同此; 一律字 + 描边):\n• 字 = 风控类别 (条件所在组: 退 警 罚 监 治 审 绩 股 组 经 量 财 异 减)\n"
                    "• 边与字的色 = 强度: 品红 = 强 / 琥珀 = 中 / 灰 = 弱\n• 红底 = 次日危险 (多半卖不掉)\n"
                    "• 时长不上牌: 标的上自事件起挂到风险解除 (解除列), 越近解除越淡; 多件同时挂着只显最强的一件, 其后 +N = 另有的件数",
              0, false};
    case kCName:
      return {"条件", "条件表 beta/engine/risk/Cond.hpp (悬停 = 情形 / 关键词 / 重叠 / 按年事件数); 点行 = 选中\n强度弱的行淡出 (不给卖出方案)"};
    case kCEvents:
      return {"事件", "计入的事件数 (过滤后; 少于 50 件标红) + 括号里的过滤比例 = 计入 / 该条件去重后的全部事件\n不在库内 / 反应日不在市 / 不在池的不计", 0, true};
    case kCStrength:
      return {"强度", "毛的超额中位曲线 (平滑) 的谷底: ≤ −10% 强 / ≤ −5% 中 / 否则弱\n异动组合、减持组合按本池 T+20 中位定档, 须有 50 件、均值为负、跑输率 ≥ 70%"};
    case kCDrop:
      return {"最大跌幅", "预期最大跌幅 = 毛的超额中位曲线 (平滑) 的谷底; 悬停格 = 谷底所在期限", 0, true};
    case kCRelease:
      return {"解除", "风险解除的期限 (强度 ≥ 中): 预期剩余最大跌幅 (中位曲线此后的最低点到此期之差) < 3% ⇄ 卖出图里卖不出 (封跌停 + 停牌) 的占比自此到 T+250 都 ≤ 10%, 两者都满足的最早一期\n"
                      "卖不出一直下不来 = T+250后; 异动组合、减持组合按固定标记日解除"};
    case kCSevere:
      return {"次日", "基准行次日可卖 (有成交且最高 > 跌停) 的占比 < 60% = 危险; 悬停格 = 占比"};
    case kCBest:
      return {"最优卖出", "强度 ≥ 中: 卖出方案 T+d开 / T+d收 (d ≤ 20, 名义在第 d 日开盘 / 收盘卖, 卖不出按卖法顺延) 里净超额中位最高的一个\n"
                          "@ = 名义点的毛超额中位 (理想: 名义点即卖得掉; T+1开 即次日低开幅度); 悬停格 = 全部方案"};
    case kCExpect:
      return {"预期卖出", "照最优卖出执行 (名义点卖不出按其卖法顺延) 实际卖出时点的中位 (不在 T+1 = 红)\n@ = 净超额中位 (实际能拿到的, 减卖出税佣); 盘中打开跌停按跌停价卖的记作当日收; 悬停格 = 到该时点累计已卖出的占比"};
    case kCRet:
      return {.name = "收益",
              .tip = "超额收益的中位 × 持有期 (形状; 读数看悬停):\n• 面积 = 毛 (理想, 自零线起, 涨红跌绿)\n• 细线 = 净 (按最优卖出方案的卖法; 强度弱无方案 = 不画)\n"
                     "• 淡红带 = 毛 → 净 的损耗 (卖不掉的代价)\n纵轴本图铺满 (含零线); T+10 起按 ±日数/10 的邻期中位平滑显示; 悬停 = 放大图 + 原值",
              .keys = kRetKeys};
    default:
      return {.name = "卖出", .tip = "名义价点的成交占比 × 持有期: 每期一柱, 底起 可卖 (绿) / 封跌停 (红) / 停牌 (黄), 合计 100%; 悬停 = 读数", .keys = kFillKeys};
    }
  });
  ImGui::PopFont();
  const risk::Study &st = r.study;
  const kit::SheetSort so = kit::sheet_sort();
  ui.cond_rows.update({r.req.gen, so, ui.cond_search}, [&](TabRiskState::Rows &rows) {
    rows.clear();
    for (uint32_t c = 0; c < kCondCount; ++c)
      if (st.conds[c].market >= risk::kMinEvents && cond_match(c, ui.cond_search))
        rows.push_back(c);
    kit::sheet_order(rows, so, [&](uint32_t c) {
      const risk::CondStat &x = st.conds[c];
      switch (so.col) {
      case kCMark:     // 同强度列
      case kCStrength: // 键 = 档 → 同档危险在前 → 谷底深度 (降序 = 强在前)
        return x.trough < 0 ? kit::SheetKey(kit::kNoKey) : kit::SheetKey(static_cast<double>(x.strength) * 10.0 + (x.severe ? 2.0 : 0.0) - static_cast<double>(x.drop));
      case kCDrop:
        return kit::SheetKey(x.trough < 0 ? kit::kNoKey : -static_cast<double>(x.drop));
      case kCEvents:
        return kit::SheetKey(static_cast<double>(x.events));
      case kCRelease:
        return kit::SheetKey(x.release < 0 ? kit::kNoKey : static_cast<double>(x.release));
      case kCSevere:
        return kit::SheetKey(std::isfinite(x.sell1) ? -static_cast<double>(x.sell1) : kit::kNoKey);
      case kCBest:
        return kit::SheetKey(x.best < 0 ? kit::kNoKey : -static_cast<double>(x.ideal));
      case kCExpect:
        return kit::SheetKey(x.best < 0 ? kit::kNoKey : -static_cast<double>(x.plan[x.best]));
      default:
        return kit::SheetKey(static_cast<double>(c));
      }
    });
  });
  // 事件列: 数 (右对齐到 n_w) + 过滤比例 (右对齐到 p_w), 两段各自整列对齐; 整列右缘 = 表头右缘
  const risk::Events &ev = *r.win->events;
  const auto ratio = [&](uint32_t c) {
    const uint32_t all = ev.lo[c + 1] - ev.lo[c];
    return all ? base::strf("（%.0f%%）", 100.0 * st.conds[c].events / all) : std::string("（—）");
  };
  const float drop_w = std::max(ImGui::CalcTextSize("最大跌幅").x, ImGui::CalcTextSize("-100%").x); // 最大跌幅列右对齐的宽
  const float p_w = ImGui::CalcTextSize("（100%）").x;
  float n_w = ImGui::CalcTextSize("事件").x - p_w;
  for (const risk::CondStat &x : st.conds)
    n_w = std::max(n_w, ImGui::CalcTextSize(std::to_string(x.events).c_str()).x);
  for (const uint32_t c : ui.cond_rows.val) {
    const risk::CondStat &cs = st.conds[c];
    ImGui::TableNextRow();
    ImGui::PushID(static_cast<int>(c));
    ImGui::TableSetColumnIndex(kCMark);
    if (ui.cond == static_cast<int>(c))
      kit::sel_row();
    const bool weak = cs.strength == risk::kWeak;
    if (weak)
      ImGui::PushStyleVar(ImGuiStyleVar_Alpha, kWeakAlpha);
    const ImVec2 at = ImGui::GetCursorPos();
    if (ImGui::Selectable("##pick", false, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap))
      ui.cond = static_cast<int>(c);
    const bool row_hot = ImGui::IsItemHovered();
    const auto hot = [&](int col) { return row_hot && ImGui::TableGetHoveredColumn() == col; };
    ImGui::SetCursorPos(at);
    const Badge bd{.glyph = risk::glyph_of(c), .tier = cs.strength, .danger = cs.severe};
    risk_badge(bd);
    if (hot(kCMark))
      kit::tip("%s · %s · 强度 %s (最大跌幅 %s)%s · 解除 %s", bd.glyph, kConds[c].group, kTierNames[cs.strength], pct0(cs.drop).c_str(),
               bd.danger ? base::strf(" · 红底 = 次日危险 (次日可卖 %.0f%%)", 100.0 * cs.sell1).c_str() : "", release_name(cs.release).c_str());
    ImGui::TableSetColumnIndex(kCName);
    ImGui::TextUnformatted(kConds[c].name);
    if (hot(kCName))
      cond_tip(cs, c);
    ImGui::TableSetColumnIndex(kCEvents);
    kit::text_right(n_w, !cs.events ? kit::theme::kDim : cs.events < kFewEvents ? kit::theme::kBad
                                                                                : kit::theme::kText,
                    std::to_string(cs.events));
    ImGui::SameLine(0, 0);
    kit::text_right(p_w, kit::theme::kDim, ratio(c));
    // 分类: 格里只写档 (无 = −), 读数在悬停
    ImGui::TableSetColumnIndex(kCStrength);
    if (cs.trough >= 0) {
      ImGui::TextColored(kTierCols[cs.strength], "%s", kTierNames[cs.strength]);
      if (hot(kCStrength)) {
        if (kConds[c].gate != risk::Gate::None) {
          const risk::Dist &d = cs.gross[20];
          kit::tip("T+20 · %u 件 · 中位 %s · 均值 %s · 跑输 %s", d.n, pct(d.med).c_str(), pct(d.mean).c_str(), share(d.neg).c_str());
        } else
          kit::tip("谷底 %+.1f%% @ %s (毛的超额中位, 平滑)", 100.0 * cs.drop, term_name(cs.trough).c_str());
      }
    } else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(kCDrop);
    if (cs.trough >= 0) {
      kit::text_right(drop_w, ret_col(cs.drop), pct0(cs.drop));
      if (hot(kCDrop))
        kit::tip("谷底在 %s", term_name(cs.trough).c_str());
    } else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(kCRelease);
    if (cs.release >= 0) {
      ImGui::TextUnformatted(release_name(cs.release).c_str());
      if (hot(kCRelease)) {
        if (kConds[c].gate != risk::Gate::None)
          kit::tip("反应日起标记 %d 个交易日, 不按远期谷底延长", kConds[c].hold);
        else
          kit::tip("预期剩余最大跌幅 < 3%%: %s (最大跌幅 %s @ %s)\n卖不出自此 ≤ 10%%: %s", term_name(cs.release_left).c_str(), pct0(cs.drop).c_str(), term_name(cs.trough).c_str(),
                   release_name(cs.release_block).c_str());
      }
    } else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(kCSevere);
    if (cs.severe)
      ImGui::TextColored(kit::theme::kBad, "危险");
    if (std::isfinite(cs.sell1) && hot(kCSevere))
      kit::tip("次日可卖 %.0f%%", 100.0 * cs.sell1);
    ImGui::TableSetColumnIndex(kCBest);
    if (cs.best >= 0) {
      exit_cell(plan_name(cs.best), cs.ideal);
      if (hot(kCBest))
        plan_tip(std::string(kConds[c].name) + "  ·  卖出方案", cs);
    } else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(kCExpect);
    if (cs.expect >= 0) {
      exit_cell(exit_name(cs.expect), cs.plan[cs.best], risk::exit_day(cs.expect) == 1 ? kit::theme::kText : kit::theme::kBad); // 次日卖不掉 = 红
      if (hot(kCExpect))
        kit::tip("到 %s 累计已卖出 %.0f%%", exit_name(cs.expect).c_str(), 100.0 * cs.expect_rate);
    } else
      ImGui::TextDisabled("%s", base::kNa);
    condition_terms(cs, c, kCRet, kCFill);
    if (weak)
      ImGui::PopStyleVar();
    ImGui::PopID();
  }
  ImGui::EndTable();
  ui.cond_w = ImGui::TableFindByID(ImGui::GetID("##risk_conds"))->ColumnsAutoFitWidth;
}

} // namespace beta::gui::detail
