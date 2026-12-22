#include "beta/gui/TabRisk.hpp"

#include "data/asset/Info.hpp"
#include "features/gui/PoolTip.hpp"
#include "features/store/Lib.hpp" // feature_pools
#include "imgui.h"
#include "implot.h"
#include "lib/base/text/Format.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/kit/chart/Palette.hpp"
#include "lib/kit/chart/Sparkline.hpp" // spark_visible / spark_hover
#include "lib/kit/table/Columns.hpp"
#include "lib/kit/task/Task.hpp" // status_color
#include "lib/kit/widget/Widget.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <initializer_list>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace beta::gui {

namespace {

using risk::kCondCount;
using risk::kConds;
using risk::kH;

constexpr float kCarFrac = 0.48f; // 下半 (CAR + 事件表) 占页高
constexpr size_t kCardDocs = 12;  // 事件悬停卡至多列几篇

constexpr const char *kGrossName = "毛 (理想)", *kNetName = "净 (最优卖法)";
constexpr ImVec4 kNetCol = kit::theme::kAcc;
constexpr ImVec4 kOkCol = kit::theme::kOk, kLimitCol = kit::theme::kBad, kHaltCol = kit::theme::kWarn;
constexpr const char *kFillNames[] = {"可卖", "封跌停", "停牌"};

constexpr const char *kRiskTip =
    "Risk = 公告风控的事件研究 (只研究利空, 持有视角): 事件前已持有, 条件 (标题关键词) 触发后各持有期的超额收益与卖出成功率\n"
    "• 收益期限图 (各事件的中位, 画形状; 幅度看悬停): 毛 = 自零线起的面积 (理想, 不看可成交; = 理想 CAR) · 净 = 细线 (最优卖出方案的卖法) · 毛 → 净 的损耗 = 淡红带\n"
    "  卖法 = 名义价点卖不出时怎么顺延, 两种里取该条件最优卖出方案用的那种: 首个可交易 = 顺延到之后首个可卖时刻 (日线近似: 逐日先看开盘 > 跌停 → 开盘价, 再看最高 > 跌停 → 跌停价)\n"
    "  ⇄ 首个可交易收盘 = 名义平仓日起首个收盘可卖的交易日收盘; 无最优方案 (强度弱) 只画毛\n"
    "  卖不出的结清: 基准行起 25 个交易日 (T+21 起 = 名义平仓日后 5 个交易日) 仍卖不出按其收盘; 减卖出税佣\n"
    "• 卖出期限图 (占比柱, 底起 可卖 / 封跌停 / 停牌, 合计 100%): 名义价点的成交; T+1开 = 次日开盘, T+N = 第 N 日收盘\n"
    "• 迷你图横轴 = 持有期 T+1开, T+1 … T+100 逐日 (对数刻度, 竖线 = 1 / 2 / 3 / 5 / 10 / 20 / 50 / 100 日), 收益图纵轴各图自己铺满 (零线在范围内才画), 卖出图纵轴 0–100%; 悬停 = 放大图 + 几个刻度期限的读数\n"
    "• 超额 = 减基准同期收益; 基准 = 同组成员同期收益的截面中位: 组 = 基准行当日成员 (全市场 = 全A 在市; 选了池 = 池成员) 按前 60 日波动率分五档, 事件股比同档\n"
    "  (随机抽股的超额中位 = 0; 等权平均作基准时个股收益右偏, 超额中位天然为负, 越长越高波动越负); 毛 / 名义价点可卖的净 到名义平仓时点 (T+1开 = 同档隔夜中位), 顺延的净 (首个可交易收盘) 到实际卖出日收盘\n"
    "• 事件 = 同股同条件只记首次触发: 首篇起 20 个交易日内的同条件公告并进首篇 (悬停标题可见), 之后的再起一件; 事件日 = 首篇发布日\n"
    "• 基准行 = 首个能反应的交易日的前一交易日: 首篇 15:00 后发布 → 不晚于发布日的末个交易日; 其余 (含只有日期的 0 点: 巨潮把当晚披露的记在次一交易日) → 早于发布日的末个交易日\n"
    "  反应日不在 all.bar 库内 / 不在 all.bar 轴的事件不计\n"
    "• 池 = 只计基准行当日在该池的事件\n"
    "• 首个可卖日 = 基准行之后首个有成交且最高 > 跌停的交易日 (价为 f16 落盘值, 跌停上方一档可能判成跌停, 偏严)\n"
    "• 条件表点行 = 选中: 下左理想 CAR (自基准行收盘起的后复权收盘超额路径; 中位 / 25% / 75% 分位), 下右事件表 (悬停标题 = 所并各篇, 双击 = 开首篇附件)\n"
    "• 分类 (格里只写档, 读数悬停): 强度 = 毛的超额中位曲线 (平滑) 谷底 ≤ −10% 强 / ≤ −5% 中 / 否则弱 (弱 = 整行淡出); 周期 = 谷底所在日 ≥ 50 长 / ≥ 10 中 / 否则短;\n"
    "  低开 = 次日开盘的超额中位 ≤ −5% 深 / ≤ −2% 中 / 否则浅; 次日可卖 < 80% = 严重\n"
    "• 最优卖出 (强度 ≥ 中): T+d开 / T+d收 (d ≤ 20) × 两种卖法里净超额中位最高的方案 (名义在第 d 日开盘 / 收盘卖, 卖不出按卖法顺延, 减卖出税佣); 其卖法即净线的卖法\n"
    "• 条件改关键词 = beta/risk/Cond.hpp (重编后进页即重扫)";

std::string share(float x) { return std::isfinite(x) ? base::strf("%.0f%%", 100.0 * x) : std::string(base::kNa); }
ImVec4 ret_col(float x) { return !std::isfinite(x) ? kit::theme::kDim : x > 0.0f ? kit::kUp
                                                                    : x < 0.0f   ? kit::kDn
                                                                                 : kit::theme::kText; }
std::string term_name(int h) { return h == 0 ? std::string("T+1开") : "T+" + std::to_string(risk::kTerms[static_cast<size_t>(h)].n); }

const std::string &name_of(const data::asset::Info &info, uint32_t id) {
  static const std::string none;
  return id < info.stocks.size() ? info.stocks[id].name : none;
}
const std::string &code_of(const data::asset::Info &info, uint32_t id) {
  static const std::string none;
  return id < info.codes.size() ? info.codes[id] : none;
}

// ---- 迷你期限图 (横轴 = 持有期对数刻度 (T+1开 落在 0.5 日), 刻度竖线): 格内一字高 (同因子表), 悬停放大到 spark_tip_size 同一画法 + 读数表 ----
constexpr int kTicks[] = {1, 2, 3, 5, 10, 20, 50, 100};       // 刻度 = 期限下标 (T+N 的下标 = N)
constexpr int kTipTerms[] = {0, 1, 2, 3, 5, 10, 20, 50, 100}; // 悬停表列出的期限
constexpr float kPad = 2.0f;                                  // 图内左右留白 [px]
ImVec2 spark_size() { return ImVec2(kit::spark_width() * 4.0f / 3.0f, ImGui::GetTextLineHeight()); }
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
// 条件 cs 的净线 = 最优卖出方案的卖法那条 (无最优方案 = −1: 只画毛)
int net_line(const risk::CondStat &cs) { return cs.best < 0 ? -1 : risk::plan_line(cs.best); }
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
void ret_text(float x) {
  if (std::isfinite(x))
    ImGui::TextColored(ret_col(x), "%+.2f%%", 100.0 * x);
  else
    ImGui::TextDisabled("%s", base::kNa);
}

// ---- 条件表 ----
enum CondCol : int { kCName,
                     kCGroup,
                     kCEvents,
                     kCStrength,
                     kCTenor,
                     kCGap,
                     kCSevere,
                     kCBest,
                     kCRet,
                     kCFill,
                     kCCols };
// 分类的显示: 格里只写档, 读数在悬停
constexpr const char *kStrengthNames[] = {"弱", "中", "强"};
constexpr const char *kTenorNames[] = {"短", "中", "长"};
constexpr const char *kGapNames[] = {"浅", "中", "深"};
constexpr ImVec4 kTierCols[] = {kit::theme::kDim, kit::theme::kWarn, kit::theme::kBad}; // 弱 / 浅 → 中 → 强 / 深
constexpr float kWeakAlpha = 0.35f;                                                     // 弱利空的行整行淡出
std::string plan_name(int q) { return base::strf("T+%d%s", risk::plan_day(q), risk::plan_open(q) ? "开" : "收"); }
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
  card.row("情形", d.clause).row("进入词", std::string(d.any)).row("排除词", d.none.empty() ? std::string(base::kNa) : std::string(d.none));
  card.row("库外事件", std::to_string(cs.outside));
  card.note(years.empty() ? "无事件" : "按年: " + years);
  card.show();
}

void cond_sheet(TabRiskState &s, const app::RiskResult &r, float h) {
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_ScrollX | ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate |
                                     ImGuiTableFlags_NoSavedSettings | kit::kSheetFlags;
  if (!ImGui::BeginTable("##risk_conds", kCCols, kFlags, ImVec2(0, h)))
    return;
  ImGui::TableSetupScrollFreeze(1, 1);
  for (int c = 0; c < kCCols; ++c)
    ImGui::TableSetupColumn("##c", c == kCRet || c == kCFill ? ImGuiTableColumnFlags_NoSort | ImGuiTableColumnFlags_WidthFixed : c == kCEvents ? ImGuiTableColumnFlags_PreferSortDescending
                                                                                                                                               : ImGuiTableColumnFlags_None,
                            c == kCRet || c == kCFill ? spark_size().x : 0.0f);
  kit::head_row(kCCols, [&](int c) -> kit::Head {
    switch (c) {
    case kCName:
      return {"条件", "条件表 beta/risk/Cond.hpp (悬停 = 情形 / 关键词 / 按年事件数); 点行 = 选中\n强度弱的行淡出 (不给卖出方案)"};
    case kCGroup:
      return {"组"};
    case kCEvents:
      return {"事件", "计入的事件数 (不在库内的不计)", 0, true};
    case kCStrength:
      return {"强度", "毛的超额中位曲线 (平滑) 的谷底: ≤ −10% 强 / ≤ −5% 中 / 否则弱 (弱 = 整行淡出, 不给卖出方案); 悬停格 = 谷底读数"};
    case kCTenor:
      return {"周期", "谷底所在日: ≥ 50 日 长 / ≥ 10 日 中 / 否则短; 悬停格 = 谷底所在期限"};
    case kCGap:
      return {"低开", "次日开盘的超额中位 (= 毛 T+1开): ≤ −5% 深 / ≤ −2% 中 / 否则浅; 悬停格 = 读数"};
    case kCSevere:
      return {"次日", "基准行次日可卖 (有成交且最高 > 跌停) 的占比 < 80% = 严重; 悬停格 = 占比"};
    case kCBest:
      return {"最优卖出", "强度 ≥ 中: 卖出方案 T+d开 / T+d收 (d ≤ 20, 名义在第 d 日开盘 / 收盘卖, 卖不出按卖法顺延) 里净超额中位最高的一个; 悬停格 = 全部方案"};
    case kCRet:
      return {"收益期限", "超额收益的中位 × 持有期 (形状; 读数看悬停):\n• 面积 = 毛 (理想, 自零线起, 涨红跌绿)\n• 细线 = 净 (按最优卖出方案的卖法; 强度弱无方案 = 不画)\n"
                          "• 淡红带 = 毛 → 净 的损耗 (卖不掉的代价)\n纵轴本图铺满 (含零线); T+10 起按 ±日数/10 的邻期中位平滑显示; 悬停 = 放大图 + 原值"};
    default:
      return {"卖出期限", "名义价点的成交占比 × 持有期: 每期一柱, 底起 可卖 (绿) / 封跌停 (红) / 停牌 (黄), 合计 100%; 悬停 = 读数"};
    }
  });
  const risk::Study &st = r.study;
  const kit::SheetSort so = kit::sheet_sort();
  if (s.of_gen != r.gen || s.of_sort != so) {
    s.of_gen = r.gen, s.of_sort = so;
    s.order.resize(kCondCount);
    for (uint32_t c = 0; c < kCondCount; ++c)
      s.order[c] = c;
    kit::sheet_order(s.order, so, [&](uint32_t c) {
      if (so.col == kCGroup)
        return kit::SheetKey(std::string_view(kConds[c].group));
      const risk::CondStat &x = st.conds[c];
      switch (so.col) {
      case kCEvents:
        return kit::SheetKey(static_cast<double>(x.events));
      case kCStrength:
        return kit::SheetKey(static_cast<double>(x.drop));
      case kCTenor:
        return kit::SheetKey(static_cast<double>(x.tenor));
      case kCGap:
        return kit::SheetKey(static_cast<double>(x.open1));
      case kCSevere:
        return kit::SheetKey(static_cast<double>(x.sell1));
      case kCBest:
        return kit::SheetKey(x.best < 0 ? kit::kNoKey : static_cast<double>(x.plan[x.best]));
      default:
        return kit::SheetKey(static_cast<double>(c));
      }
    });
  }
  for (const uint32_t c : s.order) {
    const risk::CondStat &cs = st.conds[c];
    ImGui::TableNextRow();
    ImGui::PushID(static_cast<int>(c));
    const bool weak = cs.strength == risk::kWeak;
    if (weak)
      ImGui::PushStyleVar(ImGuiStyleVar_Alpha, kWeakAlpha);
    ImGui::TableSetColumnIndex(kCName);
    const ImVec2 at = ImGui::GetCursorPos();
    if (ImGui::Selectable("##pick", s.cond == static_cast<int>(c), ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap))
      s.cond = static_cast<int>(c);
    const bool row_hot = ImGui::IsItemHovered();
    const auto hot = [&](int col) { return row_hot && ImGui::TableGetHoveredColumn() == col; };
    ImGui::SetCursorPos(at);
    ImGui::TextUnformatted(kConds[c].name);
    if (hot(kCName))
      cond_tip(cs, c);
    ImGui::TableSetColumnIndex(kCGroup);
    ImGui::TextDisabled("%s", kConds[c].group);
    ImGui::TableSetColumnIndex(kCEvents);
    if (cs.events)
      ImGui::Text("%u", cs.events);
    else
      ImGui::TextDisabled("0");
    // 分类四列: 格里只写档 (无 = −), 读数在悬停
    ImGui::TableSetColumnIndex(kCStrength);
    if (cs.trough >= 0) {
      ImGui::TextColored(kTierCols[cs.strength], "%s", kStrengthNames[cs.strength]);
      if (hot(kCStrength))
        kit::tip("谷底 %+.1f%% @ %s (毛的超额中位, 平滑)", 100.0 * cs.drop, term_name(cs.trough).c_str());
    } else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(kCTenor);
    if (cs.trough >= 0) {
      ImGui::TextUnformatted(kTenorNames[cs.tenor]);
      if (hot(kCTenor))
        kit::tip("谷底在 %s", term_name(cs.trough).c_str());
    } else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(kCGap);
    if (std::isfinite(cs.open1)) {
      ImGui::TextColored(kTierCols[cs.gap], "%s", kGapNames[cs.gap]);
      if (hot(kCGap))
        kit::tip("次日开盘的超额中位 %+.1f%%", 100.0 * cs.open1);
    } else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(kCSevere);
    if (cs.severe)
      ImGui::TextColored(kit::theme::kBad, "严重");
    if (std::isfinite(cs.sell1) && hot(kCSevere))
      kit::tip("次日可卖 %.0f%%", 100.0 * cs.sell1);
    ImGui::TableSetColumnIndex(kCBest);
    if (cs.best >= 0) {
      ImGui::TextUnformatted(plan_name(cs.best).c_str());
      if (hot(kCBest))
        plan_tip(std::string(kConds[c].name) + "  ·  卖出方案", cs);
    } else
      ImGui::TextDisabled("%s", base::kNa);
    // 毛 + 净 (最优卖法; 无 = 只画毛): 中位曲线, 图上平滑, 悬停原值
    const int nl = net_line(cs);
    float y[2][kH], ys[2][kH];
    for (int k = 0; k < kH; ++k)
      y[0][k] = cs.d[risk::kGross][k].med, y[1][k] = nl < 0 ? risk::kNaN : cs.d[nl][k].med;
    risk::smooth(y[0], ys[0]), risk::smooth(y[1], ys[1]);
    const auto ret_at = [&](ImVec2 p, ImVec2 sz) { ret_draw(p, sz, ys[0], nl < 0 ? nullptr : ys[1]); };
    ImGui::TableSetColumnIndex(kCRet);
    if (spark_cell(ret_at))
      term_tip(std::string(kConds[c].name) + "  ·  超额收益的中位", ret_at, {kGrossName, kNetName, "事件"}, [&](int k, int hh) {
        if (k < 2)
          ret_text(y[k][hh]);
        else
          ImGui::Text("%u", cs.d[risk::kGross][hh].n);
      });
    const auto fill_at = [&](ImVec2 p, ImVec2 sz) { fill_draw(p, sz, cs.ok, cs.halt); };
    ImGui::TableSetColumnIndex(kCFill);
    if (spark_cell(fill_at))
      term_tip(std::string(kConds[c].name) + "  ·  名义价点的成交", fill_at, {kFillNames[0], kFillNames[1], kFillNames[2]}, [&](int k, int hh) {
        const float x = k == 0 ? cs.ok[hh] : k == 2 ? cs.halt[hh]
                                                    : 1.0f - cs.ok[hh] - cs.halt[hh];
        ImGui::TextUnformatted(share(x).c_str());
      });
    if (weak)
      ImGui::PopStyleVar();
    ImGui::PopID();
  }
  ImGui::EndTable();
}

// ---- CAR (头一行 = 条件名 + 分类档; 读数 / 次日 / 首个可卖日的分布在悬停) ----
void car_head(const risk::CondStat &cs, size_t c) {
  ImGui::BeginGroup();
  ImGui::TextColored(kit::theme::kAcc, "%s", kConds[c].name);
  ImGui::SameLine();
  ImGui::TextDisabled("理想 CAR %%");
  if (cs.trough >= 0) {
    const auto tag = [](const ImVec4 &col, const char *s) {
      ImGui::SameLine();
      ImGui::TextColored(col, "%s", s);
    };
    tag(kTierCols[cs.strength], (std::string(kStrengthNames[cs.strength]) + "利空").c_str());
    tag(kit::theme::kText, (std::string(kTenorNames[cs.tenor]) + "期").c_str());
    if (std::isfinite(cs.open1))
      tag(kTierCols[cs.gap], (std::string("低开") + kGapNames[cs.gap]).c_str());
    if (cs.severe)
      tag(kit::theme::kBad, "次日严重");
    if (cs.best >= 0)
      tag(kit::theme::kAcc, ("最优卖出 " + plan_name(cs.best)).c_str());
  } else {
    ImGui::SameLine();
    ImGui::TextDisabled("无事件");
  }
  ImGui::EndGroup();
  if (!ImGui::IsItemHovered())
    return;
  kit::Card card{.title = std::string(kConds[c].name) + "  ·  理想 CAR (超额, 后复权收盘, 不看可成交)"};
  card.row("事件", std::to_string(cs.events));
  if (cs.trough >= 0)
    card.row("谷底", base::strf("%+.1f%% @ %s (毛的超额中位, 平滑)", 100.0 * cs.drop, term_name(cs.trough).c_str()));
  if (std::isfinite(cs.open1))
    card.row("次日开盘", base::strf("超额中位 %+.1f%% · 可卖 %s · 停牌 %s", 100.0 * cs.open1, share(cs.ok[0]).c_str(), share(cs.halt[0]).c_str()));
  if (std::isfinite(cs.sell1))
    card.row("次日可卖", share(cs.sell1));
  std::string sell;
  for (int b = 0; b < risk::kSellBins; ++b)
    sell += base::strf("%s%s日 %s", b ? " · " : "", risk::kSellBinNames[b], share(cs.sell_n ? static_cast<float>(cs.sell[b]) / static_cast<float>(cs.sell_n) : risk::kNaN).c_str());
  card.row("首个可卖日", sell);
  if (cs.best >= 0)
    card.row("最优卖出", base::strf("%s  净超额中位 %+.2f%%", plan_name(cs.best).c_str(), 100.0 * cs.plan[cs.best]));
  card.show();
}

void car_plot(TabRiskState &s, const app::RiskResult &r, const ImVec2 &size) {
  const risk::CondStat &cs = r.study.conds[static_cast<size_t>(s.cond)];
  car_head(cs, static_cast<size_t>(s.cond));
  const float used = ImGui::GetTextLineHeightWithSpacing();
  const int key = s.cond;
  if (s.fit_gen != r.gen || s.fit_key != key)
    ImPlot::SetNextAxesToFit();
  s.fit_gen = r.gen, s.fit_key = key;
  if (!ImPlot::BeginPlot("##risk_car", ImVec2(size.x, size.y - used), ImPlotFlags_NoTitle | ImPlotFlags_NoMenus))
    return;
  ImPlot::SetupAxes("相对基准行 [交易日]", nullptr);
  ImPlot::SetupLegend(ImPlotLocation_SouthWest);
  float xs[risk::kCarW], y[risk::kBands][risk::kCarW];
  for (int k = 0; k < risk::kCarW; ++k) {
    xs[k] = static_cast<float>(k - risk::kPre);
    for (int b = 0; b < risk::kBands; ++b)
      y[b][k] = 100.0f * cs.car[b][k];
  }
  const double zero = 0.0;
  ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
  ImPlot::PlotInfLines("##x0", &zero, 1);
  ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
  ImPlot::PlotInfLines("##y0", &zero, 1, ImPlotInfLinesFlags_Horizontal);
  ImPlot::SetNextLineStyle(kit::theme::kSub, 1.0f);
  ImPlot::PlotLine("75% 分位", xs, y[risk::kBandHi], risk::kCarW);
  ImPlot::SetNextLineStyle(kit::theme::kAcc, 2.0f);
  ImPlot::PlotLine("中位", xs, y[risk::kBandMed], risk::kCarW);
  ImPlot::SetNextLineStyle(kit::theme::kSub, 1.0f);
  ImPlot::PlotLine("25% 分位", xs, y[risk::kBandLo], risk::kCarW);
  ImPlot::EndPlot();
}

// ---- 事件表 ----
enum EvCol : int { kEDate,
                   kECode,
                   kEName,
                   kETitle,
                   kERet,
                   kESell,
                   kECols };

void ev_card(const risk::Events &ev, uint32_t e, const data::asset::Info &info) {
  const risk::Event &x = ev.events[e];
  const std::span<const uint32_t> ds = ev.of[e];
  kit::Card card{.title = name_of(info, x.id) + "  " + code_of(info, x.id) + "  ·  " + kConds[x.cond].name};
  for (size_t i = 0; i < std::min(ds.size(), kCardDocs); ++i) {
    const risk::Doc &d = ev.docs[ds[i]];
    card.row(base::dash(d.d) + (d.minute ? " " + base::hm(d.minute) : std::string()), d.title);
  }
  if (ds.size() > kCardDocs)
    card.note(base::strf("… 另 %zu 篇", ds.size() - kCardDocs));
  card.note(ev.docs[ds[0]].url.empty() ? "首篇无附件" : "双击 = 浏览器打开首篇附件");
  card.show();
  if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left) && !ev.docs[ds[0]].url.empty()) {
    const auto open = ImGui::GetPlatformIO().Platform_OpenInShellFn;
    assert(open && "ImGui: 无 Platform_OpenInShellFn");
    open(ImGui::GetCurrentContext(), (std::string(risk::kAdjunctHost) + ev.docs[ds[0]].url).c_str());
  }
}

void ev_sheet(TabRiskState &s, const app::RiskResult &r, const data::asset::Info &info) {
  const risk::Events &ev = *r.win->events;
  const risk::Study &st = r.study;
  const size_t c = static_cast<size_t>(s.cond);
  const int nl = net_line(st.conds[c]); // 净线 = 本条件最优卖出方案的卖法
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_ScrollX | ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate |
                                     ImGuiTableFlags_NoSavedSettings | kit::kSheetFlags;
  if (!ImGui::BeginTable("##risk_events", kECols, kFlags))
    return;
  ImGui::TableSetupScrollFreeze(1, 1);
  for (int k = 0; k < kECols; ++k)
    ImGui::TableSetupColumn("##e", k == kETitle ? ImGuiTableColumnFlags_WidthFixed : k == kERet ? ImGuiTableColumnFlags_WidthFixed | ImGuiTableColumnFlags_NoSort
                                                                                                : ImGuiTableColumnFlags_None,
                            k == kETitle ? kit::em(22.0f) : k == kERet ? spark_size().x
                                                                       : 0.0f);
  kit::head_row(kECols, [&](int k) -> kit::Head {
    switch (k) {
    case kEDate:
      return {"事件日", "首篇发布日"};
    case kECode:
      return {"代码"};
    case kEName:
      return {"名称", "当前简称"};
    case kETitle:
      return {"首篇标题", "悬停 = 所并各篇; 双击 = 浏览器打开首篇附件"};
    case kERet:
      return {"收益期限", "本事件的超额收益 × 持有期 (画法同条件表, 净 = 本条件最优卖出方案的卖法, 不平滑); 纵轴本图铺满; 悬停 = 放大图 + 读数 + 名义价点的成交"};
    default:
      return {"首可卖", "首个可卖日 (第几个交易日; >25 = 窗内都不可卖, — = 窗被库末截断)", 0, true};
    }
  });
  const kit::SheetSort so = kit::sheet_sort();
  const int key = static_cast<int>(c);
  if (s.ev_gen != r.gen || s.ev_key != key || s.ev_sort != so) {
    s.ev_gen = r.gen, s.ev_key = key, s.ev_sort = so;
    s.events.clear();
    for (uint32_t i = st.lo[c + 1]; i-- > st.lo[c];)
      s.events.push_back(i);
    kit::sheet_order(s.events, so, [&](uint32_t i) {
      const risk::Row &w = st.rows[i];
      const risk::Event &x = ev.events[w.ev];
      switch (so.col) {
      case kECode:
        return kit::SheetKey(code_of(info, x.id));
      case kEName:
        return kit::SheetKey(name_of(info, x.id));
      case kETitle:
        return kit::SheetKey(ev.docs[ev.of[w.ev][0]].title);
      case kESell:
        return kit::SheetKey(w.sell < 0 ? kit::kNoKey : w.sell == 0 ? 99.0
                                                                    : static_cast<double>(w.sell));
      default:
        return kit::SheetKey(static_cast<double>(x.d));
      }
    });
  }
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(s.events.size()), ImGui::GetTextLineHeight() + ImGui::GetStyle().CellPadding.y * 2.0f);
  while (clip.Step())
    for (int k = clip.DisplayStart; k < clip.DisplayEnd; ++k) {
      const risk::Row &w = st.rows[s.events[static_cast<size_t>(k)]];
      const risk::Event &x = ev.events[w.ev];
      ImGui::TableNextRow();
      ImGui::PushID(k);
      ImGui::TableSetColumnIndex(kEDate);
      ImGui::TextUnformatted(base::dash(x.d).c_str());
      ImGui::TableSetColumnIndex(kECode);
      ImGui::TextDisabled("%s", code_of(info, x.id).c_str());
      ImGui::TableSetColumnIndex(kEName);
      ImGui::TextUnformatted(name_of(info, x.id).c_str());
      ImGui::TableSetColumnIndex(kETitle);
      const std::span<const uint32_t> ds = ev.of[w.ev];
      ImGui::Selectable(ds.size() > 1 ? base::strf("%s  (+%zu)", ev.docs[ds[0]].title.c_str(), ds.size() - 1).c_str() : ev.docs[ds[0]].title.c_str(), false,
                        ImGuiSelectableFlags_AllowDoubleClick);
      if (ImGui::IsItemHovered())
        ev_card(ev, w.ev, info);
      const float *net = nl < 0 ? nullptr : w.y[nl];
      const auto ret_at = [&](ImVec2 p, ImVec2 sz) { ret_draw(p, sz, w.y[risk::kGross], net); };
      ImGui::TableSetColumnIndex(kERet);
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
      ImGui::TableSetColumnIndex(kESell);
      if (w.sell < 0)
        ImGui::TextDisabled("%s", base::kNa);
      else if (w.sell == 0)
        ImGui::TextColored(kit::kDn, ">%d", risk::kPost);
      else
        ImGui::Text("%d", w.sell);
      ImGui::PopID();
    }
  ImGui::EndTable();
}

// ---- 顶条 ----
// 图例: 收益 (毛面积 / 净线 / 损耗带) | 卖出占比三段
void legend() {
  const auto item = [](const ImVec4 &col, const char *name, const char *mark = "━") {
    ImGui::TextColored(col, "%s %s", mark, name);
    ImGui::SameLine();
  };
  item(kit::kDn, kGrossName, "■");
  item(kNetCol, kNetName);
  item(kLimitCol, "损耗", "■");
  ImGui::TextDisabled("|");
  ImGui::SameLine();
  item(kOkCol, "可卖");
  item(kLimitCol, "封跌停");
  item(kHaltCol, "停牌");
}

void pool_combo(TabRiskState &s) {
  const std::span<const features::store::PoolDef> pools = features::store::feature_pools();
  if (static_cast<size_t>(s.filter.pool) >= pools.size())
    s.filter.pool = features::kAllPool;
  const auto name = [&](size_t p) { return p == size_t{features::kAllPool} ? std::string("全市场") : pools[p].name_cn; };
  ImGui::TextDisabled("池");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(kit::em(10.0f));
  if (ImGui::BeginCombo("##risk_pool", name(s.filter.pool).c_str())) {
    for (size_t p = 0; p < pools.size(); ++p) {
      if (ImGui::Selectable(name(p).c_str(), p == size_t{s.filter.pool}))
        s.filter.pool = static_cast<features::PoolId>(p);
      if (ImGui::IsItemHovered())
        features::gui::pool_tip(static_cast<features::PoolId>(p));
    }
    ImGui::EndCombo();
  }
  if (ImGui::IsItemHovered())
    kit::tip("全市场 = 全部事件, 基准成员 = 全A 在市\n子池 = 只计基准行当日在池的事件, 基准成员 = 池成员\n基准 = 成员按前 60 日波动率分五档, 事件股所在档同期收益的中位");
}

void status(const app::RiskService &service, const app::RiskResult *r, bool fresh) {
  const base::Phase ph = service.phase.load(std::memory_order_acquire);
  const size_t done = service.done.load(std::memory_order_relaxed), total = service.total.load(std::memory_order_relaxed);
  const ImVec4 busy = kit::status_color(state::TaskStatus::Kind::Busy);
  if (ph == base::Phase::Loading) {
    constexpr const char *kWhat[] = {"读 all.bar 原料", "扫公告分片", "读事件窗", "统计"};
    ImGui::TextColored(busy, "%s %zu/%zu", kWhat[static_cast<size_t>(service.stage.load(std::memory_order_relaxed))], done, total);
  } else if (ph == base::Phase::Running)
    ImGui::TextColored(busy, "统计中…");
  else if (r && !r->lack.empty())
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "%s", r->lack.c_str());
  else if (r && fresh) {
    const features::pool::Strip &t = *r->win->strip;
    ImGui::TextDisabled("公告 %zu 篇命中 · 事件 %zu · 库 %s ~ %s", r->win->events->docs.size(), r->win->events->events.size(), base::dash(t.dates.front()).c_str(),
                        base::dash(t.dates.back()).c_str());
  } else
    ImGui::TextDisabled("计算中…");
}

} // namespace

void render_tab_risk(app::RiskService &service, TabRiskState &s, const rule::Fee &fee, const data::asset::Info &info) {
  s.filter.fee = fee;
  s.sent.send(service, {.filter = s.filter});
  const std::shared_ptr<const app::RiskResult> r = base::latest(service);
  const app::RiskResult *show = r && r->lack.empty() && r->win ? r.get() : nullptr;

  pool_combo(s);
  ImGui::SameLine(0, 16);
  legend();
  ImGui::SameLine(0, 16);
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered())
    kit::tip("%s", kRiskTip);
  ImGui::SameLine(0, 16);
  status(service, r.get(), r && r->gen == s.sent.req.gen);
  if (!show)
    return;

  const ImVec2 av = ImGui::GetContentRegionAvail();
  const float sp = ImGui::GetStyle().ItemSpacing.y, low = av.y * kCarFrac, top = av.y - low - sp;
  cond_sheet(s, *show, top);
  s.cond = std::clamp(s.cond, 0, static_cast<int>(kCondCount) - 1);
  const float right = kit::sheet_width(av.x) * 1.4f, left = av.x - right - ImGui::GetStyle().ItemSpacing.x;
  kit::begin_panel("##risk_car_panel", kit::Tone::Mid, ImVec2(left, low));
  car_plot(s, *show, ImGui::GetContentRegionAvail());
  kit::end_panel();
  ImGui::SameLine();
  kit::begin_panel("##risk_ev_panel", kit::Tone::Mid, ImVec2(right, low));
  ev_sheet(s, *show, info);
  kit::end_panel();
}

} // namespace beta::gui
