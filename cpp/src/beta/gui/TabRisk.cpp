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

constexpr float kCarFrac = 0.48f;                // 下半 (CAR + 事件表) 占页高
constexpr size_t kCardDocs = 12;                 // 事件悬停卡至多列几篇
constexpr float kSparkW = 12.0f, kSparkH = 2.2f; // 迷你期限图 [字号倍数]; 表行高 = 它

constexpr const char *kLineNames[risk::kLines] = {"毛 (理想)", "净 · 首个可交易", "净 · 首个可交易收盘"};
constexpr ImVec4 kLineCols[risk::kLines] = {kit::theme::kSub, kit::theme::kAcc, kit::kStratCol};
constexpr ImVec4 kOkCol = kit::theme::kOk, kLimitCol = kit::theme::kBad, kHaltCol = kit::theme::kWarn;
constexpr const char *kFillNames[] = {"可卖", "封跌停", "停牌"};

constexpr const char *kRiskTip =
    "Risk = 公告风控的事件研究 (只研究利空, 持有视角): 事件前已持有, 条件 (标题关键词) 触发后各持有期的超额收益与卖出成功率\n"
    "• 收益期限图 (各事件的中位; 画形状, 幅度看数字列 T+1O / T+20 / T+100 = 净 · 首个可交易): 毛 = 自零线起的面积 (理想, 不看可成交; = 理想 CAR), 毛 → 净 · 首个可交易 的损耗 = 淡红带\n"
    "  两净 = 细线: 净 · 首个可交易 = 名义价点卖不出时顺延到之后首个可卖时刻\n"
    "  (日线近似: 逐日先看开盘 > 跌停 → 开盘价, 再看最高 > 跌停 → 跌停价) · 净 · 首个可交易收盘 = 名义平仓日起首个收盘可卖的交易日收盘\n"
    "  两净卖不出的结清: 基准行起 25 个交易日 (T+21 起 = 名义平仓日后 5 个交易日) 仍卖不出按其收盘; 减卖出税佣\n"
    "• 卖出期限图 (占比柱, 底起 可卖 / 封跌停 / 停牌, 合计 100%): 名义价点的成交; T+1O = 次日开盘, T+N = 第 N 日收盘\n"
    "• 迷你图横轴 = 持有期 T+1O, T+1 … T+100 逐日 (对数刻度, 竖线 = 1 / 2 / 3 / 5 / 10 / 20 / 50 / 100 日), 收益图纵轴各图自己铺满 (零线在范围内才画), 卖出图纵轴 0–100%; 悬停 = 几个刻度期限的读数\n"
    "• 超额 = 减基准同期收益 (全市场 = 全A 等权; 选了池 = 池成员等权): 毛 / 首个可交易 到名义平仓时点 (T+1O = 基准隔夜), 首个可交易收盘 到实际卖出日收盘\n"
    "• 事件 = 同股同条件只记首次触发: 首篇起 20 个交易日内的同条件公告并进首篇 (悬停标题可见), 之后的再起一件; 事件日 = 首篇发布日\n"
    "• 基准行 = 首个能反应的交易日的前一交易日: 首篇 15:00 后发布 → 不晚于发布日的末个交易日; 其余 (含只有日期的 0 点: 巨潮把当晚披露的记在次一交易日) → 早于发布日的末个交易日\n"
    "  反应日不在 all.bar 库内 / 不在 all.bar 轴的事件不计\n"
    "• 池 = 只计基准行当日在该池的事件\n"
    "• 首个可卖日 = 基准行之后首个有成交且最高 > 跌停的交易日 (价为 f16 落盘值, 跌停上方一档可能判成跌停, 偏严)\n"
    "• 条件表点行 = 选中: 下左理想 CAR (自基准行收盘起的后复权收盘超额路径; 中位 / 25% / 75% 分位), 下右事件表 (悬停标题 = 所并各篇, 双击 = 开首篇附件)\n"
    "• 条件改关键词 = beta/risk/Cond.hpp (重编后进页即重扫)";

std::string share(float x) { return std::isfinite(x) ? base::strf("%.0f%%", 100.0 * x) : std::string(base::kNa); }
ImVec4 ret_col(float x) { return !std::isfinite(x) ? kit::theme::kDim : x > 0.0f ? kit::kUp
                                                                    : x < 0.0f   ? kit::kDn
                                                                                 : kit::theme::kText; }
std::string term_name(int h) { return h == 0 ? std::string("T+1O") : "T+" + std::to_string(risk::kTerms[static_cast<size_t>(h)].n); }

const std::string &name_of(const data::asset::Info &info, uint32_t id) {
  static const std::string none;
  return id < info.stocks.size() ? info.stocks[id].name : none;
}
const std::string &code_of(const data::asset::Info &info, uint32_t id) {
  static const std::string none;
  return id < info.codes.size() ? info.codes[id] : none;
}

// ---- 迷你期限图 (横轴 = 持有期对数刻度 (T+1O 落在 0.5 日), 刻度竖线) ----
constexpr int kTicks[] = {1, 2, 3, 5, 10, 20, 50, 100};       // 刻度 = 期限下标 (T+N 的下标 = N)
constexpr int kTipTerms[] = {0, 1, 2, 3, 5, 10, 20, 50, 100}; // 悬停表列出的期限
constexpr int kNumTerms[] = {0, 20, 100};                     // 数字列的期限 (净 · 首个可交易)
constexpr int kNums = static_cast<int>(std::size(kNumTerms));
ImVec2 spark_size() { return ImVec2(kit::em(kSparkW), kit::em(kSparkH)); }
// 期限 h 的横坐标: x0 + w · log(1 + 日数) / log(1 + kMaxDays) (T+1O = 0.5 日)
float term_x(int h, float x0, float w) {
  const float d = h == 0 ? 0.5f : static_cast<float>(risk::kTerms[static_cast<size_t>(h)].n);
  return x0 + w * std::log1p(d) / std::log1p(static_cast<float>(risk::kMaxDays));
}
// 显示平滑 (条件的逐日中位, 长期限事件少而抖): 期 h 取 [h − k, h + k] 内有限值的中位, k = ⌊日数 / 10⌋ (T+10 之前不动)
void smooth(const float *y, float *out) {
  std::vector<float> v;
  for (int h = 0; h < kH; ++h) {
    const int k = h / 10;
    v.clear();
    for (int j = std::max(1, h - k); j <= std::min(kH - 1, h + k); ++j)
      if (std::isfinite(y[j]))
        v.push_back(y[j]);
    if (h == 0 || k == 0 || v.empty()) {
      out[h] = y[h];
      continue;
    }
    std::nth_element(v.begin(), v.begin() + static_cast<std::ptrdiff_t>(v.size() / 2), v.end());
    out[h] = v[v.size() / 2];
  }
}
// 收益期限图: 毛 = 自零线起的面积 (涨红跌绿) · 毛 → 净 · 首个可交易 的损耗 = 淡红带 · 两净 = 细线; 纵轴铺满其线与零 (各图自己的尺); 返回是否悬停
bool ret_spark(const float (&y)[risk::kLines][kH]) {
  const ImVec2 size = spark_size();
  if (!kit::spark_visible(size))
    return false;
  const ImVec2 p0 = ImGui::GetCursorScreenPos(), p1(p0.x + size.x, p0.y + size.y);
  const bool hot = kit::spark_hover(size);
  float lo = 0.0f, hi = 0.0f;
  for (int ln = 0; ln < risk::kLines; ++ln)
    for (int h = 0; h < kH; ++h)
      if (std::isfinite(y[ln][h]))
        lo = std::min(lo, y[ln][h]), hi = std::max(hi, y[ln][h]);
  const float m = std::max(hi - lo, 1e-3f) * 0.06f;
  lo -= m, hi += m;
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const float pad = 3.0f;
  const auto px = [&](int h) { return term_x(h, p0.x + pad, size.x - 2.0f * pad); };
  const auto py = [&](float v) { return p0.y + 1.0f + (size.y - 2.0f) * (1.0f - (v - lo) / (hi - lo)); };
  const auto alpha = [](ImVec4 c, float a) { return ImGui::GetColorU32(ImVec4(c.x, c.y, c.z, a)); };
  dl->AddRectFilled(p0, p1, ImGui::GetColorU32(kit::theme::kFrame));
  for (const int h : kTicks)
    dl->AddLine(ImVec2(px(h), p0.y), ImVec2(px(h), p1.y), ImGui::GetColorU32(kit::theme::kLineFaint));
  const float *g = y[risk::kGross], *f = y[risk::kFirst];
  const float y0 = py(0.0f);
  for (int h = 0; h + 1 < kH; ++h) {
    const float xa = px(h), xb = px(h + 1);
    if (std::isfinite(g[h]) && std::isfinite(g[h + 1])) // 毛的面积 (段色 = 段中点的正负)
      dl->AddQuadFilled(ImVec2(xa, y0), ImVec2(xa, py(g[h])), ImVec2(xb, py(g[h + 1])), ImVec2(xb, y0), alpha(g[h] + g[h + 1] >= 0.0f ? kit::kUp : kit::kDn, 0.35f));
    if (std::isfinite(g[h]) && std::isfinite(g[h + 1]) && std::isfinite(f[h]) && std::isfinite(f[h + 1]) && f[h] + f[h + 1] < g[h] + g[h + 1]) // 损耗带
      dl->AddQuadFilled(ImVec2(xa, py(g[h])), ImVec2(xa, py(f[h])), ImVec2(xb, py(f[h + 1])), ImVec2(xb, py(g[h + 1])), alpha(kLimitCol, 0.45f));
  }
  dl->AddLine(ImVec2(p0.x, y0), ImVec2(p1.x, y0), ImGui::GetColorU32(kit::kRefLine));
  for (const int ln : {risk::kClose, risk::kFirst}) {
    const ImU32 col = ImGui::GetColorU32(kLineCols[ln]);
    for (int h = 0; h + 1 < kH; ++h)
      if (std::isfinite(y[ln][h]) && std::isfinite(y[ln][h + 1]))
        dl->AddLine(ImVec2(px(h), py(y[ln][h])), ImVec2(px(h + 1), py(y[ln][h + 1])), col, 1.0f);
  }
  return hot;
}
// 卖出占比柱 (横轴同 ret_spark; 期 h 的柱跨到与相邻期的中点; 纵轴 0–100%, 底起 可卖 / 封跌停 / 停牌); 返回是否悬停
bool fill_spark(const float *ok, const float *halt) {
  const ImVec2 size = spark_size();
  if (!kit::spark_visible(size))
    return false;
  const ImVec2 p0 = ImGui::GetCursorScreenPos(), p1(p0.x + size.x, p0.y + size.y);
  const bool hot = kit::spark_hover(size);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const float pad = 3.0f;
  const auto px = [&](int h) { return term_x(h, p0.x + pad, size.x - 2.0f * pad); };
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
  return hot;
}
// 悬停表: 行 = 刻度期限 kTipTerms, 列 = heads, 格 = cell(列, 期限下标) 画一格
template <class Cell>
void term_tip(const std::string &title, std::initializer_list<const char *> heads, const Cell &cell) {
  ImGui::BeginTooltip();
  ImGui::TextColored(kit::theme::kHi, "%s", title.c_str());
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
                     kCRet,
                     kCNum0, // kNums 列: 净 · 首个可交易 超额收益的中位, kNumTerms 序
                     kCFill = kCNum0 + kNums,
                     kCCols };
// 数字列的表头 (期限名) 与说明
std::string num_name(int k) { return term_name(kNumTerms[k]); }
constexpr const char *kNumTip = "净 · 首个可交易 的超额收益 (条件表 = 各事件的中位); 可排序, 跨行比轻重看这几列";
// 收益格 (涨红跌绿)
void ret_cell(float x) {
  if (std::isfinite(x))
    ImGui::TextColored(ret_col(x), "%+.1f%%", 100.0 * x);
  else
    ImGui::TextDisabled("%s", base::kNa);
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
                            c == kCRet || c == kCFill ? kit::em(kSparkW) : 0.0f);
  static const std::array<std::string, kNums> num_names = [] {
    std::array<std::string, kNums> o;
    for (int k = 0; k < kNums; ++k)
      o[static_cast<size_t>(k)] = num_name(k);
    return o;
  }();
  kit::head_row(kCCols, [&](int c) -> kit::Head {
    if (c >= kCNum0 && c < kCNum0 + kNums)
      return {num_names[static_cast<size_t>(c - kCNum0)].c_str(), kNumTip, 0, true};
    switch (c) {
    case kCName:
      return {"条件", "条件表 beta/risk/Cond.hpp (悬停 = 情形 / 关键词 / 按年事件数); 点行 = 选中"};
    case kCGroup:
      return {"组"};
    case kCEvents:
      return {"事件", "计入的事件数 (不在库内的不计)", 0, true};
    case kCRet:
      return {"收益期限", "超额收益的中位 × 持有期 (形状; 幅度看右边数字列):\n• 面积 = 毛 (理想, 自零线起, 涨红跌绿)\n• 淡红带 = 毛 → 净 · 首个可交易 的损耗 (卖不掉的代价)\n"
                          "• 细线 = 净 · 首个可交易 (青) / 净 · 首个可交易收盘 (橙)\n纵轴本图铺满 (含零线); T+10 起按 ±日数/10 的邻期中位平滑显示; 悬停 = 原值"};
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
      if (so.col >= kCNum0 && so.col < kCNum0 + kNums)
        return kit::SheetKey(static_cast<double>(st.conds[c].d[risk::kFirst][kNumTerms[so.col - kCNum0]].med));
      return kit::SheetKey(so.col == kCEvents ? static_cast<double>(st.conds[c].events) : static_cast<double>(c));
    });
  }
  const float rh = kit::em(kSparkH);
  for (const uint32_t c : s.order) {
    const risk::CondStat &cs = st.conds[c];
    ImGui::TableNextRow(ImGuiTableRowFlags_None, rh);
    ImGui::PushID(static_cast<int>(c));
    ImGui::TableSetColumnIndex(kCName);
    const ImVec2 at = ImGui::GetCursorPos();
    if (ImGui::Selectable("##pick", s.cond == static_cast<int>(c), ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap, ImVec2(0, rh)))
      s.cond = static_cast<int>(c);
    const bool row_hot = ImGui::IsItemHovered();
    ImGui::SetCursorPos(at);
    ImGui::TextUnformatted(kConds[c].name);
    if (row_hot && ImGui::TableGetHoveredColumn() == kCName)
      cond_tip(cs, c);
    ImGui::TableSetColumnIndex(kCGroup);
    ImGui::TextDisabled("%s", kConds[c].group);
    ImGui::TableSetColumnIndex(kCEvents);
    if (cs.events)
      ImGui::Text("%u", cs.events);
    else
      ImGui::TextDisabled("0");
    float y[risk::kLines][kH], ys[risk::kLines][kH];
    for (int ln = 0; ln < risk::kLines; ++ln) {
      for (int k = 0; k < kH; ++k)
        y[ln][k] = cs.d[ln][k].med;
      smooth(y[ln], ys[ln]);
    }
    ImGui::TableSetColumnIndex(kCRet);
    if (ret_spark(ys))
      term_tip(std::string(kConds[c].name) + "  ·  超额收益的中位", {kLineNames[0], kLineNames[1], kLineNames[2], "事件"}, [&](int k, int hh) {
        if (k < risk::kLines)
          ret_text(y[k][hh]);
        else
          ImGui::Text("%u", cs.d[risk::kGross][hh].n);
      });
    for (int k = 0; k < kNums; ++k) {
      ImGui::TableSetColumnIndex(kCNum0 + k);
      ret_cell(y[risk::kFirst][kNumTerms[k]]);
    }
    ImGui::TableSetColumnIndex(kCFill);
    if (fill_spark(cs.ok, cs.halt))
      term_tip(std::string(kConds[c].name) + "  ·  名义价点的成交", {kFillNames[0], kFillNames[1], kFillNames[2]}, [&](int k, int hh) {
        const float x = k == 0 ? cs.ok[hh] : k == 2 ? cs.halt[hh]
                                                    : 1.0f - cs.ok[hh] - cs.halt[hh];
        ImGui::TextUnformatted(share(x).c_str());
      });
    ImGui::PopID();
  }
  ImGui::EndTable();
}

// ---- CAR + 次日 / 首个可卖日 ----
void car_plot(TabRiskState &s, const app::RiskResult &r, const ImVec2 &size) {
  const risk::CondStat &cs = r.study.conds[static_cast<size_t>(s.cond)];
  ImGui::TextColored(kit::theme::kAcc, "%s", kConds[static_cast<size_t>(s.cond)].name);
  ImGui::SameLine();
  ImGui::TextDisabled("理想 CAR %% (超额, 后复权收盘, 不看可成交) · 事件 %u", cs.events);
  const std::string next = base::strf("次日开盘: 可卖 %s · 停牌 %s", share(cs.ok[0]).c_str(), share(cs.halt[0]).c_str());
  std::string sell = "首个可卖日:";
  for (int b = 0; b < risk::kSellBins; ++b)
    sell += base::strf(" %s日 %s", risk::kSellBinNames[b], share(cs.sell_n ? static_cast<float>(cs.sell[b]) / static_cast<float>(cs.sell_n) : risk::kNaN).c_str());
  ImGui::TextDisabled("%s", next.c_str());
  ImGui::TextDisabled("%s", sell.c_str());
  const float used = 3.0f * ImGui::GetTextLineHeightWithSpacing();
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
                   kENum0, // kNums 列 (同条件表)
                   kESell = kENum0 + kNums,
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
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_ScrollX | ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate |
                                     ImGuiTableFlags_NoSavedSettings | kit::kSheetFlags;
  if (!ImGui::BeginTable("##risk_events", kECols, kFlags))
    return;
  ImGui::TableSetupScrollFreeze(1, 1);
  for (int k = 0; k < kECols; ++k)
    ImGui::TableSetupColumn("##e", k == kETitle ? ImGuiTableColumnFlags_WidthFixed : k == kERet ? ImGuiTableColumnFlags_WidthFixed | ImGuiTableColumnFlags_NoSort
                                                                                                : ImGuiTableColumnFlags_None,
                            k == kETitle ? kit::em(22.0f) : k == kERet ? kit::em(kSparkW)
                                                                       : 0.0f);
  kit::head_row(kECols, [&](int k) -> kit::Head {
    static const std::array<std::string, kNums> num_names = [] {
      std::array<std::string, kNums> o;
      for (int j = 0; j < kNums; ++j)
        o[static_cast<size_t>(j)] = num_name(j);
      return o;
    }();
    if (k >= kENum0 && k < kENum0 + kNums)
      return {num_names[static_cast<size_t>(k - kENum0)].c_str(), kNumTip, 0, true};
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
      return {"收益期限", "本事件的超额收益 × 持有期 (画法同条件表, 不平滑); 纵轴本图铺满; 悬停 = 读数 + 名义价点的成交"};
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
        if (so.col >= kENum0 && so.col < kENum0 + kNums)
          return kit::SheetKey(static_cast<double>(w.y[risk::kFirst][kNumTerms[so.col - kENum0]]));
        return kit::SheetKey(static_cast<double>(x.d));
      }
    });
  }
  const float rh = kit::em(kSparkH);
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(s.events.size()), rh + ImGui::GetStyle().CellPadding.y * 2.0f);
  while (clip.Step())
    for (int k = clip.DisplayStart; k < clip.DisplayEnd; ++k) {
      const risk::Row &w = st.rows[s.events[static_cast<size_t>(k)]];
      const risk::Event &x = ev.events[w.ev];
      ImGui::TableNextRow(ImGuiTableRowFlags_None, rh);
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
                        ImGuiSelectableFlags_AllowDoubleClick, ImVec2(0, rh));
      if (ImGui::IsItemHovered())
        ev_card(ev, w.ev, info);
      ImGui::TableSetColumnIndex(kERet);
      if (ret_spark(w.y))
        term_tip(name_of(info, x.id) + "  " + base::dash(x.d) + "  ·  超额收益", {kLineNames[0], kLineNames[1], kLineNames[2], "名义价点"}, [&](int kk, int hh) {
          if (kk < risk::kLines)
            ret_text(w.y[kk][hh]);
          else if (w.fill[hh] == risk::kFillNa)
            ImGui::TextDisabled("%s", base::kNa);
          else
            ImGui::TextColored(w.fill[hh] == risk::kFillOk ? kOkCol : w.fill[hh] == risk::kFillHalt ? kHaltCol
                                                                                                    : kLimitCol,
                               "%s", kFillNames[static_cast<size_t>(w.fill[hh])]);
        });
      for (int j = 0; j < kNums; ++j) {
        ImGui::TableSetColumnIndex(kENum0 + j);
        ret_cell(w.y[risk::kFirst][kNumTerms[j]]);
      }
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
// 图例: 收益 (毛面积 / 损耗带 / 两净线) | 卖出占比三段
void legend() {
  const auto item = [](const ImVec4 &col, const char *name, const char *mark = "━") {
    ImGui::TextColored(col, "%s %s", mark, name);
    ImGui::SameLine();
  };
  item(kit::kDn, kLineNames[risk::kGross], "■");
  item(kLimitCol, "损耗", "■");
  item(kLineCols[risk::kFirst], kLineNames[risk::kFirst]);
  item(kLineCols[risk::kClose], kLineNames[risk::kClose]);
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
    kit::tip("全市场 = 全部事件, 超额减全A 等权\n子池 = 只计基准行当日在池的事件, 超额减池成员等权");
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
