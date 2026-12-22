#include "beta/gui/TabRisk.hpp"

#include "data/asset/Info.hpp"
#include "features/gui/PoolTip.hpp"
#include "features/store/Lib.hpp" // feature_pools
#include "imgui.h"
#include "implot.h"
#include "lib/base/text/Format.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/kit/chart/Palette.hpp"
#include "lib/kit/table/Columns.hpp"
#include "lib/kit/task/Task.hpp" // status_color
#include "lib/kit/widget/Widget.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <memory>
#include <span>
#include <string>

namespace beta::gui {

namespace {

using risk::kCondCount;
using risk::kConds;
using risk::kH;

constexpr float kCarFrac = 0.48f; // 下半 (CAR + 事件表) 占页高
constexpr size_t kCardDocs = 12;  // 事件悬停卡至多列几篇

enum Stat : int { kStatMean,
                  kStatMed,
                  kStatNeg,
                  kStatP5,
                  kStatP95,
                  kStats };
constexpr const char *kStatNames[kStats] = {"均值", "中位", "负占比", "P5", "P95"};
constexpr const char *kStatTips[kStats] = {"条件表读数 = 各事件收益的均值", "条件表读数 = 中位", "条件表读数 = 收益 < 0 的事件占比", "条件表读数 = 5% 分位 (左尾)",
                                           "条件表读数 = 95% 分位 (右尾)"};
constexpr const char *kViewNames[risk::kViews] = {"持有", "买入"};
constexpr const char *kViewTips[risk::kViews] = {"持有 = 发布前 (基准行收盘) 已持有, 自基准行收盘起算: 看该不该 / 能不能跑; 减卖出一侧税佣",
                                                 "买入 = 反应过后 (基准行次日收盘) 才买, 自那时起算: 看此后还要不要回避; 减两侧税佣, 建仓价点封涨停买不进 = 不计"};
constexpr const char *kExitNames[risk::kExits] = {"首个可交易", "首个可交易收盘"};
constexpr const char *kExitTips[risk::kExits] = {
    "首个可交易 = 名义平仓时点卖不出 (封跌停 / 停牌) 时, 顺延到之后首个可卖的分钟价点卖 (= 标签 lb_<h>)\n• T+1O = 事件后次日开盘起首个可卖时刻\n• 超额减到名义平仓日的基准 (T+1O 不算)",
    "首个可交易收盘 = 名义平仓日起首个收盘价点可卖的交易日, 以其收盘卖\n• T+1O = 事件后自次日起首个可卖的收盘\n• 超额减到实际卖出日的基准"};
constexpr const char *kRefNames[risk::kRefs] = {"原始", "超额"};
constexpr const char *kRefTips[risk::kRefs] = {"原始 = 个股收益", "超额 = 减基准同期收益 (全市场 = 全A 等权; 选了池 = 池成员等权; 后复权收盘)\n• 首个可交易的 T+1O 无开盘基准, 不算"};
constexpr const char *kPeriodNames[risk::kPeriods] = {"全部", "样本内", "样本外"};
constexpr const char *kShiftNames[2] = {"当晚", "盘前"};
constexpr const char *kShiftTips[2] = {"当晚 = 发布日收盘后才可知: 基准行 = 不晚于发布日的末个交易日 (巨潮多为当晚披露)",
                                       "盘前 = 发布日开盘前已知: 基准行前移一个交易日 (看 CAR 尖峰落在第 0 日还是第 1 日来定哪个对)"};

constexpr const char *kRiskTip =
    "Risk = 公告风控的事件研究 (只研究利空): 条件 (标题关键词) 触发后, 未来各持有期的可成交收益分布\n"
    "• 事件 = 同股同条件的公告按发布时刻排, 与上一篇相距 ≤ 去重间隔即并成一件 (第 N 次风险提示并进首篇); 事件日 = 首篇发布日\n"
    "• 基准行 = 不晚于事件日的末个交易日 (对齐 = 当晚) / 再前一日 (盘前); 早于 all.bar 首日 / 晚于末日 / 不在 all.bar 轴的事件不计\n"
    "• 期限 = 日层持有期 T+1O / T+1 / T+2 / T+3 / T+5 / T+20 = 名义平仓时点; 名义时点卖不出按卖出法顺延, 基准行起 25 个交易日仍卖不出按其收盘结清\n"
    "• 视角 / 卖出 / 基准见各按钮悬停\n"
    "• 池 = 只计基准行当日在该池的事件, 超额减池成员等权; 板块按股票代码; 区间按事件日年 (< 切分年 = 样本内)\n"
    "• 次日开盘卡 = 基准行次日停牌或开盘 ≤ 跌停; 首个可卖日 = 基准行之后首个有成交且最高 > 跌停的交易日 (价为 f16 落盘值, 跌停上方一档可能判成跌停, 偏严)\n"
    "• 条件表点行 = 选中: 下左理想 CAR (自基准行收盘起的后复权收盘路径, 不看可成交; 中位 + 25–75% 带), 下右事件表 (悬停标题 = 所并各篇, 双击 = 开首篇附件)\n"
    "• 条件改关键词 = beta/risk/Cond.hpp (重编后进页即重扫)";

float stat_of(const risk::Dist &d, int st) {
  switch (st) {
  case kStatMean:
    return d.mean;
  case kStatMed:
    return d.med;
  case kStatNeg:
    return d.neg;
  case kStatP5:
    return d.p5;
  default:
    return d.p95;
  }
}

std::string pct(float x) { return std::isfinite(x) ? base::strf("%+.2f%%", 100.0 * x) : std::string(base::kNa); }
std::string share(float x) { return std::isfinite(x) ? base::strf("%.0f%%", 100.0 * x) : std::string(base::kNa); }
ImVec4 ret_col(float x) { return !std::isfinite(x) ? kit::theme::kDim : x > 0.0f ? kit::kUp
                                                                    : x < 0.0f   ? kit::kDn
                                                                                 : kit::theme::kText; }
// 收益格: 涨红跌绿; ratio = 占比 (不着色)
void num(float x, bool ratio) {
  if (!std::isfinite(x))
    ImGui::TextDisabled("%s", base::kNa);
  else if (ratio)
    ImGui::Text("%.0f%%", 100.0 * x);
  else
    ImGui::TextColored(ret_col(x), "%+.2f%%", 100.0 * x);
}

void dist_card(const std::string &title, const risk::Dist &d) {
  if (!ImGui::IsItemHovered())
    return;
  kit::Card card{.title = title};
  card.row("事件", std::to_string(d.n)).row("均值", pct(d.mean)).row("中位", pct(d.med));
  card.row("P5 / P25", pct(d.p5) + "  /  " + pct(d.p25)).row("P75 / P95", pct(d.p75) + "  /  " + pct(d.p95)).row("负占比", share(d.neg));
  card.show();
}

const std::array<std::string, kH> &hold_names() {
  static const std::array<std::string, kH> v = [] {
    std::array<std::string, kH> o;
    for (int h = 0; h < kH; ++h)
      o[h] = rule::hold_name(risk::kHolds[h]);
    return o;
  }();
  return v;
}

const std::string &name_of(const data::asset::Info &info, uint32_t id) {
  static const std::string none;
  return id < info.stocks.size() ? info.stocks[id].name : none;
}
const std::string &code_of(const data::asset::Info &info, uint32_t id) {
  static const std::string none;
  return id < info.codes.size() ? info.codes[id] : none;
}

// ---- 条件表 ----
enum CondCol : int { kCName,
                     kCGroup,
                     kCEvents,
                     kCHold0,
                     kCStuck = kCHold0 + kH,
                     kCSusp,
                     kCSell1,
                     kCSell5,
                     kCCols };
// 条件 c 在列 col 的读数 (收益 / 占比; 名 / 组列不用)
float cond_val(const TabRiskState &s, const risk::CondStat &cs, int col) {
  if (col >= kCHold0 && col < kCHold0 + kH)
    return stat_of(cs.d[s.view][s.exit][s.ref][col - kCHold0], s.stat);
  const auto share = [&](int bins) {
    uint32_t n = 0;
    for (int b = 0; b < bins; ++b)
      n += cs.sell[b];
    return cs.sell_n ? static_cast<float>(n) / static_cast<float>(cs.sell_n) : risk::kNaN;
  };
  switch (col) {
  case kCEvents:
    return static_cast<float>(cs.events);
  case kCStuck:
    return cs.stuck;
  case kCSusp:
    return cs.susp;
  case kCSell1:
    return share(1);
  case kCSell5:
    return share(4);
  default:
    return risk::kNaN;
  }
}
int read_key(const TabRiskState &s) { return ((s.view * risk::kExits + s.exit) * risk::kRefs + s.ref) * kStats + s.stat; }

void cond_tip(const risk::CondStat &cs, size_t c) {
  const risk::CondDef &d = kConds[c];
  std::string years;
  for (const auto &[y, n] : cs.years)
    years += base::strf("%s%d: %u", years.empty() ? "" : " · ", y, n);
  kit::Card card{.title = std::string(d.name) + "  ·  " + d.group};
  card.row("情形", d.clause).row("进入词", std::string(d.any)).row("排除词", d.none.empty() ? std::string(base::kNa) : std::string(d.none));
  card.row("去重间隔", std::to_string(d.gap) + " 日历日").row("库外事件", std::to_string(cs.outside));
  card.note(years.empty() ? "无事件" : "按年: " + years);
  card.show();
}

void cond_sheet(TabRiskState &s, const app::RiskResult &r, float h) {
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_ScrollX | ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate |
                                     ImGuiTableFlags_NoSavedSettings | kit::kSheetFlags;
  if (!ImGui::BeginTable("##risk_conds", kCCols, kFlags, ImVec2(0, h)))
    return;
  ImGui::TableSetupScrollFreeze(1, 1);
  const std::array<std::string, kH> &hn = hold_names();
  static const std::string stat_tip = "各持有期的可成交收益 = 顶条所选 视角 · 卖出 · 基准 · 统计量; 悬停 = 整个分布";
  for (int c = 0; c < kCCols; ++c)
    ImGui::TableSetupColumn(c >= kCHold0 && c < kCHold0 + kH ? hn[c - kCHold0].c_str() : "##c", c == kCName || c == kCGroup ? ImGuiTableColumnFlags_None : ImGuiTableColumnFlags_PreferSortDescending);
  kit::head_row(kCCols, [&](int c) -> kit::Head {
    if (c >= kCHold0 && c < kCHold0 + kH)
      return {hn[c - kCHold0].c_str(), stat_tip.c_str(), 0, true};
    switch (c) {
    case kCName:
      return {"条件", "条件表 beta/risk/Cond.hpp (悬停 = 情形 / 关键词 / 按年事件数); 点行 = 选中"};
    case kCGroup:
      return {"组"};
    case kCEvents:
      return {"事件", "计入的事件数 (过滤后; 不在库内的不计)", 0, true};
    case kCStuck:
      return {"开盘卡", "次日开盘不可卖 = 次日停牌或开盘 ≤ 跌停 的占比 (持有视角, 与顶条无关)", 0, true};
    case kCSusp:
      return {"停牌", "次日停牌的占比", 0, true};
    case kCSell1:
      return {"首日可卖", "基准行次日即可卖 (有成交且最高 > 跌停) 的占比", 0, true};
    default:
      return {"5日可卖", "5 个交易日内可卖的占比", 0, true};
    }
  });
  const kit::SheetSort so = kit::sheet_sort();
  if (s.of_gen != r.gen || s.of_key != read_key(s) || s.of_sort != so) {
    s.of_gen = r.gen, s.of_key = read_key(s), s.of_sort = so;
    s.order.resize(kCondCount);
    for (uint32_t c = 0; c < kCondCount; ++c)
      s.order[c] = c;
    kit::sheet_order(s.order, so, [&](uint32_t c) {
      if (so.col == kCName)
        return kit::SheetKey(static_cast<double>(c));
      if (so.col == kCGroup)
        return kit::SheetKey(std::string_view(kConds[c].group));
      return kit::SheetKey(static_cast<double>(cond_val(s, r.study.conds[c], so.col)));
    });
  }
  const float rh = ImGui::GetTextLineHeight();
  for (const uint32_t c : s.order) {
    const risk::CondStat &cs = r.study.conds[c];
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
    for (int h = 0; h < kH; ++h) {
      ImGui::TableSetColumnIndex(kCHold0 + h);
      num(cond_val(s, cs, kCHold0 + h), s.stat == kStatNeg);
      if (row_hot && ImGui::TableGetHoveredColumn() == kCHold0 + h)
        dist_card(std::string(kConds[c].name) + "  ·  " + hold_names()[h] + "  ·  " + kViewNames[s.view] + " · " + kExitNames[s.exit] + " · " + kRefNames[s.ref], cs.d[s.view][s.exit][s.ref][h]);
    }
    for (const int col : {kCStuck, kCSusp, kCSell1, kCSell5}) {
      ImGui::TableSetColumnIndex(col);
      num(cond_val(s, cs, col), true);
    }
    ImGui::PopID();
  }
  ImGui::EndTable();
}

// ---- CAR + 次日 / 首个可卖日 ----
void car_plot(TabRiskState &s, const app::RiskResult &r, const ImVec2 &size) {
  const risk::CondStat &cs = r.study.conds[static_cast<size_t>(s.cond)];
  ImGui::TextColored(kit::theme::kAcc, "%s", kConds[static_cast<size_t>(s.cond)].name);
  ImGui::SameLine();
  ImGui::TextDisabled("理想 CAR %% (%s, 后复权收盘, 不看可成交) · 事件 %u", kRefNames[s.ref], cs.events);
  const std::string next = base::strf("次日: 开盘卡 %s · 停牌 %s", share(cs.stuck).c_str(), share(cs.susp).c_str());
  std::string sell = "首个可卖日:";
  for (int b = 0; b < risk::kSellBins; ++b)
    sell += base::strf(" %s日 %s", risk::kSellBinNames[b], share(cs.sell_n ? static_cast<float>(cs.sell[b]) / static_cast<float>(cs.sell_n) : risk::kNaN).c_str());
  ImGui::TextDisabled("%s", next.c_str());
  ImGui::TextDisabled("%s", sell.c_str());
  const float used = 3.0f * ImGui::GetTextLineHeightWithSpacing();
  const int key = s.cond * risk::kRefs + s.ref;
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
      y[b][k] = 100.0f * cs.car[s.ref][b][k];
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
                   kEHold0,
                   kESell = kEHold0 + kH,
                   kECols };

void ev_card(const risk::Events &ev, uint32_t e, const risk::Row &row, const data::asset::Info &info) {
  const risk::Event &x = ev.events[e];
  const std::span<const uint32_t> ds = ev.of[e];
  kit::Card card{.title = name_of(info, x.id) + "  " + code_of(info, x.id) + "  ·  " + kConds[x.cond].name};
  for (size_t i = 0; i < std::min(ds.size(), kCardDocs); ++i) {
    const risk::Doc &d = ev.docs[ds[i]];
    card.row(base::dash(d.d) + (d.minute ? " " + base::hm(d.minute) : std::string()), d.title);
  }
  if (ds.size() > kCardDocs)
    card.note(base::strf("… 另 %zu 篇", ds.size() - kCardDocs));
  constexpr const char *kStuck[] = {"开盘可卖", "开盘跌停", "停牌"};
  card.note(std::string("次日: ") + (row.stuck >= 0 ? kStuck[row.stuck] : base::kNa));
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
  const std::array<std::string, kH> &hn = hold_names();
  for (int k = 0; k < kECols; ++k)
    ImGui::TableSetupColumn(k == kETitle ? "首篇标题" : "##e", k == kETitle ? ImGuiTableColumnFlags_WidthFixed : ImGuiTableColumnFlags_None, k == kETitle ? kit::em(22.0f) : 0.0f);
  kit::head_row(kECols, [&](int k) -> kit::Head {
    if (k >= kEHold0 && k < kEHold0 + kH)
      return {hn[k - kEHold0].c_str(), "可成交收益 = 顶条所选 视角 · 卖出 · 基准", 0, true};
    switch (k) {
    case kEDate:
      return {"事件日", "首篇发布日"};
    case kECode:
      return {"代码"};
    case kEName:
      return {"名称", "当前简称"};
    case kETitle:
      return {"首篇标题", "悬停 = 所并各篇; 双击 = 浏览器打开首篇附件"};
    default:
      return {"首可卖", "首个可卖日 (第几个交易日; >25 = 窗内都不可卖, — = 窗被库末截断)", 0, true};
    }
  });
  const kit::SheetSort so = kit::sheet_sort();
  const int key = static_cast<int>(c) * kStats * 8 + read_key(s);
  if (s.ev_gen != r.gen || s.ev_key != key || s.ev_sort != so) {
    s.ev_gen = r.gen, s.ev_key = key, s.ev_sort = so;
    s.events.clear();
    for (uint32_t i = st.lo[c + 1]; i-- > st.lo[c];)
      s.events.push_back(i);
    kit::sheet_order(s.events, so, [&](uint32_t i) {
      const risk::Row &w = st.rows[i];
      const risk::Event &x = ev.events[w.ev];
      switch (so.col) {
      case kEDate:
        return kit::SheetKey(static_cast<double>(x.d));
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
        return kit::SheetKey(static_cast<double>(w.y[s.view][s.exit][s.ref][so.col - kEHold0]));
      }
    });
  }
  const float rh = ImGui::GetTextLineHeight();
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(s.events.size()));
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
        ev_card(ev, w.ev, w, info);
      for (int h = 0; h < kH; ++h) {
        ImGui::TableSetColumnIndex(kEHold0 + h);
        num(w.y[s.view][s.exit][s.ref][h], false);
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
template <size_t N>
void bar(const char *label, const char *const (&names)[N], const char *const (&tips)[N], int &cur) {
  ImGui::TextDisabled("%s", label);
  ImGui::SameLine();
  kit::btn_bar(names, cur, std::span<const char *const>(tips));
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

void board_bar(TabRiskState &s) {
  ImGui::TextDisabled("板块");
  uint8_t &bits = s.filter.boards;
  const uint8_t all = static_cast<uint8_t>((1u << rule::kBoardCount) - 2);
  for (int b = rule::kBoardNone + 1; b < rule::kBoardCount; ++b) {
    ImGui::SameLine(0, b == rule::kBoardNone + 1 ? -1.0f : 2.0f);
    const uint8_t m = static_cast<uint8_t>(1u << b);
    ImGui::PushID(b);
    if (kit::toggle_btn(rule::kBoardDefs[b].name, bits & m))
      bits ^= m;
    if (ImGui::IsItemClicked(ImGuiMouseButton_Right))
      bits = bits == m ? all : m;
    if (ImGui::IsItemHovered())
      kit::tip("左键 = 开 / 关; 右键 = 只留它 (已只留它 = 全开)");
    ImGui::PopID();
  }
}

void period_bar(TabRiskState &s) {
  ImGui::TextDisabled("区间");
  ImGui::SameLine();
  kit::btn_bar(kPeriodNames, s.filter.period);
  ImGui::SameLine();
  ImGui::TextDisabled("切分");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(kit::em(5.0f));
  int y = s.filter.split;
  if (ImGui::InputInt("##risk_split", &y, 1, 1))
    s.filter.split = std::clamp(y, 2016, base::year_of(base::today_ymd()));
  if (ImGui::IsItemHovered())
    kit::tip("样本切分年: 事件日年 < 它 = 样本内, ≥ 它 = 样本外 (规则在样本内调, 样本外验)");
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

  bar("视角", kViewNames, kViewTips, s.view);
  ImGui::SameLine(0, 16);
  bar("卖出", kExitNames, kExitTips, s.exit);
  ImGui::SameLine(0, 16);
  bar("基准", kRefNames, kRefTips, s.ref);
  ImGui::SameLine(0, 16);
  bar("读数", kStatNames, kStatTips, s.stat);
  ImGui::SameLine(0, 16);
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered())
    kit::tip("%s", kRiskTip);
  pool_combo(s);
  ImGui::SameLine(0, 16);
  board_bar(s);
  ImGui::SameLine(0, 16);
  period_bar(s);
  ImGui::SameLine(0, 16);
  int shift = -s.filter.shift;
  bar("对齐", kShiftNames, kShiftTips, shift);
  s.filter.shift = -shift;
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
