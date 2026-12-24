// Market 行情页右图例 (NAV / VAL / FLOW / CTA 同一骨架的右表) — 见 lines/Common.hpp
#include "beta/app/hub/RiskHub.hpp"
#include "features/engine/store/file/Pools.hpp"
#include "market/app/hub/MarketHub.hpp"
#include "market/gui/tab/lines/Common.hpp"
#include "shared/gui/theme/Theme.hpp"

#include "beta/gui/widget/RiskBadge.hpp"        // 个股名前的风控标志
#include "features/engine/pool/BasketTable.hpp" // basket_table
#include "imgui.h"
#include "imgui_internal.h" // TableFindByID (右表内容宽)
#include "lib/base/text/Format.hpp"
#include "lib/base/text/Str.hpp"
#include "lib/rule/Sec.hpp"                     // board_of / kBoardDefs
#include "market/engine/quote/base/Foreign.hpp" // kForeignDefs (外盘两级标签 / 外盘自选)
#include "shared/app/PoolOrder.hpp"
#include "shared/gui/chart/HoverSync.hpp"
#include "shared/gui/chart/Palette.hpp" // tint
#include "shared/gui/table/Sheet.hpp"   // SheetCol / draw_cell
#include "shared/gui/widget/Reorder.hpp"
#include "shared/gui/widget/Widget.hpp" // 面板 / 表格样式 / toggle_button / btn_bar

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <initializer_list>
#include <map>
#include <numeric>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

namespace market::gui::detail {

namespace {

// 类别条 (页的组集 PageDef::groups, 按组序): 点 = 选中组 cat 换成它
void group_bar(const PageDef &pd, int &cat) {
  std::vector<const char *> names;
  std::vector<int> gs;
  for (int g = 0; g < kRowGroups; ++g)
    if (pd.has(g))
      names.push_back(kGroupDefs[g].name), gs.push_back(g);
  int cur = static_cast<int>(std::ranges::find(gs, cat) - gs.begin());
  assert(cur < static_cast<int>(gs.size()) && "类别条: 选中组不在页的组集里");
  if (kit::btn_bar(names.data(), static_cast<int>(names.size()), cur))
    cat = gs[static_cast<size_t>(cur)];
}

// ---- 标记列 (星 = 自选: 篮子行 + 成分行 + 外盘行, 名格右键同; 菱形 = 外盘自选: 外盘各类型标签下加入 / 移出, 外盘自选标签下另有星 = 进全局自选) ----
// 标记 (Nerd Font): 在表的字形 / 不在表的字形 (灰) / 在表的色
struct MarkDef {
  const char *on, *off;
  ImVec4 col;
};
constexpr MarkDef kStar{"\xef\x80\x85", "\xef\x80\x86", ImVec4(1.0f, 0.8f, 0.2f, 1.0f)}, kDiamond{"\xef\x88\x99", "\xef\x88\x99", ImVec4(0.35f, 0.8f, 1.0f, 1.0f)};
const kit::SheetCol kStarHead = {"##star", "星 = 自选 (名格右键同)"};
// 标记格 (先于行的 Selectable / TreeNode (跨全列) 交, 悬停归它): 点 = 列表 l 里键 k 加入 (排末尾) ↔ 移出, 即存
void mark_cell(LinesList &l, const std::string &k, const MarkDef &m) {
  const bool on = l.has(k);
  ImGui::PushStyleColor(ImGuiCol_Button, ImVec4(0, 0, 0, 0));
  ImGui::PushStyleColor(ImGuiCol_Text, on ? m.col : ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled));
  if (ImGui::SmallButton(on ? m.on : m.off))
    l.flip(k);
  ImGui::PopStyleColor(2);
}

// 外盘的两级标签名: 一级 = "外盘自选" + 类型一级 (品种表序), 二级 = 该一级下的类型二级 (品种表序)
std::vector<const char *> foreign_tops() {
  std::vector<const char *> o{"外盘自选"};
  for (const quote::ForeignDef &f : quote::kForeignDefs)
    if (std::ranges::none_of(o, [&](const char *x) { return std::string_view(x) == f.top; }))
      o.push_back(f.top);
  return o;
}
std::vector<const char *> foreign_subs(const char *top) {
  std::vector<const char *> o;
  for (const quote::ForeignDef &f : quote::kForeignDefs)
    if (std::string_view(f.top) == top && std::ranges::none_of(o, [&](const char *x) { return std::string_view(x) == f.sub; }))
      o.push_back(f.sub);
  return o;
}
// 外盘组表上的两级标签 (改了 ui.fcat / fsub; 两级各自一个 ID 域: 名可与类别条同名, 如 "行业" / "指数"); 返回: 品种 k 是否在当前标签下
std::function<bool(size_t)> foreign_bar(TabLinesState &ui) {
  static const std::vector<const char *> tops = foreign_tops();
  ImGui::PushID("##ftop");
  if (kit::btn_bar(tops.data(), static_cast<int>(tops.size()), ui.fcat))
    ui.fsub = 0;
  ImGui::PopID();
  if (ui.fcat == 0)
    return [&ui](size_t k) { return ui.foreign_watch.has(row_id({quote::kForeign, static_cast<uint32_t>(k)})); };
  const char *top = tops[static_cast<size_t>(ui.fcat)];
  const std::vector<const char *> subs = foreign_subs(top);
  ui.fsub = std::min(ui.fsub, static_cast<int>(subs.size()) - 1);
  ImGui::PushID("##fsub");
  kit::btn_bar(subs.data(), static_cast<int>(subs.size()), ui.fsub);
  ImGui::PopID();
  const std::string_view sub = subs[static_cast<size_t>(ui.fsub)];
  return [top, sub](size_t k) { const quote::ForeignDef &f = quote::kForeignDefs[k]; return std::string_view(f.top) == top && sub == f.sub; };
}

// 页 page 点行: 选中 ↔ 取消 (单选 = 换掉原选中); 多选里带行情键的行满 kQuotedPicks 不再加, 刚选中 → 其线在主图例里回默认显隐 (理想列显, 可成交列隐)
void pick(TabLinesState &ui, int page, const LinesRow &r) {
  const int m = kPageDefs[page].pick;
  std::map<std::string, quote::Ref> &s = ui.pick.rows[m];
  if (s.erase(r.id)) {
    if (m == kPickMany)
      ui.pick.save();
    return;
  }
  if (m == kPickOne)
    s.clear();
  else if (r.ref.ok() && std::ranges::count_if(s, [](const auto &x) { return x.second.ok(); }) >= static_cast<ptrdiff_t>(kQuotedPicks))
    return;
  s.emplace(r.id, r.ref);
  if (m == kPickMany) {
    reveal(ui, r.id);
    ui.pick.save();
  }
}

// 净值线的近况 (market::quote::recent_of 同一核): 日末视图自末个活跃日往前 (起点 = 首日前一日的日末), 前收 = 前一日末
Recent line_recent(const Line &c) {
  Mark m[kMarks]; // 新 → 旧
  size_t n = 0;
  for (int k = c.e.empty() ? c.f - 1 : c.l + 1; k >= c.f && n < std::size(m); --k)
    m[n++] = {c.end(k), k > c.f ? c.end(k - 1) : kNaN};
  return market::quote::recent_of({m, n});
}

// 右表表头排序 (各页同一份; 三态: 升 → 降 → 原序): order (表行) 按排序 s 重排; 表列 0 = 星 / [2 = 权重钮] 不排序, 1 = 名 → 键 name(t),
//   c0 起 = 格列 k (k = s.col − c0): 迷你图段 → 走势末值 / 量比, 其余 → 格的排序键
template <class Name, class Spark>
void sort_rows(std::vector<size_t> &order, const kit::SheetSort &s, int c0, const LinesSheet &ps, const Name &name, const Spark &spark) {
  assert(s.col < 0 || s.col == 1 || s.col >= c0);
  sheet_order(order, s, [&](size_t t) {
    const int k = s.col - c0;
    return s.col == 1 ? name(t) : k < ps.seg_n.front() ? kit::SheetKey(spark(t))
                                                       : cell_key(ps.row(t)[k]);
  });
}
// ---- 权重钮 (VAL / MARGIN 右表名列后一列; PageDef::weigh): 篮子行 = 小钮 等 / 加 = 本行估值 / 两融此刻按的权重 (默认 = 篮子自己的; 切过的按下色),
//      点 = 切换 (ui.flip, 各页同一份, 自选行即原行): 各口分位 / 占比 / 主图 Band 随之, 线 / 只数 / 市值 / 余额不变; 其余行空.
//      等 = 成分个股的算术平均, 加 = 整体法 Σ分子 / Σ总市值; 篮子自己的权重 = 名后缀 (按持仓权, 随价漂移) ----
const kit::SheetCol kWeighHead = {"权", "权 = 本行估值 / 两融按的权重\n"
                                        "• 等 = 等权, 加 = 总市值加权\n"
                                        "• 按下色 = 已切换, 清空回默认"};
features::pool::Weight other_weight(features::pool::Weight w) { return w == features::pool::kWeightEq ? features::pool::kWeightCap : features::pool::kWeightEq; }
// 钮先于行的 Selectable / TreeNode (跨全列) 交, 悬停归它 (同星格)
void weigh_cell(TabLinesState &ui, const LinesRow &h) {
  if (!h.ref.is(quote::kBasket))
    return;
  const features::pool::Weight own = features::pool::basket_table().weight(h.ref.key);
  const bool flip = ui.flip.contains(h.id);
  const std::string label = std::string(features::pool::weight_suffix(flip ? other_weight(own) : own)).substr(1) + "##weigh";
  if (kit::toggle_btn(label.c_str(), flip)) {
    if (!ui.flip.erase(h.id))
      ui.flip.insert(h.id);
  }
  if (ImGui::IsItemHovered())
    kit::tip("篮子 %s, 现按 %s", features::pool::weight_suffix(own), features::pool::weight_suffix(flip ? other_weight(own) : own));
}

// ---- 个股行名格的三个记号 (字色已是线色, 记号不动字): 左缘竖条 = 持仓 (同账户行的成分; 浓淡 = 仓位 / 最重一只的仓位),
//      名前 R = 融资标的 (AccountView::fin; 字与色同 Live Board 的 R; 两融条款没拉过 / 无账户全史即不标),
//      R 之后 = 风控标志 (beta/gui/widget/RiskBadge.hpp; 同 Board / ASSET; 成分行按所在篮子的池标定, 其余按全市场).
//      个股名前恒留一个箭头位 (= 非框 TreeNode 名前的箭头位: 成分行本有, 其余个股行缩进让出) + 一枚风控标志位; R 右对齐在箭头位里 ----
constexpr ImVec4 kHoldBar = kit::theme::kGrab;
constexpr const char *kFinMark = "R";
// 非框 TreeNode 名前的箭头位宽 (imgui TreeNodeBehavior 的 text_offset_x)
float arrow_w() { return ImGui::GetFontSize() + 2.f * ImGui::GetStyle().FramePadding.x; }
struct StockMarks {
  double weight = kNaN; // 仓位; NaN = 未持有
  bool fin = false;
};
StockMarks stock_marks(const LinesCtx &c, const LinesRow &r) {
  StockMarks m;
  if (!r.ref.is(quote::kStock))
    return m;
  if (const quote::Holdings *hs = c.account ? c.account->hold.get() : nullptr)
    if (const auto it = std::ranges::find(hs->list, r.ref.key, &quote::Holding::id); it != hs->list.end())
      m.weight = hs->weight(*it);
  m.fin = c.account && c.account->fin && std::ranges::binary_search(*c.account->fin, r.ref.key);
  return m;
}
// 竖条画在名格的左内边距里 (p0 = 名格内容起点, 缩进前); R 右对齐到名的起点 name_x 之前
void draw_marks(const LinesCtx &c, const StockMarks &m, ImVec2 p0, float name_x) {
  ImDrawList *dl = ImGui::GetWindowDrawList();
  if (!std::isnan(m.weight)) {
    const quote::Holdings &hs = *c.account->hold;
    const double top = hs.weight(hs.list.front()); // 市值降序
    assert(top > 0 && "持仓: 最重一只市值 > 0");
    const float x = p0.x - ImGui::GetStyle().CellPadding.x;
    dl->AddRectFilled(ImVec2(x, p0.y), ImVec2(x + 2.f, p0.y + ImGui::GetTextLineHeight()),
                      ImGui::GetColorU32(kit::theme::fade(kHoldBar, 0.35f + 0.65f * static_cast<float>(m.weight / top))));
  }
  if (m.fin)
    dl->AddText(ImVec2(name_x - ImGui::CalcTextSize(kFinMark).x - ImGui::GetStyle().FramePadding.x, p0.y), ImGui::GetColorU32(kit::kStratCol), kFinMark);
}

// 名格悬停 (星列之后; 行 Selectable 跨全列, 只认本格) → 行的悬停 (个股行另附记号)
void name_tip(const LinesRow &r, const StockMarks &m) {
  if (!ImGui::IsItemHovered() || ImGui::TableGetHoveredColumn() != 1)
    return;
  if (std::isnan(m.weight) && !m.fin)
    return row_tip(r);
  kit::tip("%s%s%s", r.hover.c_str(), std::isnan(m.weight) ? "" : base::strf("\n• 持仓 %.2f%%", 100.0 * m.weight).c_str(), m.fin ? "\n• 融资标的" : "");
}

// ---- 右表 (各页同一骨架 table): 列 = 星 + 名 + [权重钮] + 各段 (段表 kSegOps; 首段 = 走势) 的列 (SheetCol), 格 = 文本 + 排序键 + 底色名次 (SheetCell);
//      列与格缓存 (sheet_of: 来源变才整组重填, 名次 / 列宽同时定) → 列出 (listing: 篮子组按过滤条, 选中 / 展开行恒列) → 表头排序 (组内) → 画 ----
// 涨跌 / 流入: 百分比两位, 按正负着色
kit::SheetCell signed_cell(double y) { return kit::sheet_cell(y, kit::tint(y, 0.0), "%+.2f%%", 100.0 * y); }
// 数值列的格 (NAV 数值列 / VAL 估值分位 / MARGIN 占比): 按 fmt 显示 x, 排序键 = x (名次建表时按它排)
kit::SheetCell value_cell(double x, const char *fmt) { return kit::sheet_cell(x, ImGui::GetStyleColorVec4(ImGuiCol_Text), fmt, x); }

// ---- 当日四列 (TodayCol; NAV / FLOW 右表全四列, VAL 只数 / 总市值; 不随区间): 只数 / 总市值 / 换手不着色, 流入按正负着色; 换手 / 流入格悬停看分子分母金额.
//      只数 = 成员表的成分计数 (历史末日收盘定 = 当日 bind 给新浪行情的那份; 同切片 .等 / .加 同一份); 个股行 = 板块 (代码前缀) + 申万一级首字 (同 ASSET 板块 / 行业列).
//      个股行只数格如 SH.主.电 = 沪主板 电子. 总市值 = Σ 成分 末日收盘 × 总股本, 加权篮子当日接上再 × 今收 / 前收, 等权篮子停在末日; 成分行 = 基本面末日总市值 (当日接上同样 × 今收 / 前收).
//      换手 = Σ 成分当日成交额 / 总市值 (总股本口径, 非流通); 流入 = 净流入 (同 FLOW 页) / 成交额, 分钟涨跌法 (首分钟对昨收; 新浪行情日分钟根, 含开收盘集合竞价; 成分之和不加权).
//      无新浪行情日 / 当日无成交 → -. 账户行: 只数 = 持仓只数 (券商实时, 未连 = 回放末日收后; 含库轴外的 ETF / LOF), 总市值 = 此刻净资产
//      (券商 / 回放末日净资产 + Σ 持仓 股 × (新浪当日收 − 计价)), 换手 = 今日券商成交额 (买 + 卖) / 净资产, 流入 = (买 − 卖) / 成交额; 未连券商 → - ----
const kit::SheetCol kTodayCols[kTodays] = {
    {"只数", "只数 = 成分只数\n"
             "• 个股行 = 交易所.板块.行业首字\n"
             "• 账户行 = 持仓只数"},
    {"总市值", "总市值 = 成分总市值之和\n"
               "• 账户行 = 此刻净资产"},
    {"换手", "换手 = 当日成交额 / 总市值\n"
             "• 账户行 = 今日成交额 / 净资产"},
    {"流入", "流入 = 当日净流入 / 成交额\n"
             "• 账户行 = (买入 − 卖出) / 成交额"},
};
// 表行的源: 行号 / 行 + 基本面档案 (个股才有, 无 → nullptr) + 行情源 (本帧的, LinesCtx::src; 无行情键 = 空)
// + 当日 (源的当日有成交才有, 否则 nullptr)
struct RowSrc {
  size_t at = 0;
  const LinesRow *row = nullptr;
  const data::asset::StockInfo *info = nullptr;
  const Source *src = nullptr;
  const quote::Day *day = nullptr;
};
RowSrc src_of(const LinesCtx &c, int i) {
  const size_t at = static_cast<size_t>(i);
  RowSrc x{at, &c.d.row(i), nullptr, &c.src[at], c.src[at].today.get()};
  if (const quote::Ref q = x.row->ref; q.is(quote::kStock) && q.key < c.infos.size() && c.infos[q.key].known)
    x.info = &c.infos[q.key];
  return x;
}
// 当日四列 (各种行同一式): 只数 / 总市值 [亿元] / 成交额 / 净流入 [元] (不可知 = NaN) → 换手 = 成交额 / 总市值, 流入 = 净流入 / 成交额 (无成交 = NaN)
SheetToday sheet_today(double members, double cap, double amount, double net) {
  SheetToday o;
  o.v[kTodayMembers] = members;
  o.v[kTodayCap] = cap > 0 ? cap : kNaN;
  o.amount = amount / 1e8;
  o.v[kTodayTurn] = o.amount / o.v[kTodayCap];
  o.v[kTodayFlow] = amount > 0 ? net / amount : kNaN;
  return o;
}
// 源的当日成交额 (有成交才有) / 净流入 (本只 / 成分之和, 分钟涨跌法)
double day_amount(const RowSrc &x) { return x.day && x.day->candle.amount > 0 ? x.day->candle.amount : kNaN; }
double day_net(const RowSrc &x) { return x.day ? x.day->candle.flow.net : kNaN; }
// 篮子行: 只数 / 总市值 = Census::members / cap (加权线的总市值当日接上 × 当日涨跌 = 成员总市值的当日变化; 等权线停在末日收盘); 成交额 / 流入 = 当日 Day (不看接续)
SheetToday basket_today(const quote::Census &t, const RowSrc &x) {
  if (!x.src->history || t.members.empty())
    return {};
  const size_t l = x.row->ref.key;
  assert(l < t.members.size());
  double w = t.cap[l];
  if (features::pool::basket_table().weight(l) == features::pool::kWeightCap && x.src->joined())
    w *= x.day->candle.close / x.day->candle.ref;
  return sheet_today(t.members[l], w, day_amount(x), day_net(x));
}
// 个股行: 总市值 = 档案末日收盘总市值 (当日接上档案末日再 × 当日涨跌); 成交额 / 流入 = 当日 Day; 无只数 (只数格画板块, 见 board_cell)
SheetToday stock_today(const RowSrc &x) {
  double cap = x.info ? x.info->mcap : kNaN;
  if (x.info && x.day && x.day->prev == x.info->update_date && x.day->candle.ref > 0)
    cap *= x.day->candle.close / x.day->candle.ref;
  return sheet_today(kNaN, cap, day_amount(x), day_net(x));
}
// 账户行: 当日未接用持仓计价日净资产, 未连券商无成交额.
SheetToday today_of(const LinesCtx &c, const RowSrc &x) {
  const quote::Ref q = x.row->ref;
  if (q.is(quote::kBasket)) {
    const auto *bt = c.d.census();
    return bt ? basket_today(*bt, x) : SheetToday{};
  }
  if (q.is(quote::kStock))
    return stock_today(x);
  if (q.is(quote::kAccount) && c.account && c.account->hold) {
    const auto &h = *c.account->hold;
    const double net = x.src->joined() ? c.mk.now().live.net : h.net;
    return sheet_today(static_cast<double>(h.list.size()), net / 1e8, h.broker ? h.amount : kNaN, 2.0 * h.buy - h.amount);
  }
  return {};
}
// 表行的近况 (market::quote::recent_of 同一核): 有行情键 = 行情源 (篮子 / 个股同 ASSET 一查法); 无 = 可成交线日末
Recent recent_row(const RowSrc &x) { return x.row->ref.ok() ? market::quote::recent_of(*x.src) : line_recent(*x.row->line[kTrade]); }
// 四列 → out[0, kTodays)
void today_cells(const SheetToday &t, kit::SheetCell *out) {
  const ImVec4 &text = ImGui::GetStyleColorVec4(ImGuiCol_Text);
  const double *v = t.v;
  out[kTodayMembers] = kit::sheet_cell(v[kTodayMembers], text, "%.0f", v[kTodayMembers]);
  out[kTodayCap] = kit::sheet_cell(v[kTodayCap], text, "%s", yi_text(v[kTodayCap]).c_str());
  out[kTodayTurn] = kit::sheet_cell(v[kTodayTurn], text, "%.2f%%", 100.0 * v[kTodayTurn]);
  out[kTodayFlow] = signed_cell(v[kTodayFlow]);
}
// 个股行的只数格 = 交易所.板块.行业首字 (同 ASSET 的 板块 + 行业 列; 无档案 → 到板块止); 排序键 = 板块
kit::SheetCell board_cell(const RowSrc &x) {
  const rule::Board b = rule::board_of(x.row->en);
  std::string s = rule::kBoardDefs[b].abbr;
  if (x.info && !x.info->ind_name.empty())
    s += "." + x.info->ind_name.substr(0, base::str::fwd(x.info->ind_name, 0, 1));
  return {kit::num_cell(ImGui::GetStyleColorVec4(ImGuiCol_Text), "%s", s.c_str()), static_cast<double>(b)};
}
// 悬停四列第 k 列 (k 不在 [0, kTodays) = 别的列) → 换手 / 流入的分子分母
void today_tip(const SheetToday &t, int k) {
  if (k == kTodayTurn && std::isfinite(t.v[kTodayTurn]))
    kit::tip("换手 %.2f%% = 成交额 %s / 总市值 %s", 100.0 * t.v[kTodayTurn], yi_text(t.amount).c_str(), yi_text(t.v[kTodayCap]).c_str());
  else if (k == kTodayFlow && std::isfinite(t.v[kTodayFlow]))
    kit::tip("流入 %+.2f%% = 净流入 %s / 成交额 %s", 100.0 * t.v[kTodayFlow], yi_text(t.v[kTodayFlow] * t.amount, true).c_str(), yi_text(t.amount).c_str());
}
// 篮子行的当日过 f (见 BasketFilter)
bool passes(const BasketFilter &f, const SheetToday &t) {
  const auto in = [](double x, double lo, double hi) { return (lo <= 0 && hi <= 0) || (std::isfinite(x) && x >= lo && (hi <= 0 || x <= hi)); };
  return in(t.v[kTodayMembers], f.n_lo, f.n_hi) && in(t.v[kTodayCap], f.cap_lo, f.cap_hi) &&
         (f.flow <= 0 || (std::isfinite(t.v[kTodayFlow]) && 100.0 * std::abs(t.v[kTodayFlow]) >= f.flow));
}
// 过滤条一项的界 [lo, hi] (0 = 该端不限)
template <class T>
struct Bound {
  T lo, hi;
};
// 界的摘要: 不限 / ≥lo / ≤hi / lo~hi (值按 fmt)
template <class T, class Fmt>
std::string bound_text(T lo, T hi, const Fmt &fmt) {
  if (lo > 0 && hi > 0)
    return fmt(lo) + "~" + fmt(hi);
  if (lo > 0)
    return "≥" + fmt(lo);
  if (hi > 0)
    return "≤" + fmt(hi);
  return "不限";
}
// 过滤条一项: 按钮 = 名 + 摘要 (设了 → 按下色), 点 = 弹出 预设 (点即设) + 精确输入 (in_fmt; 0 = 不限); hi = nullptr → 只有下限
template <class T, class Fmt>
void bound_chip(const char *id, const char *name, T &lo, T *hi, std::initializer_list<Bound<T>> presets, const char *in_fmt, const Fmt &fmt) {
  const T h = hi ? *hi : T{};
  if (kit::toggle_btn((std::string(name) + " " + bound_text(lo, h, fmt) + "###" + id).c_str(), lo > 0 || h > 0))
    ImGui::OpenPopup(id);
  if (!ImGui::BeginPopup(id))
    return;
  for (const Bound<T> &p : presets)
    if (ImGui::Selectable(bound_text(p.lo, p.hi, fmt).c_str(), p.lo == lo && p.hi == h)) {
      lo = p.lo;
      if (hi)
        *hi = p.hi;
    }
  ImGui::Separator();
  constexpr ImGuiDataType kType = std::is_integral_v<T> ? ImGuiDataType_S32 : ImGuiDataType_Float;
  const float w = ImGui::CalcTextSize("0000000").x + 2.0f * ImGui::GetStyle().FramePadding.x;
  ImGui::TextDisabled("≥");
  ImGui::SameLine(0, 2);
  ImGui::SetNextItemWidth(w);
  ImGui::InputScalar("##lo", kType, &lo, nullptr, nullptr, in_fmt);
  lo = std::max(lo, T{});
  if (hi) {
    ImGui::SameLine();
    ImGui::TextDisabled("≤");
    ImGui::SameLine(0, 2);
    ImGui::SetNextItemWidth(w);
    ImGui::InputScalar("##hi", kType, hi, nullptr, nullptr, in_fmt);
    *hi = std::max(*hi, T{});
  }
  ImGui::SameLine();
  ImGui::TextDisabled("(0 = 不限)");
  ImGui::EndPopup();
}
// 篮子组右表的过滤条 (指数 / 行业 / 概念各一份, 各页同一份): [只数 …] [市值 [亿元] …] [|流入| [%] …] 列出 / 总数; 改动下帧生效;
//   设了的条件缺值 (行情未到 / 无新浪行情日) 即不列, 选中 / 展开的行恒列
void filter_bar(BasketFilter &f, size_t listed, size_t total) {
  const auto pct = [](float v) {
    char s[16];
    std::snprintf(s, sizeof(s), "%g%%", v);
    return std::string(s);
  };
  bound_chip<int>("pf_f_n", "只数", f.n_lo, &f.n_hi, {{0, 0}, {0, 50}, {0, 200}, {0, 500}, {50, 0}, {200, 0}}, "%d",
                  [](int v) { return std::to_string(v); });
  ImGui::SameLine(0, 2);
  bound_chip<float>("pf_f_cap", "市值", f.cap_lo, &f.cap_hi, {{0, 0}, {500, 0}, {2000, 0}, {10000, 0}, {0, 2000}, {0, 10000}}, "%.0f",
                    [](float v) { return yi_text(v); });
  ImGui::SameLine(0, 2);
  bound_chip<float>("pf_f_flow", "|流入|", f.flow, nullptr, {{0, 0}, {1, 0}, {2, 0}, {5, 0}, {10, 0}}, "%.1f", pct);
  ImGui::SameLine();
  ImGui::TextDisabled("%zu/%zu", listed, total);
  if (ImGui::IsItemHovered())
    kit::tip("列出 / 总数");
}
// ---- 段 (SegKind; 走势段恒首 + 页表 PageDef::segs 拼): 段表 kSegOps 一段一行 = 列 / 格 / 悬停三件 + 随不随视图重填 (同 kOverlayDefs 的形);
//      列与区间无关的格只在建表时填, 读视图的格 (part) 随视图重填 ----
// 一段 (arg = SegDef::arg; 各段同读本帧的上下文 c): 列 → 追加进格的列 | 表行 t (源 x) 的段内格 out[0, 段列数) | 悬停表行 t 的段内列 k (nullptr = 无)
struct SegOps {
  void (*cols)(int arg, const LinesCtx &c, LinesSheet &p);
  void (*cell)(int arg, const LinesCtx &c, const RowSrc &x, size_t t, LinesSheet &p, kit::SheetCell *out);
  void (*tip)(const LinesSheet &p, size_t t, int k);
  bool part; // 格读区间视图 (LinesView) = 其列随视图 gen 重填 (SheetGrid::part)
};
// 自选组表上一行: 项数 + 找不到行的自选 id (lost: 概念换快照没了 / 不在资产轴; 点 = 一并移出); 自选全局一份 (disk::WatchFile), 各页共用
void watch_bar(TabLinesState &ui, size_t n, const std::vector<std::string> &lost) {
  ImGui::TextDisabled("%zu 项", n);
  if (ImGui::IsItemHovered())
    kit::tip("数值列底色 = 自选之间名次");
  if (lost.empty())
    return;
  ImGui::SameLine();
  std::string keys;
  for (const std::string &w : lost)
    keys += "\n• " + w;
  if (ImGui::SmallButton(("移出失效 " + std::to_string(lost.size())).c_str())) {
    std::erase_if(ui.watch.v, [&](const std::string &w) { return std::ranges::find(lost, w) != lost.end(); });
    ui.watch.save();
  }
  if (ImGui::IsItemHovered())
    kit::tip("找不到的自选:%s", keys.c_str());
}
// 组 g 右表列出的行: 有过滤条的组 (kGroupDefs::filter) = 过过滤条的 ∪ 选中的 (on) ∪ 展开的 (表上画过滤条), 其余组全列 (自选组表上画项数)
template <class On>
std::vector<size_t> listing(TabLinesState &ui, const LinesSheet &ps, const LinesDerived &d, int g, const On &on) {
  const bool filter = kGroupDefs[g].filter;
  std::vector<size_t> o;
  const size_t n = ps.R;
  std::function<bool(size_t)> tab; // 外盘组: 当前两级标签下的品种
  if (g == kGroupForeign)
    tab = foreign_bar(ui);
  for (size_t r = 0; r < n; ++r) {
    const LinesRow &w = d.row(ps.at[r]);
    if (tab && w.ref.is(quote::kForeign) && !tab(w.ref.key))
      continue;
    if (!filter || on(r) || w.id == ui.pick.open || passes(ui.filter[g], ps.today[r]))
      o.push_back(r);
  }
  if (filter)
    filter_bar(ui.filter[g], o.size(), n);
  else if (g == kGroupWatch)
    watch_bar(ui, n, d.watch_lost);
  return o;
}
// 走势段 [OverlayKind] (表头 "走势" + 说明; 线 = 本页叠加图的, 见 PageDef::spark): 日轴 = 该图的档 (各页同一份), 横轴随日内横轴 (A股 / 美股 / 24h);
//   历史日 = 价格库日脊末段的分钟根 (选中的行 = 分钟全史), 当日 = 新浪快照合成; 按本行最大幅度缩放, 日界淡竖线; 排序按线末值.
//   涨跌幅: 收对首日前收 (各日前复权到末日), 缺口按估值连上; 累计净流入: 自首日首根起逐分钟累计 (同 FLOW 图口径), 止于首个缺口
const kit::SheetCol kSparkCols[kOverlays] = {
    {"走势", "走势 = 日内栏那条线的迷你图\n"
             "• 各日高于开盘红 / 低于绿"},
    {"走势", "走势 = FLOW 图那条线的迷你图\n"
             "• 各日净流入红 / 净流出绿"},
};
// 迷你图段: 走势 + NAV 量能, 格只占位
void spark_cols(int, const LinesCtx &c, LinesSheet &p) {
  p.col(kSparkCols[c.ax.kind]);
  if (c.pd.nav())
    p.col({"量能", "量能 = 日内逐分钟累计成交额 (含开收盘竞价)\n"
                   "• 黄线 = 当日, 青蓝带由前 20 日均 (透明) 渐浓至前 5 日均\n"
                   "• 按当日末点 / 5 日同期均值排序"});
}
void spark_cell(int, const LinesCtx &, const RowSrc &, size_t, LinesSheet &, kit::SheetCell *) {}
// 段: 当日四列的前 n 列 (NAV / FLOW = 四列, VAL = 只数 / 总市值; 不排名次)
void today_cols(int n, const LinesCtx &, LinesSheet &p) {
  for (int k = 0; k < n; ++k)
    p.col(kTodayCols[k]);
}
void today_cell(int n, const LinesCtx &, const RowSrc &x, size_t t, LinesSheet &p, kit::SheetCell *out) {
  kit::SheetCell c[kTodays];
  today_cells(p.today[t], c);
  if (x.row->ref.is(quote::kStock))
    c[kTodayMembers] = board_cell(x);
  std::copy_n(c, n, out);
}
void today_hover(const LinesSheet &p, size_t t, int k) { today_tip(p.today[t], k); }

// 近况段 (不随区间; Recent): 篮子 = Market 篮子历史 (当日接上 = 新浪快照合成, 否则 all.bar 末日); 成分行 = 个股同一查法 (价格库日脊末段 + 新浪当日);
//   因子 / 策略 = 净值末点 (Δ5日线 = 末 5 点)
enum RecentCol : int { kRecentChg,
                       kRecentMa5 };
constexpr int kRecents = 2;
const kit::SheetCol kRecentCols[kRecents] = {
    {"涨幅", ""},
    {"Δ5日线", "Δ5日线 = 收 / MA5 − 1 (MA5 含当日)"},
};
// 右段 [NavNum]: 年化 / 夏普随区间 (区间起点归一, 按区间复利; 夏普 = 日收益 mean / sd × √每年交易日), 年换手不随;
//   净 (可成交) = 篮子标签指数 (封板不建仓 / 平仓顺延) / 因子策略有冲击, 毛 (理想) = 篮子价格指数 / 因子策略无冲击; 成分行 = 后复权收盘 (两列同值), 名次在成分之间, 年换手 -.
//   年换手 = 自首次建仓起的日均增仓量 × 每年交易日: 篮子 = 成分增仓 Σ (w − 漂移后上一成分日 w)⁺ (再平衡 + 成分进出), 因子 = 缓冲多头增仓量,
//   策略 = 各因子按当日份额加权 (不计因子间对冲)
// 数值列表 [NavNum]: 列 / 格式 / 名次方向 (年化 / 夏普高好, 年换手低好)
struct NumDef {
  kit::SheetCol col;
  const char *fmt;
  int good;
};
const NumDef kNavNumDefs[kNavNums] = {
    {{"净", "净 = 净线 (可成交, 扣成本) 的区间年化\n"
            "• 底色 = 组内名次 (高绿 → 低红)"},
     "%+.1f%%",
     1},
    {{"毛", "毛 = 毛线 (理想) 的区间年化\n"
            "• 底色 = 组内名次 (高绿 → 低红)"},
     "%+.1f%%",
     1},
    {{"夏普", "夏普 = 净线的区间夏普\n"
              "• 底色 = 组内名次 (高绿 → 低红)"},
     "%+.2f",
     1},
    {{"年换手", "年换手 = 单边年换手 (倍/年)\n"
                "• 底色 = 组内名次 (低绿 → 高红)"},
     "%.1f倍",
     -1},
};
void recent_cells(const Recent &x, kit::SheetCell *out) { out[kRecentChg] = signed_cell(x.chg), out[kRecentMa5] = signed_cell(x.ma5); }
// 段: 近况 (recent_row; 不排名次)
void recent_cols(int, const LinesCtx &, LinesSheet &p) {
  for (const kit::SheetCol &c : kRecentCols)
    p.col(c);
}
void recent_cell(int, const LinesCtx &, const RowSrc &x, size_t, LinesSheet &, kit::SheetCell *out) { recent_cells(recent_row(x), out); }
// 段: NAV 数值列 (nav_num) 里位集 mask 的列; 名次 = NumDef::good (好绿 → 差红)
void num_cols(int mask, const LinesCtx &, LinesSheet &p) {
  for (int k = 0; k < kNavNums; ++k)
    if (mask >> k & 1)
      p.col(kNavNumDefs[k].col, kNavNumDefs[k].good);
}
void num_cell(int mask, const LinesCtx &c, const RowSrc &x, size_t, LinesSheet &, kit::SheetCell *out) {
  for (int k = 0; k < kNavNums; ++k)
    if (mask >> k & 1)
      *out++ = value_cell(nav_num(*x.row, c.v.slice[x.at], k), kNavNumDefs[k].fmt);
}
// 各口估值分位段 [PoolVal]: 区间末各口的分位, 底色 = 同组同口内的截面名次 (低绿 → 高红; 成分行 = 成分之间).
//   估值口 = 区间末日收益率在过去 N 年 (类别条旁滑条) 窗内的加权分位, 收益率越低越贵 (≤ 0 排最贵端); 分子 / 权重 / 无前视同 VAL 页 (见 kPageDefs);
//   两融口 = 余额占比 (同 MARGIN 占比列) 的同窗分位, 非两融标的 -. 成分行 = 该股本只同式的分位; 史不满 1 年 → -
const std::array<kit::SheetCol, kPoolVals> kValCols = [] {
  std::array<kit::SheetCol, kPoolVals> o;
  for (int b = 0; b < kPoolVals; ++b) {
    char s[256];
    if (margin_val(b))
      std::snprintf(s, sizeof(s), "%s分位 = %s余额占比的 N 年分位", kVal[b].name, kVal[b].name);
    else
      std::snprintf(s, sizeof(s), "%s = %s 倒数的 N 年估值分位\n• 高 = 贵", kVal[b].name, kVal[b].inv);
    o[static_cast<size_t>(b)] = {margin_val(b) ? std::string(kVal[b].name) + "分位" : std::string(kVal[b].name), s};
  }
  return o;
}();
// 段: 口集 kValSets[s] 各口估值分位 (LinesView::pct); 名次 = 低好 (便宜 / 占比低)
void val_cols(int s, const LinesCtx &, LinesSheet &p) {
  for (int b = kValSets[s].lo; b < kValSets[s].hi; ++b)
    p.col(kValCols[static_cast<size_t>(b)], -1);
}
void val_cell(int s, const LinesCtx &c, const RowSrc &x, size_t, LinesSheet &, kit::SheetCell *out) {
  for (int b = kValSets[s].lo; b < kValSets[s].hi; ++b)
    *out++ = value_cell(c.v.pct[x.at][b], "%.0f%%");
}
// MARGIN 区间末数段 [MarginNum]: 总市值 | 融资 / 融券余额 (不着色) | 融资 / 融券占比 (底色 = 组内名次, 低绿 → 高红).
//   取区间内 (含起点前收日) 末个有市值的日; 市值 = Σ 成分 收盘 × 当日适用总股本, 余额 = Σ 成分余额 (T 日盘后两融明细, 非两融标的计 0; 全无 → -),
//   两者是成分之和, 不看权重; 占比按篮子权重平均 (同 VAL: .加 = 余额列 / 市值列, .等 = 成分个股占比的算术平均). 成分行 = 本只
const std::array<kit::SheetCol, kMarginNums> kMarginCols = [] {
  std::array<kit::SheetCol, kMarginNums> o;
  o[kMarCap] = {"市值", "市值 = 区间末成分总市值"};
  for (int j = 0; j < kMarginVals; ++j) {
    const char *n = kVal[kValRz + j].name;
    char s[256];
    std::snprintf(s, sizeof(s), "%s = 区间末%s余额", n, n);
    o[static_cast<size_t>(kMarBal + j)] = {n, s};
    std::snprintf(s, sizeof(s), "%s占比 = 区间末%s余额 / 总市值", n, n);
    o[static_cast<size_t>(kMarPct + j)] = {std::string(n) + "占比", s};
  }
  return o;
}();
// 段: MARGIN 区间末数 (LinesView::margin); 名次只占比列 (低好)
void margin_cols(int, const LinesCtx &, LinesSheet &p) {
  for (int k = 0; k < kMarginNums; ++k)
    p.col(kMarginCols[static_cast<size_t>(k)], k >= kMarPct ? -1 : 0);
}
void margin_cell(int, const LinesCtx &c, const RowSrc &x, size_t, LinesSheet &, kit::SheetCell *out) {
  const std::array<double, kMarginNums> &m = c.v.margin[x.at];
  const ImVec4 &text = ImGui::GetStyleColorVec4(ImGuiCol_Text);
  for (int k = 0; k < kMarPct; ++k)
    out[k] = kit::sheet_cell(m[static_cast<size_t>(k)], text, "%s", yi_text(m[static_cast<size_t>(k)]).c_str());
  for (int j = 0; j < kMarginVals; ++j) {
    char f[16];
    std::snprintf(f, sizeof(f), "%%.%df%%%%", kVal[kValRz + j].prec);
    out[kMarPct + j] = value_cell(100.0 * m[static_cast<size_t>(kMarPct + j)], f);
  }
}
// 资金流段: 日轴各日 (MM-DD) 净流入占当日成交额 | 档内合计净流入 (亿) | 合计占比; 按正负着色, 悬停格看净流入 / 成交额.
//   净流入同 FLOW 页 (见 kPageDefs); 个股 / 篮子同读日根摘要, 该日无分钟根 → -. 合计占比 = Σ 净流入 / Σ 成交额 (≠ 左图占比的分母)
// 列: 一日 (表头 = 该日 MM-DD, 拼在说明前) / 合计两列
const std::string kFlowDayTip = " = 该日净流入 / 成交额";
const kit::SheetCol kFlowSumCols[2] = {
    {"净流入", "净流入 = 档内各日净流入之和"},
    {"占比", "占比 = 档内 Σ 净流入 / Σ 成交额"},
};
// 一段的净流入占成交额 (无根 → NaN)
double flow_pct(const Flow &x) { return x.amount > 0 ? x.net / x.amount : kNaN; }
// 段: 日轴各日净流入占比 + 档内合计两列 (日轴 / 开收盘 = 走势段的口径 c.ax; 不排名次); 各行流水记进 p.flow[行] (末项 = 合计; 悬停看金额)
void flow_cols(int, const LinesCtx &c, LinesSheet &p) {
  assert(c.ax.kind == kOverlayFlow && "资金流段的日轴 = 资金流叠加图的");
  for (const base::Ymd day : c.ax.days)
    p.col({md(day), md(day) + kFlowDayTip});
  for (const kit::SheetCol &s : kFlowSumCols)
    p.col(s);
}
// 有历史 → 无根的日即无成交 (合计照算); 只当日 → 各日都有根才算合计; 无行情键的行 (自选里的账户行) 全空
void flow_cell(int, const LinesCtx &c, const RowSrc &x, size_t t, LinesSheet &p, kit::SheetCell *out) {
  const size_t nd = c.ax.days.size();
  auto &fl = p.flow[t];
  fl.assign(nd, {});
  bool whole = false;
  if (x.row->ref.ok()) {
    x.src->each_day(c.ax.days, [&](size_t k, size_t i) { fl[k] = x.src->candle(i).flow.of(c.ax.ends); });
    whole = x.src->history || std::ranges::all_of(fl, [](const Flow &y) { return y.amount > 0; });
  }
  Flow sum;
  if (whole)
    for (const Flow &y : fl)
      sum.net += y.net, sum.amount += y.amount;
  fl.push_back(sum);
  for (size_t k = 0; k < nd; ++k)
    out[k] = signed_cell(flow_pct(fl[k]));
  const double net = sum.amount > 0 ? sum.net / 1e8 : kNaN;
  out[nd] = kit::sheet_cell(net, kit::tint(net, 0.0), "%s", yi_text(net, true).c_str());
  out[nd + 1] = signed_cell(flow_pct(sum));
}
void flow_hover(const LinesSheet &p, size_t t, int k) {
  const std::vector<Flow> &fl = p.flow[t];
  const Flow &x = fl[std::min(static_cast<size_t>(k), fl.size() - 1)]; // 合计两列同一段
  if (x.amount > 0)
    kit::tip("净流入 %s / 成交额 %s = %+.2f%%", base::money(x.net, true).c_str(), base::money(x.amount).c_str(), 100.0 * x.net / x.amount);
}

// 段表 [SegKind]
constexpr SegOps kSegOps[kSegKinds] = {
    {spark_cols, spark_cell, nullptr, false},
    {recent_cols, recent_cell, nullptr, false},
    {today_cols, today_cell, today_hover, false},
    {num_cols, num_cell, nullptr, true},
    {val_cols, val_cell, nullptr, true},
    {margin_cols, margin_cell, nullptr, true},
    {flow_cols, flow_cell, flow_hover, false},
};
// 页 page 的各段依次 f(段, 段号): 走势段恒首, 再页表的段
template <class F>
void for_segs(int page, F &&f) {
  f(SegDef{kSegSpark}, 0);
  int j = 1;
  for (const SegDef &s : kPageDefs[page].segs)
    if (s.kind != kSegNone)
      f(s, j++);
}

// 表行 t (源 x) 的各段依次填格; part = 只填读视图的段
void fill_row(const LinesCtx &c, const RowSrc &x, size_t t, bool part, LinesSheet &ps) {
  kit::SheetCell *out = ps.row(t);
  for_segs(c.page, [&](const SegDef &s, int j) {
    if (!part || kSegOps[s.kind].part)
      kSegOps[s.kind].cell(s.arg, c, x, t, ps, out);
    out += ps.seg_n[static_cast<size_t>(j)];
  });
}
// 组 g 的列与格 (ui.sheet[page]; 两级同 ASSET 资产表, SheetStage): 键 (区间无关的来源 + 走势 / 资金流段的日轴 / 开收盘) 变 → 整表重填: 列 = 各段依次;
// 表行 = 组内行 + 展开行在本组时其下的成分行 (成分组前 n_cons 行); 逐表行: 源 → 当日 + 各段依次填格;
// 否则行情变只填变动行, 区间变只填读视图的段。两次看表之间可跨多拍, 按行的末次变动判。
const LinesSheet &sheet_of(const LinesCtx &c, int g) {
  TabLinesState &ui = c.ui;
  const LinesDerived &d = c.d;
  const auto &live = ui.live;
  const int open = d.at(ui.pick.open);
  const bool expanded = open >= 0 && std::ranges::find(d.group[g], open) != d.group[g].end();
  const uint64_t changed = expanded ? std::max(live.group[g], live.group[kGroupKid]) : live.group[g];
  const LinesSheetKey k{g, ui.der.gen, c.infos.size(), c.ax.days, c.ax.ends, kit::SheetStyle::now()};
  auto &stage = ui.sheet[c.page];
  const auto whole = [&](LinesSheet &ps) {
    for_segs(c.page, [&](const SegDef &s, int) {
      const size_t n0 = ps.nc();
      kSegOps[s.kind].cols(s.arg, c, ps);
      ps.seg_n.push_back(static_cast<int>(ps.nc() - n0));
      std::fill(ps.part.begin() + static_cast<std::ptrdiff_t>(n0), ps.part.end(), kSegOps[s.kind].part);
    });
    ps.at = d.group[g];
    ps.R = ps.at.size();
    if (expanded)
      ps.at.insert(ps.at.end(), d.group[kGroupKid].begin(), d.group[kGroupKid].begin() + static_cast<std::ptrdiff_t>(d.n_cons));
    const size_t n = ps.at.size();
    ps.last.resize(n);
    ps.flow.assign(n, {});
    ps.cells.assign(n * ps.nc(), {});
    for (size_t t = 0; t < n; ++t) {
      const RowSrc x = src_of(c, ps.at[t]);
      ps.today.push_back(today_of(c, x));
      fill_row(c, x, t, false, ps);
    }
  };
  const auto some = [&](LinesSheet &ps) {
    for (size_t t = 0; t < ps.at.size(); ++t) {
      const bool fresh = live.changed[static_cast<size_t>(ps.at[t])] > stage.part.live;
      if (!fresh && ui.view.gen == stage.part.view)
        continue;
      const RowSrc x = src_of(c, ps.at[t]);
      if (fresh) {
        ps.last[t] = {};
        ps.today[t] = today_of(c, x);
      }
      fill_row(c, x, t, !fresh, ps);
    }
    return changed == stage.part.live;
  };
  return stage.update(k, {ui.view.gen, changed}, whole, some, [](const LinesSheet &ps) { return std::array<size_t, 3>{0, ps.R, ps.at.size()}; });
}
// 名列 [LinesPage] (表头 "名" + 说明, 由页表推出): 类别条含因子 / 策略组 = 行名, 否则篮子名; 多选 (画线) 的页另说字色
const std::array<kit::SheetCol, kPages> kNameCols = [] {
  std::array<kit::SheetCol, kPages> o;
  for (int p = 0; p < kPages; ++p) {
    const PageDef &pd = kPageDefs[p];
    o[static_cast<size_t>(p)] = {"名", std::string("名 = ") + (pd.folio() ? "行名" : "篮子名") + "\n• .等 = 等权, .加 = 总市值加权" +
                                           (pd.pick == kPickMany ? "\n• 字色 = 线色, 色近 = 走势近" : "") +
                                           "\n• 个股左缘竖条 = 持仓, 越浓仓位越重\n• 个股名前 R = 融资标的 (同 Live Board 的 R)"};
  }
  return o;
}();
// 类别条旁选中方式的标 [PickMode] + 悬停 (由页表推出): 与同选中方式的各页同一份 (多选另限带行情键的行数) + 拖动调序
constexpr const char *kPickMarks[kPicks] = {"(点行 = 画)", "(单选)"};
std::string pick_tip(int page) {
  const PageDef &pd = kPageDefs[page];
  std::string o = "• 与";
  for (int p = 0, n = 0; p < kPages; ++p)
    if (p != page && kPageDefs[p].pick == pd.pick)
      o += std::string(n++ ? " / " : " ") + kPageDefs[p].name;
  o += " 同一份选中";
  if (pd.pick == kPickMany)
    o += ", 至多 " + std::to_string(kQuotedPicks) + " 行";
  return o + "\n• 原序下左键 / 中键拖动调序";
}

// 页 page 的右表 (各页同一骨架; 组 g = 类别条选中的): 列与格 (sheet_of) → 列出 (listing) → 表头排序 (组内, sort_rows) → 画.
//   表列 = 星 + 名 + [权重钮 (PageDef::weigh)] + 格的各列 (c0 起; 迷你图可见才画); t = 表行 (见 LinesSheet::at).
//   宽由外面定: 名列伸满余宽, 内容更宽 → 横滚 (星 / 名 / 权重钮列钉住). 篮子 / 账户行名前 ▸ 展开 / 收起 (ui.pick.open, 至多一行): 展开行钉在表头下,
//   其下先列成分行 (缩进; 同列排序), 再列其余组内行; 字色 = 线色; 可自选的行 (watchable): 星格点 / 名格右键 = 加入 / 移出自选; 只画可见的行;
//   点表行 = 按页的选中方式选 / 取消 (pick); 悬停格 → 所在段的 tip;
//   原序 = 指数组按池表待生效序 (pool_order; 全A 两行在首), 其余组按行号 (外盘 = 品种表序, 自选 = 人定序); 只子池 / 自选可在原序下拖动调序 (Reorder):
//   自选组 = 改 ui.watch 即存, 指数组子池 = 交 ui.pool_move (改池表); 悬停联动 (ui.hover): 图上悬停的行底色亮 + 滚到居中, 本表悬停的行 → ui.hover.row
void table(const LinesCtx &c) {
  TabLinesState &ui = c.ui;
  const LinesDerived &d = c.d;
  const int page = c.page, g = ui.cat[page];
  const LinesSheet &ps = sheet_of(c, g);
  SparkCol &sp = ui.spark[c.ax.kind];
  spark_begin(sp, c.ax);
  if (c.pd.nav())
    amount_begin(ui.amount, c.mk);
  const size_t sparks = static_cast<size_t>(ps.seg_n.front());
  const size_t nc = ps.nc(), R = ps.R; // 格列 / 组内行
  const bool weigh = c.pd.weigh();
  const int c0 = 2 + (weigh ? 1 : 0); // 格列 0 (走势) 的表列
  assert(R == d.group[g].size() && ps.cells.size() == ps.at.size() * nc);
  const auto row_of = [&](size_t t) -> const LinesRow & { return d.row(ps.at[t]); };                    // 表行 t 的行 (t < R = 组内行)
  const auto src_at = [&](size_t t) -> const Source & { return c.src[static_cast<size_t>(ps.at[t])]; }; // 表行 t 本帧的源
  const auto on = [&](size_t t) { return picked(ui, page, row_of(t)); };
  std::vector<size_t> order = listing(ui, ps, d, g, on);
  const auto pin_at = std::ranges::find_if(order, [&](size_t r) { return row_of(r).id == ui.pick.open; });
  const size_t pin = pin_at == order.end() ? SIZE_MAX : *pin_at; // 钉住的展开行
  if (pin != SIZE_MAX)
    order.erase(pin_at);
  const std::string id = std::string("##lines_") + c.pd.name; // 右表 ID
  ImGui::PushID(static_cast<int>(nc));                        // 列数可变 (资金流段随档位)
  // 横滚宽 = 上帧各列内容宽之和 (EndTable 按内容更新; 列不可拖 → 纯内容宽), 不足表宽 → 表宽 (名列伸满); 首帧 0 = 按内容
  const ImGuiTable *last = ImGui::TableFindByID(ImGui::GetID(id.c_str()));
  const float inner = last ? std::max(last->ColumnsAutoFitWidth, ImGui::GetContentRegionAvail().x - ImGui::GetStyle().ScrollbarSize) : 0.f;
  const int n_cols = static_cast<int>(nc) + c0;
  if (!ImGui::BeginTable(id.c_str(), n_cols,
                         kit::kSheetFlags | ImGuiTableFlags_ScrollX | ImGuiTableFlags_ScrollY | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate,
                         ImVec2(0, 0), inner)) {
    ImGui::PopID();
    return;
  }
  ImGui::TableSetupScrollFreeze(c0, pin == SIZE_MAX ? 1 : 2);
  const int marks = g == kGroupForeign && ui.fcat == 0 ? 2 : 1; // 外盘自选标签下: 菱形 + 星
  const kit::SheetCol &name = kNameCols[static_cast<size_t>(page)];
  ImGui::TableSetupColumn("##star", ImGuiTableColumnFlags_WidthFixed | ImGuiTableColumnFlags_NoSort,
                          static_cast<float>(marks) * (ImGui::CalcTextSize(kStar.on).x + 2.0f * ImGui::GetStyle().FramePadding.x));
  ImGui::TableSetupColumn(name.name.c_str(), ImGuiTableColumnFlags_WidthStretch);
  if (weigh)
    ImGui::TableSetupColumn(kWeighHead.name.c_str(), ImGuiTableColumnFlags_WidthFixed | ImGuiTableColumnFlags_NoSort,
                            ImGui::CalcTextSize("加").x + 2.0f * ImGui::GetStyle().FramePadding.x);
  for (size_t k = 0; k < sparks; ++k)
    spark_column(ps.cols[k].name.c_str(), k == 0 ? kSparkCellW : kAmountCellW);
  for (size_t k = sparks; k < nc; ++k)
    ImGui::TableSetupColumn(ps.cols[k].name.c_str());
  kit::head_row(n_cols, [&](int x) {
    if (x == 0)
      return kStarHead.head();
    if (x == 1)
      return name.head();
    if (x == 2 && weigh)
      return kWeighHead.head();
    return ps.cols[static_cast<size_t>(x - c0)].head();
  });
  const kit::SheetSort so = kit::sheet_sort();
  const auto &frame = c.mk.now();
  const auto spark = [&](size_t t) { return so.col == c0 ? spark_last(sp, frame, row_of(t).ref, ps.last[t]) : amount_last(ui.amount, src_at(t)); };
  const uint64_t gen = so.col == c0 ? sp.gen : c.pd.nav() && so.col == c0 + 1 ? ui.amount.gen
                                                                              : 0;
  TabLinesState::OrderKey ok{ui.sheet[page].gen, gen, so, pin, std::move(order)};
  if (g == features::pool::kGroupPool)
    ok.pools = state::pool_order();
  ui.order[page].update(ok, [&](TabLinesState::Order &o) {
    o.by.resize(R), o.pos.resize(R);
    std::iota(o.by.begin(), o.by.end(), size_t{0});
    std::vector<size_t> rows = ok.listed;
    if (!ok.pools.empty())
      std::ranges::stable_sort(o.by, {}, [&](size_t r) { return state::pool_rank(row_of(r).pool); });
    for (size_t k = 0; k < R; ++k)
      o.pos[o.by[k]] = static_cast<int>(k);
    if (!ok.pools.empty())
      std::ranges::sort(rows, {}, [&](size_t r) { return o.pos[r]; });
    sort_rows(rows, so, c0, ps, [&](size_t t) { return kit::SheetKey(row_of(t).hue, row_of(t).cn); }, spark);
    o.lines.resize(pin == SIZE_MAX ? 0 : ps.at.size() - R);
    std::iota(o.lines.begin(), o.lines.end(), R);
    sort_rows(o.lines, so, c0, ps, [&](size_t t) { return kit::SheetKey(row_of(t).cn); }, spark);
    o.lines.insert(o.lines.end(), rows.begin(), rows.end());
  });
  const auto &[by, lines, pos] = ui.order[page].val;
  const auto key = [&](size_t t) { return t < R ? pos[t] : static_cast<int>(t); };
  // 拖动调序: 原序 (无表头排序) 下的子池 / 外盘 / 自选行; 全A 两行 / 自选里的账户行 / 钉住的展开行 / 成分行不动
  const bool drag = (g == features::pool::kGroupPool || g == kGroupWatch) && so.col < 0;
  const auto movable = [&](size_t t) {
    return drag && t < R && t != pin && (g != features::pool::kGroupPool || row_of(t).pool >= features::store::kPinnedPools) && (g != kGroupWatch || watchable(row_of(t)));
  };
  kit::Reorder rd((id + "##order").c_str());
  // 图上悬停的行: 滚到其行居中 (钉住的展开行不滚)
  const std::optional<std::string> &plot_hot = ui.hover.plot;
  const auto lit = plot_hot ? std::ranges::find_if(lines, [&](size_t t) { return row_of(t).id == plot_hot; }) : lines.end();
  const int jump = ui.hover.follow(lit != lines.end() ? static_cast<int>(lit - lines.begin()) : -1);
  std::optional<std::string> hot;
  constexpr ImGuiTreeNodeFlags kNode = ImGuiTreeNodeFlags_SpanAllColumns | ImGuiTreeNodeFlags_NoTreePushOnOpen | ImGuiTreeNodeFlags_AllowOverlap; // 让后交的走势格判得到悬停
  const auto row = [&](size_t t) {
    ImGui::TableNextRow();
    ImGui::PushID(static_cast<int>(t)); // 自选组里同一只可既是自选行又是展开行的成分行
    const LinesRow &h = row_of(t);
    if (h.id == plot_hot)
      kit::hot_row();
    ImGui::TableSetColumnIndex(0);
    if (jump >= 0 && t == lines[static_cast<size_t>(jump)])
      ImGui::SetScrollHereY(0.5f);
    if (g == kGroupForeign && h.ref.is(quote::kForeign)) { // 外盘组: 类型标签下 = 菱形 (外盘自选), 外盘自选标签下 = 菱形 + 星 (全局自选)
      mark_cell(ui.foreign_watch, h.id, kDiamond);
      if (ui.fcat == 0)
        ImGui::SameLine(0, 0), mark_cell(ui.watch, h.id, kStar);
    } else if (watchable(h)) {
      mark_cell(ui.watch, h.id, kStar);
    }
    if (weigh && ImGui::TableSetColumnIndex(2))
      weigh_cell(ui, h);
    ImGui::TableSetColumnIndex(1);
    const ImVec2 p0 = ImGui::GetCursorScreenPos();
    const float name_x = p0.x + arrow_w() + (t >= R ? ImGui::GetStyle().IndentSpacing : 0.f); // 个股名的起点 (成分行另有一级 Indent); 个股的风控标志位在此, 名再后移一位
    const StockMarks sm = stock_marks(c, h);
    const bool stock = h.ref.is(quote::kStock);
    const float badge = stock ? beta::gui::badge_slot() : 0.f;
    const bool slot = t < R && stock; // 成分行之外的个股行: 缩进让出箭头位
    const std::string label = h.cn + "##" + h.id;
    ImGui::PushStyleColor(ImGuiCol_Text, row_color(d, ps.at[t], kTrade));
    if (t >= R) {
      ImGui::Indent(ImGui::GetStyle().IndentSpacing + badge);
      ImGui::TreeNodeEx(label.c_str(), kNode | ImGuiTreeNodeFlags_Leaf | (on(t) ? ImGuiTreeNodeFlags_Selected : 0));
      ImGui::Unindent(ImGui::GetStyle().IndentSpacing + badge);
      rd.item(key(t), false);
      if (rd.tapped(key(t)))
        pick(ui, page, h);
    } else if (h.opens()) {
      const bool open = t == pin;
      ImGui::SetNextItemOpen(open, ImGuiCond_Always);
      ImGui::TreeNodeEx(label.c_str(), kNode | ImGuiTreeNodeFlags_OpenOnArrow | (on(t) ? ImGuiTreeNodeFlags_Selected : 0));
      rd.item(key(t), movable(t));
      if (ImGui::IsItemToggledOpen()) {
        ui.pick.open = open ? std::string{} : h.id;
        ImGui::SetScrollY(0.f);
      } else if (rd.tapped(key(t))) {
        pick(ui, page, h);
      }
    } else {
      if (slot)
        ImGui::Indent(arrow_w() + badge);
      ImGui::Selectable(label.c_str(), on(t), ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap);
      if (slot)
        ImGui::Unindent(arrow_w() + badge);
      rd.item(key(t), movable(t));
      if (rd.tapped(key(t)))
        pick(ui, page, h);
    }
    if (on(t))
      kit::accent();
    ImGui::PopStyleColor();
    const int hover = ImGui::IsItemHovered() ? ImGui::TableGetHoveredColumn() - c0 : -1; // 行跨全列: 悬停的格列
    if (ImGui::IsItemHovered())
      hot = h.id;
    // 风控标志: 成分行按所在篮子 (钉住的展开行) 的池标定, 其余按全市场; 指着牌 = 牌的卡 (不出行的悬停)
    const bool on_mark = stock && beta::gui::draw_mark(ImGui::GetWindowDrawList(), ImVec2(name_x, p0.y),
                                                       c.risk.find(features::store::pool_def(t >= R && pin != SIZE_MAX ? row_of(pin).pool : features::kAllPool).name, h.ref.key));
    if (!on_mark)
      name_tip(h, sm);
    if (watchable(h) && ImGui::BeginPopupContextItem("##watch")) {
      if (ImGui::MenuItem(ui.watch.has(h.id) ? "移出自选" : "加入自选"))
        ui.watch.flip(h.id);
      ImGui::EndPopup();
    }
    draw_marks(c, sm, p0, name_x);
    for (size_t k = 0; k < nc; ++k) {
      const bool vis = ImGui::TableSetColumnIndex(c0 + static_cast<int>(k));
      if (k >= sparks)
        draw_cell(ps.row(t)[k], ps.cw[k]);
      else if (vis && k == 0)
        spark_draw(sp, frame, row_of(t).ref);
      else if (vis)
        amount_draw(ui.amount, src_at(t));
    }
    if (hover >= 0) // 悬停格 → 所在段的 tip
      for_segs(page, [&, k = hover](const SegDef &s, int j) mutable {
        const int n = ps.seg_n[static_cast<size_t>(j)];
        if (k >= 0 && k < n && kSegOps[s.kind].tip)
          kSegOps[s.kind].tip(ps, t, k);
        k -= n;
      });
    ImGui::PopID();
  };
  if (pin != SIZE_MAX) // 冻结行须在 clipper 之前交
    row(pin);
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(lines.size()));
  if (jump >= 0)
    clip.IncludeItemByIndex(jump);
  while (clip.Step())
    for (int i = clip.DisplayStart; i < clip.DisplayEnd; ++i)
      row(lines[static_cast<size_t>(i)]);
  ImGui::EndTable();
  ui.hover.row = hot;
  // 落定: 原序位 → 池表待生效序 / 自选序的移动 (原序与两者同序, 端点照搬即同一移动)
  const std::optional<base::Move> m = rd.end();
  ImGui::PopID();
  if (!m)
    return;
  const LinesRow &a = row_of(by[static_cast<size_t>(m->from)]), &b = row_of(by[static_cast<size_t>(m->to)]);
  if (g == features::pool::kGroupPool)
    ui.pool_move = base::Move{state::pool_rank(a.pool), state::pool_rank(b.pool)};
  else
    ui.watch.move(a.id, b.id);
}

// ---- 类别条旁的页件 (PageTool): 日内栏开关 / Band 滚动窗滑条 ----
//   日内栏: 主图上方 (日内 : 主图 = 1 : 2) 叠选中行的日内收盘线 (同主图线色; 篮子 = Market 篮子历史, 当日由新浪快照合成); 档位 / 横轴三选一叠在图左上角
//   交易: 红 ▲ 净买 / 绿 ▼ 净卖, 大小 ∝ 该档买卖总额; 日内栏 5 分钟一档, 主图 30 分钟一档; 成交点 = 账本的历史成交 (Live「更新资金流水」同拉) + 券商今日成交; 成交时刻所在的分钟根 (竞价并入首根), 档内同只多笔合并, 大小按图内最大
//   Band 滚动窗 (VAL / MARGIN / CTA 同一份): 每日取过去 N 年 (整年) 的收益率 / 两融占比加权分位
void page_tool(PageTool t, TabLinesState &ui) {
  if (t == kToolNone)
    return;
  ImGui::SameLine();
  ImGui::TextDisabled("|");
  ImGui::SameLine();
  switch (t) {
  case kToolNone:
    break;
  case kToolIntraday:
    if (kit::toggle_btn("日内", ui.intraday))
      ui.intraday = !ui.intraday;
    ImGui::SameLine();
    if (kit::toggle_btn("交易", ui.trades))
      ui.trades = !ui.trades;
    if (ImGui::IsItemHovered())
      kit::tip("账户线上叠成交点 (选中账户行)\n"
               "• 红 ▲ = 净买, 绿 ▼ = 净卖");
    return;
  case kToolBandYears:
    ImGui::SetNextItemWidth(ImGui::CalcTextSize("Band 滚动窗 00 年").x + 2.0f * ImGui::GetStyle().FramePadding.x);
    ImGui::SliderInt("##pf_band_years", &ui.band_years, 1, kBandYearsMax, "Band 滚动窗 %d 年", ImGuiSliderFlags_AlwaysClamp);
    return;
  }
  assert(false && "未知页件");
}

} // namespace

void render_lines_sheet(const LinesCtx &c) {
  TabLinesState &ui = c.ui;
  const PageDef &pd = c.pd;
  group_bar(pd, ui.cat[c.page]);
  page_tool(pd.tool, ui);
  ImGui::SameLine();
  ImGui::TextColored(kit::theme::kAcc, "%s", kPickMarks[pd.pick]);
  if (ImGui::IsItemHovered())
    kit::tip("%s", pick_tip(c.page).c_str());
  table(c);
}

} // namespace market::gui::detail
