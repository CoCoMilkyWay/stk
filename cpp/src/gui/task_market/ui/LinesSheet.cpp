// Market 行情页右图例 (NAV / VAL / FLOW / CTA 同一骨架的右表) — 见 LinesCommon.hpp
#include "gui/task_market/ui/LinesCommon.hpp"

#include "disk/Disk.hpp"
#include "gui/util/Board.hpp" // GetBoardType / MarketAbbr
#include "gui/util/Chart.hpp" // tint / toggle_button / button_bar / rank_by
#include "gui/util/HoverSync.hpp"
#include "gui/util/Reorder.hpp"
#include "gui/util/Sheet.hpp" // sheet_head / draw_cell
#include "gui/util/Tip.hpp"
#include "imgui.h"
#include "imgui_internal.h"  // TableFindByID (右表内容宽)
#include "shared/Basket.hpp" // basket_table

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <initializer_list>
#include <map>
#include <numeric>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

namespace GUI::Market {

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
  if (button_bar(names.data(), static_cast<int>(names.size()), cur))
    cat = gs[static_cast<size_t>(cur)];
}

// ---- 自选 (星列 / 名格右键; ui.watch = 文件, 改了即存) ----
// 星 (Nerd Font: 实 = 已自选 / 空 = 未自选) + 实星色
constexpr const char *kStarOn = "\xef\x80\x85", *kStarOff = "\xef\x80\x86";
constexpr ImVec4 kStarCol(1.0f, 0.8f, 0.2f, 1.0f);
const SheetCol kStarHead = {"##star", "星 = 自选\n"
                                      "• 点星 = 加入 / 移出自选 (名格右键同); 实星 = 已在自选\n"
                                      "• 自选 = 类别条 自选 组: 全局一份, 各页同一份; 新加的排末尾, 原序下拖动调序\n"
                                      "• 适用: 篮子行 + 成分行; 因子 / 策略无"};
bool watched(const LinesState &ui, const std::string &w) { return std::ranges::find(ui.watch, w) != ui.watch.end(); }
// 加入 (排末尾) ↔ 移出
void watch_flip(LinesState &ui, const std::string &w) {
  assert(!w.empty());
  if (const auto it = std::ranges::find(ui.watch, w); it != ui.watch.end())
    ui.watch.erase(it);
  else
    ui.watch.push_back(w);
  SaveList(disk::WatchFile, "watch", ui.watch);
}
// 星格: 先于行的 Selectable / TreeNode (跨全列) 交, 悬停归它
void star_cell(LinesState &ui, const std::string &w) {
  const bool on = watched(ui, w);
  ImGui::PushStyleColor(ImGuiCol_Button, ImVec4(0, 0, 0, 0));
  ImGui::PushStyleColor(ImGuiCol_Text, on ? kStarCol : ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled));
  if (ImGui::SmallButton(on ? kStarOn : kStarOff))
    watch_flip(ui, w);
  ImGui::PopStyleColor(2);
}

// 页 page 点行: 选中 ↔ 取消 (单选 = 换掉原选中); 多选里带行情键的行满 kQuotedPicks 不再加, 刚选中 → 其线在主图例里回默认显隐 (理想列显, 可成交列隐)
void pick(LinesState &ui, int page, const LinesRow &r) {
  const int m = kPageDefs[page].pick;
  std::map<std::string, Quote::Ref> &s = ui.pick.rows[m];
  if (s.erase(r.id)) {
    if (m == kPickMany)
      SavePick(ui.pick);
    return;
  }
  if (m == kPickOne)
    s.clear();
  else if (r.ref.ok() && std::ranges::count_if(s, [](const auto &x) { return x.second.ok(); }) >= static_cast<ptrdiff_t>(kQuotedPicks))
    return;
  s.emplace(r.id, r.ref);
  if (m == kPickMany) {
    for (int l = 0; l < kPairLines; ++l)
      ui.reveal.insert(line_id(r, l));
    SavePick(ui.pick);
  }
}

// 净值线的近况 (Quote::recent_of 同一核): 日末视图自末个活跃日往前 (起点 = 首日前一日的日末), 前收 = 前一日末
Recent line_recent(const Line &c) {
  Mark m[kMarks]; // 新 → 旧
  size_t n = 0;
  for (int k = c.e.empty() ? c.f - 1 : c.l + 1; k >= c.f && n < std::size(m); --k)
    m[n++] = {c.end(k), k > c.f ? c.end(k - 1) : kNaN};
  return Quote::recent_of({m, n});
}

// 右图例表头排序 (三张右表同一份; 三态: 升 → 降 → 原序): order (表行下标) 按当前排序列重排;
// 表列 0 = 星 (不排序), 1 = 名, 其后 W 列权重钮 (不排序), 再走势列, 再数值列: 名列按 name(a, b) 三路比较, 走势列按 spark(i) (线末值; 先把各行的线算齐),
// 数值列按 num(i, c) (c = 数值列序 + 1), 不可算的恒在末
template <class Name, class Lead, class Num>
void sort_rows(std::vector<size_t> &order, int W, const Name &name, const Lead &spark, const Num &num) {
  const ImGuiTableSortSpecs *ss = ImGui::TableGetSortSpecs();
  if (!ss || ss->SpecsCount == 0)
    return;
  const int col = ss->Specs[0].ColumnIndex, cs = 2 + W, c = col - cs;
  const bool desc = ss->Specs[0].SortDirection == ImGuiSortDirection_Descending;
  std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    if (col == 1) {
      const int r = name(a, b);
      return desc ? r > 0 : r < 0;
    }
    return col == cs ? sort_less(spark(a), spark(b), desc) : sort_less(num(a, c), num(b, c), desc);
  });
}
// ---- 权重钮 (VAL / MARGIN 右表名列后一列; PageDef::weigh): 篮子行 = 小钮 等 / 加 = 本行估值 / 两融此刻按的权重 (默认 = 篮子自己的; 切过的按下色),
//      点 = 切换 (ui.flip, 各页同一份, 自选行即原行); 其余行空 ----
const SheetCol kWeighHead = {"权", "权 = 本行估值 / 两融按的权重\n"
                                   "• 算法: 等 = 成分个股的算术平均; 加 = 按总市值加权 (整体法 Σ分子 / Σ总市值); 默认 = 篮子自己的权重 (名后缀 .等 / .加, 按持仓权, 随价漂移)\n"
                                   "• 显示: 小钮 = 本行此刻按的权重; 切过 (≠ 篮子自己的) 按下色\n"
                                   "• 点钮 = 本行换另一种权重: 本页各口分位 / 占比 / 主图 Band 随之 (VAL / MARGIN 同一份; 线 / 只数 / 市值 / 余额不变); Clear = 全部回默认\n"
                                   "• 适用: 指数 / 行业 / 概念 / 自选 的篮子行; 成分行 / 账户行无"};
pool::Weight other_weight(pool::Weight w) { return w == pool::kWeightEq ? pool::kWeightCap : pool::kWeightEq; }
// 钮先于行的 Selectable / TreeNode (跨全列) 交, 悬停归它 (同星格)
void weigh_cell(LinesState &ui, const LinesRow &h) {
  if (!h.ref.is(Quote::kBasket))
    return;
  const pool::Weight own = basket_table().weight(h.ref.key);
  const bool flip = ui.flip.contains(h.id);
  const std::string label = std::string(pool::weight_suffix(flip ? other_weight(own) : own)).substr(1) + "##weigh";
  if (toggle_button(label.c_str(), flip)) {
    if (!ui.flip.erase(h.id))
      ui.flip.insert(h.id);
  }
  if (ImGui::IsItemHovered())
    tip("篮子 %s; 本行估值 / 两融现按 %s 算\n点 = 换成 %s", pool::weight_suffix(own), pool::weight_suffix(flip ? other_weight(own) : own),
        pool::weight_suffix(flip ? own : other_weight(own)));
}

// 名格悬停 (星列之后; 行 Selectable 跨全列, 只认本格) → 行的悬停
void name_tip(const LinesRow &r) {
  if (ImGui::IsItemHovered() && ImGui::TableGetHoveredColumn() == 1)
    row_tip(r);
}

// ---- 右表 (各页同一骨架 table): 列 = 星 + 名 + 各段 (段表 kSegOps) 的列 (SheetCol), 格 = 文本 + 排序键 + 底色名次 (SheetCell);
//      列与格缓存 (sheet_of: 来源变才整组重填, 名次同时排) → 列出 (listing: 篮子组按过滤条, 选中 / 展开行恒列) → 量列出行各列最宽 → 表头排序 (组内) → 画 (sheet) ----
// 涨跌 / 流入: 百分比两位, 按正负着色
SheetCell signed_cell(double y) { return sheet_cell(y, tint(y, 0.0), "%+.2f%%", 100.0 * y); }
// 数值列的格 (NAV 数值列 / VAL 估值分位 / MARGIN 占比): 按 fmt 显示 x, 排序键 = x (名次建表时按它排)
SheetCell value_cell(double x, const char *fmt) { return sheet_cell(x, ImGui::GetStyleColorVec4(ImGuiCol_Text), fmt, x); }
// 一张右表: 组 g 的行, 列 = 星 + name + [权重钮 (weigh)] + 走势 (spark) + ps.cols; order = 列出的组内行 (按表头排序重排后画); ps = 该组的列与格 (sheet_of);
// on(t) = 选中 (高亮), 点行 → click(t) (t = 表行, 见 LinesSheet::at); 悬停表行 t 的数值列 k → hover(t, k); 走势格 (可见才画) → art(t); 走势列排序键 → lead(t) (按它排时全表的线都算).
// 宽由外面定: 名列伸满余宽, 内容更宽 → 横滚 (星 / 名 / 权重钮列钉住). 篮子行名前 ▸ 展开 / 收起 (ui.pick.open, 至多一行): 展开行钉在表头下,
// 其下先列成分行 (缩进; 同列排序), 再列其余组内行; 字色 = 线色; 有自选键的行: 星格点 / 名格右键 = 加入 / 移出自选; 只画可见的行;
// 原序 = 指数组按池表待生效序 (pool_order; 全A 两行在首), 其余组按行号 (外盘 / 自选 = 人定序); 原序下拖动调序 (Reorder):
// 外盘组 = 改 ui.foreign 即存, 自选组 = 改 ui.watch 即存, 指数组子池 = 交 ui.pool_move (改池表); 悬停联动 (ui.hover): 图上悬停的行底色亮 + 滚到居中, 本表悬停的行 → ui.hover.row
template <class On, class Click, class Hover, class Art, class Lead>
void sheet(const char *id, const SheetCol &name, bool weigh, const SheetCol &spark, LinesState &ui, const LinesDerived &d, int g, std::vector<size_t> order,
           const LinesSheet &ps, const On &on, const Click &click, const Hover &hover, const Art &art, const Lead &lead) {
  const size_t nc = ps.nc(), R = ps.R; // 走势之后的列 / 组内行
  const int W = weigh ? 1 : 0;         // 权重钮列数 (表列 2)
  const int cs = 2 + W;                // 走势列的表列
  const int c0 = cs + 1;               // 首个数值列的表列
  assert(R == d.group[g].size() && ps.cells.size() == ps.at.size() * nc);
  const auto row_of = [&](size_t t) -> const LinesRow & { return d.row(ps.at[t]); }; // 表行 t 的行 (t < R = 组内行)
  std::vector<size_t> by(R);                                                         // 原序位 → 组内行
  std::iota(by.begin(), by.end(), size_t{0});
  if (g == kGroupPool)
    std::ranges::stable_sort(by, {}, [&](size_t r) { return pool_rank(row_of(r).pool); });
  std::vector<int> pos(R); // 组内行 → 原序位 (= 拖动下标; 成分行 t ≥ R 不动, 下标取 t)
  for (size_t k = 0; k < R; ++k)
    pos[by[k]] = static_cast<int>(k);
  std::ranges::sort(order, {}, [&](size_t r) { return pos[r]; });
  const auto key = [&](size_t t) { return t < R ? pos[t] : static_cast<int>(t); };
  const auto pin_at = std::ranges::find_if(order, [&](size_t r) { return row_of(r).id == ui.pick.open; });
  const size_t pin = pin_at == order.end() ? SIZE_MAX : *pin_at; // 钉住的展开行
  if (pin != SIZE_MAX)
    order.erase(pin_at);
  // 横滚宽 = 上帧各列内容宽之和 (EndTable 按内容更新; 列不可拖 → 纯内容宽), 不足表宽 → 表宽 (名列伸满); 首帧 0 = 按内容
  const ImGuiTable *last = ImGui::TableFindByID(ImGui::GetID(id));
  const float inner = last ? std::max(last->ColumnsAutoFitWidth, ImGui::GetContentRegionAvail().x - ImGui::GetStyle().ScrollbarSize) : 0.f;
  const int n_cols = static_cast<int>(nc) + c0;
  if (!ImGui::BeginTable(id, n_cols,
                         ImGuiTableFlags_ScrollX | ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerV |
                             ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate,
                         ImVec2(0, 0), inner))
    return;
  ImGui::TableSetupScrollFreeze(cs, pin == SIZE_MAX ? 1 : 2);
  ImGui::TableSetupColumn("##star", ImGuiTableColumnFlags_WidthFixed | ImGuiTableColumnFlags_NoSort,
                          ImGui::CalcTextSize(kStarOn).x + 2.0f * ImGui::GetStyle().FramePadding.x);
  ImGui::TableSetupColumn(name.name.c_str(), ImGuiTableColumnFlags_WidthStretch);
  if (weigh)
    ImGui::TableSetupColumn(kWeighHead.name.c_str(), ImGuiTableColumnFlags_WidthFixed | ImGuiTableColumnFlags_NoSort,
                            ImGui::CalcTextSize("加").x + 2.0f * ImGui::GetStyle().FramePadding.x);
  ImGui::TableSetupColumn(spark.name.c_str(), ImGuiTableColumnFlags_WidthFixed, kSparkCellW);
  std::vector<float> cw(nc); // 列出行的最宽 (表头起)
  for (size_t k = 0; k < nc; ++k) {
    ImGui::TableSetupColumn(ps.cols[k].name.c_str());
    cw[k] = ImGui::CalcTextSize(ps.cols[k].name.c_str()).x;
  }
  sheet_head(n_cols, [&](int c) -> const SheetCol & {
    if (c == 0)
      return kStarHead;
    if (c == 1)
      return name;
    if (c == 2 && weigh)
      return kWeighHead;
    if (c == cs)
      return spark;
    return ps.cols[static_cast<size_t>(c - c0)];
  });
  const auto at = [&](size_t t) { return ps.cells.data() + t * nc; };
  const auto num = [&](size_t t, int c) { return at(t)[c - 1].key; };
  sort_rows(
      order, W, [&](size_t a, size_t b) { // 名列: 按色相 (相似的挨着; 未定色 = 按 cn 字典序)
        const float ha = row_of(a).hue, hb = row_of(b).hue;
        if (!std::isnan(ha) && !std::isnan(hb))
          return (ha > hb) - (ha < hb);
        return row_of(a).cn.compare(row_of(b).cn);
      },
      lead, num);
  // 拖动调序: 原序 (无表头排序) 下的子池 / 外盘 / 自选行; 全A 两行 / 自选里的账户行 / 钉住的展开行 / 成分行不动
  const ImGuiTableSortSpecs *ss = ImGui::TableGetSortSpecs();
  const bool drag = (g == kGroupPool || g == kGroupForeign || g == kGroupWatch) && (!ss || ss->SpecsCount == 0);
  const auto movable = [&](size_t t) {
    return drag && t < R && t != pin && (g != kGroupPool || row_of(t).pool >= kPinnedPools) && (g != kGroupWatch || !row_of(t).watch.empty());
  };
  Reorder rd((std::string(id) + "##order").c_str());
  std::vector<size_t> lines; // 钉行之下的画序: 钉行的成分行 t ≥ R, 再其余组内行 t < R
  if (pin != SIZE_MAX) {
    for (size_t t = R; t < ps.at.size(); ++t)
      lines.push_back(t);
    sort_rows(lines, W, [&](size_t a, size_t b) { return row_of(a).cn.compare(row_of(b).cn); }, lead, num); // 名列: 按简称
    for (size_t k = 0; k < nc; ++k)
      cw[k] = std::max(cw[k], at(pin)[k].text.w);
  }
  lines.insert(lines.end(), order.begin(), order.end());
  for (const size_t t : lines)
    for (size_t k = 0; k < nc; ++k)
      cw[k] = std::max(cw[k], at(t)[k].text.w);
  // 图上悬停的行: 滚到其行居中 (钉住的展开行不滚)
  const std::optional<std::string> &plot_hot = ui.hover.plot;
  const auto lit = std::ranges::find_if(lines, [&](size_t t) { return row_of(t).id == plot_hot; });
  const int jump = ui.hover.follow(lit != lines.end() ? static_cast<int>(lit - lines.begin()) : -1);
  std::optional<std::string> hot;
  constexpr ImGuiTreeNodeFlags kNode = ImGuiTreeNodeFlags_SpanAllColumns | ImGuiTreeNodeFlags_NoTreePushOnOpen | ImGuiTreeNodeFlags_AllowOverlap; // 让后交的走势格判得到悬停
  const auto row = [&](size_t t) {
    ImGui::TableNextRow();
    ImGui::PushID(static_cast<int>(t)); // 自选组里同一只可既是自选行又是展开行的成分行
    const LinesRow &h = row_of(t);
    if (h.id == plot_hot)
      hot_row();
    ImGui::TableSetColumnIndex(0);
    if (jump >= 0 && t == lines[static_cast<size_t>(jump)])
      ImGui::SetScrollHereY(0.5f);
    if (!h.watch.empty())
      star_cell(ui, h.watch);
    if (weigh && ImGui::TableSetColumnIndex(2))
      weigh_cell(ui, h);
    ImGui::TableSetColumnIndex(1);
    const std::string label = h.cn + "##" + h.id;
    ImGui::PushStyleColor(ImGuiCol_Text, row_color(d, ps.at[t], kTrade));
    if (t >= R) {
      ImGui::Indent();
      ImGui::TreeNodeEx(label.c_str(), kNode | ImGuiTreeNodeFlags_Leaf | (on(t) ? ImGuiTreeNodeFlags_Selected : 0));
      ImGui::Unindent();
      rd.item(key(t), false);
      if (rd.tapped(key(t)))
        click(t);
    } else if (h.opens()) {
      const bool open = t == pin;
      ImGui::SetNextItemOpen(open, ImGuiCond_Always);
      ImGui::TreeNodeEx(label.c_str(), kNode | ImGuiTreeNodeFlags_OpenOnArrow | (on(t) ? ImGuiTreeNodeFlags_Selected : 0));
      rd.item(key(t), movable(t));
      if (ImGui::IsItemToggledOpen()) {
        ui.pick.open = open ? std::string{} : h.id;
        ImGui::SetScrollY(0.f);
      } else if (rd.tapped(key(t))) {
        click(t);
      }
    } else {
      ImGui::Selectable(label.c_str(), on(t), ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap);
      rd.item(key(t), movable(t));
      if (rd.tapped(key(t)))
        click(t);
    }
    ImGui::PopStyleColor();
    const int hov = ImGui::IsItemHovered() ? ImGui::TableGetHoveredColumn() - c0 : -1; // 行跨全列: 悬停的数值列
    if (ImGui::IsItemHovered())
      hot = h.id;
    name_tip(h);
    if (!h.watch.empty() && ImGui::BeginPopupContextItem("##watch")) {
      if (ImGui::MenuItem(watched(ui, h.watch) ? "移出自选" : "加入自选"))
        watch_flip(ui, h.watch);
      ImGui::EndPopup();
    }
    if (ImGui::TableSetColumnIndex(cs))
      art(t);
    for (size_t k = 0; k < nc; ++k) {
      ImGui::TableSetColumnIndex(c0 + static_cast<int>(k));
      draw_cell(at(t)[k], cw[k]);
    }
    if (hov >= 0)
      hover(t, hov);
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
  // 落定: 原序位 → 池表待生效序 / 外盘行序 / 自选键的移动 (原序与三者同序, 端点照搬即同一移动)
  const std::optional<Move> m = rd.end();
  if (!m)
    return;
  const LinesRow &a = row_of(by[static_cast<size_t>(m->from)]), &b = row_of(by[static_cast<size_t>(m->to)]);
  if (g == kGroupPool) {
    ui.pool_move = Move{pool_rank(a.pool), pool_rank(b.pool)};
    return;
  }
  // 列表 list 里 a / b 的键 (外盘 = 品种码 en, 自选 = 自选键) 之间的移动, 即存
  const auto move = [&](std::vector<std::string> &list, const std::string &ka, const std::string &kb, disk::Node file, const char *field) {
    const auto index = [&](const std::string &k) { return static_cast<int>(std::ranges::find(list, k) - list.begin()); };
    apply_move(list, {index(ka), index(kb)});
    SaveList(file, field, list);
  };
  if (g == kGroupForeign)
    move(ui.foreign, a.en, b.en, disk::ForeignFile, "foreign");
  else
    move(ui.watch, a.watch, b.watch, disk::WatchFile, "watch");
}

// ---- 当日四列 (TodayCol; NAV / FLOW 右表全四列, VAL 只数 / 总市值; 不随区间): 只数 / 总市值 / 换手不着色, 流入按正负着色; 换手 / 流入格悬停看分子分母金额 ----
const SheetCol kTodayCols[kTodays] = {
    {"只数", "只数 = 成分只数; 个股行 = 交易所.板块.行业首字 (如 SH.主.电 = 沪市主板 电子)\n"
             "• 算法: 成员表的成分计数 (同切片 .等 / .加 同一份); 个股行: 板块按代码前缀, 行业 = 申万一级 (同 ASSET 的 板块 / 行业 列)\n"
             "• 数据: 成员表 = 历史末日收盘定 (= 当日 bind 给新浪行情的那份); 行业 = cn_stock_industry_component 最新月度快照\n"
             "• 显示: 整数, 不着色; 个股行按板块排序\n"
             "• 账户行: 持仓只数 (券商实时持仓, 未连券商 = 回放末日收后持仓; 含库轴外的 ETF / LOF)\n"
             "• 适用: 指数 / 行业 / 概念 / 自选 + 成分行; 不随区间"},
    {"总市值", "总市值 = 成分总市值之和\n"
               "• 算法: Σ 成分 末日收盘 × 总股本; 加权篮子当日接上再 × 当日涨跌 (今收 / 前收), 等权篮子停在末日; 成分行 = 本只 (基本面末日总市值, 当日接上再 × 今收 / 前收)\n"
               "• 数据: 成员表同只数; 总股本取末日适用\n"
               "• 显示: 亿 / 万亿, 不着色\n"
               "• 账户行: 此刻净资产 = 净资产 (券商 / 回放末日) + Σ 持仓 股 × (新浪当日收 − 计价)\n"
               "• 适用: 指数 / 行业 / 概念 / 自选 + 成分行; 不随区间"},
    {"换手", "换手 = 当日换手率\n"
             "• 算法: 成交额 / 总市值; 成交额 = Σ 成分 当日成交额 (成分行 = 本只), 总市值同上列 (总股本口径, 非流通)\n"
             "• 数据: 新浪行情日 (盘后 / 重启照样全天); 无新浪行情日 / 当日无成交 → -\n"
             "• 显示: 百分比两位, 不着色; 悬停格看成交额 / 总市值\n"
             "• 账户行: 今日成交额 (券商成交, 买 + 卖) / 此刻净资产; 未连券商 → -\n"
             "• 适用: 指数 / 行业 / 概念 / 自选 + 成分行; 不随区间"},
    {"流入", "流入 = 当日资金流入占成交额\n"
             "• 算法: 净流入 / 成交额; 净流入 = Σ 成分 Σ 分钟 ± 该分钟额 (分钟涨跌法; 成分行 = 本只): 收 > 上一分钟收 (首分钟对昨收) 记 +, < 记 −, 平随上一分钟\n"
             "• 数据: 新浪行情日分钟根 (快照合成 + 分钟 K 补), 含开收盘集合竞价; 成分之和不加权, 分不出大单\n"
             "• 显示: 百分比两位, 按正负着色; 悬停格看净流入 / 成交额\n"
             "• 账户行: (今日买入额 − 卖出额) / 今日成交额 (券商成交); 未连券商 / 今日无成交 → -\n"
             "• 适用: 指数 / 行业 / 概念 / 自选 + 成分行; 不随区间"},
};
// 表行的源: 行号 / 行 + 基本面档案 (个股才有, 无 → nullptr) + 行情源 (本帧 f 的 Frame::of, 与叠加图同一查法; 无行情键 / 行情未起 = 空)
// + 当日 (源的当日有成交才有, 否则 nullptr) 及其前一交易日
struct RowSrc {
  size_t at = 0;
  const LinesRow *row = nullptr;
  const StockInfo *info = nullptr;
  Source src;
  const Quote::Day *day = nullptr;
  misc::Ymd prev = 0;
};
RowSrc src_of(const Quote::Frame *f, const StockInfos &infos, const LinesDerived &d, int i) {
  RowSrc x{static_cast<size_t>(i), &d.row(i)};
  const Quote::Ref q = x.row->ref;
  if (!q.ok())
    return x;
  if (q.is(Quote::kStock) && q.key < infos.size() && infos[q.key].known)
    x.info = &infos[q.key];
  if (!f)
    return x;
  x.src = f->of(q);
  x.day = x.src.today;
  x.prev = x.day ? f->live->prev : 0;
  return x;
}
// 篮子行的当日 (SheetToday): 只数 / 总市值 = Census::members / cap (加权线的总市值当日接上 × 当日涨跌 = 成员总市值的当日变化; 等权线停在末日收盘);
// 成交额 / 流入 = 当日 Day (不看接续); 换手 = 成交额 / 总市值
SheetToday basket_today(const Quote::Census &t, const RowSrc &x) {
  SheetToday o;
  if (!x.src.se || t.members.empty())
    return o;
  const size_t l = x.row->ref.key;
  assert(l < t.members.size());
  double w = t.cap[l];
  if (basket_table().weight(l) == pool::kWeightCap && x.src.joined)
    w *= x.day->candle.close / x.day->candle.ref;
  o.v[kTodayMembers] = t.members[l];
  o.v[kTodayCap] = w > 0 ? w : kNaN;
  if (x.day && x.day->candle.amount > 0)
    o.amount = x.day->candle.amount / 1e8, o.v[kTodayFlow] = x.day->candle.flow.net / x.day->candle.amount;
  o.v[kTodayTurn] = o.amount / o.v[kTodayCap];
  return o;
}
// 个股行的当日 (SheetToday): 总市值 = 档案末日收盘总市值 (当日接上档案末日再 × 当日涨跌); 成交额 / 流入 = 当日 Day (本只分钟涨跌法);
// 换手 = 成交额 / 总市值; 无只数 (只数格画板块, 见 board_cell)
SheetToday stock_today(const RowSrc &x) {
  SheetToday o;
  double cap = x.info ? x.info->mcap : kNaN;
  if (x.info && x.day && x.prev == x.info->update_date && x.day->candle.ref > 0)
    cap *= x.day->candle.close / x.day->candle.ref;
  o.v[kTodayCap] = cap > 0 ? cap : kNaN;
  if (x.day && x.day->candle.amount > 0)
    o.amount = x.day->candle.amount / 1e8, o.v[kTodayFlow] = x.day->candle.flow.net / x.day->candle.amount;
  o.v[kTodayTurn] = o.amount / o.v[kTodayCap];
  return o;
}
// 账户行的当日 (SheetToday, 账户自身口径): 只数 = 持仓只数; 总市值 = 此刻净资产 (Holdings::now, y = 接上的当日; 空 = 计价日);
// 成交额 = 今日券商成交 (未连券商 → 换手 / 流入不可算), 换手 = 成交额 / 净资产, 流入 = (买入 − 卖出) / 成交额
SheetToday account_today(const Quote::Holdings &h, const Quote::Live *y) {
  SheetToday o;
  const double net = h.now(y) / 1e8;
  o.v[kTodayMembers] = static_cast<double>(h.list.size());
  o.v[kTodayCap] = net > 0 ? net : kNaN;
  if (!h.broker)
    return o;
  o.amount = h.amount / 1e8;
  o.v[kTodayTurn] = o.amount / o.v[kTodayCap];
  if (h.amount > 0)
    o.v[kTodayFlow] = (2.0 * h.buy - h.amount) / h.amount;
  return o;
}
// 表行的当日: 按行情键 (篮子 = 价格库篮子史的该线 + 当日; 个股 = 档案 + 当日; 账户 = 持仓 hold + 账户的当日接上则 × 当日 y; 外盘 / 无 / 篮子史未到 / 无持仓 = 全不可算)
SheetToday today_of(const Quote::Census *bt, const Quote::Holdings *hold, const Quote::Live *y, const RowSrc &x) {
  const Quote::Ref q = x.row->ref;
  if (q.is(Quote::kBasket))
    return bt ? basket_today(*bt, x) : SheetToday{};
  if (q.is(Quote::kStock))
    return stock_today(x);
  return q.is(Quote::kAccount) && hold ? account_today(*hold, x.src.joined ? y : nullptr) : SheetToday{};
}
// 表行的近况 (Quote::recent_of 同一核): 有行情键 = 行情源 (篮子 / 个股同 ASSET 一查法); 无 = 可成交线日末
Recent recent_row(const RowSrc &x) { return x.row->ref.ok() ? Quote::recent_of(x.src) : line_recent(*x.row->line[kTrade]); }
// 四列 → out[0, kTodays)
void today_cells(const SheetToday &t, SheetCell *out) {
  const ImVec4 &txt = ImGui::GetStyleColorVec4(ImGuiCol_Text);
  const double *v = t.v;
  out[kTodayMembers] = sheet_cell(v[kTodayMembers], txt, "%.0f", v[kTodayMembers]);
  out[kTodayCap] = sheet_cell(v[kTodayCap], txt, "%s", yi_text(v[kTodayCap]).c_str());
  out[kTodayTurn] = sheet_cell(v[kTodayTurn], txt, "%.2f%%", 100.0 * v[kTodayTurn]);
  out[kTodayFlow] = signed_cell(v[kTodayFlow]);
}
// 个股行的只数格 = 交易所.板块.行业首字 (同 ASSET 的 板块 + 行业 列; 无档案 → 到板块止); 排序键 = 板块
SheetCell board_cell(const RowSrc &x) {
  const BoardType b = GetBoardType(x.row->en);
  std::string s = MarketAbbr(b);
  if (x.info && !x.info->ind_name.empty()) {
    size_t n = 1; // UTF-8 首字的字节数
    while (n < x.info->ind_name.size() && (static_cast<unsigned char>(x.info->ind_name[n]) & 0xC0) == 0x80)
      ++n;
    s += "." + x.info->ind_name.substr(0, n);
  }
  return {num_cell(ImGui::GetStyleColorVec4(ImGuiCol_Text), "%s", s.c_str()), static_cast<double>(b)};
}
// 悬停四列第 k 列 (k 不在 [0, kTodays) = 别的列) → 换手 / 流入的分子分母
void today_tip(const SheetToday &t, int k) {
  if (k == kTodayTurn && std::isfinite(t.v[kTodayTurn]))
    tip("换手 %.2f%% = 成交额 %s / 总市值 %s", 100.0 * t.v[kTodayTurn], yi_text(t.amount).c_str(), yi_text(t.v[kTodayCap]).c_str());
  else if (k == kTodayFlow && std::isfinite(t.v[kTodayFlow]))
    tip("流入 %+.2f%% = 净流入 %s / 成交额 %s", 100.0 * t.v[kTodayFlow], yi_text(t.v[kTodayFlow] * t.amount, true).c_str(), yi_text(t.amount).c_str());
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
  if (toggle_button((std::string(name) + " " + bound_text(lo, h, fmt) + "###" + id).c_str(), lo > 0 || h > 0))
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
// 篮子组右表的过滤条 (各页同一份): [只数 …] [市值 …] [|流入| …] 列出 / 总数; 改动下帧生效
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
    tip("过滤本组的行 (指数 / 行业 / 概念各一份, 各页共用): 只数 / 总市值 [亿元] 在区间内, |资金流入| [%%] ≥ 下限\n"
        "• 点一项 = 弹出: 预设 (点即设) / 精确输入 (0 = 该端不限); 设了的项按下色\n"
        "• 设了的条件缺值 (行情未到 / 无新浪行情日) 即不列; 已选中 / 展开的行恒列\n"
        "• 本处 = 列出 / 总数");
}
// ---- 段 (SegKind; 页表 PageDef::segs 拼): 段表 kSegOps 一段一行 = 列 / 格 / 悬停三件 + 读不读区间视图 (同 kOverlayDefs 的形);
//      列与区间无关的格只在建表时填, 读视图的格随视图重填 ----
// 一次建表的输入 (各段与走势列共读; 来源都在 LinesSheetKey 里)
struct SheetIn {
  const LinesDerived &d;
  const LinesView &v;
  OverlayKind kind;                   // 走势列的叠加图 (PageDef::spark)
  const std::vector<misc::Ymd> &days; // 其日轴 (资金流段同一条)
  bool ends;                          // 资金流计入开收盘
  int unit;                           // 资金流走势列的 y 单位
  bool clock24;                       // 走势列横轴按 24h 墙钟 (OverlayClock24)
};
// 一段 (arg = SegDef::arg): 列 → 追加进 LinesSheet::cols / good | 表行 t (源 x) 的段内格 out[0, 段列数) | 悬停表行 t 的段内列 k (nullptr = 无)
struct SegOps {
  void (*cols)(int arg, const SheetIn &in, LinesSheet &p);
  void (*cell)(int arg, const SheetIn &in, const RowSrc &x, size_t t, LinesSheet &p, SheetCell *out);
  void (*tip)(const LinesSheet &p, size_t t, int k);
  bool view; // 格读区间视图 (LinesView)
};
// 列 c 追加进表 (名次方向 good, 见 LinesSheet)
void put_col(LinesSheet &p, const SheetCol &c, int good = 0) { p.cols.push_back(c), p.good.push_back(good); }
// 自选组表上一行: 项数 + 找不到行的自选键 (lost; 点 = 一并移出)
void watch_bar(LinesState &ui, size_t n, const std::vector<std::string> &lost) {
  ImGui::TextDisabled("%zu 项", n);
  if (ImGui::IsItemHovered())
    tip("自选 = 星列 / 名格右键加入的篮子行与成分行; 新加的排末尾, 原序下左键 / 中键拖动调序\n"
        "• 全局一份 (%s), 与组合无关, 各页同一份\n"
        "• 与原行同一份选中 / 展开 (篮子行照样 ▸ 展开); 数值列底色 = 自选之间名次",
        disk::path(disk::WatchFile).string().c_str());
  if (lost.empty())
    return;
  ImGui::SameLine();
  std::string keys;
  for (const std::string &w : lost)
    keys += "\n• " + w;
  if (ImGui::SmallButton(("移出失效 " + std::to_string(lost.size())).c_str())) {
    std::erase_if(ui.watch, [&](const std::string &w) { return std::ranges::find(lost, w) != lost.end(); });
    SaveList(disk::WatchFile, "watch", ui.watch);
  }
  if (ImGui::IsItemHovered())
    tip("找不到行的自选键 (概念换快照没了 / 代码不在资产轴), 点 = 一并移出:%s", keys.c_str());
}
// 组 g 右表列出的行: 有过滤条的组 (kGroupDefs::filter) = 过过滤条的 ∪ 选中的 (on) ∪ 展开的 (表上画过滤条), 其余组全列 (自选组表上画项数)
template <class On>
std::vector<size_t> listing(LinesState &ui, const LinesSheet &ps, const LinesDerived &d, int g, const On &on) {
  const bool filter = kGroupDefs[g].filter;
  std::vector<size_t> o;
  const size_t n = ps.R;
  for (size_t r = 0; r < n; ++r)
    if (!filter || on(r) || d.row(ps.at[r]).id == ui.pick.open || passes(ui.filter[g], ps.today[r]))
      o.push_back(r);
  if (filter)
    filter_bar(ui.filter[g], o.size(), n);
  else if (g == kGroupWatch)
    watch_bar(ui, n, d.watch_lost);
  return o;
}
// 段: 当日四列的前 n 列 (NAV / FLOW = 四列, VAL = 只数 / 总市值; 不排名次)
void today_cols(int n, const SheetIn &, LinesSheet &p) {
  for (int k = 0; k < n; ++k)
    put_col(p, kTodayCols[k]);
}
void today_cell(int n, const SheetIn &, const RowSrc &x, size_t t, LinesSheet &p, SheetCell *out) {
  SheetCell c[kTodays];
  today_cells(p.today[t], c);
  if (x.row->ref.is(Quote::kStock))
    c[kTodayMembers] = board_cell(x);
  std::copy_n(c, n, out);
}
void today_hover(const LinesSheet &p, size_t t, int k) { today_tip(p.today[t], k); }

// 近况段 (不随区间; Recent)
enum RecentCol : int { kRecentChg,
                       kRecentMa5 };
constexpr int kRecents = 2;
const SheetCol kRecentCols[kRecents] = {
    {"涨幅", "涨幅 = 当日涨跌幅\n"
             "• 算法: 最新一日收盘 / 前收 − 1\n"
             "• 数据: 篮子 = Market 篮子历史 (当日接上 = 新浪快照合成, 否则 all.bar 末日); 成分行 = 个股同一查法 (价格库日脊末段 + 新浪当日); 因子 / 策略 = 净值末点\n"
             "• 显示: 百分比两位, 按正负着色\n"
             "• 适用: 全部组 + 成分行; 不随区间"},
    {"Δ5日线", "Δ5日线 = 对 5 日均线的偏离\n"
               "• 算法: 最新一日收盘 / MA5 (含当日) − 1\n"
               "• 数据: 篮子 = Market 篮子历史 (当日接上 = 新浪快照合成, 否则 all.bar 末日); 成分行 = 个股同一查法; 因子 / 策略 = 净值末 5 点\n"
               "• 显示: 百分比两位, 按正负着色\n"
               "• 适用: 全部组 + 成分行; 不随区间"},
};
// 右段 [NavNum]
constexpr const char *kNavNumFmt[kNavNums] = {"%+.1f%%", "%+.1f%%", "%+.2f", "%.1f倍"};
const SheetCol kNavNumCols[kNavNums] = {
    {"可成交", "可成交 = 可成交线区间年化\n"
               "• 算法: 区间起点归一, 按区间复利年化\n"
               "• 数据: 篮子 = 标签指数 (收盘封板不建仓 / 平仓顺延); 因子 / 策略 = 有冲击净值; 成分行 = 后复权收盘\n"
               "• 显示: 百分比一位, 底色 = 组内名次 (高绿 → 低红; 成分行 = 成分之间)\n"
               "• 适用: 全部组 + 成分行; 随区间"},
    {"理想", "理想 = 理想线区间年化\n"
             "• 算法: 区间起点归一, 按区间复利年化\n"
             "• 数据: 篮子 = 价格指数 (成员 / 权重取前一日收盘, 不看可成交); 因子 / 策略 = 无冲击净值; 成分行 = 后复权收盘 (同可成交列)\n"
             "• 显示: 百分比一位, 底色 = 组内名次 (高绿 → 低红; 成分行 = 成分之间)\n"
             "• 适用: 全部组 + 成分行; 随区间"},
    {"夏普", "夏普 = 可成交线区间夏普\n"
             "• 算法: 区间内日收益 mean / sd × √每年交易日\n"
             "• 数据: 篮子 = 标签指数; 因子 / 策略 = 有冲击净值; 成分行 = 后复权收盘\n"
             "• 显示: 两位小数, 底色 = 组内名次 (高绿 → 低红; 成分行 = 成分之间)\n"
             "• 适用: 全部组 + 成分行; 随区间"},
    {"年换手", "年换手 = 单边年换手\n"
               "• 算法: 自首次建仓起的日均增仓量 × 每年交易日 (倍/年)\n"
               "• 数据: 篮子 = 成分增仓 Σ (w − 漂移后上一成分日 w)⁺ (再平衡 + 成分进出); 因子 = G20 多头增仓量; 策略 = 各因子按当日份额加权 (不计因子间对冲)\n"
               "• 显示: 一位小数 + 倍, 底色 = 组内名次 (低绿 → 高红)\n"
               "• 适用: 全部组; 成分行 -; 不随区间"},
};
void recent_cells(const Recent &x, SheetCell *out) { out[kRecentChg] = signed_cell(x.chg), out[kRecentMa5] = signed_cell(x.ma5); }
// 段: 近况 (recent_row; 不排名次)
void recent_cols(int, const SheetIn &, LinesSheet &p) {
  for (const SheetCol &c : kRecentCols)
    put_col(p, c);
}
void recent_cell(int, const SheetIn &, const RowSrc &x, size_t, LinesSheet &, SheetCell *out) { recent_cells(recent_row(x), out); }
// 段: NAV 数值列 (LinesView::num) 里位集 mask 的列; 名次 = kNavGood (好绿 → 差红)
void num_cols(int mask, const SheetIn &, LinesSheet &p) {
  for (int k = 0; k < kNavNums; ++k)
    if (mask >> k & 1)
      put_col(p, kNavNumCols[k], kNavGood[k]);
}
void num_cell(int mask, const SheetIn &in, const RowSrc &x, size_t, LinesSheet &, SheetCell *out) {
  for (int k = 0; k < kNavNums; ++k)
    if (mask >> k & 1)
      *out++ = value_cell(in.v.num[x.at][k], kNavNumFmt[k]);
}
// 各口估值分位段 [PoolVal]: 区间末各口的估值分位, 底色 = 同组同口内的截面名次 (低绿 → 高红); 说明同一模板, 估值口只换分子 / 负值口径, 两融口只换余额
const std::array<SheetCol, kPoolVals> kValCols = [] {
  constexpr const char *num[kValRz] = {"归母净利TTM", "归母普通股权益MRQ", "营业总收入TTM", "经营现金流TTM", "近4季报告期税前分红"};
  constexpr const char *neg[kValRz] = {"亏损计负", "负权益计负", "无收入计 0", "负现金流计负", "不分红计 0"};
  std::array<SheetCol, kPoolVals> o;
  for (int b = 0; b < kPoolVals; ++b) {
    char s[1024];
    if (margin_val(b))
      std::snprintf(s, sizeof(s),
                    "%s分位 = %s余额占比 (%s余额 / 总市值) 的分位\n"
                    "• 算法: 区间末日占比在过去 N 年 (类别条旁滑条, 与 VAL 同一份) 窗内的加权分位; 高 = 占比高\n"
                    "• 数据: 个股 %s余额 / 总市值 按篮子权重平均 (.加 = Σ余额 / Σ总市值, .等 = 成分个股占比的算术平均; 非两融标的计 0); 余额 = T 日盘后两融明细, 成分 / 股本取当日适用\n"
                    "• 显示: 分位百分比, 底色 = 组内同口名次 (低绿 → 高红); 当前占比 / 余额看主图图例\n"
                    "• 成分行: 该股本只 %s余额 / 总市值 同式的分位, 底色 = 成分之间同口名次; 非两融标的 -\n"
                    "• 适用: 指数 / 行业 / 概念 / 自选 + 成分行; 随区间末日, 两融史不满 1 年 → -",
                    kVal[b].name, kVal[b].name, kVal[b].name, kVal[b].name, kVal[b].name);
    else
      std::snprintf(s, sizeof(s),
                    "%s = %s 倒数 (%s / 总市值) 的估值分位\n"
                    "• 算法: 区间末日 %s 在过去 N 年 (类别条旁滑条) 窗内的加权分位; 收益率越低越贵 (高 = 贵, ≤ 0 排最贵端)\n"
                    "• 数据: 分子 = %s (%s); .加 = Σ分子 / Σ总市值, .等 = 成分 %s 的算术平均; 成分 / 财务取当日适用 (无前视)\n"
                    "• 显示: 分位百分比, 底色 = 组内同口名次 (便宜绿 → 贵红); 绝对值看主图 Band 图例\n"
                    "• 成分行: 该股本只 %s (%s / 该股总市值) 同式的分位, 底色 = 成分之间同口名次\n"
                    "• 适用: 指数 / 行业 / 概念 / 自选 + 成分行; 随区间末日, 估值史不满 1 年 → -",
                    kVal[b].name, kVal[b].inv, num[b], kVal[b].name, num[b], neg[b], kVal[b].name, kVal[b].name, num[b]);
    o[static_cast<size_t>(b)] = {margin_val(b) ? std::string(kVal[b].name) + "分位" : std::string(kVal[b].name), s};
  }
  return o;
}();
// 段: 口集 kValSets[s] 各口估值分位 (LinesView::pct); 名次 = 低好 (便宜 / 占比低)
void val_cols(int s, const SheetIn &, LinesSheet &p) {
  for (int b = kValSets[s].lo; b < kValSets[s].hi; ++b)
    put_col(p, kValCols[static_cast<size_t>(b)], -1);
}
void val_cell(int s, const SheetIn &in, const RowSrc &x, size_t, LinesSheet &, SheetCell *out) {
  for (int b = kValSets[s].lo; b < kValSets[s].hi; ++b)
    *out++ = value_cell(in.v.pct[x.at][b], "%.0f%%");
}
// MARGIN 区间末数段 [MarginNum]: 总市值 | 融资 / 融券余额 (不着色) | 融资 / 融券占比 (底色 = 组内名次, 低绿 → 高红)
const std::array<SheetCol, kMarginNums> kMarginCols = [] {
  std::array<SheetCol, kMarginNums> o;
  o[kMarCap] = {"市值", "市值 = 区间末成分总市值\n"
                        "• 算法: Σ 成分 收盘 × 当日适用总股本 (成分之和, 不看权重: .等 / .加 同值)\n"
                        "• 数据: 篮子账 (成分 = 当日持仓, 同 VAL); 取区间内 (含起点前收日) 末个有市值的日\n"
                        "• 显示: 亿 / 万亿, 不着色\n"
                        "• 成分行: 本只总市值\n"
                        "• 适用: 指数 / 行业 / 概念 / 自选 + 成分行; 随区间末日"};
  for (int j = 0; j < kMarginVals; ++j) {
    const char *n = kVal[kValRz + j].name;
    char s[1024];
    std::snprintf(s, sizeof(s),
                  "%s = 区间末%s余额\n"
                  "• 算法: Σ 成分 %s余额 (成分之和, 不看权重: .等 / .加 同值; 非两融标的计 0; 成分全无余额 → -)\n"
                  "• 数据: T 日盘后两融明细 (T+1 盘前可知, 取当日适用); 同市值列的日\n"
                  "• 显示: 亿 / 万亿, 不着色\n"
                  "• 成分行: 本只%s余额; 非两融标的 -\n"
                  "• 适用: 指数 / 行业 / 概念 / 自选 + 成分行; 随区间末日",
                  n, n, n, n);
    o[static_cast<size_t>(kMarBal + j)] = {n, s};
    std::snprintf(s, sizeof(s),
                  "%s占比 = 区间末%s余额占总市值之比\n"
                  "• 算法: 个股 %s余额 / 总市值 按篮子权重平均 (同 VAL): .加 = Σ余额 / Σ总市值 (= %s列 / 市值列), .等 = 成分个股占比的算术平均; 非两融标的计 0\n"
                  "• 数据: 同%s列\n"
                  "• 显示: 百分比, 底色 = 组内名次 (低绿 → 高红); 历史位置看分位列 / 主图 Band\n"
                  "• 成分行: 本只%s余额 / 总市值, 底色 = 成分之间名次\n"
                  "• 适用: 指数 / 行业 / 概念 / 自选 + 成分行; 随区间末日",
                  n, n, n, n, n, n);
    o[static_cast<size_t>(kMarPct + j)] = {std::string(n) + "占比", s};
  }
  return o;
}();
// 段: MARGIN 区间末数 (LinesView::margin); 名次只占比列 (低好)
void margin_cols(int, const SheetIn &, LinesSheet &p) {
  for (int k = 0; k < kMarginNums; ++k)
    put_col(p, kMarginCols[static_cast<size_t>(k)], k >= kMarPct ? -1 : 0);
}
void margin_cell(int, const SheetIn &in, const RowSrc &x, size_t, LinesSheet &, SheetCell *out) {
  const std::array<double, kMarginNums> &m = in.v.margin[x.at];
  const ImVec4 &txt = ImGui::GetStyleColorVec4(ImGuiCol_Text);
  for (int k = 0; k < kMarPct; ++k)
    out[k] = sheet_cell(m[static_cast<size_t>(k)], txt, "%s", yi_text(m[static_cast<size_t>(k)]).c_str());
  for (int j = 0; j < kMarginVals; ++j) {
    char f[16];
    std::snprintf(f, sizeof(f), "%%.%df%%%%", kVal[kValRz + j].prec);
    out[kMarPct + j] = value_cell(100.0 * m[static_cast<size_t>(kMarPct + j)], f);
  }
}
// 资金流段: 日轴各日 (MM-DD) 净流入占当日成交额 | 档内合计净流入 (亿) | 合计占比; 按正负着色, 悬停格看净流入 / 成交额
// 列: 一日 (表头 = 该日 MM-DD, 拼在说明前) / 合计两列
const std::string kFlowDayTip = " = 该日资金流入占成交额\n"
                                "• 算法: 净流入 / 成交额; 净流入 = Σ 成分 Σ 分钟 ± 该分钟额 (分钟涨跌法; 成分行 = 本只): 收 > 上一分钟收 (首分钟对昨收) 记 +, < 记 −, 平随上一分钟\n"
                                "• 数据: 当日 = 新浪快照合成 (实时); 历史日 = all.bar 库 L_1min (其后至基本面末日 = bar1m) 合成; 成分之和不加权;\n"
                                "  首根 09:31 (开盘集合竞价) / 末根 15:00 (收盘集合竞价) 按图左上角 开收盘 开关计入 (默认不计)\n"
                                "• 显示: 百分比两位, 按正负着色; 悬停格看净流入 / 成交额; 该日无分钟根 → -\n"
                                "• 适用: 指数 / 行业 / 概念 / 自选 + 成分行 (选中的 = 个股历史各日齐; 其余只当日, 历史日 -); 随档位 (日内 / 2日 … 5日)";
const SheetCol kFlowSumCols[2] = {
    {"净流入", "净流入 = 档内合计净流入\n"
               "• 算法: 日轴各日净流入之和 (各日同上列)\n"
               "• 数据: 同各日列\n"
               "• 显示: 亿 / 万亿带符号, 按正负着色; 悬停格看成交额\n"
               "• 适用: 指数 / 行业 / 概念 / 自选; 成分行同各日列 (未选中的只档位 = 日内); 随档位"},
    {"占比", "占比 = 档内合计净流入占合计成交额\n"
             "• 算法: Σ 各日净流入 / Σ 各日成交额 (左图占比的分母是近 5 日日均成交额, 两者不同)\n"
             "• 数据: 同各日列\n"
             "• 显示: 百分比两位, 按正负着色; 悬停格看净流入 / 成交额\n"
             "• 适用: 指数 / 行业 / 概念 / 自选; 成分行同各日列 (未选中的只档位 = 日内); 随档位"},
};
// 一段的净流入占成交额 (无根 → NaN)
double flow_pct(const Flow &x) { return x.amount > 0 ? x.net / x.amount : kNaN; }
// 段: 日轴各日净流入占比 + 档内合计两列 (Source::flow_of, 篮子 / 个股同一条; 不排名次); 各行流水记进 p.flow[行] (末项 = 合计; 悬停看金额)
void flow_cols(int, const SheetIn &in, LinesSheet &p) {
  assert(in.kind == kOverlayFlow && "资金流段的日轴 = 资金流叠加图的");
  for (const misc::Ymd day : in.days) {
    char t[16];
    std::snprintf(t, sizeof(t), "%02d-%02d", day / 100 % 100, day % 100);
    put_col(p, {t, t + kFlowDayTip});
  }
  for (const SheetCol &c : kFlowSumCols)
    put_col(p, c);
}
// 有历史 → 无根的日即无成交 (合计照算); 只当日 → 各日都有根才算合计; 无行情键的行 (自选里的账户行) 全空
void flow_cell(int, const SheetIn &in, const RowSrc &x, size_t t, LinesSheet &p, SheetCell *out) {
  const size_t nd = in.days.size();
  std::vector<Flow> fl(nd);
  bool whole = false;
  if (x.row->ref.ok()) {
    for (size_t k = 0; k < nd; ++k)
      fl[k] = x.src.flow_of(in.days[k], in.ends);
    whole = x.src.se || std::ranges::all_of(fl, [](const Flow &y) { return y.amount > 0; });
  }
  Flow sum;
  if (whole)
    for (const Flow &y : fl)
      sum.net += y.net, sum.amount += y.amount;
  fl.push_back(sum);
  for (size_t k = 0; k < nd; ++k)
    out[k] = signed_cell(flow_pct(fl[k]));
  const double net = sum.amount > 0 ? sum.net / 1e8 : kNaN;
  out[nd] = sheet_cell(net, tint(net, 0.0), "%s", yi_text(net, true).c_str());
  out[nd + 1] = signed_cell(flow_pct(sum));
  p.flow[t] = std::move(fl);
}
void flow_hover(const LinesSheet &p, size_t t, int k) {
  const std::vector<Flow> &fl = p.flow[t];
  const Flow &x = fl[std::min(static_cast<size_t>(k), fl.size() - 1)]; // 合计两列同一段
  if (x.amount > 0)
    tip("净流入 %s / 成交额 %s = %+.2f%%", money_text(x.net, true).c_str(), money_text(x.amount).c_str(), 100.0 * x.net / x.amount);
}

// 段表 [SegKind]
constexpr SegOps kSegOps[kSegKinds] = {
    {recent_cols, recent_cell, nullptr, false},
    {today_cols, today_cell, today_hover, false},
    {num_cols, num_cell, nullptr, true},
    {val_cols, val_cell, nullptr, true},
    {margin_cols, margin_cell, nullptr, true},
    {flow_cols, flow_cell, flow_hover, false},
};
// 页 page 的各段依次 f(段, 段号)
template <class F>
void for_segs(int page, F &&f) {
  int j = 0;
  for (const SegDef &s : kPageDefs[page].segs)
    if (s.kind != kSegNone)
      f(s, j++);
}

// 表行 t (源 x) 的各段依次填格; only_view = 只填读视图的段
void fill_row(int page, const SheetIn &in, const RowSrc &x, size_t t, bool only_view, LinesSheet &ps) {
  SheetCell *out = ps.cells.data() + t * ps.nc();
  for_segs(page, [&](const SegDef &s, int j) {
    if (!only_view || kSegOps[s.kind].view)
      kSegOps[s.kind].cell(s.arg, in, x, t, ps, out);
    out += ps.seg_n[static_cast<size_t>(j)];
  });
}
// 逐列 (good ≠ 0; 恰是读视图的段的列) 在两块 (组内行 [0, R) / 成分行 [R, n)) 各排名次
void rank_cols(LinesSheet &ps) {
  const size_t n = ps.at.size(), nc = ps.nc(), block[] = {0, ps.R, n};
  for (size_t c = 0; c < nc; ++c)
    if (ps.good[c])
      for (size_t b = 0; b + 1 < std::size(block); ++b) {
        SheetCell *col = ps.cells.data() + block[b] * nc + c;
        rank_by(block[b + 1] - block[b], ps.good[c], [&](size_t i) { return col[i * nc].key; }, [&](size_t i, double u) { col[i * nc].rank = u; });
      }
}
// 组 g 的列与格 (ui.sheet[page]; 两级同 ASSET 资产表): 键 (区间无关的来源 + 叠加图口径) 变 → 整表重填: 列 = 各段依次;
// 表行 = 组内行 + 展开行在本组时其下的成分行 (成分组前 n_cons 行); 逐表行: 源 → 当日 + 各段依次填格, 走势列清空 (画到再算);
// 否则视图变 → 只重填读视图的段. 填过即重排名次
LinesSheet &sheet_of(const LinesCtx &c, int g, const SheetIn &in) {
  LinesState &ui = c.ui;
  const LinesDerived &d = c.d;
  const Quote::Frame *f = c.mk ? &c.mk->now() : nullptr;
  const LinesSheetKey k{g, ui.der.gen, ui.live.gen, c.infos.size(), in.days, in.ends, in.unit, in.clock24, ImGui::GetFontSize(), ImGui::GetColorU32(ImGuiCol_Text)};
  const Quote::Census *bt = d.census();
  Stage<LinesSheetKey, LinesSheet> &st = ui.sheet[c.page];
  const bool full = st.update(k, [&](LinesSheet &ps) {
    ps = {};
    for_segs(c.page, [&](const SegDef &s, int) {
      const size_t n0 = ps.nc();
      kSegOps[s.kind].cols(s.arg, in, ps);
      ps.seg_n.push_back(static_cast<int>(ps.nc() - n0));
    });
    ps.at = d.group[g];
    ps.R = ps.at.size();
    if (std::ranges::any_of(d.group[g], [&](int i) { return d.row(i).id == ui.pick.open; }))
      ps.at.insert(ps.at.end(), d.group[kGroupKid].begin(), d.group[kGroupKid].begin() + static_cast<std::ptrdiff_t>(d.n_cons));
    const size_t n = ps.at.size();
    ps.flow.assign(n, {});
    ps.spark.assign(n, {});
    ps.cells.assign(n * ps.nc(), {});
    for (size_t t = 0; t < n; ++t) {
      const RowSrc x = src_of(f, c.infos, d, ps.at[t]);
      ps.today.push_back(today_of(bt, d.hold.get(), f ? f->live.get() : nullptr, x));
      fill_row(c.page, in, x, t, false, ps);
    }
  });
  LinesSheet &ps = st.val;
  if (!full && ps.view == ui.view.gen)
    return ps;
  if (!full)
    for (size_t t = 0; t < ps.at.size(); ++t)
      fill_row(c.page, in, src_of(f, c.infos, d, ps.at[t]), t, true, ps);
  ps.view = ui.view.gen;
  rank_cols(ps);
  return ps;
}
// 名列 [LinesPage] (表头 "名" + 页表的名列说明)
const std::array<SheetCol, kPages> kNameCols = [] {
  std::array<SheetCol, kPages> o;
  for (int p = 0; p < kPages; ++p)
    o[static_cast<size_t>(p)] = {"名", kPageDefs[p].name_tip};
  return o;
}();
// 走势列 [OverlayKind] (表头 "走势" + 说明; 线 = 本页叠加图的, 见 PageDef::spark)
const SheetCol kSparkCols[kOverlays] = {
    {"走势", "走势 = 该行在日内栏里的那条线 (涨跌幅) 的迷你图\n"
             "• 算法: 收盘对日轴首日前收的涨跌幅 (同日内栏; 各日前复权到末日), 缺口按估值连上\n"
             "• 数据: 日轴 = NAV 日内栏的档 (日内 / 2日 … 5日, 各页同一份); 历史日 = 价格库日脊末段的分钟根 (选中的行 = 分钟全史), 当日 = 新浪快照合成\n"
             "• 显示: 0 轴 (首日前收) 居中, 各日按当天开盘价分红绿 (高于开盘红 / 低于绿, 淡横线标开盘), 按本行最大振幅缩放; 日界淡竖线; 横轴随日内栏 24h 开关 (同日内栏: 外盘 = 原始根, A 股各侧休市处持平)\n"
             "• 排序: 按线末值 (= 日轴内累计涨跌幅)\n"
             "• 适用: 有行情的行 (篮子 / 成分 / 账户 / 外盘); 因子 / 策略无"},
    {"走势", "走势 = 该行在 FLOW 图里的那条线 (累计净流入) 的迷你图\n"
             "• 算法: 自日轴首日首根起逐分钟累计的净流入 (分钟涨跌法, 同 FLOW 图), 止于首个缺口\n"
             "• 数据: 日轴 = FLOW 图的档 (日内 / 2日 … 5日); 开收盘 / 单位同图左上角开关; 历史日 = 价格库日脊末段的分钟根 (选中的行 = 分钟全史), 当日 = 新浪快照合成\n"
             "• 显示: 0 轴居中, 各日按当天起点 (前一日末累计) 分红绿 (当日净流入红 / 净流出绿), 按本行最大幅度缩放; 日界淡竖线\n"
             "• 排序: 按线末值 (= 日轴内累计净流入)\n"
             "• 适用: 指数 / 行业 / 概念 / 自选 + 成分行"},
};
// 页 page 的右表 (各页同一条; 组 = 类别条选中的): 列与格 (sheet_of) → 列出 (listing) → 画 (sheet: 点表行 = 按页的选中方式选 / 取消,
// 悬停数值格 → 所在段的 tip; 可见的走势格画到才算)
void table(const LinesCtx &c, const SheetIn &in) {
  LinesState &ui = c.ui;
  const LinesDerived &d = c.d;
  const int page = c.page, g = ui.cat[page];
  LinesSheet &ps = sheet_of(c, g, in);
  const auto on = [&](size_t t) { return picked(ui, page, d.row(ps.at[t])); };
  const std::vector<size_t> order = listing(ui, ps, d, g, on);
  const std::string id = std::string("##lines_") + c.pd.name; // 右表 ID
  ImGui::PushID(static_cast<int>(ps.nc()));                   // 列数可变 (资金流段随档位)
  sheet(
      id.c_str(), kNameCols[static_cast<size_t>(page)], c.pd.weigh(), kSparkCols[in.kind], ui, d, g, order, ps, on,
      [&](size_t t) { pick(ui, page, d.row(ps.at[t])); },
      [&](size_t t, int k) {
        for_segs(page, [&](const SegDef &s, int j) {
          const int n = ps.seg_n[static_cast<size_t>(j)];
          if (k >= 0 && k < n && kSegOps[s.kind].tip)
            kSegOps[s.kind].tip(ps, t, k);
          k -= n;
        });
      },
      [&](size_t t) { SparkCell(ps.spark[t], in.kind, c.mk, ui.overlay, in.days, d.row(ps.at[t]).ref); },
      [&](size_t t) { // 走势列的排序键: 先把该行的线算齐 (排序时全表都算)
        SparkFill(ps.spark[t], in.kind, c.mk, ui.overlay, in.days, d.row(ps.at[t]).ref);
        return SparkLast(ps.spark[t]);
      });
  ImGui::PopID();
}

// ---- 类别条旁的页件 (PageTool): 日内栏开关 / Band 滚动窗滑条 ----
void page_tool(PageTool t, LinesState &ui) {
  if (t == kToolNone)
    return;
  ImGui::SameLine();
  ImGui::TextDisabled("|");
  ImGui::SameLine();
  switch (t) {
  case kToolNone:
    break;
  case kToolIntraday:
    if (toggle_button("日内", ui.intraday))
      ui.intraday = !ui.intraday;
    if (ImGui::IsItemHovered())
      tip("日内栏开关: 主图上方 (日内 : 主图 = 1 : 2, 上下分) 叠加选中的指数 / 行业 / 概念 / 成分行的日内收盘线 (同主图线色); 因子 / 策略无日内\n"
          "• y = 对首日前收的涨跌幅, 横网格的涨跌幅小字标在右内壁; 悬停看十字光标处时刻 / 涨跌幅与该分钟各条读数\n"
          "• 只选一行: 另带现价十字 (虚线, 标涨跌幅 / 时刻)\n"
          "• 篮子 = Market 篮子历史: all.bar 库合成历史, 当日由新浪快照合成; 档位 日内 / 2日 … 5日 (右表走势列同档) + 24h 开关叠在图左上角");
    ImGui::SameLine();
    if (toggle_button("交易", ui.trades))
      ui.trades = !ui.trades;
    if (ImGui::IsItemHovered())
      tip("日内栏与主图的账户线上叠成交点 (要选中账户行): 账本的历史成交 (Live「更新资金流水」同拉) + 券商今日成交 (Live 连着券商)\n"
          "• 日内栏 5 分钟一档、主图 30 分钟一档 (成交时刻所在的分钟根, 竞价并入首根), 档内同只多笔合并\n"
          "• 净买红 ▲ / 净卖绿 ▼, 大小随该档买卖总额 (按图内最大); 鼠标靠近一点看该档各只的买 / 卖额与股数");
    return;
  case kToolBandYears:
    ImGui::SetNextItemWidth(ImGui::CalcTextSize("Band 滚动窗 00 年").x + 2.0f * ImGui::GetStyle().FramePadding.x);
    ImGui::SliderInt("##pf_band_years", &ui.band_years, 1, kBandYearsMax, "Band 滚动窗 %d 年", ImGuiSliderFlags_AlwaysClamp);
    if (ImGui::IsItemHovered())
      tip("Band 分位的滚动窗 N 年 (整年; VAL / MARGIN / CTA 同一份): 每日取过去 N 年的收益率 / 两融占比加权分位");
    return;
  }
  assert(false && "未知页件");
}

} // namespace

void RenderLinesSheet(const LinesCtx &c) {
  LinesState &ui = c.ui;
  const PageDef &pd = c.pd;
  const Quote::QuoteHub *mk = c.mk;
  group_bar(pd, ui.cat[c.page]);
  page_tool(pd.tool, ui);
  ImGui::SameLine();
  ImGui::TextColored(kHead, pd.pick == kPickMany ? "(点行 = 画)" : "(单选)");
  if (ImGui::IsItemHovered())
    tip("%s", pd.hint);
  const OverlayKind kind = pd.spark(); // 走势列 (+ 资金流段) 的日轴 = 该叠加图的 (行情未起 = 空)
  const std::vector<misc::Ymd> days = mk ? OverlayDays(kind, *mk, ui.overlay) : std::vector<misc::Ymd>{};
  const bool flow = kind == kOverlayFlow;
  table(c, {c.d, c.v, kind, days, flow && ui.overlay.flow_ends, flow ? ui.overlay.flow_unit : 0, OverlayClock24(kind, ui.overlay)});
}

} // namespace GUI::Market