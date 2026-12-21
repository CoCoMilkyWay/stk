// Beta→Style: 左 = 参数网格条 + 状态 / 选池改动 + 累计中位夏普图 + 区间条, 右 = 风格表 (点开 = 跑该风格的网格, 其下列各组绩效, 点行选池) — 见头文件
#include "beta/gui/TabStyle.hpp"

#include "base/Date.hpp"
#include "base/text/Format.hpp"
#include "disk/Disk.hpp"
#include "features/gui/PoolTip.hpp"
#include "features/schema/Levels.hpp" // kMaxPools
#include "features/store/Lib.hpp"     // pool_def / kAllAPool (全A 基准)
#include "imgui.h"
#include "implot.h"
#include "kit/Task.hpp"          // status_color
#include "kit/chart/DayAxis.hpp" // range_bar; 经 Chart.hpp: draw_end_tags, 经 Palette.hpp: 色
#include "kit/chart/HoverSync.hpp"
#include "kit/table/Sheet.hpp" // rank_by
#include "kit/widget/Kit.hpp"
#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <initializer_list>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace beta::gui {

namespace {

using features::pool::Spec;

constexpr ImVec4 kBenchCol(0.6f, 0.6f, 0.6f, 1.0f), kNoneCol(0.5f, 0.5f, 0.5f, 1.0f);
constexpr ImVec4 kPairCol[2] = {{0.30f, 0.65f, 1.00f, 1.0f}, {1.00f, 0.55f, 0.15f, 1.0f}}; // 二元维的两色
constexpr float kIdleA = 0.4f;                                                             // 未选线的不透明度
constexpr float kFadeA = 0.12f;                                                            // 悬停网格取值时, 其余线的不透明度
constexpr float kTagScale = 0.85f;                                                         // 线尾小字字号
constexpr float kHeadScale = 0.8f;                                                         // 右表表头字号 (表头常比数值宽, 定列宽)
constexpr size_t kIdlePts = 200000;                                                        // 未选线合计画点上限 (超了按等步长抽点; 有选池态 / 悬停的线画全点)
constexpr float kRangeH = 90.0f;                                                           // 区间条高 (同 Market 行情页)
constexpr size_t kLateDays = 21;                                                           // 晚起: 首个有仓日晚于区间起点与本风格最早建仓 这么多交易日 (一个月)

constexpr const char *kStyleTip =
    "Style = 风格篮子的参数优选 (beta 收益): 选哪组参数做子池\n"
    "• 右表 = 风格 (一列排序键; 名后 = 落地 / 选中的池数), 点一行打开: 按左上参数网格逐组选池回测, 其下列各组的绩效\n"
    "• 网格各维多选, 组 = 笛卡尔积\n"
    "  · 单选维 (每组取一个): 端 (按风格键取低端 / 高端) · 只数 (在端头取前 N) · 周期 (日 = 每日重选 / 周 = 按上周末重选, 权随价漂移) · 权重 (等权 / 总市值加权); 缺省全勾\n"
    "  · 划分维: ST / 板块 / 融资 = 各按一列把在市 A 股分成互斥的类; 勾选的类各自一组 + 勾选的并一组 (全勾时即全, 不切; 不另测全, 未勾的类始终剔除); 缺省全勾\n"
    "  · 过滤维 (次新 / 预警, 不互斥; 下拉多选): 勾选的项各自一组 + 勾选的合一组 + 不剔; 缺省全勾\n"
    "  · 切片 = 各划分维之交 − 过滤项; 在市固定剔次日停牌 / 申万一级行业未知\n"
    "• 网格按钮: 按下色 = 勾; 左键 = 翻转 (单选维至少留一个), 右键 = 只留它 (已只留它 = 该维全开)\n"
    "• 名 = 风格端.只数.周期.权重.ST.板块.融资.过滤 (集合维的段 = 各类 / 项以 + 连; 灰段 = 不起作用: 全 / 不剔); 全程切片为空的组不列\n"
    "• 键覆盖率 (切片内有键的占比) < 80% 的行不建仓: 键未到齐 (如 β 要 156 周历史, 早年财报缺) 时不按残缺截面选\n"
    "• 篮子 = 源行收盘按键选成员, 持有于其后交易日 (无前视); 收益 = 后复权收盘, 不看可成交\n"
    "• 全市场 = 无键, 切片内在市全取 (端 / 只数不起作用), 板块等指数即此; 全A = 全市场不切 (等权 / 加权两池, 行情页同一条), 钉在池表首, 点选不动\n"
    "• 滚动窗 = 以每日收尾的满一年 (自建仓 / 区间起点满一年起): 年化 / 夏普 各取全部窗的平均与中位\n"
    "• 打分 = 夏普分位: 逐日把各线的累计中位夏普截面排名成分位, 区间内取平均 (一直靠前的高)\n"
    "  平均 ≈ 全程, 一时的极端行情照样记满; 中位只看多数窗, 吃老本的参数压不上来\n"
    "• 点表行 / 图上的线 = 选中 ↔ 去掉 (选中的行底色亮; 名色 落地蓝 / 新选橙 / 去掉红; 有选池态的恒在表前); [确认…] 弹窗列出改动, 写 pools.json 即落地并进程内重启, 计算 / 各页随即用新池表\n"
    "• 池表里的池名 = 简称 (风格端 + 只数 + 权重, 如 低β200.等), 同简称按池表序加 A / B / C…; 悬停池名看全部参数\n"
    "• 主图 = 累计中位夏普: 每日 = 自首窗到该日各窗夏普的中位 (末日值 = 右表中位夏普), 任一日的截面 = 到该日为止的名次\n"
    "• 底部区间条 (同行情页) 选回测区间: 右表 / 主图只算区间内 (起点 = 1), 只重算绩效\n"
    "• [含晚起]: 缺省不列首个有仓日晚于区间起点与本风格最早建仓一个月以上的组 (如纯科创板), 名次只在列出的线内排\n"
    "  键要历史时整个风格同晚 (如 β 156 周), 不算晚起\n"
    "• 线色 = 中位夏普名次 (绿好 → 红差); 悬停网格条某一维 = 按该维取值着色 (按钮字色即图例), 看哪个取值整体占优; 悬停到某个取值 = 只亮该取值的线\n"
    "• 细线 = 未选, 粗线 = 落地 / 新选 / 去掉, 灰 = 全A; 悬停图上 / 表行 = 白粗线 + 逐维拆解";

bool has(const std::vector<Spec> &v, const Spec &p) { return std::ranges::find(v, p) != v.end(); }
// 选中 ↔ 去掉 (点表行 / 图上的线同一份); 全A 两池钉住不动
void flip(TabStyleState &s, const Spec &p) {
  if (p == features::pool::all_a(features::pool::kWeightEq) || p == features::pool::all_a(features::pool::kWeightCap))
    return;
  if (has(s.chosen, p))
    std::erase(s.chosen, p);
  else
    s.chosen.push_back(p);
  ++s.pick_gen;
}

// 池在选池表上的态
enum Mark : uint8_t { kMarkNone,  // 未选
                      kMarkGone,  // 落地, 已去掉
                      kMarkKept,  // 落地, 仍选
                      kMarkNew }; // 新选
Mark mark_of(const TabStyleState &s, const Spec &p) {
  const bool l = has(s.landed, p), c = has(s.chosen, p);
  return l && c ? kMarkKept : c ? kMarkNew
                          : l   ? kMarkGone
                                : kMarkNone;
}
ImVec4 mark_col(Mark m) {
  switch (m) {
  case kMarkKept:
    return kit::theme::kAcc;
  case kMarkNew:
    return kit::kStratCol;
  case kMarkGone:
    return kit::status_color(state::TaskStatus::Kind::Error);
  default:
    return ImGui::GetStyleColorVec4(ImGuiCol_Text);
  }
}
constexpr const char *kMarkName[] = {"未选", "落地 → 去掉 (待确认)", "落地", "新选 (待确认)"};

// 风格 st 下的池数
int count_of(const std::vector<Spec> &v, int st) {
  return static_cast<int>(std::ranges::count_if(v, [&](const Spec &p) { return p.style() == st; }));
}

// 绩效列 [StyleCol]: 表头 / 悬停 / 格式 / 显示倍数 / 好的方向 (+1 = 高好)
enum StyleCol : int { kColAnn,
                      kColAnnMed,
                      kColSharpe,
                      kColSharpeMed,
                      kColSharpePct,
                      kColMdd,
                      kColTurn,
                      kStyleCols };
struct ColDef {
  const char *name, *tip, *fmt;
  double scale;
  int better;
};
// 各列只算回测区间内; 滚动窗 = 以每日收尾的满一年; 年 = 基日 (窗起前一日) 到收尾日的日历跨度 / 365.25
constexpr ColDef kCols[kStyleCols] = {
    {"年化平均", "年化平均 = 各滚动窗对数年化 ln(收尾日净值 / 基日净值) / 年 的平均, 换回简单收益 (≈ 区间年化复合)", "%+.1f%%", 100.0, 1},
    {"年化中位", "年化中位 = 各滚动窗年化收益的中位", "%+.1f%%", 100.0, 1},
    {"夏普平均", "夏普平均 = 各滚动窗夏普的平均: 窗内日收益 均值 / 标准差 × √每年交易日 (无风险 0)", "%.2f", 1.0, 1},
    {"夏普中位", "夏普中位 = 各滚动窗夏普的中位 (= 图上累计中位夏普的末日值)\n• 线的缺省色 = 它的组内名次 (绿 = 好 → 红 = 差)", "%.2f", 1.0, 1},
    {"夏普分位",
     "夏普分位 = 区间内逐日的截面分位的平均: 每日把各线 (全部组, 含晚起) 的累计中位夏普 (图上的线) 排名, 最高 = 100% / 最低 = 0%, 再对该线有值的日取平均\n"
     "• 一直靠前的高, 只在末段冲上来的低; 区间条选近 N 年 = 看近 N 年是否一直靠前\n• 打分: 缺省按它降序",
     "%.0f%%", 100.0, 1},
    {"最大回撤", "最大回撤 = 区间内净值自前高 (含区间起点) 的最大跌幅", "%.1f%%", 100.0, -1},
    {"年换手", "年换手 = 区间内年化单边换手 (倍/年): 每次调仓 Σ (目标权 − 漂移后的权)⁺ 累计 / 年\n• 建仓 (在区间内) 计 1; 日频每日回到目标权, 周频两次调仓之间权随价漂移",
     "%.1f", 1.0, -1},
};
constexpr int kColBase = 1; // 表列 = 名 + 绩效列
double col_val(const app::StyleLine &l, int c) {
  const app::StyleStat &t = l.stat;
  const float v[kStyleCols] = {t.ann, t.ann_med, t.sharpe, t.sharpe_med, t.sharpe_pct, t.mdd, t.turn};
  return v[c];
}

// 网格维 = 池参数的维 pool::Dim (风格维由打开的风格定, 不上条); 线在该维的取值 = pool::slot, 网格下可能的取值 = Grid::slots
// 取值槽 v 的色: 按网格展开的取值槽排位分色 (两个 = 蓝 / 橙, 多个 = 色环等分); 不在网格 = 灰
ImVec4 dim_col(uint16_t bits, int v) {
  if (!(bits >> v & 1))
    return kNoneCol;
  const int k = std::popcount(bits), pos = std::popcount(static_cast<unsigned>(bits & ((1u << v) - 1)));
  return k == 2 ? kPairCol[pos] : kit::oklch(kit::kRowL, kit::kRowC, static_cast<float>(pos) / static_cast<float>(k));
}

// ---- 结果派生 (见 TabStyleState): 名随结果, 列出的线 / 名段宽 / 名次 / 画序随 (结果, 晚起), 选池态随选中 ----
void derive(TabStyleState &s, const app::StyleResult &r) {
  const size_t n = r.lines.size();
  if (s.of_gen != r.gen) {
    s.of_gen = r.gen, s.of_late = -1, s.of_pick = 0;
    s.names.resize(n);
    for (size_t i = 0; i < n; ++i)
      s.names[i] = features::pool::name_cn(r.lines[i].spec);
  }
  if (s.of_late != s.late) {
    s.of_late = s.late, s.of_sort.reset();
    size_t base = r.dates.size(); // 各线 (同风格) 最早的首个有仓日
    for (const app::StyleLine &l : r.lines)
      base = std::min(base, l.first);
    s.n_late = 0, s.shown.clear();
    for (size_t i = 0; i < n; ++i) {
      const bool late = r.lines[i].first > std::max(r.d0 + 1, base) + kLateDays;
      s.n_late += late;
      if (s.late || !late)
        s.shown.push_back(static_cast<uint32_t>(i));
    }
    s.slots.fill(0.0f);
    for (const uint32_t i : s.shown) {
      const std::array<features::pool::Part, features::pool::kParts> ps = features::pool::parts(r.lines[i].spec);
      for (int p = 0; p < features::pool::kParts; ++p)
        s.slots[p] = std::max(s.slots[p], ImGui::CalcTextSize(ps[p].cn.c_str()).x / ImGui::GetFontSize());
    }
    s.ranks.assign(n * kStyleCols, std::numeric_limits<float>::quiet_NaN());
    for (int c = 0; c < kStyleCols; ++c)
      kit::rank_by(s.shown.size(), kCols[c].better, [&](size_t k) { return col_val(r.lines[s.shown[k]], c); }, [&](size_t k, double u) { s.ranks[s.shown[k] * kStyleCols + c] = static_cast<float>(u); });
    s.paint = s.shown;
    const auto worse = [&](uint32_t i) { const float u = s.ranks[i * kStyleCols + kColSharpeMed]; return std::isnan(u) ? 2.0f : u; };
    std::ranges::stable_sort(s.paint, [&](uint32_t a, uint32_t b) { return worse(a) > worse(b); });
  }
  if (s.of_pick != s.pick_gen) {
    s.of_pick = s.pick_gen, s.of_sort.reset();
    s.marks.resize(n);
    for (size_t i = 0; i < n; ++i)
      s.marks[i] = mark_of(s, r.lines[i].spec);
  }
}
// 表序: 有选池态的在前 (组), 各自按表头排序 so (表列 0 = 名, 其后 = 绩效列)
void sort_lines(TabStyleState &s, const app::StyleResult &r, const kit::SheetSort &so) {
  if (s.of_sort == so)
    return;
  s.of_sort = so;
  s.order = s.shown;
  sheet_order(s.order, so, [&](uint32_t i) { return so.col < kColBase ? kit::SheetKey(s.names[i]) : kit::SheetKey(col_val(r.lines[i], so.col - kColBase)); }, [&](uint32_t i) { return s.marks[i] == kMarkNone; });
}

// 一维的多选条 (位 i = names[i], toggle_btn 开 = 勾): 左键 = 翻转 (单选维至少留一位, 集合维可全不勾), 右键 = 只留它 (已只留它 = 全开); tips 可空;
// lit = 上帧悬停在这一维 (按钮字色 = 各取值的线色). 返回本帧悬停在这一维; val = 悬停的取值 (不在任一取值上则不动)
bool toggles(TabStyleState &s, int d, const char *const names[], const char *const tips[], int n, int &val) {
  uint16_t bits = s.grid.bits[d];
  const uint16_t hue = s.grid.slots(d), all = static_cast<uint16_t>((1u << n) - 1);
  const bool lit = s.dim == d;
  ImGui::PushID(d);
  ImGui::BeginGroup();
  ImGui::TextDisabled("%s", features::pool::kDimDefs[d].name_cn);
  if (features::pool::is_set(d) && ImGui::IsItemHovered())
    kit::tip(features::pool::kDimDefs[d].kind == features::pool::kKindPart ? "勾选的类各自一组 + 勾选的并一组 (全勾 = 全, 不切)" : "勾选的项各自一组 + 勾选的合一组 + 不剔");
  for (int i = 0; i < n; ++i) {
    ImGui::SameLine(0, i ? 2.0f : -1.0f);
    const uint16_t b = static_cast<uint16_t>(1u << i);
    if (lit)
      ImGui::PushStyleColor(ImGuiCol_Text, dim_col(hue, i));
    ImGui::PushID(i);
    if (kit::toggle_btn(names[i], bits & b) && (bits != b || features::pool::is_set(d)))
      bits ^= b;
    if (ImGui::IsItemClicked(ImGuiMouseButton_Right))
      bits = bits == b ? all : b;
    ImGui::PopID();
    if (lit)
      ImGui::PopStyleColor();
    if (ImGui::IsItemHovered()) {
      val = i;
      if (tips)
        kit::tip("%s", tips[i]);
    }
  }
  ImGui::EndGroup();
  ImGui::PopID();
  s.grid.bits[d] = bits;
  return ImGui::IsItemHovered();
}

// 过滤维的下拉多选 (一项一个勾选框, 可全不勾; 点 = 翻转, 不收起); 框内 = 勾选的项以 + 连 (都不勾 = none_cn); lit / 返回值 / val 同 toggles
bool dropdown(TabStyleState &s, int d, int &val) {
  assert(features::pool::kDimDefs[d].kind == features::pool::kKindFilter);
  const std::span<const features::pool::DimValue> vs = features::pool::kDimDefs[d].values;
  uint16_t bits = s.grid.bits[d];
  const uint16_t hue = s.grid.slots(d);
  const bool lit = s.dim == d;
  const auto cn = [&](size_t i) { return features::pool::value_cn(d, static_cast<int>(i), s.grid.style()); };
  std::string shown, every;
  for (size_t i = 0; i < vs.size(); ++i) {
    if (bits >> i & 1)
      shown += (shown.empty() ? "" : "+") + std::string(cn(i));
    every += (i ? "+" : "") + std::string(cn(i));
  }
  ImGui::PushID(d);
  ImGui::BeginGroup();
  ImGui::TextDisabled("%s", features::pool::kDimDefs[d].name_cn);
  if (ImGui::IsItemHovered())
    kit::tip("勾选的项各自一组 + 勾选的合一组 + 不剔");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(ImGui::CalcTextSize(every.c_str()).x + ImGui::GetFrameHeight() + ImGui::GetStyle().FramePadding.x * 2.0f);
  bool pop = false;
  if (ImGui::BeginCombo("##dd", shown.empty() ? features::pool::none_cn(d) : shown.c_str())) {
    for (size_t i = 0; i < vs.size(); ++i) {
      const uint16_t b = static_cast<uint16_t>(1u << i);
      if (lit)
        ImGui::PushStyleColor(ImGuiCol_Text, dim_col(hue, static_cast<int>(i)));
      if (bool on = bits & b; ImGui::Checkbox(cn(i), &on))
        bits ^= b;
      if (lit)
        ImGui::PopStyleColor();
      if (ImGui::IsItemHovered()) {
        val = static_cast<int>(i);
        kit::tip("%s", vs[i].tip);
      }
    }
    pop = ImGui::IsWindowHovered();
    ImGui::EndCombo();
  }
  ImGui::EndGroup();
  ImGui::PopID();
  s.grid.bits[d] = bits;
  return pop || ImGui::IsItemHovered();
}

// 网格条: 端 / 只数 / 周期 / 权重 / 融资 一行, ST / 板块 / 过滤 (下拉) 一行; 悬停的维 / 取值 → s.dim / s.val (本帧图起按它着色 / 提亮)
void grid_bar(TabStyleState &s) {
  int hover = -1, val = -1;
  // 维表的一维 (取值名 = pool::value_cn, 端名随打开的风格)
  const auto dim = [&](int d) {
    const features::pool::DimDef &df = features::pool::kDimDefs[d];
    int v = -1;
    bool on = false;
    if (df.kind == features::pool::kKindFilter)
      on = dropdown(s, d, v);
    else {
      const char *names[8], *tips[8];
      assert(features::pool::dim_size(d) <= 8);
      for (int i = 0; i < features::pool::dim_size(d); ++i)
        names[i] = features::pool::value_cn(d, i, s.grid.style()), tips[i] = df.values[i].tip;
      on = toggles(s, d, names, tips, features::pool::dim_size(d), v);
    }
    if (on)
      hover = d, val = v;
  };
  const auto line = [&](std::initializer_list<int> ds) {
    bool first = true;
    for (const int d : ds) {
      if (!first)
        ImGui::SameLine(0, 16);
      first = false;
      dim(d);
    }
  };
  line({features::pool::kDimEnd, features::pool::kDimN, features::pool::kDimRebal, features::pool::kDimWeight, features::pool::kDimMargin});
  line({features::pool::kDimSt, features::pool::kDimBoard, features::pool::kDimFilter});
  s.dim = hover, s.val = val;
}

// 状态: 进度 / 算不了的原因 / 结果跨度
void status(const app::StyleService &service, const TabStyleState &s, const app::StyleResult *r, bool fresh) {
  const base::Phase ph = service.phase.load(std::memory_order_acquire);
  const size_t done = service.done.load(std::memory_order_relaxed), total = service.total.load(std::memory_order_relaxed);
  if (s.open < 0)
    ImGui::TextDisabled("右表点开一个风格");
  else if (ph == base::Phase::Loading)
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Busy), "读 all.bar %zu/%zu 日", done, total);
  else if (ph == base::Phase::Running)
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Busy), "回测 %zu/%zu 组", done, total);
  else if (r && !r->lack.empty())
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "%s", r->lack.c_str());
  else if (r && fresh) {
    ImGui::TextDisabled("%s ~ %s  ·  %zu 线  ·  %zu 组空", base::dash(r->dates.front()).c_str(), base::dash(r->dates.back()).c_str(), r->lines.size(),
                        r->empty);
    if (ImGui::IsItemHovered())
      kit::tip("组空 = 切片全程无资产 (如 退市整理 ∩ 科创板 ∩ 融资), 不列");
  } else
    ImGui::TextDisabled("计算中…");
  if (ph == base::Phase::Loading && ImGui::IsItemHovered())
    kit::tip("首次读 all.bar 全部已落盘日的选池原料 (资产态 / 收益 / 市值) 常驻; 换风格只补读该风格的键并逐行排序, 改网格只算新出现的组");
}

// 改动: +新 / −去 [确认…] (弹窗列出改动, 写 pools.json) [撤销]; 返回 本帧落地了新池表
bool changes(TabStyleState &s) {
  std::vector<Spec> add, del;
  for (const Spec &p : s.chosen)
    if (!has(s.landed, p))
      add.push_back(p);
  for (const Spec &p : s.landed)
    if (!has(s.chosen, p))
      del.push_back(p);
  constexpr const char *kModal = "确认选池##style_confirm";
  ImGui::SameLine(0, 16);
  if (add.empty() && del.empty()) {
    ImGui::TextDisabled("选池 %zu (= 落地)", s.landed.size());
    if (ImGui::IsItemHovered())
      kit::tip("落地 = %s", disk::path(disk::PoolsFile).c_str());
  } else {
    ImGui::TextColored(kit::kStratCol, "+%zu", add.size());
    ImGui::SameLine();
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "−%zu", del.size());
    ImGui::SameLine();
    if (ImGui::SmallButton("确认…"))
      ImGui::OpenPopup(kModal);
    ImGui::SameLine();
    if (ImGui::SmallButton("撤销"))
      s.chosen = s.landed, ++s.pick_gen;
    if (ImGui::IsItemHovered())
      kit::tip("选中回到落地");
  }
  if (!ImGui::BeginPopupModal(kModal, nullptr, ImGuiWindowFlags_AlwaysAutoResize))
    return false;
  ImGui::Text("写入 %s: 池表 %zu → %zu (随即进程内重启, 计算 / 各页换用新池表)", disk::path(disk::PoolsFile).c_str(), s.landed.size(), s.chosen.size());
  // 池名 = 新池表序的简称 (同简称加 A/B/C…); 去掉的按旧池表序
  const std::vector<std::string> now = features::pool::aliases(s.chosen), was = features::pool::aliases(s.landed);
  const auto alias = [](const std::vector<Spec> &t, const std::vector<std::string> &a, const Spec &p) { return a[static_cast<size_t>(std::ranges::find(t, p) - t.begin())]; };
  const float lh = ImGui::GetTextLineHeightWithSpacing();
  begin_panel("##style_diff", kit::Tone::Mid, ImVec2(0, std::min(static_cast<float>(add.size() + del.size()) * lh + lh, 24.0f * lh)));
  for (const Spec &p : add) {
    ImGui::TextColored(kit::kStratCol, "+ %s  %s", alias(s.chosen, now, p).c_str(), features::pool::code(p).c_str());
    if (ImGui::IsItemHovered())
      features::gui::pool_tip(p, alias(s.chosen, now, p) + "  " + features::pool::code(p));
  }
  for (const Spec &p : del) {
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "− %s  %s", alias(s.landed, was, p).c_str(), features::pool::code(p).c_str());
    if (ImGui::IsItemHovered())
      features::gui::pool_tip(p, alias(s.landed, was, p) + "  " + features::pool::code(p));
  }
  kit::end_panel();
  const bool fits = s.chosen.size() + 1 <= features::kMaxPools;
  if (!fits)
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "子池至多 %zu 个 (库号 = 池 × 档 是 8 位)", features::kMaxPools - 1);
  ImGui::BeginDisabled(!fits);
  const bool landed = kit::primary("写入", kit::btn_size());
  if (landed) {
    features::pool::save_pools(s.chosen);
    s.landed = s.chosen, ++s.pick_gen;
    ImGui::CloseCurrentPopup();
  }
  ImGui::EndDisabled();
  ImGui::SameLine();
  if (ImGui::Button("取消", kit::btn_size()))
    ImGui::CloseCurrentPopup();
  ImGui::EndPopup();
  return landed;
}

// 线名: 各段占 slots 宽 (字号倍数) 后 "." 连, 上下行对齐; 不起作用的段灰, 其余 = col
void name_text(const app::StyleLine &l, const ImVec4 &col, const std::array<float, features::pool::kParts> &slots) {
  const ImVec4 gray = ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled);
  ImGui::BeginGroup();
  const std::array<features::pool::Part, features::pool::kParts> ps = features::pool::parts(l.spec);
  for (int i = 0; i < features::pool::kParts; ++i) {
    const features::pool::Part &p = ps[i];
    ImGui::TextColored(p.on ? col : gray, "%s", p.cn.c_str());
    if (i + 1 == features::pool::kParts)
      break;
    ImGui::SameLine(0, 0);
    if (const float pad = slots[i] * ImGui::GetFontSize() - ImGui::CalcTextSize(p.cn.c_str()).x; pad > 0.0f) {
      ImGui::Dummy(ImVec2(pad, 0.0f));
      ImGui::SameLine(0, 0);
    }
    ImGui::TextColored(gray, ".");
    ImGui::SameLine(0, 0);
  }
  ImGui::EndGroup();
}

// 一条线的提示: 简称 / 池名 / 选池态 + 逐维拆解
void line_tip(const TabStyleState &s, const app::StyleResult &r, size_t i) {
  const Spec &p = r.lines[i].spec;
  features::gui::pool_tip(p, features::pool::short_cn(p) + "  " + features::pool::code(p) + "  · " + kMarkName[s.marks[i]]);
}

// 累计中位夏普图 (回测区间内, 各线自首个满一年的窗起): 全A 灰; 线色 = 中位夏普名次 (悬停网格维 = 该维取值色, 悬停到取值 = 只亮该取值的线),
// 未选细线 (合计点数超上限按步长抽点), 有选池态的粗线, 悬停白粗线; 点悬停的线 = 选中 ↔ 去掉; 图上悬停的线 → s.sync.plot
void plot(TabStyleState &s, const app::StyleResult &r, const ImVec2 &size) {
  const size_t E = r.d1, n = r.lines.size(); // E = 区间末日 + 1
  if (s.fit_gen != r.gen)
    ImPlot::SetNextAxesToFit();
  s.fit_gen = r.gen;
  if (!ImPlot::BeginPlot("##style_med", size, ImPlotFlags_NoTitle | ImPlotFlags_NoLegend | ImPlotFlags_NoMenus))
    return;
  ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_None, ImPlotAxisFlags_None);
  kit::DayAxis ax = kit::point_days(r.dates); // 日界 = 该日点位 (同区间条的把手)
  setup_day_axis(ax);
  std::vector<kit::EndTag> tags;
  char id[24];
  // 线 l 自首个满一年的窗 (from) 起到区间末日每 step 日一点; tag = 线尾小字 (nullptr = 不标)
  const auto draw = [&](const app::StyleLine &l, const ImVec4 &col, float w, size_t step, const std::string *tag) {
    if (l.from >= E)
      return;
    ImPlot::SetNextLineStyle(col, w);
    ImPlot::PlotLine(id, l.med.data() + l.from, static_cast<int>((E - 1 - l.from) / step + 1), static_cast<double>(step), static_cast<double>(l.from), 0, 0,
                     static_cast<int>(step * sizeof(float)));
    if (tag)
      tags.push_back({ImPlot::PlotToPixels(static_cast<double>(E - 1), l.med[E - 1]), ImGui::ColorConvertFloat4ToU32(col), *tag});
  };
  for (int w = 0; w < features::pool::kWeights; ++w)
    if (r.grid.bits[features::pool::kDimWeight] >> w & 1) {
      const std::string name = features::store::pool_def(features::store::kAllAPool[w]).name_cn;
      std::snprintf(id, sizeof(id), "##bench%d", w);
      draw(r.bench[w], kBenchCol, 1.5f, 1, &name);
    }
  const int k = kit::near_line(s.paint.size(), [&](size_t j, double x) {
    const app::StyleLine &l = r.lines[s.paint[j]];
    const long d = std::lround(x);
    return d >= static_cast<long>(l.from) && d < static_cast<long>(E) ? static_cast<double>(l.med[static_cast<size_t>(d)])
                                                                      : std::numeric_limits<double>::quiet_NaN();
  });
  const int near = k >= 0 ? static_cast<int>(s.paint[static_cast<size_t>(k)]) : -1;
  const ImGuiIO &io = ImGui::GetIO(); // 松手且没拖过 = 点 (拖动归平移)
  if (near >= 0 && ImGui::IsMouseReleased(ImGuiMouseButton_Left) &&
      io.MouseDragMaxDistanceSqr[ImGuiMouseButton_Left] < io.MouseDragThreshold * io.MouseDragThreshold)
    flip(s, r.lines[static_cast<size_t>(near)].spec);
  if (near >= 0)
    s.sync.plot = static_cast<uint32_t>(near);
  const int hot = s.sync.hot() ? static_cast<int>(*s.sync.hot()) : -1;
  const uint16_t bits = s.dim >= 0 ? r.grid.slots(s.dim) : 0;
  const auto color = [&](size_t i, Mark m) {
    if (s.dim >= 0)
      return dim_col(bits, features::pool::slot(r.lines[i].spec, s.dim));
    if (m != kMarkNone)
      return mark_col(m);
    const float u = s.ranks[i * kStyleCols + kColSharpeMed];
    return std::isnan(u) ? kNoneCol : kit::band_col(u, 1.0f);
  };
  size_t idle = 0;
  for (const uint32_t i : s.paint)
    if (s.marks[i] == kMarkNone)
      idle += E - r.lines[i].from;
  const size_t step = std::max<size_t>(1, (idle + kIdlePts - 1) / kIdlePts);
  const int focus = s.dim >= 0 ? s.val : -1;
  const auto lit = [&](uint32_t i) { return focus >= 0 && features::pool::slot(r.lines[i].spec, s.dim) == focus; };
  // 层 = 悬停取值的线 · 2 + 有选池态 (自下而上): 悬停到取值时其余线淡出, 该取值的线不透明加粗
  for (const int layer : {0, 1, 2, 3})
    for (const uint32_t i : s.paint) {
      const Mark m = static_cast<Mark>(s.marks[i]);
      const bool marked = m != kMarkNone, up = lit(i);
      if ((up ? 2 : 0) + (marked ? 1 : 0) != layer || static_cast<int>(i) == hot)
        continue;
      ImVec4 c = color(i, m);
      if (focus >= 0 && !up)
        c.w = kFadeA;
      else if (!marked && !up)
        c.w = kIdleA;
      std::snprintf(id, sizeof(id), "##l%u", i);
      draw(r.lines[i], c, marked ? 2.5f : up ? 1.5f
                                             : 1.0f,
           marked ? 1 : step, marked ? &s.names[i] : nullptr);
    }
  if (hot >= 0 && hot < static_cast<int>(n)) {
    std::snprintf(id, sizeof(id), "##hot");
    draw(r.lines[static_cast<size_t>(hot)], kit::kHotCol, kit::kHotW, 1, &s.names[static_cast<size_t>(hot)]);
  }
  draw_end_tags(tags, kTagScale, ImPlot::GetPlotPos().x + ImPlot::GetPlotSize().x);
  if (near >= 0)
    line_tip(s, r, static_cast<size_t>(near));
  ImPlot::EndPlot();
}

// 区间条 (range_bar): 底线 = 全A 等权全程净值 (log); 选段 = 回测区间 → s.lo / s.hi (全段 = 0 不限)
void range(TabStyleState &s, const app::StyleResult &r, const ImVec2 &size) {
  const int D = static_cast<int>(r.dates.size());
  kit::DayRange &rg = s.range;
  rg.d0 = static_cast<int>(base::lower(r.dates, s.lo));
  rg.d1 = s.hi ? static_cast<int>(base::upper(r.dates, s.hi)) : D;
  if (!ImPlot::BeginPlot("##style_range", size,
                         ImPlotFlags_NoTitle | ImPlotFlags_NoLegend | ImPlotFlags_NoMenus | ImPlotFlags_NoBoxSelect | ImPlotFlags_NoMouseText))
    return;
  ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_None, ImPlotAxisFlags_NoDecorations | ImPlotAxisFlags_AutoFit);
  ImPlot::SetupAxisLimits(ImAxis_X1, 0.0, static_cast<double>(D), ImPlotCond_Always);
  kit::DayAxis ax = kit::point_days(r.dates);
  setup_day_axis(ax);
  ImPlot::SetupAxisScale(ImAxis_Y1, ImPlotScale_Log10);
  ImPlot::SetNextLineStyle(kBenchCol, 1.0f);
  ImPlot::PlotLine("##style_range_nav", r.nav.data(), D);
  range_bar(rg, r.dates, 1.0);
  ImPlot::EndPlot();
  s.lo = rg.d0 == 0 ? 0 : r.dates[static_cast<size_t>(rg.d0)];
  s.hi = rg.d1 == D ? 0 : r.dates[static_cast<size_t>(rg.d1 - 1)];
}

// 右表: 风格行 (点 = 打开 / 收起) + 打开的风格之下 全A 两行 + 各线 (点行 = 选中 ↔ 去掉, 选中的行底色亮; 有选池态的在前; 底色 = 组内名次; 缺省夏普分位降序);
// 各列逐帧按可见行的内容定宽 (不拉满, 超宽横滚), 行高 = 字高; 只画可见行. 悬停的线 → s.sync.row
void sheet(TabStyleState &s, const app::StyleResult *r) {
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_ScrollX | ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate | ImGuiTableFlags_NoSavedSettings;
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(ImGui::GetStyle().CellPadding.x, 1.0f));
  const bool began = ImGui::BeginTable("##pf_style_tbl", kColBase + kStyleCols, kFlags);
  ImGui::PopStyleVar();
  if (!began)
    return;
  ImGui::TableSetupScrollFreeze(kColBase, 1);
  ImGui::TableSetupColumn("风格 / 参数");
  for (int c = 0; c < kStyleCols; ++c)
    ImGui::TableSetupColumn(kCols[c].name, c == kColSharpePct ? ImGuiTableColumnFlags_DefaultSort | ImGuiTableColumnFlags_PreferSortDescending : 0);
  ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kHeadScale);
  kit::head_row(kColBase + kStyleCols, [](int c) {
    return c == 0 ? kit::Head{"风格 / 参数", "点风格行 = 打开 (跑参数网格) / 收起\n"
                                             "点参数行 = 选为子池 ↔ 去掉 (图上点线同一份); 选中的行底色亮, 有选池态的线恒在前\n"
                                             "名色: 蓝 = 落地, 橙 = 新选, 红 = 落地被去掉"}
                  : kit::Head{kCols[c - kColBase].name, kCols[c - kColBase].tip};
  });
  ImGui::PopFont();
  const bool open_ok = r && r->lack.empty();
  if (open_ok)
    sort_lines(s, *r, kit::sheet_sort());

  // 平铺的表行: 风格行 / 打开风格之下 (提示 | 全A 两行 + 各线)
  enum RowKind : uint8_t { kRowStyle,
                           kRowNote,
                           kRowBench,
                           kRowLine };
  struct Row {
    RowKind kind;
    uint32_t i;
  };
  std::vector<Row> rows;
  for (int st = 0; st < features::pool::kStyles; ++st) {
    rows.push_back({kRowStyle, static_cast<uint32_t>(st)});
    if (s.open != st)
      continue;
    if (!open_ok) {
      rows.push_back({kRowNote, 0});
      continue;
    }
    for (int w = 0; w < features::pool::kWeights; ++w)
      if (r->grid.bits[features::pool::kDimWeight] >> w & 1)
        rows.push_back({kRowBench, static_cast<uint32_t>(w)});
    for (const uint32_t i : s.order)
      rows.push_back({kRowLine, i});
  }

  // 图上悬停的线: 表滚到其行居中 (悬停起记下原位, 悬停止回原位)
  const std::optional<uint32_t> &plot_hot = s.sync.plot;
  const auto it = std::ranges::find_if(rows, [&](const Row &w) { return w.kind == kRowLine && w.i == plot_hot; });
  const int jump = s.sync.follow(it != rows.end() ? static_cast<int>(it - rows.begin()) : -1);

  std::optional<uint32_t> hot;
  const auto cells = [&](const app::StyleLine &l, const float *rk) {
    for (int c = 0; c < kStyleCols; ++c) {
      ImGui::TableSetColumnIndex(kColBase + c);
      const double x = col_val(l, c);
      if (rk && !std::isnan(rk[c]) && kit::rank_tail(rk[c]))
        ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, ImGui::ColorConvertFloat4ToU32(kit::band_col(rk[c], kit::kRankA)));
      if (std::isfinite(x))
        ImGui::Text(kCols[c].fmt, kCols[c].scale * x);
      else
        ImGui::TextDisabled("%s", base::kNa);
    }
  };
  const float rh = ImGui::GetTextLineHeight();
  constexpr ImGuiTreeNodeFlags kNode = ImGuiTreeNodeFlags_SpanAllColumns | ImGuiTreeNodeFlags_NoTreePushOnOpen;
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(rows.size()));
  if (jump >= 0)
    clip.IncludeItemByIndex(jump);
  while (clip.Step())
    for (int k = clip.DisplayStart; k < clip.DisplayEnd; ++k) {
      const Row &w = rows[static_cast<size_t>(k)];
      ImGui::TableNextRow(ImGuiTableRowFlags_None, rh);
      ImGui::PushID(k);
      ImGui::TableSetColumnIndex(0);
      if (k == jump)
        ImGui::SetScrollHereY(0.5f);
      switch (w.kind) {
      case kRowStyle: {
        const int st = static_cast<int>(w.i);
        const features::pool::StyleDef &sd = features::pool::kStyleDefs[st];
        char label[96];
        std::snprintf(label, sizeof(label), "%s  %s  (落地 %d · 选 %d)", sd.name_cn, sd.code, count_of(s.landed, st), count_of(s.chosen, st));
        ImGui::SetNextItemOpen(s.open == st, ImGuiCond_Always);
        ImGui::TreeNodeEx(label, kNode);
        if (ImGui::IsItemClicked())
          s.open = s.open == st ? -1 : st;
        if (ImGui::IsItemHovered())
          kit::tip("%s: 键 = %s\n端: 低 = %s / 高 = %s", sd.name_cn, sd.key, sd.end_cn[0], sd.end_cn[1]);
        break;
      }
      case kRowNote:
        ImGui::Indent();
        ImGui::TextDisabled("%s", r ? r->lack.c_str() : "计算中…");
        ImGui::Unindent();
        break;
      case kRowBench:
        ImGui::Indent();
        ImGui::TextColored(kBenchCol, "%s", features::store::pool_def(features::store::kAllAPool[w.i]).name_cn.c_str());
        ImGui::Unindent();
        cells(r->bench[w.i], nullptr);
        break;
      case kRowLine: {
        const app::StyleLine &l = r->lines[w.i];
        if (w.i == plot_hot)
          kit::hot_row();
        // 整行可点 (先交, AllowOverlap 让名盖在上面); 名格悬停看逐维拆解
        const ImVec2 at = ImGui::GetCursorPos();
        if (ImGui::Selectable("##pick", has(s.chosen, l.spec), ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap, ImVec2(0, rh)))
          flip(s, l.spec);
        if (ImGui::IsItemHovered()) {
          hot = w.i;
          if (ImGui::TableGetHoveredColumn() == 0)
            line_tip(s, *r, w.i);
        }
        ImGui::SetCursorPos(at);
        ImGui::Indent();
        name_text(l, mark_col(static_cast<Mark>(s.marks[w.i])), s.slots);
        ImGui::Unindent();
        cells(l, s.ranks.data() + static_cast<size_t>(w.i) * kStyleCols);
        break;
      }
      }
      ImGui::PopID();
    }
  ImGui::EndTable();
  s.sync.row = hot;
}

} // namespace

void sync_style_pools(TabStyleState &ui) {
  if (ui.loaded)
    return;
  ui.loaded = true;
  ui.landed = ui.chosen = features::pool::load_pools();
  ++ui.pick_gen;
}

bool render_tab_style(app::StyleService &service, TabStyleState &s, const rule::Fee &fee) {
  const ImVec2 av = ImGui::GetContentRegionAvail();
  const float right = kit::sheet_width(av.x), left = av.x - right - ImGui::GetStyle().ItemSpacing.x, h = av.y;
  if (s.open >= 0)
    s.grid.bits[features::pool::kDimStyle] = static_cast<uint16_t>(1u << s.open);
  if (s.open >= 0)
    s.sent.send(service, {.grid = s.grid, .lo = s.lo, .hi = s.hi, .fee = fee});
  const std::shared_ptr<const app::StyleResult> r = base::latest(service);
  const bool mine = s.open >= 0 && r && r->grid.bits[features::pool::kDimStyle] == s.grid.bits[features::pool::kDimStyle]; // 本风格的 (网格改了时新的还在算, 先显旧的)
  const app::StyleResult *show = mine && r->lack.empty() ? r.get() : nullptr;
  if (show)
    derive(s, *show);
  s.sync.begin();

  ImGui::BeginChild("##style_left", ImVec2(left, h));
  grid_bar(s);
  status(service, s, mine ? r.get() : nullptr, mine && r->gen == s.sent.req.gen);
  const bool landed = changes(s);
  if (show) {
    ImGui::SameLine(0, 16);
    char label[32];
    std::snprintf(label, sizeof(label), "含晚起 %zu###late", s.n_late);
    if (kit::toggle_btn(label, s.late))
      s.late = !s.late;
    if (ImGui::IsItemHovered())
      kit::tip("晚起 = 首个有仓日晚于区间起点与本风格最早建仓一个月以上的组 (切片中途才有成分, 如纯科创板 / 融资): 起点不同, 绩效不可比\n"
               "• 关 (缺省) = 表 / 图不列, 名次只在其余线内排; 开 = 一并列出");
  }
  ImGui::SameLine(0, 16);
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered())
    kit::tip("%s", kStyleTip);
  if (show) {
    derive(s, *show); // 改动 (撤销 / 写入) 可能刚变
    const ImVec2 pa = ImGui::GetContentRegionAvail();
    plot(s, *show, ImVec2(pa.x, pa.y - kRangeH - ImGui::GetStyle().ItemSpacing.y));
    range(s, *show, ImVec2(pa.x, kRangeH));
  }
  ImGui::EndChild();
  ImGui::SameLine();
  begin_panel("##style_right", kit::Tone::Mid, ImVec2(right, h));
  sheet(s, mine ? r.get() : nullptr);
  kit::end_panel();
  return landed;
}

} // namespace beta::gui