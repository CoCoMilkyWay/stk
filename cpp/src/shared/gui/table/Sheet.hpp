#pragma once

// 表格的列与格 (Lines 右表 / ASSET 资产表同一套): 列 = 表头 + 悬停说明 (表头一行 = Columns.hpp head_row), 格 = 文本 (填格时量宽) + 排序键 + 名次底色;
//   一张表的格 SheetGrid + 两级键控 SheetStage (整表 ⇄ 只重填部分列); 右表宽 sheet_width (Market 各页与 Beta→Style 同宽).
//   表头排序 (全部可排序的表同一入口): 表头 SheetSort → 每行一个键 SheetKey (组内) → sheet_order.
//   说明只讲怎么读 ("列名 = 定义" + 少量 "• " 要点; 一看即懂的列留空 = 不悬停), 口径 / 数据源写在列表旁的注释里

#include "imgui.h"
#include "lib/base/thread/Stage.hpp"
#include "lib/math/order/Rank.hpp"
#include "shared/gui/chart/Palette.hpp" // band_col
#include "shared/gui/table/Columns.hpp"

#include <algorithm>
#include <cmath>
#include <concepts>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace kit {

// 右表宽 (Market 各页与 Beta→Style 同宽, 不随内容: 字符格数, 表格超宽横滚) / 至多占整宽的比例; avail = 页内可用宽
inline float sheet_width(float avail) {
  constexpr float kCells = 100.0f, kMaxFrac = 0.5f;
  const ImGuiStyle &st = ImGui::GetStyle();
  return std::min(kCells * ImGui::CalcTextSize("0").x + 2.0f * (st.WindowPadding.x + st.ChildBorderSize), avail * kMaxFrac);
}

// 截面名次 (各表的名次底色 / 截面色同一核): n 个值 x(i) 在有限值里排名 → put(i, u), u = 分位 rank::pct ∈ [0, 1] (0 = 最好, 即 band_col 的绿端;
//   并列取中, 只一个 = 0.5); good = +1 → x 高为好, −1 → x 低为好; 非有限的不排 (不 put)
template <class X, class Put>
void rank_by(size_t n, int good, const X &x, const Put &put) {
  math::rank::value_runs(n, [&](size_t i) { return -good * x(i); }, [&](std::span<const uint32_t> ids, int i, int j, int m) {
    for (const uint32_t k : ids)
      put(k, math::rank::pct<double>(i, j, m)); });
}

// 一列: 表头 / 悬停说明 (空 = 不悬停)
struct SheetCol {
  std::string name, tip;
  Head head() const { return {name.c_str(), tip.c_str()}; }
};
// 格文本: 填格时量宽, 画时按列宽对齐
struct NumCell {
  char s[32] = "-";
  ImVec4 col;
  float w = 0.f; // 文本宽 (填格时的字号)
};
// 一格
struct SheetCell {
  NumCell text;
  double key = std::numeric_limits<double>::quiet_NaN();  // 排序键 (不可算 = NaN, 恒末)
  double rank = std::numeric_limits<double>::quiet_NaN(); // 底色 = 截面名次 (rank_by 的 u: 0 = 好 绿 → 1 = 差 红; 只铺两头); NaN = 不铺
};

inline NumCell num_cell(const ImVec4 &col, const char *fmt, ...) {
  NumCell c;
  va_list ap;
  va_start(ap, fmt);
  std::vsnprintf(c.s, sizeof(c.s), fmt, ap);
  va_end(ap);
  c.col = col, c.w = ImGui::CalcTextSize(c.s).x;
  return c;
}
inline NumCell num_none() { return num_cell(ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled), "-"); }
// 值 y 的格: 字色 col, 按 fmt 显示 a; 不可算 → "-"; 排序键 = y
template <class... A>
SheetCell sheet_cell(double y, const ImVec4 &col, const char *fmt, A... a) {
  return {std::isfinite(y) ? num_cell(col, fmt, a...) : num_none(), y};
}

// 画格 (当前表格格内): 名次底色 (只两头, 见 rank_tail) + 文本右对齐到宽 w (w = 文本宽 → 左对齐). 格式串不补宽: w = 该列各格 (含表头) 最宽 ⇒ 列宽恒 = 内容, 可缩
//   (不能对齐到列宽本身: 列宽是上帧的, 对齐后每格都顶满, 列只涨不缩)
inline void draw_cell(const SheetCell &c, float w) {
  if (std::isfinite(c.rank) && rank_tail(c.rank))
    ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, ImGui::ColorConvertFloat4ToU32(band_col(c.rank, kRankA)));
  ImGui::SetCursorPosX(ImGui::GetCursorPosX() + w - c.text.w);
  ImGui::TextColored(c.text.col, "%s", c.text.s);
}

// 一张表的格 (各表同一骨架): 列 (表头 + 名次方向 good: +1 高好 / −1 低好 / 0 不排 + part = 随部分键重填) + [行][列] 格 + 各列最宽 (含表头);
//   名次 = 同列在各块 (行段) 内各自的截面名次 (rank_by)
struct SheetGrid {
  std::vector<SheetCol> cols;   // [列]
  std::vector<int> good;        // [列]
  std::vector<uint8_t> part;    // [列]
  std::vector<SheetCell> cells; // [行][列]
  std::vector<float> cw;        // [列]
  size_t nc() const { return cols.size(); }
  size_t rows() const { return nc() ? cells.size() / nc() : 0; }
  void col(SheetCol c, int g = 0, bool p = false) { cols.push_back(std::move(c)), good.push_back(g), part.push_back(p); }
  SheetCell *row(size_t t) { return cells.data() + t * nc(); }
  const SheetCell *row(size_t t) const { return cells.data() + t * nc(); }
  // 填过之后 (only_part = 只填了部分列): 那些列在各块 [blocks[i], blocks[i + 1]) 内排名次 + 量最宽
  void settle(std::span<const size_t> blocks, bool only_part) {
    const size_t n = nc(), R = rows();
    cw.resize(n);
    for (size_t c = 0; c < n; ++c) {
      if (only_part && !part[c])
        continue;
      if (good[c])
        for (size_t b = 0; b + 1 < blocks.size(); ++b) {
          SheetCell *x = cells.data() + blocks[b] * n + c;
          rank_by(blocks[b + 1] - blocks[b], good[c], [&](size_t i) { return x[i * n].key; }, [&](size_t i, double u) { x[i * n].rank = u; });
        }
      cw[c] = ImGui::CalcTextSize(cols[c].name.c_str()).x;
      for (size_t t = 0; t < R; ++t)
        cw[c] = std::max(cw[c], cells[t * n + c].text.w);
    }
  }
};
// 格的样式来源 (各表的整表键同带一份): 字号 (格宽) / 字色 (主题); 变 → 整表重填
struct SheetStyle {
  float font = 0.f;
  uint32_t ink = 0;
  static SheetStyle now() { return {ImGui::GetFontSize(), ImGui::GetColorU32(ImGuiCol_Text)}; }
  bool operator==(const SheetStyle &) const = default;
};
// 两级键控的表 (T : SheetGrid; 逐帧重填是帧时间杀手, 只在键变时填): 整表键 K 变 → whole(t) 从空表起填列与全部格;
//   否则部分键 P 变 → some(t) 重填变动格, 返回是否只改了 part 列; 填过即 settle (块 = blocks(t)); gen 计填过次数 (显示序的键)
template <class K, class P, class T>
struct SheetStage {
  base::Stage<K, T> full;
  P part{};
  uint64_t gen = 0;
  const T &val() const { return full.val; }
  template <class Whole, class Some, class Blocks>
  const T &update(const K &k, const P &p, const Whole &whole, const Some &some, const Blocks &blocks) {
    const bool all = full.update(k, [&](T &t) {
      t = {};
      whole(t);
    });
    if (!all && p == part)
      return full.val;
    const bool only_part = !all && some(full.val);
    part = p;
    full.val.settle(blocks(full.val), only_part);
    ++gen;
    return full.val;
  }
};

// 表头排序 (各表同一份; 表头三态 升 → 降 → 原序): 排序的表列 (−1 = 原序) + 降序
struct SheetSort {
  int col = -1;
  bool desc = false;
  bool operator==(const SheetSort &) const = default;
};
// 当前表 (BeginTable 且表头之后) 的表头排序; 落在不可排列上的 (imgui.ini 存的是列下标, 列表改过即可能) 当原序
inline SheetSort sheet_sort() {
  const ImGuiTableSortSpecs *ss = ImGui::TableGetSortSpecs();
  if (!ss || ss->SpecsCount == 0 || ImGui::TableGetColumnFlags(ss->Specs[0].ColumnIndex) & ImGuiTableColumnFlags_NoSort)
    return {};
  return {ss->Specs[0].ColumnIndex, ss->Specs[0].SortDirection == ImGuiSortDirection_Descending};
}

// 不可算的键 (恒末)
inline constexpr double kNoKey = std::numeric_limits<double>::quiet_NaN();
// 排序键 (各表同一形): 先数值 x (不可算 = kNoKey), 同值再文本 s; 数值列给数 (枚举按其值), 文本列给串, {数, 串} = 两级; 串须活过排序 (临时串不收)
struct SheetKey {
  double x = 0.0;
  std::string_view s;
  SheetKey(double v, std::string_view t = {}) : x(v), s(t) {}
  template <class E>
    requires std::is_enum_v<E>
  SheetKey(E e) : x(static_cast<double>(e)) {}
  template <class S>
    requires std::convertible_to<const S &, std::string_view>
  SheetKey(const S &t) : s(t) {}
  SheetKey(std::string &&) = delete;
  // 本键排在 o 之前 (desc 降 / 升; 不可算恒末)
  bool before(const SheetKey &o, bool desc) const {
    const bool fx = std::isfinite(x), fo = std::isfinite(o.x);
    if (fx != fo)
      return fx;
    if (fx && x != o.x)
      return desc ? x > o.x : x < o.x;
    return desc ? o.s < s : s < o.s;
  }
};
// 格的排序键: 键, 同键按格文本 (无键的文本列即按文本)
inline SheetKey cell_key(const SheetCell &c) { return {c.key, c.text.s}; }

// 不分组
struct SheetFlat {
  bool operator()(const auto &) const { return false; }
};
// 表头排序 (各表同一入口): order (表行, 元素 t 任意) 先按组 group(t) 升序 (组序不随表头, 原序下照样分组; 不分组 = SheetFlat),
//   组内按键 key(t) (→ SheetKey) 稳定重排 (原序不取键, 保 order 原有的序); 组与键每行只取一次
template <class R, class Key, class Group = SheetFlat>
void sheet_order(R &order, const SheetSort &s, const Key &key, const Group &group = {}) {
  using T = std::ranges::range_value_t<R>;
  if (s.col < 0 && std::is_same_v<Group, SheetFlat>)
    return;
  struct Item {
    std::decay_t<std::invoke_result_t<const Group &, const T &>> g;
    SheetKey k;
    T t;
  };
  std::vector<Item> v;
  v.reserve(std::ranges::size(order));
  for (const T &t : order)
    v.push_back({group(t), s.col < 0 ? SheetKey(0.0) : SheetKey(key(t)), t});
  std::ranges::stable_sort(v, [&](const Item &a, const Item &b) { return a.g != b.g ? a.g < b.g : a.k.before(b.k, s.desc); });
  auto it = std::ranges::begin(order);
  for (Item &e : v)
    *it++ = std::move(e.t);
}

} // namespace kit
