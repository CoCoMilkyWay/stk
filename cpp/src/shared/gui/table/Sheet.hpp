#pragma once

// 表格的列与格 (Lines 右表 / ASSET 资产表同一套): 列 = 表头 + 悬停说明 (表头一行 = Columns.hpp head_row), 格 = 文本 (填格时量宽) + 排序键 + 名次底色;
//   一张表的格 SheetGrid + 两级键控 SheetStage (整表 ⇄ 只重填部分列); 右表宽 sheet_width (Market 各页与 Beta→Style 同宽).
//   表头排序 (全部可排序的表同一入口): 表头 SheetSort → 每行一个键 SheetKey (组内) → sheet_order.
//   说明只讲怎么读 ("列名 = 定义" + 少量 "• " 要点; 一看即懂的列留空 = 不悬停), 口径 / 数据源写在列表旁的注释里

#include "imgui.h"
#include "lib/base/thread/Stage.hpp"
#include "lib/math/order/Rank.hpp"
#include "shared/gui/table/Columns.hpp"
#include "shared/gui/table/Sort.hpp"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace kit {

// 右表宽 (Market 各页与 Beta→Style 同宽, 不随内容: 字符格数, 表格超宽横滚) / 至多占整宽的比例; avail = 页内可用宽
float sheet_width(float avail);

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

NumCell num_cell(const ImVec4 &col, const char *fmt, ...);
inline NumCell num_none() { return num_cell(ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled), "-"); }
// 值 y 的格: 字色 col, 按 fmt 显示 a; 不可算 → "-"; 排序键 = y
template <class... A>
SheetCell sheet_cell(double y, const ImVec4 &col, const char *fmt, A... a) {
  return {std::isfinite(y) ? num_cell(col, fmt, a...) : num_none(), y};
}

// 画格 (当前表格格内): 名次底色 (只两头, 见 rank_tail) + 文本右对齐到宽 w (w = 文本宽 → 左对齐). 格式串不补宽: w = 该列各格 (含表头) 最宽 ⇒ 列宽恒 = 内容, 可缩
//   (不能对齐到列宽本身: 列宽是上帧的, 对齐后每格都顶满, 列只涨不缩)
void draw_cell(const SheetCell &c, float w);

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
  void settle(std::span<const size_t> blocks, bool only_part);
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

// 格的排序键: 键, 同键按格文本 (无键的文本列即按文本)
inline SheetKey cell_key(const SheetCell &c) { return {c.key, c.text.s}; }

} // namespace kit
