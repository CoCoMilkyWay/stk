#pragma once

// 表格的列与格 (各表同一套: Lines 右表 / ASSET 资产表): 列 = 表头 + 悬停说明, 格 = 文本 (填格时量宽) + 排序键 + 名次底色;
//   一张表的格 SheetGrid + 两级键控 SheetStage (整表 ⇄ 只重填部分列) + 表头排序 SheetSort → sort_by_key / sort_by_cmp.
//   说明只讲怎么读 ("列名 = 定义" + 少量 "• " 要点; 一看即懂的列留空 = 不悬停), 口径 / 数据源写在列表旁的注释里

#include "gui/util/Chart.hpp" // band_col / rank_by / sort_less
#include "gui/util/Stage.hpp"
#include "gui/util/Tip.hpp"
#include "imgui.h"

#include <algorithm>
#include <cmath>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace GUI {

// 一列: 表头 / 悬停说明 (空 = 不悬停)
struct SheetCol {
  std::string name, tip;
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

// 表头行 (同 TableHeadersRow, 另加悬停说明): n 个表列, 表列 c 的列 = col(c) (const SheetCol &; 名以 ## 起 = 不显)
//   横滚裁掉的列也交表头: 表头宽 (可排序列恒含排序箭头宽) 计入列的内容宽, 否则列宽随可见与否跳变 → 横滚宽逐帧来回
//   表头字用次要色 (与格里的读数分开), 下沿 = 表格的强线
template <class Col>
void sheet_head(int n, const Col &col) {
  ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
  ImGui::PushStyleColor(ImGuiCol_Text, theme::kSub);
  for (int c = 0; c < n; ++c) {
    const bool shown = ImGui::TableSetColumnIndex(c);
    const SheetCol &h = col(c);
    ImGui::PushID(c);
    ImGui::TableHeader(h.name.c_str());
    ImGui::PopID();
    if (shown && !h.tip.empty() && ImGui::IsItemHovered())
      tip("%s", h.tip.c_str());
  }
  ImGui::PopStyleColor();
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
//   否则部分键 P 变 → some(t) 只重填 part 列; 填过即 settle (块 = blocks(t)); gen 计填过次数 (显示序的键)
template <class K, class P, class T>
struct SheetStage {
  Stage<K, T> full;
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
    if (!all)
      some(full.val);
    part = p;
    full.val.settle(blocks(full.val), !all);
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
// 当前表 (BeginTable 且表头之后) 的表头排序
inline SheetSort sheet_sort() {
  const ImGuiTableSortSpecs *ss = ImGui::TableGetSortSpecs();
  return ss && ss->SpecsCount > 0 ? SheetSort{ss->Specs[0].ColumnIndex, ss->Specs[0].SortDirection == ImGuiSortDirection_Descending} : SheetSort{};
}
// 表头排序 (各表同一口径): order (表行) 按键 key(t) (每行只取一次; 不可算恒末, sort_less) / 三路比较 cmp(a, b) 稳定重排
template <class Key>
void sort_by_key(std::vector<size_t> &order, bool desc, const Key &key) {
  std::vector<std::pair<double, size_t>> k; // (键, 表行)
  k.reserve(order.size());
  for (const size_t t : order)
    k.emplace_back(key(t), t);
  std::ranges::stable_sort(k, [&](const auto &a, const auto &b) { return sort_less(a.first, b.first, desc); });
  for (size_t i = 0; i < k.size(); ++i)
    order[i] = k[i].second;
}
template <class Cmp>
void sort_by_cmp(std::vector<size_t> &order, bool desc, const Cmp &cmp) {
  std::ranges::stable_sort(order, [&](size_t a, size_t b) {
    const int r = cmp(a, b);
    return desc ? r > 0 : r < 0;
  });
}

} // namespace GUI
