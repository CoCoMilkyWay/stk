#include "beta/gui/tab/style/Common.hpp"
#include "features/gui/widget/PoolTip.hpp"
#include "shared/gui/chart/Palette.hpp"
#include "shared/gui/table/Sheet.hpp"
#include "shared/gui/task/Task.hpp"
#include "shared/gui/theme/Theme.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>

namespace beta::gui::detail {

namespace {

constexpr size_t kLateDays = 21; // 晚起: 首个有仓日晚于区间起点与本风格最早建仓 这么多交易日 (一个月)

Mark mark_of(const TabStyleState &ui, const Spec &p) {
  const bool l = has(ui.landed, p), c = has(ui.chosen, p);
  return l && c ? kMarkKept : c ? kMarkNew
                          : l   ? kMarkGone
                                : kMarkNone;
}

constexpr const char *kMarkName[] = {"未选", "落地 → 去掉 (待确认)", "落地", "新选 (待确认)"};

} // namespace

bool has(const std::vector<Spec> &v, const Spec &p) { return std::ranges::find(v, p) != v.end(); }
// 选中 ↔ 去掉 (点表行 / 图上的线同一份); 全A 两池钉住不动
void flip(TabStyleState &ui, const Spec &p) {
  if (p == features::pool::all_a(features::pool::kWeightEq) || p == features::pool::all_a(features::pool::kWeightCap))
    return;
  if (has(ui.chosen, p))
    std::erase(ui.chosen, p);
  else
    ui.chosen.push_back(p);
  ++ui.pick_gen;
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

// 网格维 = 池参数的维 pool::Dim (风格维由打开的风格定, 不上条); 线在该维的取值 = pool::slot, 网格下可能的取值 = Grid::slots
// 取值槽 v 的色: 按网格展开的取值槽排位分色 (两个 = 蓝 / 橙, 多个 = 色环等分); 不在网格 = 灰
ImVec4 dim_col(uint16_t bits, int v) {
  if (!(bits >> v & 1))
    return kNoneCol;
  const int k = std::popcount(bits), pos = std::popcount(static_cast<unsigned>(bits & ((1u << v) - 1)));
  return k == 2 ? kPairCol[pos] : kit::oklch(kit::kRowL, kit::kRowC, static_cast<float>(pos) / static_cast<float>(k));
}

// 一条线的提示: 简称 / 池名 / 选池态 + 逐维拆解
void line_tip(const TabStyleState &ui, const app::StyleResult &r, size_t i) {
  const Spec &p = r.lines[i].spec;
  features::gui::pool_tip(p, features::pool::short_cn(p) + "  " + features::pool::code(p) + "  · " + kMarkName[ui.marks.val[i]]);
}

// ---- 结果派生 (见 TabStyleState): 名随结果, 列出的线 / 名段宽 / 名次 / 画序随 (结果, 晚起), 选池态随选中 ----
void derive(TabStyleState &ui, const app::StyleResult &r) {
  const size_t n = r.lines.size();
  ui.names.update(r.req.gen, [&](std::vector<std::string> &names) {
    names.resize(n);
    for (size_t i = 0; i < n; ++i)
      names[i] = features::pool::name_cn(r.lines[i].spec);
  });
  ui.view.update({r.req.gen, ui.late}, [&](TabStyleState::View &view) {
    size_t base = r.dates.size(); // 各线 (同风格) 最早的首个有仓日
    for (const app::StyleLine &l : r.lines)
      base = std::min(base, l.first);
    view.n_late = 0;
    view.shown.clear();
    for (size_t i = 0; i < n; ++i) {
      const bool late = r.lines[i].first > std::max(r.d0 + 1, base) + kLateDays;
      view.n_late += late;
      if (ui.late || !late)
        view.shown.push_back(static_cast<uint32_t>(i));
    }
    view.slots.fill(0.0f);
    for (const uint32_t i : view.shown) {
      const std::array<features::pool::Part, features::pool::kParts> ps = features::pool::parts(r.lines[i].spec);
      for (int p = 0; p < features::pool::kParts; ++p)
        view.slots[p] = std::max(view.slots[p], ImGui::CalcTextSize(ps[p].cn.c_str()).x / ImGui::GetFontSize());
    }
    view.ranks.assign(n * kStyleCols, std::numeric_limits<float>::quiet_NaN());
    for (int c = 0; c < kStyleCols; ++c)
      kit::rank_by(view.shown.size(), kCols[c].better, [&](size_t k) { return col_val(r.lines[view.shown[k]], c); }, [&](size_t k, double u) { view.ranks[view.shown[k] * kStyleCols + c] = static_cast<float>(u); });
    view.paint = view.shown;
    const auto worse = [&](uint32_t i) {
      const float u = view.ranks[i * kStyleCols + kColSharpeMed];
      return std::isnan(u) ? 2.0f : u;
    };
    std::ranges::stable_sort(view.paint, [&](uint32_t a, uint32_t b) { return worse(a) > worse(b); });
  });
  ui.marks.update({r.req.gen, ui.pick_gen}, [&](std::vector<Mark> &marks) {
    marks.resize(n);
    for (size_t i = 0; i < n; ++i)
      marks[i] = mark_of(ui, r.lines[i].spec);
  });
}
// 表序: 有选池态的在前 (组), 各自按表头排序 so (表列 0 = 名, 其后 = 绩效列)
void sort_lines(TabStyleState &ui, const app::StyleResult &r, const kit::SheetSort &so) {
  ui.order.update({ui.view.gen, ui.marks.gen, so}, [&](TabStyleState::Rows &rows) {
    rows = ui.view.val.shown;
    kit::sheet_order(rows, so, [&](uint32_t i) { return so.col < kColBase ? kit::SheetKey(ui.names.val[i]) : kit::SheetKey(col_val(r.lines[i], so.col - kColBase)); }, [&](uint32_t i) { return ui.marks.val[i] == kMarkNone; });
  });
}

} // namespace beta::gui::detail
