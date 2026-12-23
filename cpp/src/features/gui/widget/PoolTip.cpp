#include "features/gui/widget/PoolTip.hpp"
#include "features/engine/schema/Pool.hpp"
#include "features/engine/store/file/Lib.hpp" // lib_key
#include "features/engine/store/file/Pools.hpp"
#include "imgui.h"
#include "lib/disk/Disk.hpp" // WeightFile (各池的正式因子权重) / LibManifest (库清单)
#include "shared/app/PoolOrder.hpp"
#include "shared/gui/task/Task.hpp"
#include "shared/gui/widget/Reorder.hpp"
#include "shared/gui/widget/Tip.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace features::gui {

constexpr float kPoolNoteEm = 28.0f; // 说明列宽 (字号倍数), 超长折行

void pool_tip(const pool::Spec &s, const std::string &head) {
  const std::array<pool::DimDetail, pool::kDims> ds = pool::detail(s);
  const float f = ImGui::GetFontSize(), sp = ImGui::GetStyle().ItemSpacing.y, note_w = f * kPoolNoteEm;
  const ImVec2 hs = ImGui::CalcTextSize(head.c_str());
  float w0 = 0.0f, w1 = 0.0f, w2 = 0.0f, h = hs.y; // 三列最宽 / 内容总高 (行高 = 说明折行后的高)
  for (int d = 0; d < pool::kDims; ++d) {
    const ImVec2 n = ImGui::CalcTextSize(ds[d].note.c_str(), nullptr, false, note_w);
    w0 = std::max(w0, ImGui::CalcTextSize(pool::kDimDefs[d].name_cn).x);
    w1 = std::max(w1, ImGui::CalcTextSize(ds[d].val.c_str()).x);
    w2 = std::max(w2, n.x);
    h += sp + std::max(f, n.y);
  }
  const float c1 = w0 + f, c2 = c1 + w1 + f; // 取值 / 说明列的起点 (相对内容左沿)
  const float w = std::max(hs.x, c2 + w2);
  ImGui::SetNextWindowContentSize(ImVec2(w, h));
  ImGui::BeginTooltip();
  ImGui::TextUnformatted(head.c_str());
  const ImVec2 at = ImGui::GetCursorScreenPos();
  ImGui::GetWindowDrawList()->AddLine(ImVec2(at.x, at.y - sp * 0.5f), ImVec2(at.x + w, at.y - sp * 0.5f), ImGui::GetColorU32(ImGuiCol_Separator));
  const float x0 = ImGui::GetCursorPosX();
  ImGui::PushTextWrapPos(x0 + c2 + note_w);
  for (int d = 0; d < pool::kDims; ++d) {
    if (!ds[d].on)
      ImGui::PushStyleColor(ImGuiCol_Text, ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled));
    ImGui::TextUnformatted(pool::kDimDefs[d].name_cn);
    ImGui::SameLine(x0 + c1);
    ImGui::TextUnformatted(ds[d].val.c_str());
    ImGui::SameLine(x0 + c2);
    ImGui::TextUnformatted(ds[d].note.c_str());
    if (!ds[d].on)
      ImGui::PopStyleColor();
  }
  ImGui::PopTextWrapPos();
  ImGui::EndTooltip();
}

void pool_tip(PoolId p) {
  const store::PoolDef &d = store::pool_def(p);
  if (p == kAllPool)
    kit::tip("%s", store::kAllPoolTip);
  else
    pool_tip(d.spec, d.name_cn + "  " + d.name);
}

PoolMarks pool_marks() {
  PoolMarks m;
  for (const store::PoolDef &d : store::feature_pools()) {
    const PoolId p = store::pool_id(d.name);
    m.factors.push_back(disk::list(disk::WeightFile, {.pool = d.name}).size()); // 层段未定 → 逐层展开
    m.bar.push_back(disk::exists(disk::LibManifest, store::lib_key(lib_id(p, TierId::Bar))));
    m.lob.push_back(disk::exists(disk::LibManifest, store::lib_key(lib_id(p, TierId::Lob))));
  }
  return m;
}
// 显示序: 有因子的池在前, 两组内各按待生效序
std::vector<PoolId> pool_shown(const PoolMarks &m) {
  std::vector<PoolId> o = state::pool_order();
  std::ranges::stable_partition(o, [&](PoolId p) { return m.factors[p] > 0; });
  return o;
}

std::optional<PoolId> pool_items(state::SharedData &data, PoolId sel, const PoolMarks &m, const char *order_id, const PoolItems &how) {
  const size_t P = store::feature_pools().size();
  assert(m.factors.size() == P && m.bar.size() == P && m.lob.size() == P);
  const float gap = 2.0f * ImGui::GetStyle().ItemSpacing.x;
  float w_cn = 0.0f, w_n = 0.0f; // 中文名 / 因子数两列最宽
  for (PoolId p = 0; p < P; ++p) {
    w_cn = std::max(w_cn, ImGui::CalcTextSize(store::pool_def(p).name_cn.c_str()).x);
    w_n = std::max(w_n, ImGui::CalcTextSize(("(" + std::to_string(m.factors[p]) + ")").c_str()).x);
  }
  const float x0 = ImGui::GetCursorPosX(), x_cn = how.tiers ? x0 + ImGui::CalcTextSize("bar lob").x + gap : x0, x_n = x_cn + w_cn + gap, x_code = x_n + w_n + gap;
  const ImVec4 ok = kit::status_color(state::TaskStatus::Kind::Ready);
  const auto mark = [&](bool on, const char *s) {
    if (on)
      ImGui::TextColored(ok, "%s", s);
    else
      ImGui::TextDisabled("%s", s);
  };
  std::optional<PoolId> out;
  kit::Reorder rd(order_id);
  for (const PoolId p : pool_shown(m)) {
    const store::PoolDef &d = store::pool_def(p);
    const bool selected = sel == p;
    if (ImGui::Selectable(("###" + d.name).c_str(), selected))
      out = p;
    const int at = state::pool_rank(p);
    rd.item(at, at >= store::kPinnedPools);
    if (ImGui::IsItemHovered())
      pool_tip(p);
    if (selected)
      ImGui::SetItemDefaultFocus();
    if (how.tiers) {
      ImGui::SameLine(x0);
      mark(m.bar[p], "bar");
      ImGui::SameLine();
      mark(m.lob[p], "lob");
    }
    ImGui::SameLine(x_cn);
    if (!how.tiers && m.bar[p]) // 绿 = Bar 库已建 (可评估)
      ImGui::TextColored(ok, "%s", d.name_cn.c_str());
    else
      ImGui::TextUnformatted(d.name_cn.c_str());
    ImGui::SameLine(x_n);
    mark(m.factors[p] > 0, ("(" + std::to_string(m.factors[p]) + ")").c_str());
    if (how.code) {
      ImGui::SameLine(x_code);
      ImGui::TextDisabled("%s", d.name.c_str());
    }
  }
  if (const std::optional<base::Move> mv = rd.end())
    state::move_pool(data, *mv);
  return out;
}

void pool_items(state::SharedData &data, std::string &name, const PoolMarks &marks, const char *order_id, const PoolItems &how) {
  if (const auto selected = pool_items(data, store::pool_id(name), marks, order_id, how))
    name = store::pool_def(*selected).name;
}

} // namespace features::gui
