#include "beta/gui/tab/style/Common.hpp"
#include "features/engine/schema/Levels.hpp" // kMaxPools
#include "features/gui/widget/PoolTip.hpp"
#include "lib/disk/Disk.hpp"
#include "shared/gui/chart/Palette.hpp"
#include "shared/gui/task/Task.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <algorithm>
#include <cassert>
#include <initializer_list>
#include <span>

namespace beta::gui::detail {

namespace {

// 一维的多选条 (位 i = names[i], toggle_btn 开 = 勾): 左键 = 翻转 (单选维至少留一位, 集合维可全不勾), 右键 = 只留它 (已只留它 = 全开); tips 可空;
// lit = 上帧悬停在这一维 (按钮字色 = 各取值的线色). 返回本帧悬停在这一维; val = 悬停的取值 (不在任一取值上则不动)
bool toggles(TabStyleState &ui, int d, const char *const names[], const char *const tips[], int n, int &val) {
  uint16_t bits = ui.grid.bits[d];
  const uint16_t hue = ui.grid.slots(d), all = static_cast<uint16_t>((1u << n) - 1);
  const bool lit = ui.dim == d;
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
  ui.grid.bits[d] = bits;
  return ImGui::IsItemHovered();
}

// 过滤维的下拉多选 (一项一个勾选框, 可全不勾; 点 = 翻转, 不收起); 框内 = 勾选的项以 + 连 (都不勾 = none_cn); lit / 返回值 / val 同 toggles
bool dropdown(TabStyleState &ui, int d, int &val) {
  assert(features::pool::kDimDefs[d].kind == features::pool::kKindFilter);
  const std::span<const features::pool::DimValue> vs = features::pool::kDimDefs[d].values;
  uint16_t bits = ui.grid.bits[d];
  const uint16_t hue = ui.grid.slots(d);
  const bool lit = ui.dim == d;
  const auto cn = [&](size_t i) { return features::pool::value_cn(d, static_cast<int>(i), ui.grid.style()); };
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
  ui.grid.bits[d] = bits;
  return pop || ImGui::IsItemHovered();
}

} // namespace

// 网格条: 端 / 只数 / 周期 / 权重 / 融资 一行, ST / 板块 / 过滤 (下拉) 一行; 悬停的维 / 取值 → ui.dim / ui.val (本帧图起按它着色 / 提亮)
void grid_bar(TabStyleState &ui) {
  int hover = -1, val = -1;
  // 维表的一维 (取值名 = pool::value_cn, 端名随打开的风格)
  const auto dim = [&](int d) {
    const features::pool::DimDef &df = features::pool::kDimDefs[d];
    int v = -1;
    bool on = false;
    if (df.kind == features::pool::kKindFilter)
      on = dropdown(ui, d, v);
    else {
      const char *names[8], *tips[8];
      assert(features::pool::dim_size(d) <= 8);
      for (int i = 0; i < features::pool::dim_size(d); ++i)
        names[i] = features::pool::value_cn(d, i, ui.grid.style()), tips[i] = df.values[i].tip;
      on = toggles(ui, d, names, tips, features::pool::dim_size(d), v);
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
  ui.dim = hover, ui.val = val;
}

// 改动: +新 / −去 [确认…] (弹窗列出改动, 写 pools.json) [撤销]; 返回 本帧落地了新池表
bool changes(TabStyleState &ui) {
  std::vector<Spec> add, del;
  for (const Spec &p : ui.chosen)
    if (!has(ui.landed, p))
      add.push_back(p);
  for (const Spec &p : ui.landed)
    if (!has(ui.chosen, p))
      del.push_back(p);
  constexpr const char *kModal = "确认选池##style_confirm";
  ImGui::SameLine(0, 16);
  if (add.empty() && del.empty()) {
    ImGui::TextDisabled("选池 %zu (= 落地)", ui.landed.size());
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
      ui.chosen = ui.landed, ++ui.pick_gen;
    if (ImGui::IsItemHovered())
      kit::tip("选中回到落地");
  }
  if (!ImGui::BeginPopupModal(kModal, nullptr, ImGuiWindowFlags_AlwaysAutoResize))
    return false;
  ImGui::Text("写入 %s: 池表 %zu → %zu (随即进程内重启, 计算 / 各页换用新池表)", disk::path(disk::PoolsFile).c_str(), ui.landed.size(), ui.chosen.size());
  // 池名 = 新池表序的简称 (同简称加 A/B/C…); 去掉的按旧池表序
  const std::vector<std::string> now = features::pool::aliases(ui.chosen), was = features::pool::aliases(ui.landed);
  const auto alias = [](const std::vector<Spec> &t, const std::vector<std::string> &a, const Spec &p) { return a[static_cast<size_t>(std::ranges::find(t, p) - t.begin())]; };
  const float lh = ImGui::GetTextLineHeightWithSpacing();
  begin_panel("##style_diff", kit::Tone::Mid, ImVec2(0, std::min(static_cast<float>(add.size() + del.size()) * lh + lh, 24.0f * lh)));
  for (const Spec &p : add) {
    ImGui::TextColored(kit::kStratCol, "+ %s  %s", alias(ui.chosen, now, p).c_str(), features::pool::code(p).c_str());
    if (ImGui::IsItemHovered())
      features::gui::pool_tip(p, alias(ui.chosen, now, p) + "  " + features::pool::code(p));
  }
  for (const Spec &p : del) {
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "− %s  %s", alias(ui.landed, was, p).c_str(), features::pool::code(p).c_str());
    if (ImGui::IsItemHovered())
      features::gui::pool_tip(p, alias(ui.landed, was, p) + "  " + features::pool::code(p));
  }
  kit::end_panel();
  const bool fits = ui.chosen.size() + 1 <= features::kMaxPools;
  if (!fits)
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "子池至多 %zu 个 (库号 = 池 × 档 是 8 位)", features::kMaxPools - 1);
  ImGui::BeginDisabled(!fits);
  const bool landed = kit::primary("写入", kit::btn_size());
  if (landed) {
    features::pool::save_pools(ui.chosen);
    ui.landed = ui.chosen, ++ui.pick_gen;
    ImGui::CloseCurrentPopup();
  }
  ImGui::EndDisabled();
  ImGui::SameLine();
  if (ImGui::Button("取消", kit::btn_size()))
    ImGui::CloseCurrentPopup();
  ImGui::EndPopup();
  return landed;
}

} // namespace beta::gui::detail
