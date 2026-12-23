#include "alpha/gui/widget/ScopeBar.hpp"

#include "features/store/file/Lib.hpp"
#include "lib/kit/theme/Theme.hpp"
#include "lib/kit/widget/Widget.hpp"
#include "lib/state/PoolOrder.hpp"
#include "lib/state/SharedData.hpp"

#include "imgui.h"

#include <algorithm>
#include <cstdio>
#include <memory>
#include <optional>
#include <ranges>
#include <string>

namespace alpha::gui {

bool scope_bar(ScopeBarState &s, state::SharedData &data, uint64_t files_gen) {
  bool years_changed = false;
  if (!s.pool_defaulted) { // 首次进页: 默认池 = 因子最多的池 (并列取池表序在前的; 都没有 → 不动)
    s.pool_defaulted = true;
    s.pools = features::gui::pool_marks();
    size_t best = 0;
    for (const features::PoolId p : state::pool_order())
      if (s.pools.factors[p] > best)
        best = s.pools.factors[p], s.pool = p;
  }
  ImGui::BeginGroup();
  ImGui::TextDisabled("池");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(kit::em(9.0f));
  if (ImGui::BeginCombo("##factor_pool", features::store::pool_def(s.pool).name_cn.c_str())) {
    if (ImGui::IsWindowAppearing())
      s.pools = features::gui::pool_marks();
    if (const std::optional<features::PoolId> p = features::gui::pool_items(data, s.pool, s.pools, "##factor_pool_order"))
      s.pool = *p;
    ImGui::EndCombo();
  }
  ImGui::SameLine(0, kit::em(1.0f));
  ImGui::TextDisabled("层");
  const std::string key = features::store::pool_def(s.pool).name;
  std::shared_ptr<const app::LevelsResult> lvs; // 层条汇总 (所选池的; 别的池的 / 未出 = 空: 不标色)
  {
    if (!s.levels_service)
      s.levels_service = std::make_unique<app::LevelsService>();
    s.levels_sent.send(*s.levels_service, {.feature = &data.feature, .pool = key, .files = files_gen});
    if (lvs = base::latest(*s.levels_service); lvs && lvs->req.pool != key)
      lvs.reset();
    const bool repool = key != s.counted_key;
    if (repool || s.counted_gen != files_gen) {
      s.counted_key = key;
      s.counted_gen = files_gen;
      for (const factors::FactorLevel &l : factors::kFactorLevels) {
        const factors::FactorDir d = factors::factor_dir_of(key, l.id);
        s.level_files[l.id] = d.files().size();
        s.level_weights[l.id] = disk::list(d.weight, d.key).size();
      }
    }
    if (repool) { // 进页 / 换池: 切到该池最低频的有权重的层, 都没有则最低频的有因子基的层 (都没有 → 不动)
      const auto pick = [&](const factors::PerFactorLevel<size_t> &n) {
        for (const factors::FactorLevel &l : factors::kFactorLevels | std::views::reverse)
          if (n[l.id] > 0) {
            s.lv = l.id;
            return true;
          }
        return false;
      };
      if (!pick(s.level_weights))
        pick(s.level_files);
    }
  }
  // 层 = 档位按钮条 (单选; 项带 权重数 / 因子基数), 细 → 粗; 没搜全的层字标警示色
  for (const factors::FactorLevel &l : factors::kFactorLevels) {
    char label[64];
    std::snprintf(label, sizeof(label), "%s (%zu/%zu)###flvl%d", l.name, s.level_weights[l.id], s.level_files[l.id], l.id);
    ImGui::SameLine(0, &l == &factors::kFactorLevels.front() ? -1.0f : 2.0f);
    if (kit::toggle_btn(label, l.id == s.lv, false, lvs && lvs->unsearched[l.id] > 0 ? &kit::theme::kWarn : nullptr))
      s.lv = l.id;
  }
  ImGui::SameLine(0, kit::em(1.0f));
  ImGui::TextDisabled("评估期");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(kit::em(5.5f));
  // 年数封顶于 alpha::factors::year_cap (Inspect 整期装不下时记下): 刚碰到上限 → 降到上限; 往上加到顶 → 不动 + warning
  const int cap = factors::year_cap(key, s.lv);
  if (cap > 0 && s.years > cap) {
    std::fprintf(stderr, "[alpha] %s / %s: 评估年数 %d → %d 年 (整期装不下内存 / 显存预算)\n", key.c_str(), factors::factor_level(s.lv).name, s.years, cap);
    s.years = cap;
    years_changed = true;
  }
  if (int y = s.years; ImGui::InputInt("年##eval_years", &y)) {
    if (cap > 0 && y > cap)
      std::fprintf(stderr, "[alpha] %s / %s: 评估年数已到上限 %d 年 (整期装不下内存 / 显存预算), 不能再加\n", key.c_str(), factors::factor_level(s.lv).name, cap);
    y = std::max(y, 1);
    if (cap > 0)
      y = std::min(y, cap);
    if (y != s.years) {
      s.years = y;
      years_changed = true;
    }
  }
  if (cap > 0) {
    ImGui::SameLine();
    ImGui::TextDisabled("(上限 %d 年)", cap);
  }
  ImGui::EndGroup();
  // 因子层 = 所用特征的最细层 (叶写全名 档.层.列); 门控 / 标签在因子池的 Bar 库 (截面 = 该库 cs_valid);
  // 用了 lob.* 叶 (只 min 层有) 评估期缩到同池 Lob 库落盘日; 因子基 output/alpha/factors/<层>/ (全局) × 权重 output/alpha/weights/<池>/<层>/
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("池 + 因子层 (括号里是 本池权重数 / 因子基数; 因子基各池共享, 权重按池) + 评估期\n"
             "• 窗长 d 等参数按本层行数计\n"
             "• 层名黄 = 本池该层有因子没搜全 (有持有期没 Search 结局, 评估期不论; BROKEN / 缺库的同算)\n"
             "• 评估期 = 所用特征库落盘日交集的最近 N 年 (Run / Search / Inspect 同一段; Market 组合恒用全期),\n"
             "  其前另装 10%% 预热日只给回看, 不计统计;\n"
             "  表里按别的年数算的统计照常可用, 只在 period 列标红, 重跑才换成本段的;\n"
             "  Inspect 整期一次装进内存, 装不下时年数封顶于装得下的最多年数 (本次运行内, 按池 + 层)\n"
             "• 有计算在跑时, 先取消, 停下后切过去");
  return years_changed;
}

} // namespace alpha::gui
