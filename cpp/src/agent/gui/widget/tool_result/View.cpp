// view 的图: 20 组每期超额 / LS 累计 (净, 对数) / 各表达式的分布 (版式见 tools/view/*.cpp)
#include "agent/gui/widget/Controls.hpp"
#include "agent/gui/widget/tool_result/Common.hpp"

namespace agent::gui {

void plot_view(const ViewRes &r, int i) {
  if (i == 0 && !r.groups.empty())
    groups_plot("20 组每期超额##grp", r.groups, 160.0f);
  else if (i == 1 && !r.ls.empty())
    line_plot("LS 累计 (净, 对数)##ls", r.ls, 150.0f, "累计", &r.ls_ticks);
  else if (i == 2)
    for (size_t k = 0; k < r.dists.size(); ++k) {
      ImGui::PushID(static_cast<int>(k));
      hist_plot((r.dists[k].name + " 分布##h").c_str(), r.dists[k].hist, r.dists[k].lo, r.dists[k].hi, 110.0f);
      ImGui::PopID();
    }
}

} // namespace agent::gui
