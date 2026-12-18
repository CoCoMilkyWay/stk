// view 的图: 20 组每期超额 / LS 累计 (净, 对数) / 各表达式的分布 (版式见 tools/view/*.cpp)
#include "agent/tools/view/View.hpp"
#include "gui/agent/Widgets.hpp"

namespace agent {

using namespace gui::ui;

void ViewRes::plot(int i) const {
  if (i == 0 && !ViewRes::groups.empty())
    groups_plot("20 组每期超额##grp", ViewRes::groups, 160.0f);
  else if (i == 1 && !ls.empty())
    line_plot("LS 累计 (净, 对数)##ls", ls, 150.0f, "累计", &ViewRes::ls_ticks);
  else if (i == 2)
    for (size_t k = 0; k < dists.size(); ++k) {
      ImGui::PushID(static_cast<int>(k));
      hist_plot((dists[k].name + " 分布##h").c_str(), ViewRes::dists[k].hist, ViewRes::dists[k].lo, ViewRes::dists[k].hi, 110.0f);
      ImGui::PopID();
    }
}

} // namespace agent
