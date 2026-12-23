#include "shared/gui/table/Sort.hpp"
#include "imgui.h"

namespace kit {

SheetSort sheet_sort() {
  const ImGuiTableSortSpecs *ss = ImGui::TableGetSortSpecs();
  if (!ss || ss->SpecsCount == 0 || ImGui::TableGetColumnFlags(ss->Specs[0].ColumnIndex) & ImGuiTableColumnFlags_NoSort)
    return {};
  return {ss->Specs[0].ColumnIndex, ss->Specs[0].SortDirection == ImGuiSortDirection_Descending};
}

} // namespace kit
