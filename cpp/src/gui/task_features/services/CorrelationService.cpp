#include "gui/task_features/services/CorrelationService.hpp"
#include "shared/SharedData.hpp"

#include <algorithm>

namespace GUI::Features {

bool MakeCorrelationRequest(SharedData &data, const std::vector<ColRef> &in, CorrelationRequest &req) {
  req = CorrelationRequest{};
  std::vector<ColRef> cols;
  for (const ColRef &c : in) {
    if (data.feature.meta(c).data_type == FeatureDataType::META)
      continue; // ts_valid 自身不进矩阵 (它是门控不是特征)
    cols.push_back(c);
  }
  std::sort(cols.begin(), cols.end());
  cols.erase(std::unique(cols.begin(), cols.end()), cols.end());
  if (cols.size() < 2)
    return false; // 可算的列不足 (如 L_sec 只落 ts_valid / cs_valid)

  size_t lvl = L_1day; // 网格 = 最细层
  for (const ColRef &c : cols)
    lvl = std::min<size_t>(lvl, c.level);
  return reader::read_request(data.feature, {.level = lvl, .cols = std::move(cols)}, req.scope, req.spec.plan);
}

bool MakePairRequest(SharedData &data, LibId main, size_t level, const ColRef &a, const ColRef &b, CorrelationRequest &req) {
  assert(a != b && level <= std::min(a.level, b.level));
  req = CorrelationRequest{};
  return reader::read_request(data.feature, {.main = main, .level = level, .cols = {a, b}}, req.scope, req.spec.plan);
}

} // namespace GUI::Features
