#include "features/gui/widget/FeatureFilter.hpp"
#include "features/engine/schema/Feature.hpp"
#include "features/engine/schema/Integrity.hpp"

#include <mutex>
#include <set>
#include <string_view>

namespace features::gui {
namespace {

template <class K, class V>
bool admits(const std::set<K> &s, const V &v) { return s.empty() || s.contains(v); }

bool passes(const Feature::Selection &sel, const ColMeta &f, const char *cat2) {
  return admits(sel.filter_data_type, f.data_type) && admits(sel.filter_cat_l1, std::string_view(f.cat_l1)) &&
         admits(sel.filter_cat_l2, std::string_view(cat2)) && admits(sel.filter_ts_tf, f.ts_tf) &&
         admits(sel.filter_cs_method, f.cs_method); // CS Tf 不参与过滤
}

} // namespace

const char *effective_cat2(const ColMeta &f, const app::Preview::Cell &cell) {
  const char *c = cat2_of(f, cell.integrity);
  return c ? c : kCat2Unknown;
}

void filtered_feature_indices(const Feature &feature, const app::Preview &pv, std::vector<int> &out) {
  std::lock_guard<std::mutex> preview_lock(pv.mutex);
  filtered_feature_indices_locked(feature, pv, out);
}

void filtered_feature_indices_locked(const Feature &feature, const app::Preview &pv, std::vector<int> &out) {
  const Feature::Selection &sel = feature.selection;
  const auto &features = feature.meta().features[sel.selected_level];
  out.clear();
  for (size_t i = 0; i < features.size(); ++i)
    if (passes(sel, features[i], effective_cat2(features[i], pv.cell(sel.tier, sel.selected_level, i))))
      out.push_back(static_cast<int>(i));
}

} // namespace features::gui
