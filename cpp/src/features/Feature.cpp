#include "features/Feature.hpp"

#include <algorithm>
#include <cassert>

namespace features {

// ============================================================================
// Feature 构造
// ============================================================================
Feature::Feature() {
  // Initialize metadata from compile-time arrays on construction (每档一份)
  for (size_t t = 0; t < kTierCount; ++t)
    metadata[t].init_from_compile_time(static_cast<TierId>(t));
}

// ============================================================================
// Feature::Metadata
// ============================================================================

void Feature::Metadata::init_from_compile_time(TierId t) {
  tier = t;
  for (size_t lvl = 0; lvl < kLevelCount; ++lvl) {
    const auto f = meta::features(t, lvl); // 档缺的层为空
    features[lvl].assign(f.begin(), f.end());
  }
  auto d = meta::deps(t);
  std::move(d.begin(), d.end(), deps);
}

// ============================================================================
// Feature::Selection
// ============================================================================

void Feature::Selection::clear_filters() {
  filter_data_type.clear();
  filter_cat_l1.clear();
  filter_cat_l2.clear();
  filter_ts_tf.clear();
  filter_cs_method.clear();
}

void Feature::Selection::clear() {
  clear_filters();
  picked.clear();
}

// ============================================================================
// Feature
// ============================================================================

void Feature::clear() { selection.clear(); }

} // namespace features
