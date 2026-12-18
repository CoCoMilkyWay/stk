#include "shared/Feature.hpp"

#include <algorithm>
#include <cassert>

// ============================================================================
// Feature Constructor
// ============================================================================
Feature::Feature() {
  // Initialize metadata from compile-time arrays on construction (每档一份)
  for (size_t t = 0; t < TIER_COUNT; ++t)
    metadata[t].init_from_compile_time(static_cast<TierId>(t));
}

// ============================================================================
// Feature::Metadata Implementation
// ============================================================================

void Feature::Metadata::init_from_compile_time(TierId t) {
  tier = t;
  for (size_t lvl = 0; lvl < LEVEL_COUNT; ++lvl) {
    const auto f = feature_meta::features(t, lvl); // 档缺的层为空
    features[lvl].assign(f.begin(), f.end());
  }
  auto d = feature_meta::deps(t);
  std::move(d.begin(), d.end(), deps);
}

// ============================================================================
// Feature::Selection Implementation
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
// Feature Implementation
// ============================================================================

void Feature::clear() { selection.clear(); }
