#pragma once

#include "features/engine/method/CsId.hpp"
#include "features/engine/schema/Levels.hpp"
#include "features/engine/schema/Schema.hpp"

#include <set>
#include <string_view>

namespace state {
struct SharedData;
}

namespace features::gui {

// 池、档和层只决定当前视图。已选列各自绑定库和层，按档、库、层、列定序。
struct Selection {
  PoolId pool = kAllPool;
  TierId tier = TierId::Bar;
  int level = L_1min;
  std::set<ColRef> picked;

  std::set<FeatureDataType> filter_data_type;
  std::set<std::string_view> filter_cat_l1, filter_cat_l2;
  std::set<ts::TfId> filter_ts_tf;
  std::set<cs::MethodId> filter_cs_method;

  LibId lib() const { return lib_id(pool, tier); }
  const ColRef *primary() const { return picked.empty() ? nullptr : &*picked.begin(); }
  void clear_filters();
};

void render_scope(state::SharedData &data, Selection &sel);

} // namespace features::gui
