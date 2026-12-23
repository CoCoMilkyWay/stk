#include "features/engine/store/file/Lib.hpp"
#include "features/engine/store/file/Pools.hpp"
#include "features/gui/tab/table/Common.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/disk/Disk.hpp"

#include <atomic>
#include <cassert>
#include <mutex>
#include <sstream>
#include <utility>

namespace features::gui {

// ============================================================================
// 特征表落地 JSON (给人看: 列表的 JSON 列, 一行一特征; 手写外层, 一行一 dump)
// ============================================================================

void save_feature_table_json(const app::Preview &pv) {
  using namespace detail;
  std::lock_guard<std::mutex> preview_lock(pv.mutex);
  if (pv.phase.load(std::memory_order_acquire) != base::Phase::Done)
    return;
  const store::Lib lib = store::load_lib(pv.spec.lib);
  assert(lib.ready() && "features.json: 当前库未建");

  std::ostringstream file;
  file << "{\n";
  file << " \"tier\": " << Json(tier_name(lib.tier())).dump() << ",\n";
  file << " \"pool\": " << Json(store::pool_def(lib.pool()).name).dump() << ",\n";
  file << " \"start_date\": " << Json(base::dash(lib.dates.front())).dump() << ",\n";
  file << " \"end_date\": " << Json(base::dash(lib.dates.back())).dump() << ",\n";
  file << " \"preview\": {\"rounds\": " << app::Preview::kRounds << ", \"assets_per_round\": " << app::Preview::kDraw << "},\n";

  bool first_level = true;
  for (size_t level = 0; level < kLevelCount; ++level) {
    if (!has_level(lib.tier(), level))
      continue;
    const size_t n = level_info(lib.tier(), level).n_fields;
    file << (first_level ? "" : ",\n") << " \"" << level_name(level) << "\": [\n";
    first_level = false;
    for (size_t i = 0; i < n; ++i) {
      const Row r = make_row(pv, {lib.id, static_cast<uint8_t>(level), static_cast<uint16_t>(i)}, nullptr);
      Json j;
      j["col"] = i;
      for (const Column &c : kColumns)
        if (c.key)
          if (Json v = c.dump(r); !v.is_null())
            j[c.key] = std::move(v);
      file << "  " << j.dump() << (i + 1 < n ? ",\n" : "\n");
    }
    file << " ]";
  }
  file << "\n}\n";
  disk::write(disk::RunLibPreview, store::lib_key(lib.id), file.str());
}

} // namespace features::gui
