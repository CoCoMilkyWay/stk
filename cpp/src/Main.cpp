#include "agent/engine/rig/Notes.hpp"            // kNoteKinds
#include "alpha/engine/factors/library/File.hpp" // valid_factor_name
#include "data/engine/fund/Axis.hpp"             // asset_axis
#include "data/engine/fund/Spec.hpp"             // kSpecs
#include "features/engine/schema/Levels.hpp"     // kTierIds / has_level
#include "features/engine/store/file/Pools.hpp"
#include "features/engine/store/read/Reader.hpp"
#include "lib/disk/Disk.hpp"
#include "lib/disk/Tidy.hpp"
#include "lib/rule/Label.hpp"                   // hold_parse
#include "market/engine/quote/base/Foreign.hpp" // kLvlName / kForeignDefs (外盘 K 的级 / 品种码)
#include "shell/gui/window/Gui.hpp"

#include <algorithm>
#include <iterator>
#include <optional>
#include <string_view>

// ============================================================================
// 落盘段的值域: 各段取值在其所属模块的真相表里 (池表 / 档 / 层 / 因子层 / 持有期 / 基本面表 / 因子名 / 记录类 / 外盘级与品种码);
// disk 在底层不认上层, 入口把这张表接上 (disk::bind_known)
// ============================================================================
namespace {

using namespace disk;

std::optional<features::TierId> tier_of(std::string_view name) {
  for (const features::TierId t : features::kTierIds)
    if (name == features::tier_name(t))
      return t;
  return std::nullopt;
}

data::fund::Shape table_shape(Node n) {
  switch (n) {
  case FundShard:
    return data::fund::Shape::Month;
  case FundDaily:
    return data::fund::Shape::Daily;
  default:
    return data::fund::Shape::Meta;
  }
}

// 段值在各模块的真相表里
bool known(Node n, const Key &k) {
  switch (def(n).seg) {
  case Seg::Pool:
    return features::store::has_pool(k.pool);
  case Seg::Tier:
    return tier_of(k.tier).has_value();
  case Seg::Lvl: {
    const std::optional<features::TierId> t = tier_of(k.tier);
    for (size_t l = 0; t && l < features::kLevelCount; ++l)
      if (features::has_level(*t, l) && k.lvl == features::level_name(l))
        return true;
    return false;
  }
  case Seg::Level:
    return std::any_of(alpha::factors::kFactorLevels.begin(), alpha::factors::kFactorLevels.end(), [&](const auto &l) { return k.level == l.name; });
  case Seg::Hold: {
    rule::HoldId h = rule::kHoldT1;
    return hold_parse(k.hold, h);
  }
  case Seg::Table:
    return std::any_of(data::fund::kSpecs.begin(), data::fund::kSpecs.end(), [&](const data::fund::Spec &s) {
      return s.name == k.name && (n == FundAuditSheet ? data::fund::audited(s) : s.shape == table_shape(n));
    });
  case Seg::Factor:
  case Seg::Portfolio:
    return alpha::factors::valid_factor_name(k.name);
  case Seg::Note:
    return std::any_of(std::begin(agent::kNoteKinds), std::end(agent::kNoteKinds), [&](const auto &d) { return k.name == d.id; });
  case Seg::Ledger:
    return k.name.size() == 16 && k.name.find_first_not_of("0123456789abcdef") == std::string::npos;
  case Seg::Patch:
    return k.name.size() <= 20 && k.name.find_first_not_of("0123456789") == std::string::npos;
  case Seg::FgnLvl:
    return std::any_of(std::begin(market::quote::kLevelName), std::end(market::quote::kLevelName), [&](const char *l) { return k.level == l; });
  case Seg::FgnCode:
    return std::any_of(std::begin(market::quote::kForeignDefs), std::end(market::quote::kForeignDefs), [&](const auto &d) { return k.name == d.code; });
  default:
    return true;
  }
}

} // namespace

int main() {
  disk::bind_known(&known);
  disk::tidy();
  // 补不回的件 (布局表属 State) 开机即读: 坏即在此停下, 不留到运行中途
  features::store::feature_pools();
  data::fund::asset_axis();
  features::store::Reader::sweep_stale();
  return shell::gui::run_gui();
}
