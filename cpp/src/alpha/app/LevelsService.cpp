#include "alpha/app/LevelsService.hpp"
#include "alpha/factors/File.hpp"

#include <cassert>
#include <memory>

namespace alpha::app {

bool LevelsService::run(LevelsRequest &req) {
  assert(req.feature);
  const factors::LevelScan s = factors::scan_levels(*req.feature, req.pool, req.fee, req.amount);
  auto o = std::make_shared<Levels>();
  o->req = req;
  o->unsearched = s.unsearched;
  o->live_files = s.live.size();
  for (const factors::Factor &f : s.live)
    o->live_weights += f.holds.size();
  post(std::move(o));
  return true;
}

} // namespace alpha::app
