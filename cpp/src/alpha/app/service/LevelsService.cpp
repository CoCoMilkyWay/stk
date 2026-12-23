#include "alpha/app/service/LevelsService.hpp"
#include "alpha/factors/File.hpp"

#include <cassert>
#include <memory>

namespace alpha::app {

bool LevelsService::run(LevelsRequest &req) {
  assert(req.feature);
  auto o = std::make_shared<Levels>();
  o->req = req;
  o->unsearched = factors::unsearched_levels(*req.feature, req.pool);
  post(std::move(o));
  return true;
}

} // namespace alpha::app
