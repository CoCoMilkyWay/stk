#include "alpha/app/service/LevelsService.hpp"
#include "alpha/engine/factors/library/File.hpp"

#include <cassert>
#include <memory>

namespace alpha::app {

bool LevelsService::run(LevelsRequest &req) {
  assert(req.feature);
  auto out = std::make_shared<LevelsResult>();
  out->req = req;
  out->unsearched = factors::unsearched_levels(*req.feature, req.pool);
  post(std::move(out));
  return true;
}

} // namespace alpha::app
