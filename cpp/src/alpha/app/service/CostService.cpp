#include "alpha/app/service/CostService.hpp"
#include "alpha/engine/cost/Fit.hpp"

#include <memory>
#include <optional>
#include <utility>

namespace alpha::app {

CostService::CostService() {
  if (std::optional<cost::Model> model = cost::load())
    post(std::make_shared<const cost::Model>(std::move(*model)));
  start();
}

bool CostService::run(CostRequest &) {
  std::optional<cost::Model> model = cost::train(*this, cancel_);
  if (!model)
    return false;
  cost::save(*model);
  post(std::make_shared<const cost::Model>(std::move(*model)));
  return true;
}

} // namespace alpha::app
