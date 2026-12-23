#include "alpha/app/service/CostService.hpp"
#include "alpha/cost/Fit.hpp"

#include <memory>
#include <optional>
#include <utility>

namespace alpha::app {

CostService::CostService() {
  if (std::optional<cost::Model> m = cost::load())
    post(std::make_shared<const cost::Model>(std::move(*m)));
  start();
}

bool CostService::run(CostRequest &) {
  std::optional<cost::Model> m = cost::train(*this, cancel_);
  if (!m)
    return false;
  cost::save(*m);
  post(std::make_shared<const cost::Model>(std::move(*m)));
  return true;
}

} // namespace alpha::app
