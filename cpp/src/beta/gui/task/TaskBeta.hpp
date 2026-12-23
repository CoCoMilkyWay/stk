#pragma once

#include <memory>

namespace kit {
struct TaskHandle;
}
namespace features::app {
struct FeaturesHub;
}

namespace beta::app {
class RiskHub;
}

namespace beta::gui {

kit::TaskHandle create_beta_task(std::shared_ptr<features::app::FeaturesHub> compute, std::shared_ptr<app::RiskHub> risk);

} // namespace beta::gui
