#pragma once

#include <memory>

namespace kit {
struct TaskHandle;
}
namespace features::app {
struct FeaturesHub;
}

namespace features::gui {

kit::TaskHandle create_features_task(std::shared_ptr<::features::app::FeaturesHub> compute);

} // namespace features::gui
