#pragma once

#include <memory>

namespace kit {
struct TaskHandle;
}
namespace features::app {
struct FeaturesHub;
}

namespace features::gui {

kit::TaskHandle CreateFeaturesTask(std::shared_ptr<::features::app::FeaturesHub> compute);

} // namespace features::gui
