#pragma once

#include <memory>

namespace kit {
struct TaskHandle;
}
namespace compute::app {
struct ComputeHub;
}

namespace features::gui {

kit::TaskHandle CreateFeaturesTask(std::shared_ptr<::compute::app::ComputeHub> compute);

} // namespace features::gui
