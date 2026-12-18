#pragma once

#include <memory>

namespace shell {
struct TaskHandle;
}
namespace compute::app {
struct ComputeHub;
}

namespace features::gui {

shell::TaskHandle CreateFeaturesTask(std::shared_ptr<compute::app::ComputeHub> compute);

} // namespace features::gui
