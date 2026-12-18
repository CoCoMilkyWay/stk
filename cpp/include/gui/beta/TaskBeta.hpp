#pragma once

#include <memory>

namespace kit {
struct TaskHandle;
}
namespace compute::app {
struct ComputeHub;
}

namespace beta::gui {

kit::TaskHandle CreateBetaTask(std::shared_ptr<compute::app::ComputeHub> compute);

} // namespace beta::gui
