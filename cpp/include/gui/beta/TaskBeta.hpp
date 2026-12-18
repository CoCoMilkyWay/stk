#pragma once

#include <memory>

namespace shell {
struct TaskHandle;
}
namespace compute::app {
struct ComputeHub;
}

namespace beta::gui {

shell::TaskHandle CreateBetaTask(std::shared_ptr<compute::app::ComputeHub> compute);

} // namespace beta::gui
