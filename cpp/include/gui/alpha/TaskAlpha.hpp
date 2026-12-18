#pragma once

#include <memory>

namespace shell {
struct TaskHandle;
}
namespace compute::app {
struct ComputeHub;
}
namespace alpha::app {
struct EngineHub;
}

namespace alpha::gui {

shell::TaskHandle CreateAlphaTask(std::shared_ptr<compute::app::ComputeHub> compute, std::shared_ptr<app::EngineHub> engine);

} // namespace alpha::gui
