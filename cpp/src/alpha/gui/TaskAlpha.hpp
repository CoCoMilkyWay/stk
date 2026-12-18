#pragma once

#include <memory>

namespace kit {
struct TaskHandle;
}
namespace features::app {
struct FeaturesHub;
}
namespace alpha::app {
struct AlphaHub;
}

namespace alpha::gui {

kit::TaskHandle CreateAlphaTask(std::shared_ptr<features::app::FeaturesHub> compute, std::shared_ptr<app::AlphaHub> engine);

} // namespace alpha::gui
