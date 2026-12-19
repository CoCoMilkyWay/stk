#pragma once

#include <memory>

namespace kit {
struct TaskHandle;
}
namespace market::app {
struct MarketHub;
}
namespace alpha::app {
struct AlphaHub;
}

namespace market::gui {

kit::TaskHandle create_market_task(std::shared_ptr<app::MarketHub> quote, std::shared_ptr<alpha::app::AlphaHub> engine);

} // namespace market::gui
