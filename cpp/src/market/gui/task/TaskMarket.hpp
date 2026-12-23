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

namespace beta::app {
class RiskHub;
}

namespace market::gui {

kit::TaskHandle create_market_task(std::shared_ptr<app::MarketHub> quote, std::shared_ptr<alpha::app::AlphaHub> engine, std::shared_ptr<beta::app::RiskHub> risk);

} // namespace market::gui
