#pragma once

#include <memory>

namespace kit {
struct TaskHandle;
}
namespace market::app {
struct MarketHub;
}
namespace live::app {
class AccountHub;
}

namespace live::gui {

kit::TaskHandle create_live_task(std::shared_ptr<market::app::MarketHub> quote, std::shared_ptr<app::AccountHub> account);

} // namespace live::gui
