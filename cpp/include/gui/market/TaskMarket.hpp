#pragma once

#include <memory>

namespace shell {
struct TaskHandle;
}
namespace market::app {
struct QuoteHub;
}
namespace alpha::app {
struct EngineHub;
}

namespace market::gui {

shell::TaskHandle CreateMarketTask(std::shared_ptr<app::QuoteHub> quote, std::shared_ptr<alpha::app::EngineHub> engine);

} // namespace market::gui
