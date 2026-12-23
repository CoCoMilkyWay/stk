#pragma once

#include <memory>

namespace kit {
struct TaskHandle;
}
namespace market::app {
struct MarketHub;
}

namespace data::gui {

kit::TaskHandle create_data_task(std::shared_ptr<const market::app::MarketHub> quote);

} // namespace data::gui
