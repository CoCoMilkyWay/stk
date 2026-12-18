#pragma once

#include <memory>

namespace kit {
struct TaskHandle;
}
namespace market::app {
struct QuoteHub;
}

namespace data::gui {

kit::TaskHandle CreateDatabaseTask(std::shared_ptr<const market::app::QuoteHub> quote);

} // namespace data::gui
