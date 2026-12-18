#pragma once

#include <memory>

namespace shell {
struct TaskHandle;
}
namespace market::app {
struct QuoteHub;
}

namespace data::gui {

shell::TaskHandle CreateDatabaseTask(std::shared_ptr<const market::app::QuoteHub> quote);

} // namespace data::gui
