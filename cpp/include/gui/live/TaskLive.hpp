#pragma once

#include <memory>

namespace shell {
struct TaskHandle;
}
namespace market::app {
struct QuoteHub;
}
namespace live::app {
class AccountHub;
}

namespace live::gui {

shell::TaskHandle CreateLiveTask(std::shared_ptr<market::app::QuoteHub> quote, std::shared_ptr<app::AccountHub> account);

} // namespace live::gui
