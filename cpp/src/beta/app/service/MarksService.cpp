#include "beta/app/service/MarksService.hpp"

#include <utility>

namespace beta::app {

bool MarksService::run(MarksRequest &req) {
  if (!list_)
    list_ = risk::load_list();
  auto out = risk::marks(*list_, req.model, *req.facts, req.today, req.ready, cancel_, board());
  if (!out || cancel_.load(std::memory_order_relaxed))
    return false;
  post(std::move(out));
  return true;
}

} // namespace beta::app
