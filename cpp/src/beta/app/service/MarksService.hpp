// MarksService — 后台持有近期事件, 整件发布各池当日在挂的标记
#pragma once

#include "beta/engine/risk/Marks.hpp"
#include "lib/base/thread/Progress.hpp"
#include "lib/base/thread/Service.hpp"

#include <cstdint>
#include <memory>
#include <optional>

namespace beta::app {

struct MarksRequest {
  uint32_t gen = 0;
  std::shared_ptr<const risk::Model> model;
  std::shared_ptr<const risk::Facts> facts;
  base::Ymd today = 0;
  bool ready = false;
  bool operator==(const MarksRequest &) const = default;
};

class MarksService : public base::Service<MarksService, MarksRequest>, public base::Latest<risk::Marks> {
  friend base::Service<MarksService, MarksRequest>;

public:
  static constexpr const char *kName = "MarksWorker";
  MarksService() { start(); }
  ~MarksService() { stop(); }

private:
  static constexpr base::Phase kStart = base::Phase::Loading;
  bool run(MarksRequest &req);

  std::optional<risk::MarkList> list_;
};

} // namespace beta::app
