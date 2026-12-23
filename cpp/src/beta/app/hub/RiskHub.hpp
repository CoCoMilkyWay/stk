// RiskHub — Beta 每帧推进一次, Market / Live 只查快照。就绪 / 换日 / 模型或个股事件换代即派发日结
#pragma once

#include "beta/app/service/MarksService.hpp"

#include <memory>
#include <string>
#include <string_view>

namespace data::asset {
struct Info;
}
namespace state {
struct SharedData;
}

namespace beta::app {

class RiskHub {
public:
  void frame(const state::SharedData &data);
  const risk::Model *model() const { return model_.get(); }
  std::shared_ptr<const risk::Facts> facts(const data::asset::Info &info); // 研究与日结共用
  const risk::Mark *find(std::string_view pool, uint32_t id) const;
  const risk::Mark *find(std::string_view pool, const std::string &code) const; // Live 的 6 位代码

private:
  std::shared_ptr<const risk::Model> model_;
  std::shared_ptr<const risk::Facts> facts_;
  std::shared_ptr<const risk::Marks> marks_;
  std::unique_ptr<MarksService> service_;
  base::Sent<MarksRequest> sent_;
};

} // namespace beta::app
