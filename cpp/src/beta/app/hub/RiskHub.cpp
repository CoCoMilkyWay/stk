#include "beta/app/hub/RiskHub.hpp"

#include "beta/engine/risk/Fact.hpp"
#include "data/engine/asset/Info.hpp"
#include "data/engine/fund/Axis.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/rule/Sec.hpp"
#include "shared/app/SharedData.hpp"

namespace beta::app {

std::shared_ptr<const risk::Facts> RiskHub::facts(const data::asset::Info &info) {
  if (!info.events.seq)
    return nullptr;
  if (!facts_ || facts_->events.seq != info.events.seq)
    facts_ = risk::facts_of(info);
  return facts_;
}

void RiskHub::frame(const state::SharedData &data) {
  model_ = risk::cur();
  if (!model_ || !data.asset_info.events.seq) {
    if (sent_.req.gen) {
      service_->request_cancel();
      sent_ = {};
      marks_.reset();
    }
    return;
  }
  if (!service_)
    service_ = std::make_unique<MarksService>();
  sent_.send(*service_, {.model = model_, .facts = facts(data.asset_info), .today = base::today_ymd(), .ready = data.task_state.ready()});
  marks_ = base::latest(*service_);
  if (marks_ && marks_->model != model_)
    marks_.reset();
}

const risk::Mark *RiskHub::find(std::string_view pool, uint32_t id) const {
  return marks_ ? marks_->find(pool, id) : nullptr;
}

const risk::Mark *RiskHub::find(std::string_view pool, const std::string &code) const {
  if (!marks_)
    return nullptr;
  const auto &axis = data::fund::asset_axis();
  const size_t id = axis.find(rule::code_ex(code, rule::exch_of(code)));
  return id < axis.size() ? find(pool, static_cast<uint32_t>(id)) : nullptr;
}

} // namespace beta::app
