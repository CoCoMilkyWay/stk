#include "gui/quote/ForeignHub.hpp"

namespace GUI::Quote {

ForeignIn ForeignHub::in(const SharedData &) {
  ForeignIn o{svc_.latest()};
  const Wall now = wall_now();
  const double w = wall_abs(now.date, now.i);
  for (size_t k = 0; k < kForeigns; ++k)
    o.done[k] = foreign_done(k, w);
  return o;
}

Today<ForeignView> ForeignHub::today(const ForeignIn &in, const std::shared_ptr<const PriceView> &view, const std::shared_ptr<const Live> &sina) {
  if (!sina)
    return {nullptr, in.raw};
  const Wall now = wall_now();
  day_.update({in.raw, in.done, now, view ? view->tape[kForeign] : nullptr},
              [&](std::shared_ptr<const Days> &d) { d = foreign_today(in, std::get<3>(day_.key).get(), now); });
  return {day_.val, in.raw};
}

} // namespace GUI::Quote
