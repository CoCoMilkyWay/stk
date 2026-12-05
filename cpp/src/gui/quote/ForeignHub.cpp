#include "gui/quote/ForeignHub.hpp"

namespace GUI::Quote {

ForeignIn ForeignHub::in(const SharedData &) { return {svc_.latest()}; }

Today<ForeignView> ForeignHub::today(const ForeignIn &in, const std::shared_ptr<const PriceView> &view, const std::shared_ptr<const Live> &sina) {
  if (!sina)
    return {nullptr, in.raw};
  day_.update({in.raw, sina->date, sina->prev, view ? view->tape[kForeign] : nullptr},
              [&](std::shared_ptr<const Days> &d) { d = foreign_today(*in.raw, sina->date, sina->prev, std::get<3>(day_.key).get(), wall_now()); });
  return {day_.val, in.raw};
}

} // namespace GUI::Quote
