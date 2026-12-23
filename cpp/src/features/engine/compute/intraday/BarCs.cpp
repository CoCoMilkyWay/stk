// 实盘 Bar 档一库: CS 一侧 (见 features/engine/compute/intraday/Bar.hpp). 本 TU fast-math (同 StageCs.cpp): 截面列逐位同回测.
#include "features/engine/compute/intraday/Bar.hpp"

#include "features/engine/graph/Cs.hpp"
#include "features/engine/pool/Panel.hpp"

#include <span>

namespace features::intraday {

struct Bar::Cs {
  pool::Panel members;
  PerTier<store::Lib> libs;
  core::Cs<bar::Tier> core;
  Cs(const store::Lib &lib, const fund::Panel &fund, std::span<const base::Ymd> days, const pool::Tmp *up)
      : members(pool::Panel::build(lib.id, fund, days, lib, up)), libs([&] {
          PerTier<store::Lib> l;
          l[TierId::Bar] = lib;
          return l;
        }()),
        core(lib.axis.size(), members, libs) {}
};

void Bar::CsDel::operator()(Cs *p) const { delete p; }

Bar::Cs *Bar::cs_open(const store::Lib &lib, const fund::Panel &fund, std::span<const base::Ymd> days, const pool::Tmp *up) {
  return new Cs(lib, fund, days, up);
}

void Bar::cs_begin(Cs &cs, const Day &day, const Day &prev, base::Ymd d, base::Ymd p) { cs.core.begin_day(day, prev, d, p); }

void Bar::cs_beat(Cs &cs, size_t t) { cs.core.compute_and_store(t); }

void Bar::cs_end(Cs &cs) { cs.core.end_day(); }

} // namespace features::intraday
