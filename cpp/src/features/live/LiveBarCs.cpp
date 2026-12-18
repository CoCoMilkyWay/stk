// 实盘 Bar 档一库: CS 一侧 (见 features/live/LiveBar.hpp). 本 TU fast-math (同 StageCs.cpp): 截面列逐位同回测.
#include "features/live/LiveBar.hpp"

#include "features/CoreCs.hpp"
#include "features/panel/Pool.hpp"

#include <span>

struct LiveBar::Cs {
  pool::Panel members;
  PerTier<FeatureLib> libs;
  CoreCs<bar::Tier> core;
  Cs(const FeatureLib &lib, const fund::Panel &fund, std::span<const base::Ymd> days, const pool::Temp *up)
      : members(pool::Panel::build(lib.id, fund, days, lib, up)), libs([&] {
          PerTier<FeatureLib> l;
          l[TierId::Bar] = lib;
          return l;
        }()),
        core(lib.axis.size(), members, libs) {}
};

void LiveBar::CsDel::operator()(Cs *p) const { delete p; }

LiveBar::Cs *LiveBar::cs_open(const FeatureLib &lib, const fund::Panel &fund, std::span<const base::Ymd> days, const pool::Temp *up) {
  return new Cs(lib, fund, days, up);
}

void LiveBar::cs_begin(Cs &cs, const Day &day, const Day &prev, base::Ymd d, base::Ymd p) { cs.core.begin_day(day, prev, d, p); }

void LiveBar::cs_beat(Cs &cs, size_t t) { cs.core.compute_and_store(t); }

void LiveBar::cs_end(Cs &cs) { cs.core.end_day(); }
