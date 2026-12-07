// 实盘 Bar 档一库: CS 一侧 (见 worker/live/LiveBar.hpp). 本 TU fast-math (同 StageCs.cpp): 截面列逐位同回测.
#include "worker/live/LiveBar.hpp"

#include "features/CoreCs.hpp"
#include "features/Panel/Pool.hpp"

#include <span>

struct LiveBar::Cs {
  pool::Panel members;
  PerTier<FeatureLib> libs;
  CoreCs<bar::Tier> core;
  Cs(const FeatureLib &lib, const fund::Panel &fund, misc::Ymd today)
      : members(pool::Panel::build(lib.id, fund, std::span(&today, 1), lib)), libs([&] {
          PerTier<FeatureLib> l;
          l[TierId::Bar] = lib;
          return l;
        }()),
        core(lib.axis.size(), members, libs) {}
};

void LiveBar::CsDel::operator()(Cs *p) const { delete p; }

LiveBar::Cs *LiveBar::cs_open(const FeatureLib &lib, const fund::Panel &fund, misc::Ymd today, const Day &day, const Day &prev) {
  Cs *c = new Cs(lib, fund, today);
  c->core.begin_day(day, prev, today, lib.dates.back());
  return c;
}

void LiveBar::cs_beat(Cs &cs, size_t t) { cs.core.compute_and_store(t); }
