#include "data/engine/fund/Sync.hpp"

#include <chrono>
#include <string>

namespace data::fund::sync {

void plan(const Spec &s, const Round &r, std::vector<Task> &out) {
  for (const Slot &sl : slots(s, r)) {
    if (sl.st == State::Frozen || (sl.st == State::Open && s.shape == Shape::Daily))
      continue;
    if (sl.sh && r.now.at - sl.sh->mtime < std::chrono::seconds(kDedupSecs))
      continue;
    Task t = sl.replace(s);
    if (sl.st == State::Open) {
      const Ymd m = mark(s, *sl.sh);
      if (m && s.shape == Shape::Month && s.snap == Snap::Day)
        continue;
      if (m) {
        t.w.lo = base::add_days(m, 1);
        t.how = s.shape == Shape::Month ? Write::Append : Write::Replace;
      }
    }
    if (t.w.lo <= t.w.hi)
      out.push_back(t);
  }
}

std::string label(const Task &t) {
  if (t.spec->shape == Shape::Daily)
    return t.spec->name + " " + base::dash(t.at);
  const std::string where = t.spec->name + " " + (t.at == 0 ? "_meta" : base::dash_ym(base::ym_of(t.at)));
  return t.how == Write::Append ? where + " +[" + base::dense(t.w.lo) + "..]" : where;
}

} // namespace data::fund::sync
