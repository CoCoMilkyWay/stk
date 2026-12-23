#include "lib/factor/stat/model/Mode.hpp"

namespace factor::stat {

rule::Holds holds_on(int seg) {
  rule::Holds s;
  for (int i = 0; i < rule::kHoldCount; ++i)
    if (hold_ok(static_cast<rule::HoldId>(i), geo_of(seg)))
      s = s.with(static_cast<rule::HoldId>(i));
  return s;
}

void assert_holds(const rule::Holds &hd, int seg) {
  assert(hd.n >= 1 && hd.n <= rule::kHoldCount);
  for (int i = 0; i < hd.n; ++i)
    assert(hold_ok(hd.k[i], geo_of(seg)) && "持有期在本层不合法 (分钟型须是行长整数倍且尾部不吞整段; 日层无 close)");
  (void)seg;
}

int hold_reach(const rule::Holds &hd, int seg) {
  int m = 0;
  for (int i = 0; i < hd.n; ++i)
    m = std::max(m, hold_on(hd.k[i], geo_of(seg)).h);
  return m;
}

} // namespace factor::stat
