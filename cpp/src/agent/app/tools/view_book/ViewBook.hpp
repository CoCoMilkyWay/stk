#pragma once

// =============================================================================
// view_book — 看盘口: 纯后台 (Pure 形), 逐笔重放进 worker 线程常驻的订单簿 (不经特征库)
// =============================================================================
//   一种模式 {code, date, time}: 逐时表每行 = 窗口 / 10 (取整到秒), 大单门槛 = 当日新挂单额的 99.5 分位, 全簿剖面取窗口末那一秒;
//   窗口含竞价段 (开盘 09:15–09:25 / 收盘 14:57–15:00) = 集合竞价版式 (逐时表多参考价 / 匹配 / 未匹配)
//   版式 build() → Page; 展示另画逐秒成交价 / 累计主动净额 / 全簿剖面 (agent/gui/tools/view_book/ViewBook.cpp); 说明 tools/view_book/README.md
// =============================================================================

#include "agent/app/tools/Rig.hpp"

#include <cmath>
#include <string>
#include <vector>

namespace agent::app {

inline constexpr const char *kBookKinds[] = {"新挂", "撤单", "被吃完", "扫单"};

struct BookRes final : Res {      // 模式 = 窗口含集合竞价段 BookAuction / 否则 BookContinuous
  std::string code, date, window; // 代码 / 日 YYYY-MM-DD / 窗口 HH:MM-HH:MM
  size_t orders = 0;
  int secs = 0; // 窗口交易秒数
  bool traded = false;
  double open = 0, high = 0, low = 0, close = 0, amt = 0;
  double big = 0;
  double taker[2]{}, maker[2]{}, cancel[2]{};
  double first = 0, last = 0, spread = NAN;
  std::vector<double> price, net; // 逐秒成交价 (前值延续) / 累计主动买 − 主动卖 (万)
  int step = 1;
  struct Row {
    int clock = 0;
    double last = NAN, bid = 0, ask = 0;
    double taker[2]{}, maker[2]{}, cancel[2]{}, depth[2]{};
    double ref = 0, matched = 0, imbalance = 0;
  };
  std::vector<Row> rows;
  int count[4][2]{};
  double amount[4][2]{}, levels[2]{};
  double life[2] = {NAN, NAN}; // 撤单寿命中位 (买 / 卖)
  size_t events = 0;
  struct Event {
    int clock = 0, cs = 0, kind = 0, side = 0, levels = 0;
    double price = 0, first = 0, amount = 0, life = -1, best = 0; // best = 委托到达前同侧最优价 (0 = 无盘口)
  };
  std::vector<Event> top; // 额最大的若干起 (按时序)
  int at = 0;
  double book_bid = 0, book_ask = 0;
  struct Level {
    bool bid = false;
    int rank = 0;
    double price = 0, amount = 0;
  };
  std::vector<Level> profile;      // 卖 (远 → 近) 再买 (近 → 远)
  void build();                    // 填版式 (先 brief)
  void brief();                    // 一行 + 折叠的关键数 (竞价 / 窗口 · 大单)
  void plot(int i) const override; // 0 = 逐秒成交价 / 累计主动净额; 1 = 全簿剖面
};

} // namespace agent::app
