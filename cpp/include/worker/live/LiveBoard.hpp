#pragma once
// 日内特征库 (临时库, worker/live/LiveBar.hpp) 的此刻状态 = 进程级公告板: 实盘因子服务 (gui/task_live/Factors.hpp) 逐库写, 各页只读 ——
//   Beta / Alpha → Compute 库表的「临时」列, Market 状态行的交易所表 (表下一节); 一句话 brief / 详情 detail 两处同一写法
//   只记起了的库 (Live → Board 选中组合所用的池, 子池另带上游 all.bar); 服务停 / 换行情日即清
//   两段源不同: 临时整日 = bar1m 分片 + 基本面 (Database → Sync, BigQuant); 今天 = 新浪当日分钟根 (快照合成 + 分钟 K 补根)
#include "features/Storage/FeatureLib.hpp" // LibId / lib_name
#include "misc/date.hpp"

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace live_board {

enum class Phase : uint8_t { Off,   // 不可实时 (why)
                             Panel, // 等实盘面板 (基本面按库首日全史扫表)
                             Whole, // 补临时整日 (at)
                             Today };
struct State {
  Phase phase = Phase::Off;
  std::string why;             // Off 的原因
  std::vector<misc::Ymd> days; // 链日 (LiveBar::days: [0] 库末日, [1, 末) 临时整日, 末个今天; Off = 空)
  size_t at = 0;               // Whole: 正补的链日
  bool feed = false;           // Today: 今天在推进 (有选中的组合用本池; 否则只作子池的上游)
  size_t rows = 0;             // Today: 已推进的 L_1min 行
  uint64_t replays = 0;        // Today: 有重放的拍数
  size_t holes = 0;            // Today: 池内当日有缺口的只
};
using Board = std::map<LibId, State>;

namespace store {
inline std::mutex mu;
inline std::shared_ptr<const Board> board = std::make_shared<const Board>();
} // namespace store

inline void put(LibId l, State s) {
  const std::lock_guard<std::mutex> lk(store::mu);
  auto b = std::make_shared<Board>(*store::board);
  (*b)[l] = std::move(s);
  store::board = std::move(b);
}
inline void clear() {
  const std::lock_guard<std::mutex> lk(store::mu);
  store::board = std::make_shared<const Board>();
}
inline std::shared_ptr<const Board> get() {
  const std::lock_guard<std::mutex> lk(store::mu);
  return store::board;
}

inline std::string md(misc::Ymd d) {
  char b[8];
  std::snprintf(b, sizeof(b), "%02d-%02d", d / 100 % 100, d % 100);
  return b;
}
inline std::string hm(size_t rows) {
  if (rows == 0)
    return "开盘前";
  const ClockTime c = L_1min_to_Clock(rows);
  char b[8];
  std::snprintf(b, sizeof(b), "%02d:%02d", c.hour, c.minute);
  return b;
}
// 一句话: ✗ / 建面板 / 补 MM-DD / [+临时整日 ·] 今天的时刻 (只作上游 = 不推进今天)
inline std::string brief(const State &s) {
  switch (s.phase) {
  case Phase::Off:
    return "✗";
  case Phase::Panel:
    return "建面板";
  case Phase::Whole:
    return "补 " + md(s.days[s.at]);
  case Phase::Today:
    break;
  }
  std::string t;
  for (size_t i = 1; i + 1 < s.days.size(); ++i)
    t += "+" + md(s.days[i]) + " · ";
  return t + (s.feed ? hm(s.rows) : std::string("只作上游"));
}
// 详情 (悬停): 链日逐日的源与进度
inline std::string detail(LibId l, const State &s) {
  std::string t = lib_name(l) + " 日内特征库 (临时库: 内存, 不入库)\n";
  if (s.phase == Phase::Off)
    return t + "✗ " + s.why;
  const size_t n = s.days.size();
  t += "• 库末日 " + misc::dash(s.days[0]) + ": 盘上 (续算点接回)\n";
  for (size_t i = 1; i + 1 < n; ++i)
    t += "• 临时整日 " + misc::dash(s.days[i]) + ": bar1m 分片 + 实盘面板 (次日盘前格承接前一日) —— 源 = Database → Sync" +
         (s.phase == Phase::Whole   ? (i == s.at ? " · 正补" : i < s.at ? " · 已收"
                                                                        : " · 待补")
          : s.phase == Phase::Panel ? " · 待补"
                                    : " · 已收") +
         "\n";
  t += "• 今天 " + misc::dash(s.days[n - 1]) + ": 新浪当日分钟根 (快照合成 + 分钟 K 补根) —— ";
  if (s.phase == Phase::Panel)
    t += "等实盘面板 (基本面按库首日全史扫表)";
  else if (s.phase == Phase::Whole)
    t += "等临时整日补完";
  else if (!s.feed)
    t += "不推进 (无选中的组合用本池, 只作子池选股的上游)";
  else
    t += "截至 " + hm(s.rows) + " · 重放 " + std::to_string(s.replays) + " 次" + (s.holes ? " · 缺口 " + std::to_string(s.holes) + " 只" : "");
  return t + "\n• 正式库落了哪个链日即对拍 → output/run/live/check/<日>.md";
}

} // namespace live_board
