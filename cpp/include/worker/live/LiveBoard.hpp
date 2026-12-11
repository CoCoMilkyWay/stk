#pragma once
// 日内特征库 (临时库, worker/live/LiveBar.hpp; 只在内存, 不入库) 的此刻状态 = 进程级公告板: 实盘因子服务 (gui/task_live/Factors.hpp) 逐库写, 各页只读 ——
//   Beta / Alpha → Compute 库表的「临时」列, Market 状态行的交易所表 (表下一节); 一句话 brief / 详情 detail 两处同一写法 (gui/task_live/LiveLine.hpp)
//   只记起了的库 (Live → Board 选中组合所用的池, 子池另带上游 all.bar); 服务停 / 换行情日即清
//   两段源不同: 临时整日 = bar1m 分片 + 基本面 (Database → Sync, BigQuant); 今天 = 新浪当日分钟根 (快照合成 + 分钟 K 补根)
//   覆盖 = 临时整日数 + 今天已推进的分钟占比 (1.x 天); 滞后 = 最早一根到点而未推进的分钟已过去多久 (跟得上 = 0; 午休 / 收盘不计)
#include "features/Storage/FeatureLib.hpp" // LibId / pool_def
#include "misc/date.hpp"

#include <algorithm>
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

inline constexpr int kLagWarn = 10; // 滞后超此 [s] 告警

enum class Phase : uint8_t { Off,   // 不可实时 (why)
                             Panel, // 等实盘面板 (基本面按库首日全史扫表)
                             Whole, // 补临时整日 (at)
                             Today };
struct State {
  Phase phase = Phase::Off;
  std::string why;             // Off 的原因
  std::vector<misc::Ymd> days; // 链日 (LiveBar::days: [0] 库末日, [1, 末) 临时整日, 末个今天; Off = 空)
  size_t at = 0;               // Whole: 正补的链日
  bool feed = false;           // Today: 今天在推进 (有选中的组合用本池; 否则不计滞后)
  size_t rows = 0;             // Today: 已推进的 L_1min 行
  uint64_t replays = 0;        // Today: 有重放的拍数
  size_t holes = 0;            // Today: 池内当日有缺口的只
  size_t tensor = 0, snap = 0; // 内存 [字节]: 链日张量格 / 续算点 (核与面板另计)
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
inline void drop(LibId l) {
  const std::lock_guard<std::mutex> lk(store::mu);
  auto b = std::make_shared<Board>(*store::board);
  b->erase(l);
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
// 推进到的时刻 (行 rows 之前的末根的墙钟末)
inline std::string hm(size_t rows) {
  if (rows == 0)
    return "开盘前";
  const ClockTime c = L_1min_to_Clock(rows - 1);
  const int m = c.hour * 60 + c.minute + 1;
  char b[8];
  std::snprintf(b, sizeof(b), "%02d:%02d", m / 60, m % 60);
  return b;
}
// 时长: 1h02m03s / 2m03s / 3s
inline std::string hms(int s) {
  char b[24];
  if (s >= 3600)
    std::snprintf(b, sizeof(b), "%dh%02dm%02ds", s / 3600, s / 60 % 60, s % 60);
  else if (s >= 60)
    std::snprintf(b, sizeof(b), "%dm%02ds", s / 60, s % 60);
  else
    std::snprintf(b, sizeof(b), "%ds", s);
  return b;
}
inline std::string mb(size_t bytes) {
  char b[24];
  std::snprintf(b, sizeof(b), bytes >= (size_t{1} << 30) ? "%.2f GB" : "%.0f MB", static_cast<double>(bytes) / (bytes >= (size_t{1} << 30) ? 1 << 30 : 1 << 20));
  return b;
}

// 覆盖 [天] = 临时整日数 + 今天已推进的分钟占比
inline double cover(const State &s) { return static_cast<double>(s.days.size() - 2) + static_cast<double>(s.rows) / TRADE_MINUTES_PER_DAY; }
// 滞后 [s] (now = 本机此刻): 下一根 (行 rows) 墙钟已到末而未推进的时长; 不在推进 / 盘中末行 (收盘) 已到 / 行情日不是今天 = 0
inline int lag(const State &s, misc::Local now) {
  if (s.phase != Phase::Today || !s.feed || s.rows + 1 >= TRADE_MINUTES_PER_DAY || s.days.back() != now.date)
    return 0;
  const ClockTime c = L_1min_to_Clock(s.rows);
  return std::max(0, now.sec - (c.hour * 60 + c.minute + 1) * 60);
}

// 一句话: ✗ / 建面板 / 补 MM-DD / 覆盖 · 截至 · 滞后
inline std::string brief(const State &s, misc::Local now) {
  char b[16];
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
  std::snprintf(b, sizeof(b), "%.1f 天", cover(s));
  return std::string(b) + " · " + hm(s.rows) + " · 滞后 " + hms(lag(s, now));
}
// 一字签 (Compute 库表的窄格; 余下见详情): ✗ / 面板 / 补 / 覆盖天数
inline std::string tag(const State &s) {
  char b[16];
  switch (s.phase) {
  case Phase::Off:
    return "✗";
  case Phase::Panel:
    return "面板";
  case Phase::Whole:
    return "补";
  case Phase::Today:
    break;
  }
  std::snprintf(b, sizeof(b), "%.1f天", cover(s));
  return b;
}
// 详情 (悬停): 标题 = 池中文名, 其下一方面一行
inline std::string detail(LibId l, const State &s, misc::Local now) {
  std::string t = pool_def(lib_pool(l)).name_cn + " 日内特征库 (临时库: 内存, 不入库)\n";
  if (s.phase == Phase::Off)
    return t + "• 不可实时: " + s.why;
  const size_t n = s.days.size();
  if (s.phase == Phase::Today) {
    char b[16];
    std::snprintf(b, sizeof(b), "%.1f 天", cover(s));
    t += "• 覆盖: " + std::string(b) + " (临时整日 " + std::to_string(n - 2) + " + 今天已推进的分钟占比) · 滞后 " + hms(lag(s, now)) + " (超 " +
         std::to_string(kLagWarn) + "s 标黄)\n";
  }
  t += "• 库末日 " + md(s.days[0]) + ": 盘上 (续算点接回)\n";
  for (size_t i = 1; i + 1 < n; ++i)
    t += "• 临时整日 " + md(s.days[i]) + ": bar1m + 基本面 (Database → Sync; 次日盘前格承接前一日) · " +
         (s.phase == Phase::Today || (s.phase == Phase::Whole && i < s.at) ? "已收"
          : s.phase == Phase::Whole && i == s.at                           ? "正补"
                                                                           : "待补") +
         "\n";
  t += "• 今天 " + md(s.days[n - 1]) + ": 新浪当日分钟根 (快照合成 + 分钟 K 补根) · ";
  if (s.phase == Phase::Panel)
    t += "等实盘面板 (基本面按库首日全史扫表)";
  else if (s.phase == Phase::Whole)
    t += "等临时整日补完";
  else
    t += "截至 " + hm(s.rows) + " · 重放 " + std::to_string(s.replays) + " 次" + (s.holes ? " · 缺口 " + std::to_string(s.holes) + " 只" : "");
  if (s.tensor)
    t += "\n• 内存: 张量 " + mb(s.tensor) + " + 续算点 " + mb(s.snap) + " (时序核与基本面面板另计)";
  return t + "\n• 对拍: 正式库落了哪个链日即比 → output/run/live/check/<日>.md";
}

} // namespace live_board
