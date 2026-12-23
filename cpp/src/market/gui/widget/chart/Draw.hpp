// 行情各图 (个股图 / 叠加图 / 走势格 / Lines 主图 / CTA) 共用的画件: 色 / 字号, 日内横轴 (ClockMode → 墙钟变换 Clock24), 24h 线的两种段 Path24,
//   24h 时段竖条, 线上的成交点 / 账户读数, 日 / 时刻读数; 实现 = chart/Draw.cpp
#pragma once

#include "lib/base/time/Date.hpp"
#include "market/engine/quote/base/Account.hpp" // Trades / TradeMark / EquityPt
#include "market/engine/quote/base/Bars.hpp"
#include "market/engine/quote/base/Foreign.hpp" // Clock24
#include "market/engine/quote/base/Quote.hpp"   // Ref
#include "market/engine/quote/base/Session.hpp"
#include "shared/gui/chart/HoverSync.hpp" // line_at (成交点落线)

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace market::gui {

using namespace quote;

// 行情各图同一套: 日界 / 前收 / 0 轴线色, 十字光标 (标签底 / 线), 图内小字字号 (× 字体; 线尾 / 刻度 / 时段横条)
inline constexpr ImVec4 kRule(0.55f, 0.55f, 0.55f, 0.45f);
inline constexpr ImVec4 kCross(0.85f, 0.85f, 0.85f, 1.f), kCrossLine(0.85f, 0.85f, 0.85f, 0.5f);
inline constexpr float kTagScale = 0.8f;

// 区间档位 (Lines 主图 / 个股 K 线左上角同一条): 档的区间 = 日轴末日往前推一档 (days 日 + months 月, 月末不足取当月末日) 之后的交易日 ~ 末日
enum SpanId : int { kSpanAll = -1, // 全段
                    kSpanWeek,
                    kSpanMonth,
                    kSpanYear,
                    kSpanDecade,
                    kSpanIds };
// 档 = 一个日历单位: 名 / 长度 (日 + 月) / 钮上份数的写法 (区间按各档分解的份数, 见 span_bar)
struct SpanDef {
  const char *name;
  int days, months;
  int step;         // 钮上的数 = 份数 × step (10 年档写成年数: 2 份 = 20年)
  const char *unit; // 钮上写 "<份数 × step><unit>"; 份数 0 照写 0, 淡
};
inline constexpr SpanDef kSpanDefs[kSpanIds] = {{"1周", 7, 0, 1, "周"}, {"1月", 0, 1, 1, "月"}, {"1年", 0, 12, 1, "年"}, {"10年", 0, 120, 10, "年"}};
// 档 s 的区间起点 (日轴下标; dates 非空): 推到的那日之后的首个交易日 (起点前收 = 那日及之前的末个交易日); 日轴不够长 → 0, 至多末日
int span_d0(const std::vector<base::Ymd> &dates, SpanId s);
// 档位条 (10 年 / 年 / 月 / 周, 大 → 小) + 余日: 各钮写当前区间 [d0, d1) 按档分解的长度 (10 年档写年数), 余日写在条后; 0 照写 (淡);
//   区间正是某档的一份 → 该钮按下; 点 → 返回该档 (调用方把视野换成 [span_d0, 日数)), 否则无
std::optional<SpanId> span_bar(const std::vector<base::Ymd> &dates, int d0, int d1);

// 墙钟轴标的时段 = 交易时段表 (market::quote::kSessions, 一组交易时间相同的品种一行, 时刻按其本地钟); 时段集 [SessionId]
using SessionSet = std::array<bool, kSessionCount>;

// 日内横轴 = 套 (非交易时段折叠; 各套所铺时段见 Clock24::Fold): A 股 = A 股钟 (一交易日 240 分钟) / 内商 / 亚股 / 欧股 / 美股 = 各 24h 天只铺该套时段 / 24h = 北京时间全天
enum ClockMode : int { kClockA,
                       kClockInner,
                       kClockAsia,
                       kClockEu,
                       kClockUS,
                       kClock24,
                       kClocks };
// 横轴表 [ClockMode]: 按钮名 / 显示轴折叠 (只铺该套各时段之并, 含竞价 / 盘前盘后; 24h = 不折叠; NAV 主图 / 日内栏 / 走势列同一份)
struct ClockDef {
  const char *name;
  Clock24::Fold fold;
};
inline constexpr ClockDef kClockDefs[kClocks] = {
    {"A股", Clock24::Fold::A},
    {"内商", Clock24::Fold::Inner},
    {"亚股", Clock24::Fold::Asia},
    {"欧股", Clock24::Fold::Eu},
    {"美股", Clock24::Fold::Us},
    {"24h", Clock24::Fold::None},
};
// NAV 主图的墙钟横轴变换 (叠加图 / 走势列随口径 LineCol 建): 日轴 / 折叠变才重建 (比对不拷: 日轴是全史日并集轴); 日轴空 → 无
struct ClockCache {
  const Clock24 *of(std::span<const base::Ymd> days, Clock24::Fold fold) {
    if (fold != fold_ || !std::ranges::equal(days, days_)) {
      fold_ = fold, days_.assign(days.begin(), days.end());
      ck_.reset();
      if (!days_.empty())
        ck_.emplace(days_, fold_);
    }
    return get();
  }
  const Clock24 *get() const { return ck_ ? &*ck_ : nullptr; } // 末次 of 的

private:
  Clock24::Fold fold_ = Clock24::Fold::None;
  std::vector<base::Ymd> days_;
  std::optional<Clock24> ck_;
};

// 日 / 时刻读数 (各图 / 提示 / 表头同一写法; mn = 时刻 hh · 60 + mm, 跨日取模): "MM-DD" / "hh:mm" / "MM-DD hh:mm" (日内各图) / "YYYY-MM-DD hh:mm" (全史各图)
std::string md(base::Ymd d);
std::string hm(int mn);
std::string md_hm(base::Ymd d, int mn);
std::string ymd_hm(base::Ymd d, int mn);
// 横轴读数 → (日, 时刻 hh · 60 + mm): 墙钟绝对分 w / A 股钟 x (日轴 days 第 k 日的槽标号) / 按图的横轴 (ck = 墙钟, nullptr = A 股钟)
std::pair<base::Ymd, int> wall_when(double w);
std::pair<base::Ymd, int> slot_when(double x, const std::vector<base::Ymd> &days);
std::pair<base::Ymd, int> when_of(double x, const std::vector<base::Ymd> &days, const Clock24 *ck);
// 十字光标竖线的 x (日内栏 / NAV 主图同一口径): 鼠标 x 吸附到分钟 —— A 股钟 = 最近的槽 (截在日轴 nd > 0 日内), 24h (ck) = 最近的墙钟分
double cross_x(double mx, size_t nd, const Clock24 *ck);

inline constexpr ImVec4 kShut(0.55f, 0.55f, 0.55f, 0.3f); // 不是实根的段 (补的持平 / 合成分钟的插值跨休市 / 末点到此刻 / 挨着缺口估值点) 的淡灰 (日内栏 / NAV 主图 / 走势格同一色)
// 一条线画出的两种段 (日内栏 / NAV 主图 / 走势格同一形同一画法): 彩 (cx, cy) = 实根段 (live24, 段间 NaN 断开) ⇄ 灰 (gx, gy) = 不是实根的段
//   (gray24; kShut 淡画, 彩线让开); A 股钟无休市持平, 灰段只有挨着缺口估值点的
struct Path24 {
  std::vector<double> cx, cy, gx, gy;
};
inline constexpr const char *kEstTag = "估 (缺口待补)"; // 悬停读数落在估值点上的标注 (日内栏 / NAV 主图同一句)
// 挨着估值点 (缺口的估价; est(j) = 点 j 是) 的段并进 n 点的灰 g (Line24::gray 口径, kGrayHold; 已灰的不动; g 空 = 全 0, 无估值点则仍空)
template <class Est>
void gray_est(size_t n, const Est &est, std::vector<uint8_t> &g) {
  for (size_t j = 1; j < n; ++j)
    if (est(j) || est(j - 1)) {
      g.resize(n, 0);
      if (!g[j])
        g[j] = kGrayHold;
    }
}
// 点列 (x, y; gray = Line24::gray, 空 = 全是实根) 的两种段
Path24 split24(std::span<const double> x, std::span<const double> y, std::span<const uint8_t> gray);
// 当前图画一条: 彩 = item label (col, 宽 w, flags) + 灰 = kShut (不进图例 / fit)
void plot_path24(const char *label, const Path24 &p, const ImVec4 &col, float w, ImPlotItemFlags flags = 0);

// ---- 24h 轴的时段 (日内栏 / NAV 主图 / 走势格同一份; 北京时间): 交易时段表 (Session.hpp) 各行的段 (竞价 / 连续 / 盘前盘后 / 休; 夏令自动换算; 按星期, 周末休市)
//      两种画法: 竖条底色 (只涂色, 无边框, 色同横条; 竞价 / 休 + 标常规时段的行的连续段, 各时段一钮开关, 默认关) / 图下方各时段一条时段横条 (同 OrderFlow 的事件横条) ----
inline constexpr int kSessionDays = 10; // 视野超此天数不涂竖条 (太密)
// 当前图 (横轴已按 ck 变换) 视野内开着的时段 (on) 的竖条底色; 在线之前画 (压在线下)
void plot_sessions24(const Clock24 &ck, const SessionSet &on);
// 标的所属的时段: 个股 / 篮子 / 账户 = A 股, 外盘 = 品种表的 Venue::session
SessionId session_of(Ref r);

// 线上的一个成交点 (日内栏 / NAV 主图的账户线同一核): 线上的位置 + 所在的档 (调用方保活)
struct TradeDot {
  double x = 0, y = 0;
  const TradeMark *m = nullptr;
};
// t 的各档落到线上 (日内栏 / NAV 主图同一核): 档的日在日轴 days (升序) 第 k 日 → x = k · kSlots + 档中间;
//   y = 线 (n 点, x 升序, pt(i) = 第 i 点; 横轴同 x) 在该处的值 (相邻点插值; 越过末点而同日 = 末点值); 首点前 / 落空 / 不可算 = 不画
template <class Pt>
std::vector<TradeDot> trade_dots(const Trades &t, std::span<const base::Ymd> days, size_t n, const Pt &pt) {
  std::vector<TradeDot> out;
  if (n == 0)
    return out;
  const ImPlotPoint last = pt(n - 1);
  for (const TradeMark &m : t.marks) {
    const size_t di = base::index(days, m.date);
    if (di == days.size())
      continue;
    const double x = slot_x(di, m.mid());
    const double y = x > last.x && day_at(last.x) == static_cast<long>(di) ? last.y : kit::line_at(n, x, pt);
    if (std::isfinite(y))
      out.push_back({x, y, &m});
  }
  return out;
}
// 当前图里画成交点: 日内栏 = 小三角, 净买红 ▲ / 净卖绿 ▼, 大小随买卖总额 (0 → dots 里最大, 按平方根);
//   tiny (NAV 主图, 点密) = 定大的小圆点, 净买红 / 净卖绿; 返回鼠标近的一点 (图悬停且 kNearPx 内; 无 = nullptr)
const TradeDot *plot_trade_dots(std::span<const TradeDot> dots, bool tiny);
// 悬停提示里一档成交: 日 时段 · 买 / 卖合计, 再逐只
void trade_tip(const TradeMark &m);
// 悬停提示里账户线一点的读数 (NAV 主图 / 日内栏同一份): 复权净资产 / 复权回撤 (比 + 金额) / 真正回撤
void equity_tip(const EquityPt &p);

} // namespace market::gui
