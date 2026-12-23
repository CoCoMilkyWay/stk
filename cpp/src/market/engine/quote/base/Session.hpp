// 交易时段表 (三层的中层: 钟 Tz (Axis.hpp) × 各所时段 (本表) → 套 = 日内横轴折叠 (Clock24::Fold, 一套铺其所盖时段之并)): 一组交易时间相同的品种一行, 段带类型 (竞价 / 连续 / 盘前盘后 / 休)
//   段的时刻 = 本地钟自交易日 0 点起的分 (同 Axis.hpp: 可负 = 前一日晚, 可过 24 时 = 次日凌晨); 段只在 days 里的星期 (交易日的星期) 有;
//   夜盘段 (night) 的 0 点同轴的夜盘段 (周一的夜盘 = 上周五晚起); us = 随美国夏令提前 60 分的端 (巴交所收盘钉纽约 16:00)
//   用处: 行情图的时段竖条 / 横条, 横轴折叠 (Clock24), 合成分钟的休市灰 (Strip::idle)
//   未处理: 各所节假日 / 半日市 (美国感恩节次日等) 不知 (须各所日历; 休市灰另以盘中两锚点隔超 kIdleGap 兜底); 新交所 / 港期所夜盘收盘是否随欧美夏令调, 未核
//   时刻以各所官网为准; 段末与新浪 1 分钟 K 的末根对过 (北半球冬令)
//   与轴 (Axis.hpp) 分工: 轴只管交易日的窗与槽 (粗, 一轴盖多组), 本表管段的类型; 品种的连续交易段须落在所挂轴的窗内 (Foreign.hpp 编译期核)
#pragma once

#include "market/engine/quote/base/Axis.hpp"

#include <algorithm>
#include <array>
#include <bitset>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iterator>

namespace market::quote {

enum class SessionKind : uint8_t { Call,  // 集合竞价 (含开盘前委托)
                                   Trade, // 连续交易
                                   Ext,   // 盘前 / 盘后 (新浪无根)
                                   Rest   // 休 (午休 / 小休 / 日休)
};
// 星期位集 (位 0 = 周一 … 位 6 = 周日)
inline constexpr uint8_t kWeekdays = 0x1F, kAllDays = 0x7F, kMon = 0x01, kMonThu = 0x0F, kFri = 0x10;
struct SessionSeg {
  int a = 0, b = 0; // [a, b) 本地钟分 (自交易日 0 点起); a == b = 空段 (在后)
  SessionKind kind = SessionKind::Trade;
  const char *name = nullptr;
  uint8_t days = kWeekdays; // 有此段的交易日的星期
  bool night = false;       // 夜盘段: 0 点 = 前一工作日的次日 0 点
  uint8_t us = 0;           // 随美国夏令提前 60 分的端: 0 无 / 1 段尾 / 2 两端
};
inline constexpr int kSessionSegs = 8;
struct SessionDef {
  const char *name; // 时段横条的行名
  Tz tz;
  bool shade; // 连续交易段也涂竖条底色 (墙钟上标出其常规时段; 竞价 / 休恒涂)
  std::array<SessionSeg, kSessionSegs> seg;
};

enum class SessionId : uint8_t { A,         // A 股 (个股 / 篮子 / 账户)
                                 CffexIdx,  // 中金所股指
                                 CffexBond, // 中金所国债
                                 Inner230,  // 内商 夜盘至 02:30 (金银 / 原油)
                                 Inner100,  // 内商 夜盘至 01:00 (有色 / 不锈)
                                 Inner23,   // 内商 夜盘至 23:00
                                 InnerDay,  // 内商 无夜盘 (含广期所)
                                 Hk,        // 港交所现货
                                 Tw,        // 台证所
                                 Kr,        // 韩交所 (东京钟)
                                 Au,        // 澳交所 (悉尼钟)
                                 In,        // 孟交所 (孟买钟)
                                 Id,        // 印尼所 (雅加达钟; 周五另一套)
                                 Eu,        // 德交所 / 泛欧所 (法兰克福钟)
                                 Ld,        // 伦交所 (伦敦钟)
                                 Br,        // 巴交所 (圣保罗钟; 收盘钉纽约 16:00)
                                 Us,        // 美股 (纽约钟)
                                 Cme,       // CME / CBOT 金融 / NYMEX / COMEX / CFE 电子盘
                                 Grain,     // CBOT 谷物油籽 (芝加哥钟)
                                 Livestock, // CME 畜牧 (芝加哥钟)
                                 Sugar,     // ICE 原糖
                                 Coffee,    // ICE 咖啡
                                 Cocoa,     // ICE 可可
                                 Cotton,    // ICE 棉花
                                 Oj,        // ICE 橙汁
                                 Fx,        // 外汇 / 伦敦金银 / 美元指数
                                 Rates,     // 各国国债收益率 (场外报价, 纽约钟: 一日自前一日 19:00 起)
                                 IceEu,     // ICE EU 能源 (布油 / 迪拜油 / 柴油)
                                 Carbon,    // ICE EU 碳排
                                 Endex,     // ICE Endex 天然气 (法兰克福钟)
                                 Lme,       // LME 电子盘
                                 Hkfe,      // 港期所
                                 SgxA50,    // 新交所 富时 A50
                                 SgxNk,     // 新交所 日经 225
                                 SgxFe,     // 新交所 铁矿石
                                 Bmd,       // 马衍所 棕榈油
                                 Ose,       // 大阪所 橡胶 (东京钟)
                                 Coin       // 数字币 7 × 24 (CME 加密 / 综合报价)
};
// A 股一行由时段表 (lib/rule/AClock.hpp) 直出: 连续竞价 → Trade, 午休 → Rest, 余 (竞价 / 撮合) → Call
constexpr SessionDef a_session() {
  static_assert(rule::aclock::kPhaseCount <= kSessionSegs);
  SessionDef s{"A股", Tz::Beijing, false, {}};
  for (int p = 0; p < rule::aclock::kPhaseCount; ++p) {
    const auto ph = static_cast<rule::aclock::Phase>(p);
    const SessionKind k = ph == rule::aclock::kPhaseAm || ph == rule::aclock::kPhasePm ? SessionKind::Trade : ph == rule::aclock::kPhaseLunch ? SessionKind::Rest
                                                                                                                                              : SessionKind::Call;
    s.seg[static_cast<size_t>(p)] = {rule::aclock::begin_of(ph) / 60, rule::aclock::end_of(ph) / 60, k, rule::aclock::kPhaseNames[p]};
  }
  return s;
}
// 编译期一张 (行序同 SessionId); 时刻大致, 以各所官网为准
inline constexpr SessionDef kSessions[] = {
    a_session(),
    {"中金股指", Tz::Beijing, false, {{{565, 570, SessionKind::Call, "开盘竞价"}, {570, 690, SessionKind::Trade, "连续交易"}, {690, 780, SessionKind::Rest, "午休"}, {780, 900, SessionKind::Trade, "连续交易"}}}},
    {"中金债", Tz::Beijing, false, {{{565, 570, SessionKind::Call, "开盘竞价"}, {570, 690, SessionKind::Trade, "连续交易"}, {690, 780, SessionKind::Rest, "午休"}, {780, 915, SessionKind::Trade, "连续交易"}}}},
    {"内商夜2:30",
     Tz::Beijing,
     false,
     {{{-185, -180, SessionKind::Call, "集合竞价", kWeekdays, true},
       {-180, 150, SessionKind::Trade, "夜盘", kWeekdays, true},
       {540, 615, SessionKind::Trade, "日盘"},
       {615, 630, SessionKind::Rest, "小休"},
       {630, 690, SessionKind::Trade, "日盘"},
       {690, 810, SessionKind::Rest, "午休"},
       {810, 900, SessionKind::Trade, "日盘"}}}},
    {"内商夜1:00",
     Tz::Beijing,
     false,
     {{{-185, -180, SessionKind::Call, "集合竞价", kWeekdays, true},
       {-180, 60, SessionKind::Trade, "夜盘", kWeekdays, true},
       {540, 615, SessionKind::Trade, "日盘"},
       {615, 630, SessionKind::Rest, "小休"},
       {630, 690, SessionKind::Trade, "日盘"},
       {690, 810, SessionKind::Rest, "午休"},
       {810, 900, SessionKind::Trade, "日盘"}}}},
    {"内商夜23:00",
     Tz::Beijing,
     false,
     {{{-185, -180, SessionKind::Call, "集合竞价", kWeekdays, true},
       {-180, -60, SessionKind::Trade, "夜盘", kWeekdays, true},
       {540, 615, SessionKind::Trade, "日盘"},
       {615, 630, SessionKind::Rest, "小休"},
       {630, 690, SessionKind::Trade, "日盘"},
       {690, 810, SessionKind::Rest, "午休"},
       {810, 900, SessionKind::Trade, "日盘"}}}},
    {"内商日盘",
     Tz::Beijing,
     false,
     {{{535, 540, SessionKind::Call, "集合竞价"}, {540, 615, SessionKind::Trade, "日盘"}, {615, 630, SessionKind::Rest, "小休"}, {630, 690, SessionKind::Trade, "日盘"}, {690, 810, SessionKind::Rest, "午休"}, {810, 900, SessionKind::Trade, "日盘"}}}},
    {"港股", Tz::Beijing, false, {{{540, 570, SessionKind::Call, "开盘竞价"}, {570, 720, SessionKind::Trade, "连续交易"}, {720, 780, SessionKind::Rest, "午休"}, {780, 960, SessionKind::Trade, "连续交易"}, {960, 970, SessionKind::Call, "收盘竞价"}}}},
    {"台股", Tz::Beijing, false, {{{510, 540, SessionKind::Call, "开盘竞价"}, {540, 805, SessionKind::Trade, "连续交易"}, {805, 810, SessionKind::Call, "收盘竞价"}}}},
    {"韩股", Tz::Tokyo, false, {{{510, 540, SessionKind::Call, "开盘竞价"}, {540, 920, SessionKind::Trade, "连续交易"}, {920, 930, SessionKind::Call, "收盘竞价"}}}},
    {"澳股", Tz::Sydney, false, {{{570, 600, SessionKind::Call, "开盘竞价"}, {600, 960, SessionKind::Trade, "连续交易"}, {960, 970, SessionKind::Call, "收盘竞价"}}}},
    {"印股", Tz::Mumbai, false, {{{540, 555, SessionKind::Call, "开盘竞价"}, {555, 930, SessionKind::Trade, "连续交易"}}}},
    {"尼股",
     Tz::Jakarta,
     false,
     {{{525, 540, SessionKind::Call, "开盘竞价"},
       {540, 720, SessionKind::Trade, "第一时段", kMonThu},
       {540, 690, SessionKind::Trade, "第一时段", kFri},
       {720, 810, SessionKind::Rest, "午休", kMonThu},
       {690, 840, SessionKind::Rest, "午休", kFri},
       {810, 950, SessionKind::Trade, "第二时段", kMonThu},
       {840, 950, SessionKind::Trade, "第二时段", kFri},
       {950, 960, SessionKind::Call, "收盘竞价"}}}},
    {"欧股", Tz::Frankfurt, true, {{{530, 540, SessionKind::Call, "开盘竞价"}, {540, 1050, SessionKind::Trade, "连续交易"}, {1050, 1055, SessionKind::Call, "收盘竞价"}}}},
    {"伦股", Tz::London, true, {{{470, 480, SessionKind::Call, "开盘竞价"}, {480, 990, SessionKind::Trade, "连续交易"}, {990, 995, SessionKind::Call, "收盘竞价"}}}},
    {"巴股", Tz::SaoPaulo, true, {{{585, 600, SessionKind::Call, "开盘竞价"}, {600, 1075, SessionKind::Trade, "连续交易", kWeekdays, false, 1}, {1075, 1080, SessionKind::Call, "收盘竞价", kWeekdays, false, 2}}}},
    {"美股",
     Tz::NewYork,
     true,
     {{{240, 568, SessionKind::Ext, "盘前"}, {568, 570, SessionKind::Call, "开盘竞价"}, {570, 950, SessionKind::Trade, "常规"}, {950, 960, SessionKind::Call, "收盘竞价"}, {960, 1200, SessionKind::Ext, "盘后"}}}},
    {"CME", Tz::NewYork, false, {{{-360, 1020, SessionKind::Trade, "电子盘"}, {1020, 1080, SessionKind::Rest, "日休"}}}},
    {"芝谷物", Tz::Chicago, false, {{{-300, 465, SessionKind::Trade, "夜盘"}, {465, 510, SessionKind::Rest, "小休"}, {510, 800, SessionKind::Trade, "日盘"}}}},
    {"芝畜牧", Tz::Chicago, false, {{{510, 785, SessionKind::Trade, "日盘"}}}},
    {"纽糖", Tz::NewYork, false, {{{210, 780, SessionKind::Trade, "连续交易"}}}},
    {"纽咖啡", Tz::NewYork, false, {{{255, 810, SessionKind::Trade, "连续交易"}}}},
    {"纽可可", Tz::NewYork, false, {{{285, 810, SessionKind::Trade, "连续交易"}}}},
    {"纽棉", Tz::NewYork, false, {{{-180, 860, SessionKind::Trade, "连续交易"}}}},
    {"纽橙汁", Tz::NewYork, false, {{{480, 840, SessionKind::Trade, "连续交易"}}}},
    {"外汇", Tz::NewYork, false, {{{-420, 1020, SessionKind::Trade, "全天"}}}},
    {"国债", Tz::NewYork, false, {{{-300, 1050, SessionKind::Trade, "全天"}}}},
    {"ICE能源", Tz::London, false, {{{-60, 60, SessionKind::Trade, "周一早盘", kMon}, {60, 1380, SessionKind::Trade, "连续交易"}}}},
    {"ICE碳排", Tz::London, false, {{{420, 1020, SessionKind::Trade, "连续交易"}}}},
    {"Endex", Tz::Frankfurt, false, {{{480, 1080, SessionKind::Trade, "连续交易"}}}},
    {"LME", Tz::London, false, {{{60, 1140, SessionKind::Trade, "电子盘"}}}},
    {"港期所",
     Tz::Beijing,
     false,
     {{{525, 555, SessionKind::Call, "开市前"},
       {555, 720, SessionKind::Trade, "日盘"},
       {720, 780, SessionKind::Rest, "午休"},
       {780, 990, SessionKind::Trade, "日盘"},
       {1020, 1035, SessionKind::Call, "夜盘前"},
       {1035, 1620, SessionKind::Trade, "夜盘"}}}},
    {"新A50", Tz::Beijing, false, {{{520, 540, SessionKind::Call, "开市前"}, {540, 995, SessionKind::Trade, "日盘"}, {1010, 1020, SessionKind::Call, "夜盘前"}, {1020, 1755, SessionKind::Trade, "夜盘"}}}},
    {"新日经", Tz::Beijing, false, {{{440, 450, SessionKind::Call, "开市前"}, {450, 870, SessionKind::Trade, "日盘"}, {885, 895, SessionKind::Call, "夜盘前"}, {895, 1755, SessionKind::Trade, "夜盘"}}}},
    {"新矿", Tz::Beijing, false, {{{420, 430, SessionKind::Call, "开市前"}, {430, 1200, SessionKind::Trade, "日盘"}, {1205, 1215, SessionKind::Call, "夜盘前"}, {1215, 1755, SessionKind::Trade, "夜盘"}}}},
    {"马棕",
     Tz::Beijing,
     false,
     {{{615, 630, SessionKind::Call, "开市前"},
       {630, 750, SessionKind::Trade, "上午"},
       {750, 870, SessionKind::Rest, "午休"},
       {870, 1080, SessionKind::Trade, "下午"},
       {1245, 1260, SessionKind::Call, "夜盘前"},
       {1260, 1410, SessionKind::Trade, "夜盘"}}}},
    {"大阪胶",
     Tz::Tokyo,
     false,
     {{{480, 540, SessionKind::Call, "开盘竞价"},
       {540, 940, SessionKind::Trade, "日盘"},
       {940, 945, SessionKind::Call, "收盘竞价"},
       {1005, 1020, SessionKind::Call, "夜盘竞价"},
       {1020, 1135, SessionKind::Trade, "夜盘"},
       {1135, 1140, SessionKind::Call, "收盘竞价"}}}},
    {"数字币", Tz::Beijing, false, {{{480, 1920, SessionKind::Trade, "全天", kAllDays}}}},
};
inline constexpr int kSessionCount = static_cast<int>(std::size(kSessions));
static_assert(kSessionCount == static_cast<int>(SessionId::Coin) + 1, "kSessions 行序须同 SessionId");
constexpr const SessionDef &session_def(SessionId x) { return kSessions[static_cast<size_t>(x)]; }
// 时段 x 有夜盘段
constexpr bool session_night(SessionId x) {
  for (const SessionSeg &g : session_def(x).seg)
    if (g.night)
      return true;
  return false;
}

// 墙钟 [w0, w1] (北京时间绝对分) 碰到的时段 x 的各段: f(段, 墙钟 a, b, 本地钟 → 北京的偏移 [分]);
//   week = 按段的星期 / 夜盘归前一工作日取 (否则一周 7 天都取, 夜盘归前一自然日: 横轴折叠各日等宽)
template <class F>
void session_each(SessionId x, double w0, double w1, bool week, F &&f) {
  const SessionDef &s = session_def(x);
  const auto day = [](double w) { return static_cast<long>(std::floor(w / 1440)); };
  for (long n = day(w0) - 2; n <= day(w1) + 3; ++n) { // 交易日 D 的段落在 [D − 3 日 (周一的夜盘), D + 2 日)
    const base::Ymd D = base::from_days(std::chrono::sys_days(std::chrono::days(n)));
    const int wd = base::weekday_of(D), sh = tz_shift(s.tz, D);
    const int dst = tz_shift(Tz::NewYork, D) == tz_def(Tz::NewYork).shift ? 0 : 60; // 美国夏令提前的分
    for (const SessionSeg &g : s.seg) {
      if (g.a == g.b)
        break;
      if (week && !(g.days >> wd & 1))
        continue;
      const double z = static_cast<double>(n) * 1440 + sh + (week && g.night ? axis_back(D) : 0);
      const double a = z + g.a - (g.us == 2 ? dst : 0), b = z + g.b - (g.us ? dst : 0);
      if (b > w0 && a < w1)
        f(g, a, b, sh);
    }
  }
}
// 时段 x 在北京自然日 d 的开市分钟 (槽 i = 标号 i + 1 分落在竞价 / 连续交易段内; 按星期)
inline std::bitset<1440> session_open(SessionId x, base::Ymd d) {
  std::bitset<1440> o;
  const double base = static_cast<double>(base::to_days(d).time_since_epoch().count()) * 1440;
  session_each(x, base, base + 1440, true, [&](const SessionSeg &g, double a, double b, int) {
    if (g.kind == SessionKind::Call || g.kind == SessionKind::Trade)
      for (long i = std::max(0L, static_cast<long>(a - base)); i < std::min(1440L, static_cast<long>(b - base)); ++i)
        o.set(static_cast<size_t>(i));
  });
  return o;
}

} // namespace market::quote
