// 行情的外盘一侧 (Quote::kForeign; 与账户一侧 Account.hpp 逐件对仗): 品种表 + 原始 1 分钟根 + 输入 + 盘上件格式 + 一日的核 project (历史 / 当日同一核)
//   + 侧专属件 (全史 = 24h 收盘序列 ForeignClock ⇄ 当日 = 原始根 ForeignView) + 全史 foreign_history (价格库 worker) ⇄ 当日 foreign_today (ForeignHub)
//
// 各级 K: 一品种一级一条 (1 / 5 / 15 / 30 / 60 分钟 K + 日 K; 新浪各给最近约 1023 根, 指数只给当日分时 + 日 K) = 盘上件 (一品种一级一文件, 只并不删: 历史越跑越长);
//   快照的暂根 (此刻所在分钟) 不进 K, 另随发布 (ForeignView::tick), 合成时盖同刻的 1 分钟根.
// 合成分钟 (一个口径, 投影 / 24h / 日内 / 日线都只读它): 一品种一北京时间自然日 kMinutes = 1440 槽, 槽 i = 标号 i + 1 分;
//   锚点 = 各级由细到粗合并: 粗根只在较细的级于其前后一个跨度内都无点时才用 (分钟数据覆盖处日 K 不掺进来); 在途的根 (标号在此刻之后) 钉在此刻;
//   各槽: 1 分钟原根 (或快照的暂根) = 原样 (exact), 否则前后两锚点之间按墙钟线性插值; 首锚点之前 / 末锚点 (此刻) 之后无值.
// A 股钟投影 (外盘与 A 股各侧同一个 (日, 240 槽) 形, 行情各处照常读; 24h 叠加图另读原始根):
//   A 股交易日 D (前一交易日 P) 的外盘 = 原始根 (P 15:00, D 15:00] 一段 (当日 = (P 15:00, 此刻]):
//     日根: 前收 = P 15:00 的价, 收 = 段末的价 (当日过了 D 15:00 照动: 收盘后的外盘接着给 D, 直到下一 A 股交易日), 开 = D 09:30 的价, 高 / 低 = 段内原始根之极;
//     分钟根: 槽 s (标号 m) 开 = m − 1 分的价, 收 = m 分的价, 高 / 低 = 两者与该分原始根之极 (午休 / 隔夜的变动 = 槽间跳空); 额 0 (外盘不进资金流);
//       有价即有根 (该品种休市的槽 = 末价持平); 当日过了 D 15:00, 末槽收 = 此刻的价.
//   某时刻的价 = 该时刻及之前的末根收 (跨日往前接).
#pragma once

#include "api/sina/fut.hpp"
#include "gui/quote/Quote.hpp"
#include "misc/date.hpp"

#include <algorithm>
#include <array>
#include <bitset>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace GUI::Quote {

// ---- 品种表 ----
// 交易所的本地钟 (各处时刻都写本地钟, 换北京时间只经 tz_shift): 北京 = UTC+8 (东亚各所照北京时间记: 新 / 港同钟, 韩差一小时已折进收盘时刻) / 纽约 = 美东 (有夏令时)
enum class Tz : uint8_t { Beijing,
                          NewYork };
// 本地日 d 的本地钟分钟 → 北京时间的偏移 [分]: 北京 0; 纽约 + 13 小时, 夏令时 (3 月第二个周日 ~ 11 月第一个周日; 日粒度) + 12
int tz_shift(Tz z, misc::Ymd d);

struct ForeignDef {
  const char *code, *cn, *full, *exch, *form; // 新浪码 (不带前缀) / 简称 (地.物; 指数 = 汉语名 + 成分数) / 全名 / 交易所 / 形 (期货主连 / 现货)
  sina::Fut api;                              // 新浪的哪族接口 (api/sina/fut.hpp kFuts: 前缀 / 快照字段位 / 有的级 / host)
  Tz tz;                                      // 交易所的本地钟
  int close;                                  // 日 K 收盘的本地时刻 [分, 自交易日 0 点起]
};
// 表序 = 外盘组的默认行序 (右表可拖动调, 见 TabLines.hpp foreign.json)
inline constexpr ForeignDef kForeignDefs[] = {
    {"NQ", "美.纳指100", "纳斯达克 100", "CME", "期货主连", sina::Fut::Global, Tz::NewYork, 17 * 60},
    {"ES", "美.标普500", "标普 500", "CME", "期货主连", sina::Fut::Global, Tz::NewYork, 17 * 60},
    {"KOSPI", "韩.综指", "KOSPI 综合指数", "KRX", "现货", sina::Fut::Index, Tz::Beijing, 14 * 60 + 30},
    {"NK", "日.日经", "日经 225", "SGX", "期货主连", sina::Fut::Global, Tz::Beijing, 14 * 60 + 30},
    {"HSI", "港.恒指", "恒生指数", "HKFE", "期货主连", sina::Fut::Global, Tz::Beijing, 16 * 60 + 30},
    {"CHA50CFD", "中.富时50", "富时中国 A50", "SGX", "期货主连", sina::Fut::Global, Tz::Beijing, 16 * 60 + 35},
    {"GC", "美.黄金", "COMEX 黄金", "COMEX", "期货主连", sina::Fut::Global, Tz::NewYork, 17 * 60},
    {"SI", "美.白银", "COMEX 白银", "COMEX", "期货主连", sina::Fut::Global, Tz::NewYork, 17 * 60},
    {"BTC", "美.BTC", "CME 比特币", "CME", "期货主连", sina::Fut::Global, Tz::NewYork, 17 * 60},
    {"CL", "美.原油", "WTI 原油", "NYMEX", "期货主连", sina::Fut::Global, Tz::NewYork, 17 * 60},
    {"HG", "美.铜", "COMEX 铜", "COMEX", "期货主连", sina::Fut::Global, Tz::NewYork, 17 * 60},
    {"TL0", "中.30年债", "30 年期国债", "CFFEX", "期货主连", sina::Fut::Inner, Tz::Beijing, 15 * 60 + 15},
    {"VX", "美.VIX", "VIX 波动率指数", "CFE", "期货主连", sina::Fut::Global, Tz::NewYork, 16 * 60},
};
inline constexpr size_t kForeigns = std::size(kForeignDefs);
std::string foreign_sym(size_t k);       // 新浪码 (族前缀 + 码)
size_t foreign_of(std::string_view sym); // 新浪码 → 品种表下标; 表外 → kForeigns

// ---- 原始根 ----
inline constexpr int kMinutes = 24 * 60;
inline constexpr int kWindow = 5;         // 近日窗的自然日数
inline constexpr int kCloseMin = 15 * 60; // A 股收盘: 原始根 [0, kCloseMin) 槽止于 15:00
inline constexpr int kStaleDays = 10;     // 往前找末价至多几个自然日 (长假)

// 一个墙钟分钟 (北京时间自然日 + 槽): 原始根 / 投影的时间坐标; 序 = 时间序
struct Wall {
  misc::Ymd date = 0;
  int i = 0; // 槽 [0, kMinutes)
  auto operator<=>(const Wall &) const = default;
};
Wall wall_at(std::time_t t); // 本机时刻 t 所在槽
Wall wall_now();             // 此刻所在槽
Wall wall_next(Wall w);
long wall_minutes(Wall a, Wall b); // b − a [分]

struct RawBar {
  float open = 0, high = 0, low = 0, close = 0;
};
// 一品种一自然日的合成分钟 (稠密)
struct Strip {
  std::bitset<kMinutes> has, exact, idle; // 有值 (原根或插值) / 原根 / 插值跨了休市 (前后两锚点隔得超过其级跨度的两倍: 此时不交易, 灰画)
  std::array<RawBar, kMinutes> bar;
};
// 一自然日 [品种] (不可变; 未变的品种与前后几份共享); nullptr = 该日该品种无值
struct RawDay {
  misc::Ymd date = 0;
  std::array<std::shared_ptr<const Strip>, kForeigns> s;
};

// ---- 各级 K ----
enum Lvl : int { kL1m,
                 kL5m,
                 kL15m,
                 kL30m,
                 kL60m,
                 kL1d,
                 kLvls };
inline constexpr int kLvlMin[kLvls] = {1, 5, 15, 30, 60, kMinutes}; // 一根的跨度 [分]
inline constexpr const char *kLvlName[kLvls] = {"1m", "5m", "15m", "30m", "60m", "1d"};
// 品种 k 有级 l (日 K 恒有, 分钟 K 看其接口族)
constexpr bool foreign_has(size_t k, Lvl l) { return l == kL1d || sina::fut_has(kForeignDefs[k].api, kLvlMin[l]); }
// 一根: t = 结束时刻的墙钟绝对分 (分钟 K = 标号; 日 K = 交易日 + ForeignDef::close 换北京时间)
struct LvlBar {
  uint32_t t = 0;
  float open = 0, high = 0, low = 0, close = 0;
};
// 一级的全部根 = 不可变块的链 (块内 t 升序不重, 块间首尾不交, 每块至多 kBlock 根; 只并不删 ⇒ 全史越跑越长):
//   并入只换碰到的块 (多在末块), 其余块与前后几份发布共享 ⇒ 发布一份的开销不随全史变长
struct KLine {
  static constexpr size_t kBlock = 1024;
  using Block = std::vector<LvlBar>;
  std::vector<std::shared_ptr<const Block>> blocks;
  bool empty() const { return blocks.empty(); }
  uint32_t first() const { return blocks.front()->front().t; } // 首根的 t (须非空)
  const LvlBar *find(uint32_t t) const;                        // t 的根; 无 → nullptr
  // t ∈ [lo, hi] 的根依次 f(根) (根的地址随所在块活)
  template <class F>
  void each(uint32_t lo, uint32_t hi, F &&f) const {
    for (auto b = std::ranges::lower_bound(blocks, lo, {}, [](const std::shared_ptr<const Block> &x) { return x->back().t; }); b != blocks.end() && (*b)->front().t <= hi; ++b)
      for (auto it = std::ranges::lower_bound(**b, lo, {}, &LvlBar::t); it != (*b)->end() && it->t <= hi; ++it)
        f(*it);
  }
};
// got (t 升序) 并入 (同 t 新的盖旧的; 碰到的块换成新块, 超 kBlock 的切开); 返回变了的根 (got 序; 空 = 没变)
std::vector<LvlBar> kline_merge(KLine &into, std::span<const LvlBar> got);
// 盘上件 = 头 (magic + 基段根数) + 基段 (t 升序不重) + 追加段 (各次并入里变了的根, 依次接在末尾; 同 t 后者盖前者; 写到一半的末根不算):
//   并入只追加 (kline_tail), 读回 (kline_read) 有追加段 → 并好整份重写一次 (kline_blob)
std::string kline_blob(const KLine &k);                    // 整份 (只基段)
std::string kline_tail(std::span<const LvlBar> changed);   // 追加段的一截
KLine kline_read(const std::string &blob, bool &appended); // appended = 有追加段 (须整份重写); 别的格式 → 空

// 外盘的一份发布 (ForeignService 每次有变即发; 不可变, 只拷指针) = 当日专属件 (Frame::extra.foreign; ⇄ AccountView)
struct ForeignView {
  std::array<std::array<std::shared_ptr<const KLine>, kLvls>, kForeigns> k; // [品种][级] (nullptr = 无)
  std::array<LvlBar, kForeigns> tick{};                                     // [品种] 快照的暂根 (此刻所在分钟; t 0 = 无): 合成时盖同刻的 1 分钟根
  std::vector<RawDay> days;                                                 // 近日窗的合成分钟 (日升序, kWindow 个自然日, 末日 = 今天)
  uint64_t past = 0;                                                        // 今天之前的值变的次数 (价格库的历史投影随它)
  uint64_t old = 0;                                                         // 近日窗之前的值变的次数 (价格库的跨趟缓存随它清)
  std::array<float, kForeigns> ref{};                                       // [品种] 末快照的昨收 (0 = 未到): 当日投影的前收无值时的退路
  const RawDay *day(misc::Ymd d) const;                                     // 不在窗内 → nullptr
  const Strip *strip(size_t k, misc::Ymd d) const;
};
// 品种 k 自然日 d 的合成分钟 (见文件头; 无值 = nullptr)
std::shared_ptr<const Strip> foreign_compose(const ForeignView &v, size_t k, misc::Ymd d);

// ---- 输入 (价格库请求的外盘侧; ⇄ AccountIn) ----
// 原始根 = 外盘服务的末份 (恒非空); 价格库只认今天之前的根 (今天的随当日) ⇒ 往日根变的次数 past 相同即同一输入
struct ForeignIn {
  std::shared_ptr<const ForeignView> raw;
  bool operator==(const ForeignIn &o) const { return raw->past == o.raw->past; }
};

// ---- 一日: A 股钟投影 (历史 / 当日同一核; ⇄ day_of; 见文件头) ----
// 自然日 → 原始根 (nullptr = 无)
using RawOf = std::function<const RawDay *(misc::Ymd)>;
// 品种 k 在 A 股交易日 D (前一交易日 P) 的投影 → out (candle.date 0 = 段内外都无价); c = 进: P 15:00 的价 (0 = 未知), 出: 段末的价;
//   to = 原始根止于此槽之前 (不含): 历史 = {D, kCloseMin}; 当日 = 此刻所在槽之后
void project(size_t k, misc::Ymd P, misc::Ymd D, const RawOf &raw, Wall to, float &c, Day &out);

// ---- 24h 收盘序列 (侧专属件, PriceView::extra.foreign; ⇄ Equity) + 24h 显示 (NAV 主图 / 日内栏 / 走势列同一开关, 线一个形 Line24): 数据仍在 A 股钟上, ImPlot 横轴按墙钟变换 ----
// 墙钟的绝对分 (自 1970-01-01 00:00 本地): d 日 m 分
inline constexpr int kUsOpen = 4 * 60, kUsClose = 20 * 60; // 美股交易时段 (盘前至盘后) [美东本地钟分]
inline double wall_abs(misc::Ymd d, double m) { return static_cast<double>(misc::to_days(d).time_since_epoch().count()) * kMinutes + m; }
// 外盘的 24h 收盘序列 [品种] (价格库随投影一并出, 只含今天之前的自然日; 今天的取 Frame::extra.foreign): 各有根槽的 (墙钟绝对分 = bar 结束时刻, 收), 升序
struct ForeignClock {
  std::array<std::vector<uint32_t>, kForeigns> t;
  std::array<std::vector<float>, kForeigns> c;
  std::array<std::vector<uint8_t>, kForeigns> idle; // [点] 该点前一段跨休市 (Strip::idle)
};
// A 股钟 x (日轴第 k 日 · kSlots + 槽) ⇄ 墙钟绝对分 (分段线性, 两向严格升序): 日 k 占 x ∈ [k · kSlots − 0.5, (k + 1) · kSlots − 0.5):
//   [−0.5, 0] = 前一交易日 15:00 (+ 半分) → 本日 09:31 (隔夜 / 周末 / 长假), 槽 s = 其标号时刻 (午休 11:30 → 13:01 线性);
//   日轴之后再接下一交易日的 [−0.5, 0] 段 (收盘后的外盘落在这里); 首日之前 = 前一交易日 15:00; 两端之外按 1 格 = 1 分外推
//   日轴 days (升序, 非空) 的前一 / 下一交易日取交易日历 cal (日历首日之前 = 前一自然日)
struct Clock24 {
  std::vector<double> x, w; // A 股钟 ↔ 墙钟 的结点
  std::vector<double> u, e; // 显示轴 ↔ 墙钟 的结点: 日轴各日一个 24h 天 (前一交易日 15:00, 当日 15:00] 等宽 kSlots, 天内按墙钟线性
  // 显示轴折叠 (各日只铺该市场的交易时段, 其余时刻压成 0 宽): 无 (24h) / A 股 (09:15–11:30 + 13:00–15:00, 含竞价) / 美股 (盘前至盘后)
  enum class Fold : uint8_t { None,
                              A,
                              US };
  // days 升序 (A 股折叠 = 交易日, 其余 = 自然日; 首日之前 / 末日之后取自然日的前后一日)
  Clock24(std::span<const misc::Ymd> days, Fold fold = Fold::None);
  double wall(double v) const;   // x → 墙钟
  double axis(double v) const;   // 墙钟 → x
  double disp(double v) const;   // 墙钟 → 显示轴
  double undisp(double v) const; // 显示轴 → 墙钟
  // ImPlot SetupAxisScale: 数据 x (A 股钟) ↔ 显示轴
  static double fwd(double v, void *p) { return static_cast<const Clock24 *>(p)->disp(static_cast<const Clock24 *>(p)->wall(v)); }
  static double inv(double v, void *p) { return static_cast<const Clock24 *>(p)->axis(static_cast<const Clock24 *>(p)->undisp(v)); }
};
inline constexpr int kLerpStep = 15;   // 24h 收盘序列里插值段的点距 [分] (< kHoldGap: 点间不补持平, 连成斜线)
inline constexpr double kHoldGap = 30; // 相邻两点墙钟隔得超过此 [分] (休市 / 隔夜 / 午休): 前一点持平到后一点前一分
// 24h 轴上的一条线 (叠加图 / NAV 主图 / 走势格同一形; 点仍记 A 股钟, 横轴由 Clock24 变换): 两个来处 —
//   hold24 = A 股钟上的点列补休市持平 (A 股各侧 / 无行情键的线) ⇄ raw24 = 外盘原始根 (墙钟上本有的点, 再补持平); 灰段只经 gray24 出
//   点 j: x (A 股钟, 升序) / y; gray[j] = 其前一段该标的不交易 (0 = 交易, 否则灰画: kGrayIdle / kGrayHold); src[j] = 输入点下标 (补的持平点 = 其前一点)
inline constexpr uint8_t kGrayIdle = 1; // 合成分钟的插值跨休市 (连着的同在一条直线上)
inline constexpr uint8_t kGrayHold = 2; // 补的休市持平 (各自一段)
struct Line24 {
  std::vector<double> x, y;
  std::vector<uint8_t> gray;
  std::vector<size_t> src;
  size_t size() const { return x.size(); }
};
// 点列 (x 升序; g = 各点自带的灰, 可空; at = 各点在源里的序, 可空 = 逐点相连) → 24h: 源里相邻的两点墙钟隔得超过 kHoldGap
//   (y 的 NaN 断点不补) → 前一点持平到后一点前一分 (kGrayHold); 抽稀过的点列只在源里相邻处补 (列宽本就跨小时 / 日)
Line24 hold24(const Clock24 &ck, std::span<const double> x, std::span<const double> y, std::span<const uint8_t> g = {}, std::span<const size_t> at = {});
// 外盘源 src (Source::clock 历史 + Source::raw 近日窗的今天; 均可空) 墙钟 w0 起的原始根: 首点 = w0 处 (其前末点的价, 至多往前 kStaleDays 日; 无则自首个晚于 w0 的点起),
//   y = 价, 插值跨休市 = kGrayIdle; 再补持平 (同 hold24). 无点 → 空
Line24 raw24(const Clock24 &ck, const Source &src, double w0);
// 点列 (x 升序) 的灰段里 x 落在 [x0, x1] 的 → (gx, gy) 追加: 连着的 kGrayIdle 并成一段只留两端, kGrayHold 各自一段; 段间 NaN 断开
void gray24(std::span<const double> x, std::span<const double> y, std::span<const uint8_t> gray, double x0, double x1, std::vector<double> &gx, std::vector<double> &gy);

// ---- 全史 (价格库 worker; ⇄ account_history) ----
// 跨趟沿用件 (价格库持有): 近日窗之前的值只在 ForeignView::old 变时变 ⇒ 全段都早于近日窗的日的投影 / 24h 收盘序列一次即留
struct ForeignCache {
  struct One {
    Candle candle; // date 0 = 无价
    Scale k;
    int m = -1;      // 分钟根在 packs 的下标
    float close = 0; // 段末的价 (下一日的前收)
  };
  struct Done {
    misc::Ymd prev = 0; // 所依的前一交易日 (日脊变了即不认)
    std::array<One, kForeigns> one;
    std::vector<Packed> packs; // 有价的品种的分钟根 (Series::mins 指进这里, 由 Series::hold 保活)
  };
  std::map<misc::Ymd, std::shared_ptr<const Done>> days;           // 交易日 → 投影
  std::map<misc::Ymd, std::shared_ptr<const ForeignClock>> nights; // 自然日 → 24h 收盘序列
  uint64_t old = 0;                                                // 两者所依的 ForeignView::old (变了 → 清空重算)
};
// 合成分钟 (in.raw: 近日窗现成, 更早现合) × 日脊 dates → 外盘全史 (自首根 K 起逐日投影, 首日的前一交易日取日脊上的; 无价的日不收;
//   恒带分钟, 复权 1; 键 = 品种表下标, 无价的品种无全史) + 24h 收盘序列 (至今天之前; 原根全收, 插值的每 kLerpStep 分一点)
Derived<ForeignIn, ForeignClock> foreign_history(const ForeignIn &in, const std::vector<misc::Ymd> &dates, ForeignCache &cache);

// ---- 当日 (ForeignHub 每帧; ⇄ account_today) ----
// A 股行情日 D (前一交易日 P) 自 P 15:00 起到此刻 now 的投影 [品种]; P 15:00 的价 = 历史 hist 末日为 P 时取其收, 否则在近日窗里往前找,
//   再没有 = 末快照的昨收 (ForeignView::ref); 无价的品种 nullptr
std::shared_ptr<const Days> foreign_today(const ForeignView &v, misc::Ymd D, misc::Ymd P, const Tape *hist, Wall now);

} // namespace GUI::Quote
