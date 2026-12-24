// 行情公共件: 个股 / 篮子 / 账户 / 外盘 (Kind) × 历史 (Series) / 当日 (Day) 同一套类型 (根见 Bars.hpp, 合成核见 Fold.hpp)
//
//   三段 × 四类, 同一个形 (日根 + 所挂时段轴的分钟根; 个股 / 篮子 / 账户恒 A股轴 240 槽, 外盘挂本所的轴):
//            库段 (all.bar)            补段: 基本面 → 新浪归档                                  当日 (新浪, 快照线程每轮)
//   个股     L_1day 行 + L_1min 行     bar1d 行 + bar1m 行 (Bar1mDay) / 归档的末快照 + 分钟根       本只的根
//   篮子     选股表成员 → Fold         冻结的成员表 → Fold                                        bind 的成员表 → Fold (增量)
//   账户     资金流水账本 × 个股的根回放 (market/engine/quote/base/Account.hpp; 库段 / 补段同一条)                  持仓 (Holdings) × 分钟收 (同一核)
//   外盘     外盘原始 1 分钟根合成本所轴的日 (market/engine/quote/base/Foreign.hpp; 挂本轴, 不在日脊上)             近日窗的原始根合到此刻 (同一核)
//   库段 + 补段 = 日脊, 一趟合成落盘在 PriceLib (行情两类 + 账户同一条日脊; 外盘各按本轴交易日), 其 worker 每趟发布一份 PriceView (日脊 + 各类一 Tape).
//   当日三处各自发布: StockLive (个股 / 篮子) ⇄ ForeignLive (外盘) ⇄ AccountLive (账户), 当日表同一形 Days; Frame 摊成 [类][键] (Live), 按 Ref 取本键的 Day.
//   篮子 = 成员 × 个股的根过 Fold (历史取个股类落盘的根), 个股各段只差源 (Synth: LibDay / FundDay / SinaDay);
//   账户 / 外盘 = 派生两类, 逐件对仗: 类核 Account.hpp ⇄ Foreign.hpp (输入 AccountIn ⇄ ForeignIn / 全史 account_history ⇄ foreign_history / 当日 account_today ⇄ foreign_today);
//     账户按账本回放, 不落盘 ⇄ 外盘逐品种合成, 不再变的日落盘 (ForeignStore, 重开只合近日).
//   交接 (价格库定下即交给当日一路, 先于发布; 篮子 BasketHandoff Fold.hpp ⇄ 外盘 ForeignHandoff Foreign.hpp): 篮子 = 下一交易日的成员表 + 末日点位 → A 股一路 ⇄ 外盘 = 各品种全史覆盖到的末日 + 末日收 → 外盘一路.
// 历史 / 当日按同一键直取, 表与行各自共享. 键未变的行沿用指针, 渲染只持本行.
// 读: 一帧一份 Frame, 一个标的 = Source (日序列 = 日线 + 接得上的当日; 下标 / 分钟根 / 复权同一口径):
//   接续只由 Source::joined / Frame::today 判; 只随历史的派生读 PriceView::at, 实盘因子与持仓估值只读 StockLive.
//   Source 只持本键所读的存储 (不可变共享 ⇒ 同身份即同内容): 渲染缓存以它为键即持有, 别的键跳动不连累它; 整类的读 (表格 / 账户当日 / 订阅码) 同看所读那份的指针, 不另设版本号.
// 历史日根带资金流摘要, 分钟视图与日根右对齐. 近况 / 走势 / 叠加只读末 kTailDays 个有根日.
// 接续 (四类同一判据, 差异只在数据): 当日接在历史之后 ⇔ 当日的前一交易日 (Day::prev) = 所读历史覆盖到的末日 (Series::through:
//   个股 / 篮子 / 账户 = 日脊末日, 外盘 = 本轴已过完的末日); 无历史 = 只画当日; 否则 (历史落后) 不接.
#pragma once

#include "lib/base/container/Csr.hpp"
#include "lib/base/time/Date.hpp"
#include "market/engine/quote/base/Bars.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace data::api::sina {
struct Quote;
}

namespace market::quote {

inline constexpr size_t kTailDays = 5;
inline constexpr double kNaN = std::numeric_limits<double>::quiet_NaN(); // 不可算 (行情各处同一个)

// 有序表 r (按 proj 升序) 里键 key 的下标; 无 → r 长 (行情各表按键找同一写法)
template <class R, class K, class P = std::identity>
size_t find_key(const R &r, const K &key, P proj = {}) {
  const auto it = std::ranges::lower_bound(r, key, {}, proj);
  return it != std::ranges::end(r) && std::invoke(proj, *it) == key ? static_cast<size_t>(it - std::ranges::begin(r)) : std::ranges::size(r);
}

// 交易日历 (asset::Info 的交易日; 各服务共用一份)
struct Calendar {
  std::vector<base::Ymd> days;       // 升序
  base::Ymd next(base::Ymd d) const; // d 之后首个交易日; 超出日历 = 次个工作日 (节假日待日历同步后纠正)
  base::Ymd prev(base::Ymd d) const; // d 之前末个交易日 (须有)
};

// 表空 = 尚未发布; 行空 = 本键无根.
template <class T>
using Rows = std::vector<std::shared_ptr<const T>>;
using Tape = Rows<struct Series>;
using Days = Rows<Day>;
template <class T>
const std::shared_ptr<const T> &row_at(const std::shared_ptr<const Rows<T>> &rows, size_t key) {
  static const std::shared_ptr<const T> none;
  return rows && key < rows->size() ? (*rows)[key] : none;
}
template <class T>
std::shared_ptr<const T> retain(const std::shared_ptr<const T> &was, std::shared_ptr<T> next) {
  return was && *was == *next ? was : std::move(next);
}

// 标的四类; 前 kMarkets 类是行情 (落盘 / 有成交额 / 进组合账), 账户由账本回放, 外盘由原始根合成本轴的日 (两类的全史整条随发布, 不经请求)
enum Kind : int { kStock,
                  kBasket,
                  kAccount,
                  kForeign };
inline constexpr int kKinds = 4, kMarkets = 2;
template <class X>
using PerKind = std::array<X, kKinds>;
template <class X>
using PerMarket = std::array<X, kMarkets>;

// 一个标的 (各处同一个身份): 篮子 = 篮子下标, 个股 = 全局 id, 账户 = 0, 外盘 = 品种表下标; key = kNone 即无
struct Ref {
  static constexpr uint32_t kNone = std::numeric_limits<uint32_t>::max();
  Kind kind = kBasket;
  uint32_t key = kNone;
  bool ok() const { return key != kNone; }
  bool is(Kind s) const { return ok() && kind == s; }
  // 在 A 股钟上: 日 = A 股交易日, 分钟 = A股轴的槽 (个股 / 篮子 / 账户); 外盘挂本轴本历 (自然日), 只经墙钟画
  bool a_clock() const { return !is(kForeign); }
  auto operator<=>(const Ref &) const = default;
};

// 历史深度: 末段 / 日线全史 + 末段分钟 / 日线与分钟全史. 个股常驻末段, 篮子常驻日线, 账户与外盘恒带分钟全史.
enum class Depth : uint8_t { Tail,
                             Daily,
                             Minute };
constexpr Depth resident_depth(Kind k) { return k == kStock ? Depth::Tail : k == kBasket ? Depth::Daily
                                                                                         : Depth::Minute; }
// 个股 / 篮子逐分钟同期累计成交额均值 [元], 不含所看日。行情日可为日脊末日或其下一日。
inline constexpr std::array<size_t, 2> kAmountDays{5, 20};
using AmountCurve = std::array<float, kSlots>;
using AmountMeans = std::array<AmountCurve, kAmountDays.size()>; // [档][槽], 末值 0 = 该档不足
struct AmountProfile {
  AmountMeans last{}, next{};
};
// 价 = 个股原价 / 篮子点位 / 账户指数 / 外盘报价; 价 × factor = 复权价 (跨日连续)
//   分钟 = 各日紧凑根 (Packed) 的视图, 读时解码: 个股 / 篮子指进价格库段的映射, 账户 / 外盘指进自持的块; 所指的存储由 hold 保活
struct Series {
  std::vector<Candle> daily; // 日升序, 无成交的日不收
  std::vector<double> adj;   // [daily] 个股后复权因子; 其余空 = 1
  base::Ymd through = 0;     // 覆盖到的末日 (接续判据): 个股 / 篮子 / 账户 = 日脊末日, 外盘 = 本轴已过完的末日
  Depth depth = Depth::Minute;
  std::vector<Mins> mins;                        // 对应 daily 的末 mins.size() 日
  std::vector<std::shared_ptr<const void>> hold; // mins 所指的存储
  std::shared_ptr<const AmountProfile> amount;   // 常驻与按需全史共用
  double factor(size_t i) const { return adj.empty() ? 1.0 : adj[i]; }
  MinuteView minutes(size_t i) const {
    const size_t first = daily.size() - mins.size();
    return i >= first && i < daily.size() ? MinuteView{mins[i - first]} : MinuteView{};
  }
};

// 篮子的一个成分: 全局 id + 权 (等权 = 1, 加权 = 末日收盘总市值 [亿元])
struct Constituent {
  uint32_t id;
  float w;
};
// 篮子的普查 (PriceView 给; 不可变, 一戳一份): 历史末日收盘定的成员表 (= 当日 bind 给 Quote 的) 在篮子全表上 [篮子]
struct Census {
  std::vector<uint32_t> members;   // 成员只数
  std::vector<double> weight, cap; // Σ 权 / 成员总市值 [亿元] (末日收盘, 股本 total_shares 以亿股计)
  base::Csr<Constituent> cons;     // 成分 (权降序)
  std::vector<float> overlap;      // [篮子 × 篮子] 两篮子权重向量的余弦 (成员重合; 无成员 = 0)
};
struct Equity;        // 账户回放的摘要 (Account.hpp)
struct ForeignClock;  // 外盘一品种的 24h 收盘序列 (Foreign.hpp)
struct ForeignClocks; // 外盘各品种的 24h 收盘序列 (Foreign.hpp)
struct AccountView;   // 账户的持仓 / 成交点 / 悬停 (Account.hpp)
struct ForeignView;   // 外盘的原始根 (Foreign.hpp)
struct RawDay;
struct Strip;         // 外盘一品种一自然日的合成分钟 (Foreign.hpp)
// 派生两类各一份, 逐件对仗 (账户在前): 请求的输入 / 价格库的全史 / 全史专属件
template <class A, class F>
struct Derives {
  A account;
  F foreign;
  bool operator==(const Derives &) const = default;
};
// 派生一类 (账户 / 外盘) 的全史: 所依的输入 + 本类 Tape + 类专属件
//   账户 = Derived<AccountIn, Equity> (account_history) ⇄ 外盘 = Derived<ForeignIn, ForeignClocks> (foreign_history)
template <class In, class X>
struct Derived {
  In in;
  std::shared_ptr<const Tape> tape; // 空 = 未算 (本戳)
  std::shared_ptr<const X> extra;   // 空 = 无 (无账本 / 无原始根)
};
// 价格库的戳: 库轴 / 篮子表 / 资产轴与日脊指纹 + 末日 / 日数 / 库段日数 / 基本面段日数
struct PriceStamp {
  uint64_t axis = 0, table = 0, spine = 0;
  base::Ymd last = 0;
  size_t days = 0, lib = 0, fund = 0;
  bool operator==(const PriceStamp &) const = default;
};
// 价格库的一份发布 (PriceLib 每趟发布; 不可变, 只拷指针): lack 非空 = 用不了 (以用处开头; 其余空; 帧不收这份, 只转述 Frame::lack)
inline constexpr size_t kMinuteHistories = 32; // 分钟全史的请求与留存上限 (个股与篮子共用)
struct PriceView {
  std::string lack;
  PriceStamp stamp;
  std::shared_ptr<const std::vector<base::Ymd>> dates; // 日脊 (各类同一条; 一戳一份): 库段 [0, stamp.lib) + 基本面段 + 新浪段
  PerKind<std::shared_ptr<const Tape>> tape;           // [类][键] 常驻历史
  using Full = std::pair<Ref, std::shared_ptr<const Series>>;
  std::vector<Full> full;               // 按键升序, 只含按需读出的分钟全史
  std::shared_ptr<const Census> census; // 篮子: 交接成员表的普查 (一戳一份)
  // 账户: 回放的摘要 (无账本 = 空) ⇄ 外盘: 各品种的 24h 收盘序列 (今天之前; 24h 显示的外盘线)
  Derives<std::shared_ptr<const Equity>, std::shared_ptr<const ForeignClocks>> extra;
  base::Ymd last() const { return stamp.last; }
  base::Ymd lib_last() const { return (*dates)[stamp.lib - 1]; }               // 库末日 (篮子的成员 / 池 / 行业 / 股本所取)
  base::Ymd fund_last() const { return (*dates)[stamp.lib + stamp.fund - 1]; } // 基本面段末日 (无该段 = 库末日)
  // 前一交易日为 prev 的 A 股当日接在日脊之后
  bool joins(base::Ymd prev) const { return prev == stamp.last; }
  // 取满足所需深度的最浅一份; 全史未到仍可读常驻段, 是否齐备看 Frame::covers.
  const std::shared_ptr<const Series> &at(Ref r, Depth depth) const {
    if (depth > resident_depth(r.kind))
      if (const size_t i = find_key(full, r, &Full::first); i < full.size())
        return full[i].second;
    return row_at(tape[r.kind], r.key);
  }
};
// 各只的末快照 [全局 id] (nullptr = 不在全市场 / 未到); 一轮只换变了的, 其余与前几份共享
using Quotes = Rows<data::api::sina::Quote>;
// 当日三路各一份发布 (逐件对仗: 当日表 days + 本路专属件; 整表不变即沿用上一份的指针)
struct StockLive {
  base::Ymd date = 0, prev = 0;                                     // A 股行情日 / 其前一交易日 (0 = 新浪未到)
  int sec = 0, low = 0;                                             // 行情时刻 (秒): 最新 (各批之最晚) / 各批都已到 (各批之最早; 其前的根只剩分钟 K 补改)
  PerMarket<std::shared_ptr<const Days>> days;                      // [个股 = 全局 id / 篮子 = 篮子下标]; 未交接时篮子空
  std::shared_ptr<const Quotes> quotes;                             // 个股: 盘口
  std::shared_ptr<const std::vector<data::api::sina::Quote>> watch; // 个股: 订阅码 (StockRoute::watch; 全市场内外皆可) 的末快照, 新浪码升序; 未到的不收
  const Day *at(uint32_t id) const { return row_at(days[kStock], id).get(); }
  const data::api::sina::Quote *quote(uint32_t id) const { return row_at(quotes, id).get(); }
};
struct ForeignLive {
  std::shared_ptr<const Days> days;       // [品种]
  std::shared_ptr<const ForeignView> raw; // 原始根
};
struct AccountLive {
  std::shared_ptr<const Days> days;        // [0]; 空 = 未接上
  std::shared_ptr<const AccountView> view; // 持仓 / 成交点
  double net = 0;                          // 当日接上的净资产 (未接为 0)
};
struct Source;
// 当日三路摊平 (Frame::live): [类][键] 的当日表 + 派生两类本键专属件的来处 = Source 的全部当日输入 (都不可变, 只拷指针; == 比身份)
struct Live {
  PerKind<std::shared_ptr<const Days>> days;  // [类] = StockLive::days ⇄ AccountLive::days ⇄ ForeignLive::days
  std::shared_ptr<const AccountView> account; // 账户: 持仓 / 成交点
  double net = 0;                             // 账户: 当日接上的净资产 (Source::equity)
  std::shared_ptr<const RawDay> raw;          // 外盘: 今天的合成分钟, 不持各级 K 与近日窗
  bool operator==(const Live &) const = default;
  bool same(Kind k, const Live &o) const {
    return days[k] == o.days[k] && (k != kAccount || (account == o.account && net == o.net)) && (k != kForeign || raw == o.raw);
  }
  // 历史不变时只接本键的当日, 返回源是否有变。
  bool refresh(Source &src) const;
};

// 外盘墙钟线只读这两列, 与交易日序列、交接前收无关。
struct Source24 {
  std::shared_ptr<const ForeignClock> history;
  std::shared_ptr<const Strip> today;
  bool operator==(const Source24 &) const = default;
};

// 一个标的的源 (Frame::of 给): 日序列 = 日线 + 接得上的当日 (末项); 各处只经它读 (下标 / 分钟根 / 复权 / 外盘原始根同一口径), 接续不再自判.
//   只持本键所读的存储 (所指全不可变 ⇒ 同身份即同内容): 渲染缓存的键即它 (== 比身份), 持键即持有, 不另持帧; 别的键跳动不换它
struct Source {
  Ref ref;
  std::shared_ptr<const Series> history;
  std::shared_ptr<const Day> today; // 当日 (有成交才有; 当日列不看接续)
  Source24 wall;
  std::shared_ptr<const Equity> ledger;
  std::shared_ptr<const AccountView> account;
  double equity = 0; // 账户线末点对应的净资产 (接上当日 = 实时估值, 否则回放末日)
  bool operator==(const Source &) const = default;
  bool joined() const { return today && (!history || today->prev == history->through); }
  std::span<const Candle> daily() const { return history ? std::span<const Candle>(history->daily) : std::span<const Candle>{}; }
  // 日序列 [0, size()): 日线各根 + (joined) 当日
  size_t size() const { return daily().size() + joined(); }
  const Candle &candle(size_t i) const { return i < daily().size() ? daily()[i] : today->candle; }
  const Candle *last() const { return size() ? &candle(size() - 1) : nullptr; } // 最新一根; 无 → nullptr
  MinuteView minutes(size_t i) const;                                           // 第 i 项的分钟根 (当日 / 全史 / 日脊末段); 越界或无根 → 空
  // 升序日轴与日序列求交: 一次定位, 顺序推进. 日根不要求有分钟根.
  template <class F>
  void each_day(std::span<const base::Ymd> days, F &&f) const {
    if (days.empty())
      return;
    const auto d = daily();
    size_t i = static_cast<size_t>(std::ranges::lower_bound(d, days.front(), {}, &Candle::date) - d.begin());
    const size_t n = size();
    for (size_t k = 0; k < days.size() && i < n; ++k) {
      while (i < n && candle(i).date < days[k])
        ++i;
      if (i < n && candle(i).date == days[k])
        f(k, i);
    }
  }
  template <class F>
  void each_minute_day(std::span<const base::Ymd> days, F &&f) const {
    each_day(days, [&](size_t k, size_t i) {
      if (const MinuteView b = minutes(i))
        f(k, i, b);
    });
  }
  // 前复权到末项 = adj(i) / adj(size() − 1); 当日沿前收链接续
  double adj(size_t i) const;
};

// 当日的两路: A 股 StockRoute (个股 / 篮子) ⇄ 外盘 ForeignRoute (外盘); 两路同形 (快照 + K 补根 + 盘上缓存 + 发布线程合成本类当日 + 接价格库的交接), 状态同一型 RouteStatus;
//   同一骨架 route/Route.hpp (快照节拍 / 取数只并入记脏 / 发布线程合成不持取数锁 / 状态副本)
enum RouteId : int { kRouteStock,
                     kRouteForeign,
                     kRoutes };
template <class X>
using PerRoute = std::array<X, kRoutes>;
// 一路按交易所 × 级的更新格 (状态行的进度 / 悬停的表 / Sync 页同读这一份; 行 = 交易所: A 股一行, 外盘按所名; 列 = 级 kRouteCols):
//   该所有此级 has / 标的数 n / 本轮已取 got (n − got = 待取, 含在取) / 缺 lack (有缺口待补: 新浪 = 有缺口的只; 外盘 = 有断链待补的品种) /
//   失败 fail (末次没取到: 新浪 = 分钟 K 末次没取到的只; 外盘 = 末次没取到的品种) / 不取 idle (缘由, 灰显; nullptr = 照常取)
inline constexpr int kRouteCols = 6; // 1 / 5 / 15 / 30 / 60 分钟 K + 日 K
struct RouteCell {
  bool has = false;
  uint32_t n = 0, got = 0, lack = 0, fail = 0;
  const char *idle = nullptr;
  bool busy() const { return got < n; }
};
struct RouteRow {
  const char *name = "";
  std::array<RouteCell, kRouteCols> cells{};
};
// 一路的盘上缓存: 文件数 / 字节 (0 = 未建) / 末次写入时刻
struct RouteDisk {
  size_t files = 0, bytes = 0;
  std::time_t saved = 0;
};
// 盘口快照的出口 (代理池 route/IpPool.hpp, 进程内一份; 两路 + 实盘取价共用): 当前出口 + 当日用量
struct IpStatus {
  bool direct = false;             // 此刻直连 (无 IP, 直连未判坏)
  std::string addr;                // 当前 IP "ip:port"; 空 = 无 (直连 / 待提)
  std::time_t got = 0, expire = 0; // 当前出口起用 (IP = 提取) / IP 到期的时刻 (本机钟)
  int sent = 0, ok = 0;            // 当前出口 (IP / 直连) 已发的请求 / 其中成功
  int used = 0, bad = 0;           // 今日已提 / 其中判坏
  int left = -1;                   // 余量 [个] (末次提取的回包; -1 = 未知)
  bool daily = false;              // left 是今日还能提的 (否 = 整张订单还剩的)
  std::string why;                 // 末次提取失败的原因 (空 = 末次成了)
  bool asking = false;             // 在提 / 在核对 / 在查余量
};
// 一路的状态 (StockRoute ⇄ ForeignRoute 各出一份副本; 各图状态行 / Sync 页同一画法): 前段骨架填, 后段本路填
struct RouteStatus {
  int stall = 0;                                  // 快照距今超此 [s] 即算停滞 (节拍 + 余量)
  std::chrono::steady_clock::time_point oldest{}; // 快照末次取到 (多批取最早; 未取到过 = 服务起时): 距今即快照停了多久
  RouteDisk disk;                                 // 盘上缓存
  base::Ymd date = 0;                             // 行情日 (外盘 = 本机今天); 0 = 尚无快照
  int sec = 0;                                    // 最新快照时刻 [当日秒]
  std::vector<RouteRow> rows;                     // 各交易所 × 各级的更新格
  RouteCell col(int l) const;                     // 级 l 一列之和 (= 该级一轮)
  RouteCell sum() const;                          // 各格之和
  bool stalled() const;                           // 快照停滞: 末次取到 (oldest) 距今超 stall
};
// 历史一路 (价格库) 此刻在做 (MarketHub 每帧取; 各图状态行与当日两路同一画法)
struct LibStatus {
  bool idle = true;
  bool quiet = false;         // 只在核对 / 读要的全史 (随选中的短读; 任务状态不弹气泡)
  std::string what;           // 在做 (以 "价格库" 开头)
  size_t done = 0, total = 0; // 进度 (total 0 = 无计数)
  const char *unit = "";      // 进度的单位
  // 一句话: 在做 + 进度
  std::string text() const { return total ? what + " " + std::to_string(done) + " / " + std::to_string(total) + " " + unit : what; }
};

// 一帧的行情 (MarketHub::frame 每帧一份, 各处只读; 都不可变, 只拷指针): 读到当日的各处只经它, 接续只在这里判
struct Frame {
  LibStatus lib;                          // 历史一路的状态
  PerRoute<RouteStatus> route;            // 当日两路的状态
  IpStatus ip;                            // 盘口快照的出口 (代理池)
  std::shared_ptr<const PriceView> view;  // 历史; 空 = 价格库未发布 / 用不了 (见 lack)
  std::shared_ptr<const StockLive> stock; // A 股一路的发布 (行情日 / 盘口 / 订阅码)
  Live live;                              // 当日三路摊平
  std::string lack;                       // 价格库用不了的原因 (以用处开头); 空 = 可用 / 未发布
  // A 股当日接在日脊之后 → 行情日, 否则 0 (个股 / 篮子 / 账户的整帧判据; 逐键见 of)
  base::Ymd today() const { return view && stock && view->joins(stock->prev) ? stock->date : 0; }
  // 读到了指定深度, 或确定没有 (价格库用不了 = 都没有)
  bool covers(Ref r, Depth depth) const;
  // r 的源: 历史 + 当日 + 派生两类本键的专属件
  Source of(Ref r, Depth depth) const;
};

// 近况 (标的 / 净值线同一核; ASSET 表 / Lines 右表): 最新一根对前收 / 最新收对 MA5 (含最新一根; 各日收按前收链前复权到最新一日), 各 − 1; 不可算 = NaN
struct Recent {
  double chg = kNaN, ma5 = kNaN;
};
// 近况的一日: 收 / 前收 (NaN = 无)
struct Mark {
  double close, ref;
};
inline constexpr size_t kMarks = 5;
static_assert(kMarks <= kTailDays, "近况: 未接当日时日脊末段也须够");
// m = 新 → 旧, 至多用前 kMarks 日
Recent recent_of(std::span<const Mark> m);
// 源的近况: 当日接上取当日, 再接日线末根起 (个股没留全历史 = 日脊末段; 不足的列 NaN)
Recent recent_of(const Source &src);

} // namespace market::quote
