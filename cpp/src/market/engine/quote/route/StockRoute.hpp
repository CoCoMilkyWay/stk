// A 股的当日一路 (与外盘 ForeignRoute 同一骨架 Route.hpp): 有变即发布 StockLive (行情日 / 个股 / 篮子 / 盘口 / 订阅码).
//   个股当日 = 本只的根 (+ 末快照的五档); 篮子当日 = 交接 (PriceLib 每次定下即 bind: BasketHandoff, ⇄ 外盘一路的 ForeignHandoff) 的成员表合成 (Fold, 只合到此刻所在根).
//   增量合成 (逐成员冻结线, Fold.hpp): 一只的冻结线 = min(定稿线 + 1, 本只待补区间起点), 其前的槽不会再变, 只合一次
//     (Folding 跨轮持有冻结累加与各只接续); 每轮各只只合日根与本只冻结线之后的几槽, 别只待补不拖累它.
//     有一只的冻结段被改写 (断档的缺口 / 选中补精确落在其冻结线前) 或冻结线回退 → 从头合一次.
//   持 mu_ 只取变动区间与本轮交接; 锁外从上一份续日、估值、算资金流、合篮子. 各只不可变 Day 同值沿用, 整表不变也沿用.
//   缺口只数增量维护 (状态的计数 O(1)): 改 Track 只经 touch (⇄ 外盘的 touch: 改到的根落盘 + 记脏).
//
// 当日 1 分钟 K, 两路取数 (见 data/engine/api/Sina.hpp):
//   快照 (hq.sinajs.cn 一次 800 只, 全市场 ~8 批): 一批一线程一条连接, 各自盘中 (交易日历的交易日) 每 timing::kStockTick 一轮 (交易所快照 3s 一档);
//     盘外未收完 (各批快照未到上一段末 / 有待补) 每 timing::kStockIdle, 收完即睡到下一段开 (盘外的快照不再变; 一睡至多 kRestCap);
//   取数一律一拍一试 (sina::Client 不重试): 取不到就是这一拍没有, 下一拍再来 (快照没取到的再取间隔见 Route.hpp); 缺下的一律落进待补区间, 有机会即补 —— 没有另设的重试.
//     一批取不到只误本批, 别批照常; 断档按批判 (本批上次取到的时刻 bsec_), 停住的批回来即按断档补; 各批之最早进发布 (StockLive::low).
//     逐只按累计量 / 额差分合成当日分钟 K, 槽 = 该快照时刻所在的根 (竞价并入首根, 午休并入 11:30, 15:01 后的盘后交易不计):
//     量 / 额 / 收精确 (快照边界上的量可能落到相邻根); 开 = 本根首个成交快照的现价; 高 / 低 = 采样现价, 日内新高 / 新低落在本根时恰为该值.
//     9:25 撮合另记一笔 (TrackRec::auction = 9:25–9:30 快照的今开 / 累计额 / 累计量, 仍并在首根; 实盘特征拆成撮合行), 撮合段没有快照盯住即无.
//   分钟 K (quotes.sina.cn 一只一请求, 服务端 ~0.5–0.7s 与根数无关, kFillers 路并发; 实测每 IP 约 40 只/秒封顶) 只补快照没盯住的根. 每只一个待补区间 [lo, hi] (多段取并包), 三个来源:
//     启动: 首快照累计量 > 0 (盘中 / 盘后启动) ⇒ [0, 首快照所在根], 其前的根是缺口 (Bars::hole), 所在根暂写现价 (量 0);
//     断档: 同批相邻两次取到的快照跨根且其间连续竞价时长 > kGap (网络卡 / 休眠 / 停机重启) ⇒ 其间有成交的只 [上次所在根, 本次所在根], 两端之间的根是缺口;
//       其间无成交的只累计量不变, 其间的根确知无成交; 同根内的停顿不算 (量 / 额 / 收照样精确, 只少几个现价采样);
//     选中: 定稿线以内首个非精确根起 ⇒ [该根, 定稿线] (选中标的已定稿部分恒精确, 每越过一根定稿线补一根).
//   缺口有无成交未知, 发布时按最可能的路径估值 (Bars::guess; 个股 guess_holes: 段中缺 → 线性, 段尾缺 → 持平; 篮子按成员估价合成, 有成员是估值该根即估值),
//     只供画价格路径 (灰画), 补到即换成真根; 资金流 / K 线照当缺口. 缺口 ⊂ 待补区间 ⇒ 冻结线前无缺口 (不取分钟 K 的日, 有缺口的只冻结线也止于待补区间起点).
//   尾: 一批停滞 (Route::stalled, 与状态的停滞同一判据) = 其末快照之后没盯住, 本批有成交的只 [末快照所在根 + 1, 此刻所在根] 在发布的当日里也是缺口 (同样估值;
//     只在发布时现算, 不进 Track / 待补区间: 本批快照回来即按断档补); 冻结线止于尾起点; 尾随此刻伸长即发布 (stale 看尾, 快照线程每拍都唤醒发布线程).
//   有缺口的只按打散序 (order_) 入队: 早补到的散在各篮子, 篮子线逐步均匀变真.
//   取: 新浪只给 "最近 n 根", n = 此刻所在根 − lo + 2 (根数上界, 恰好盖到 lo) —— 缺几根取几根, 全天缺即整日.
//     时机: 区间整段定稿 (hi ≤ 定稿线) 即取; 定稿段已长过未定稿的尾巴 (lo + kLag ≤ 定稿线, 长断档 / 盘中启动) 先取定稿段, 尾巴等整段定稿再取 (每段至多两次);
//       短断档 (停机几分钟) 等整段定稿一次取齐, 其间缺口照估值画 (末端恒为快照现价); 有缺口的插在补精确的之前, 回包把缺口当场补上 (未定稿的暂写);
//       选中标的定稿部分一有就取, 插队. 一只同时至多一个请求; 没取到 → 回空闲, 区间原样, 下次排队再入队.
//     排队 (schedule) = 每批快照之后 + 分钟 K 线程每 timing::kStockPoll 扫一次 (⇄ 外盘 K 线程; 快照不通时失败 / 缺口照排).
//   写回 [lo, 定稿线]: 有根写根, 无根清空, 全段标精确 (此后快照不写); lo 推到定稿线后.
//     同一回包里尾巴上取时已走完的根 (定稿线, min(hi, 取时所在根)) 先暂写 (不标精确, 仍待补), 不等定稿也有图; 再取时整段覆盖.
//   定稿线: 标号不晚于 "此刻 − kSettle" 的根不再变 (刚过去那根还会被修正); 行情日不是今天 (盘前看昨日 / 周末) → 整日定稿.
//   行情日 ≤ fund_end (基本面段末日 asset::Info::quote_end; 随基本面同步推进) 不取分钟 K (那天由基本面给).
//   落盘 output/data/quote/live.bin: 行情日全部 Track + 末轮快照时刻 (各批取到过的时刻之最早: 重启按它判断档), 定长文件整份 MAP_SHARED 映射;
//     原子单元 = 一只: 一次 touch 改到的格 + 状态 (状态的 busy 先置, 格写完随状态清), 当场写 (进程被杀 / 崩溃不丢; 写到一半的只读回从零);
//     格按槽主序 (一轮快照只写此刻所在槽的一行, 脏页集中), 状态按全局 id (头记只数 + 资产轴前缀指纹);
//     启动即读回盘上缓存 (认其行情日) 并发布 —— 未联网也有末个行情日; 首快照确认行情日之前不排补取 (分钟 K 只给最近的日);
//     换日先读同日缓存 (启动同; 指纹对得上才认, 全市场外的不收): 只数也同 = 就地续用 (只重写读回从零 / 已退市的只), 否则重写成本次布局
//     (新文件全零 = 空格: 格全空的只只写状态) —— 停机那段即一次断档, 照断档规则只补其间有成交的只; 收盘后重启零请求.
//     盘上目录随对象独占 (base::DirLock: 另一进程正用着即断言).
//   往日归档 output/data/quote/YYYYMMDD.bin: 换日时缓存是更早的行情日且收完了 (收盘后的快照 ∧ 无待补区间 (缺口 ⊂ 待补区间) / 写到一半的只) → 落到盘上 (sync), 原样转作归档,
//     否则弃; 不可变. PriceLib 读作补段的新浪段 (archived_day), 基本面段盖住即删 (drop_archived).
//   全市场 = 构造时给定的全局 id (在市股); 各只一律按全局 id 下标 (资产轴前 N 条, 全市场外的空着), 新浪码 = sina_sym (lib/rule/Sec.hpp); 前一交易日取自交易日历;
//   订阅码 (watch; 实盘的持仓 / 名单, 含全市场外的 ETF / LOF): 只要快照, 是快照的末一批 (订阅批: 码随 watch 换, 同一节拍), 末快照进 StockLive::watch;
//     换了即提前醒、取到催发 (Board 等的就是它); 各码取较新的那份 (see). 其中全市场内的只补分钟 K 插队 (仅次于选中).
//   插队码 (prefer; 实盘因子各池的成分 = 日内特征库的源): 只补分钟 K 插队 (次于订阅码): 重开后停机那段的缺口先补它们, 打分早一刻变真.
//   末快照每批只换变了的只 (Quotes 逐只共享), 发布只拷指针.
//   状态的快照末次取到 (RouteStatus::oldest) 取各批之最早: 界面据此恒显快照是否停滞.
//   出网: 快照 (含订阅批) 的各连接经代理池 (IpPool.hpp ip_pool(), 与外盘快照 / 实盘取价共用一个出口; 直连优先, 不通才提 IP;
//     没取到的再取间隔 / 换了出口即 kick 见 Route.hpp); 分钟 K 直连.
//   线程: 快照 (每批一个, 含订阅批) + 发布 1 + 分钟 K kFillers, 随对象; 与界面是否在画无关.
// 当日的 Day: 有成交才有 (个股 = 本只当日有成交, 篮子 = 成员有成交); 基准 = 新浪昨收; 个股的净流入 = 本只分钟涨跌法 (TickFlow).
//   开盘集合竞价撮合段 (9:15–9:25, 尚无成交) 另有竞价的 Day (Day::call): 日根 / 首根 = 虚拟匹配价 (新浪此段现价恒 0, 买一 = 卖一 = 匹配价), 无额;
//     只进发布, 不进 Track / 盘上缓存 / 分钟 K; 篮子照合 (成员的竞价根照计). 9:25 撮合出首笔成交即由真实的根取代.
#pragma once

#include "data/engine/api/Sina.hpp"
#include "lib/base/file/Mapped.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/base/time/Date.hpp"
#include "market/engine/quote/base/Fold.hpp"
#include "market/engine/quote/base/Quote.hpp"
#include "market/engine/quote/route/Route.hpp"

#include <algorithm>
#include <bitset>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <span>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace market::quote {

// 一只当日落盘的状态 (live.bin 一只一个原子单元的头, 内存里即 Track 的头): 待补区间 + 上一快照累计基线; busy = 该只 (状态 + 格) 写到一半 (内存里恒 0)
struct TrackRec {
  int32_t lo = kSlots, hi = -1;   // 待补区间 (lo > hi = 无)
  double volume = -1, amount = 0; // 上一快照累计 (volume < 0 = 尚无快照)
  float high = 0, low = 0;        // 上一快照日内高 / 低
  float open = 0, close = 0;      // 上一快照今开 / 现价
  float ref = 0;                  // 昨收
  Cell auction;                   // 9:25 撮合 (9:25–9:30 的快照: 今开 / 累计额 / 累计量; 没盯住 = 无额)
  uint8_t busy = 0;

  bool traded() const { return volume > 0 && close > 0; } // 当日有成交
  bool operator==(const TrackRec &) const = default;
};

class StockRoute : public Route<StockRoute, StockLive> {
  friend Route<StockRoute, StockLive>;

public:
  static constexpr const char *kPubName = "StockPublish";
  static constexpr int kRestCap = 600;                 // 盘外收完后一睡至多 [s] (本机休眠时单调钟不走, 睡太长会醒晚)
  static constexpr int kLag = (kSettle + 59) / 60 + 1; // 此刻所在根 − 定稿线 的上界 [根]
  static constexpr int kGap = 10;                      // 断档判据: 两轮快照跨根时其间连续竞价时长 [s]
  static constexpr int kFillers = 16;                  // 分钟 K 并发 (再高新浪会 RST)
  static constexpr int kFoldThreads = 8;               // 发布的并行 (重建个股 Day / 篮子按段合成)

  // ids = 全市场 (全局 id)
  StockRoute(const std::vector<uint32_t> &ids, base::Ymd fund_end, std::shared_ptr<const Calendar> cal);
  ~StockRoute();

  bool listed(uint32_t id) const { return id < syms_.size() && !syms_[id].empty(); } // 在全市场 (构造后不变, 任意线程)
  void select(uint32_t id);                                                          // GUI: 选中标的 (全局 id; ~0u = 无)
  void set_fund_end(base::Ymd e);                                                    // GUI: 基本面段末日推进
  void watch(std::vector<std::string> syms);                                         // 任意线程: 订阅码 (新浪码) 整份换上
  void prefer(std::vector<uint32_t> ids);                                            // 任意线程: 插队码 (全局 id) 整份换上
  void bind(std::shared_ptr<const BasketHandoff> h);                                 // 交接换上, 催发 (PriceLib 定下交接即调; ⇄ ForeignRoute::bind)

private:
  enum class Fill : uint8_t { Idle,
                              Queued,
                              Busy };
  // 一只的当日: 落盘的状态 (TrackRec: 待补区间 + 快照累计基线) + 快照合成 + 分钟 K 补的根
  struct Track : TrackRec {
    Bars bars;                            // 当日的根 (含缺口)
    std::bitset<kSlots> exact;            // 来自分钟 K 的根 (含确认无成交的); 快照不写
    int last = -1;                        // 有根 / 缺口的末槽上界, 首次发布不取其后的空格
    Fill fill = Fill::Idle;               // 以下运行态, 不落盘
    std::list<uint32_t>::iterator queued; // 仅 Queued 时有效
    bool failed = false;                  // 分钟 K 末次没取到

    bool gap() const { return lo <= hi; }
    void clear() {
      static_cast<TrackRec &>(*this) = {};
      bars.clear();
      exact.reset();
      last = -1, fill = Fill::Idle, failed = false;
    }
    void mark(int l, int h) { lo = std::min(lo, l), hi = std::max(hi, h); }
    void hole(int l, int h);                               // [l, h] 成缺口 (精确根不动) 并入待补; l > h = 无
    bool holed(int done) const;                            // 槽 ≤ done (已走完, 取得到) 里有缺口
    bool absorb(const data::api::sina::Quote &q, int gap); // 同日快照; gap = 断档起始根 (-1 = 无); 返回 = 有变化
    // 分钟 K 写回: [l, settled] 定稿, 其后待补区间内取时 (此刻所在根 live) 已走完的根暂写, 写到的缺口当场补上; 返回写到的末根
    int merge(int l, int settled, int live, base::Ymd date, const std::vector<data::api::sina::Bar> &got);
  };

  // 篮子当日的增量合成 (发布线程独占): 同一 (交接, 行情日) 内跨轮持有; 各只冻结段的累加在 fold 里
  struct Folding {
    std::unique_ptr<Fold> fold;
    std::vector<Fold::Update> legs; // [成员表行] 本轮合成的输入
    std::vector<uint8_t> dirty;     // [篮子] 成员输入变动
  };

  void snap(size_t k); // 快照线程: 第 k 批
  void rewatch();      // 快照线程: 订阅批 (末一批); 订阅码换了即提前醒, 取到催发
  void fill();         // 分钟 K 线程
  void publish();
  // 发布只扫这张紧凑表, 不遍历带整日分钟的 Track.
  struct Change {
    int touched = kSlots + 1; // 最早改写槽, kSlots = 只动日根, 更大 = 未动
    int last = -1;
    int limit = kSlots; // 待补区间给冻结线的上界
    void include(int lo, int hi) {
      if (lo <= hi)
        touched = std::min(touched, lo), last = std::max(last, hi);
    }
  };
  void fold(StockLive &y, const StockLive *was, int slots, int freeze, std::span<const Change> changes);
  // 以下须持 mu_
  bool stale() const;
  std::pair<int, int> tail(size_t k, int end) const;
  void state(RouteStatus &s) const;
  std::chrono::seconds tick() const; // 此刻的快照节拍: 盘中 timing::kStockTick / 盘外未收完 timing::kStockIdle / 收完 = 到下一段开
  // 有待补 (取分钟 K 的日: 在取 / 待取 / 有待补区间)
  bool pending() const { return date_ > fund_end_ && (inflight_ || !todo_.empty() || gaps_); }
  void schedule(); // 有待补的只入队, 排了即唤醒分钟 K 线程
  int settled() const;
  int live_slot() const;
  // 开盘集合竞价段的虚拟匹配价 (买一 = 卖一); 不在该段 / 有成交 / 未撮合 → 0
  float call_price(const data::api::sina::Quote *q) const {
    return q && q->date == date_ && q->volume == 0 && rule::aclock::phase_of(q->sec) == rule::aclock::kPhaseOpenCall && q->bid[0] > 0 && q->bid[0] == q->ask[0] ? q->bid[0] : 0.f;
  }
  // 改 tracks_[i] 的唯一入口 (⇄ 外盘的 touch): f(Track &) → 改到的根 [lo, hi] (lo > hi = 根没变); 缺口计数跟上, 这几格 + 状态一并落盘;
  //   日根 / 分钟根有变 → 记改写过的最早槽, 记脏
  template <class F>
  void touch(uint32_t i, F &&f) {
    Track &t = tracks_[i];
    const TrackRec before = t;
    const bool hole = t.bars.hole.any(), gap = t.gap();
    const auto [lo, hi] = f(t);
    if (lo > hi && before == t)
      return;
    holes_ = holes_ - hole + t.bars.hole.any();
    gaps_ = gaps_ - gap + t.gap();
    store(i, lo, hi);
    changes_[i].limit = limit(t);
    if (lo <= hi) {
      t.last = std::max(t.last, hi);
      mark(i, lo, hi);
    } else if (before.traded() != t.traded())
      mark(i, 0, std::max(0, t.last));
    else if (before.open != t.open || before.close != t.close || before.high != t.high || before.low != t.low || before.ref != t.ref || before.amount != t.amount || before.auction != t.auction)
      changes_[i].touched = std::min(changes_[i].touched, kSlots), dirty_ = true;
  }
  int limit(const Track &t) const { return t.gap() && (date_ > fund_end_ || t.bars.hole.any()) ? t.lo : kSlots; }
  void mark(uint32_t i, int lo, int hi) {
    changes_[i].include(lo, hi);
    dirty_ = true;
  }
  void take(size_t k, const std::vector<data::api::sina::Quote> &qs);                     // 第 k 批取到的快照并入 (换日 / 断档 / 合成分钟 K / 排补取)
  void take(uint32_t i, int lo, int live, const std::vector<data::api::sina::Bar> &bars); // 第 i 只自 lo 起取到的分钟 K 并入 (取时此刻所在根 live)
  void see(std::vector<data::api::sina::Quote> fresh);                                    // 订阅码的末快照换上: 当前 watch_ 各码取 fresh 与旧的里较新的; 有变 → dirty_
  void recount();                                                                         // 重数缺口并定冻结上界 (换日 / 基本面水位变)
  void load();                                                                            // 行情日的盘上缓存 → tracks_ / sec_, 同布局就地续用, 否则重写成本次布局; 映射 (换日后调; 启动 date_ = 0: 认盘上的行情日, 无可认的不动)
  void store(uint32_t i, int lo, int hi);                                                 // tracks_[i] 的格 [lo, hi] + 状态 → 映射, 一个原子单元 (lo > hi = 只状态)

  const std::shared_ptr<const Calendar> cal_;
  std::vector<std::string> syms_;                   // [全局 id] 新浪码 (全市场外空)
  std::unordered_map<std::string, uint32_t> index_; // 新浪码 → 全局 id
  std::vector<uint32_t> order_;                     // 入队序: 全市场打散 (构造后不变)
  std::vector<std::vector<std::string>> chunks_;    // [批] 新浪码 (构造后不变)
  std::vector<uint32_t> batch_;                     // [全局 id] 所在的批 (全市场内; 构造后不变)
  base::DirLock own_;                               // 盘上目录 (构造即独占)

  // 以下 mu_ (骨架的; dirty_ = 上次发布后当日有变: 快照 / 补根 / 换日 / bind)
  base::Ymd fund_end_;
  base::Ymd date_ = 0, prev_ = 0;                                   // 行情日 / 其前一交易日
  bool sure_ = false;                                               // 行情日经快照确认 (启动认的盘上缓存日未确认: 不排补取)
  uint64_t gen_ = 0;                                                // 换日 +1: 在取的分钟 K 作废
  std::vector<Track> tracks_;                                       // [全局 id]
  Quotes last_;                                                     // [全局 id] 各批只换变了的只
  bool quoted_ = false;                                             // 发布后盘口有变
  bool rebased_ = false;                                            // 盘口昨收有变, 即使无成交也要合篮子
  std::vector<Change> changes_;                                     // [全局 id]
  std::vector<std::string> watch_;                                  // 订阅码 (升序)
  std::vector<uint32_t> watch_ids_;                                 // 其中全市场内的 (全局 id): 补分钟 K 插队
  std::vector<uint32_t> prefer_;                                    // 插队码 (全局 id 升序, 全市场内的)
  bool rewatch_ = false;                                            // 订阅码换了, 订阅批未取
  std::shared_ptr<const std::vector<data::api::sina::Quote>> seen_; // 订阅码的末快照 (StockLive::watch)
  std::list<uint32_t> todo_;                                        // 各优先级插队只摘挂节点
  uint32_t sel_ = ~0u;
  size_t inflight_ = 0, fetched_ = 0;         // 在取 / 累计已取 (RouteStatus 的格: n = 已取 + 待取 + 在取, got = 已取)
  size_t holes_ = 0;                          // 有缺口的只 (RouteStatus 的格的缺)
  size_t gaps_ = 0;                           // 有待补区间的只 (含补精确)
  size_t failed_ = 0;                         // 分钟 K 末次没取到的只 (RouteStatus 的格的失败)
  int sec_ = 0;                               // 行情日最新快照时刻 (各批之极)
  std::vector<int> bsec_;                     // [批] 本批上次取到的快照时刻 (断档 / 尾的判据; 0 = 本行情日未取到, 换日按盘上缓存的末轮时刻起)
  std::vector<std::pair<int, int>> tails_;    // [批] 上次发布所带的尾
  base::Mapped map_;                          // 盘上缓存的映射 (空 = 尚无行情日)
  std::shared_ptr<const BasketHandoff> hand_; // 交接; 空 = 未 bind

  Folding folding_;                                          // 发布线程独占
  std::vector<TickFlow> flows_;                              // 发布线程独占: [全局 id] 资金流前缀
  base::exec::ForkJoin pool_{base::exec::fit(kFoldThreads)}; // 发布线程独占

  std::vector<std::thread> snaps_, fillers_; // snaps_ 末一个 = 订阅批
};

// 归档按全局 id 升序给有成交的行, 分钟缓冲只在回调期间有效。
void archived_day(base::Ymd d, size_t n, const std::function<void(uint32_t, const Candle &, const Bars &)> &put);
// 删 ≤ upto 的归档
void drop_archived(base::Ymd upto);

} // namespace market::quote
