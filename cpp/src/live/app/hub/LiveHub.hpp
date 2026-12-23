// Live 任务的中枢: 一个 Broker (客户端适配表 live/engine/client/registry/Registry.hpp 里选一个, 点「连接」才建) + 新浪行情 + 两融条款 + 下单 / 调仓 / 拉取事务, 券商无关;
//   页面只认中枢, 不碰 Broker (刷新 / 定时 / 画面都经中枢转)
//   快照: 后台改、GUI 每帧取, 一律不可变 shared_ptr (指针换了 = 换了一份): Broker 的 Snapshot, 中枢的 Inputs / Task / 最近几单;
//     持仓帧按 (Snapshot, 行情, 本地库) 重算, 试算按 (Snapshot, 行情, Inputs) 重算 (base::Stage); 只是在等 (行情没齐等) 即留着上一份照显
//   每帧三个入口: update (任务级, 无论哪页) 本地库变了即重合条款、取快照、对账、两样拉取该拉了即起事务; factors (任务级, 无论哪页、连没连券商) 推进实盘因子;
//     tick (Board 可见时, 前两者之后) 盯客户端、订阅行情、重算
//   输入 Inputs 两融条款 + 资金 (池 › 策略 › 因子 + 理论持股) 与其此刻的缓冲本 + 选中 (= 调仓范围) + 调仓配置, 改一样即整份换
//   资金 Fund: 策略 = 组合 (output/alpha/portfolios, Board 加 / 移), 因子 = 其条目 (进 / 出线 = 条目的缓冲本 m / n, Portfolio 页加入时定), 池 = 条目所在的池;
//     池的账 (持有黏性 + 现金默认黏性, 池资金纯派生; 口径见 live/engine/trade/Attrib.hpp) 按快照现价算池占比;
//     策略与份额 / 池的账 / 理论持股 / 上次调仓 / 锁仓同落 output/live/attrib.json (一件, 同存同删): 新快照齐了即对账 (卖出价 = 当日成交均价 › 快照现价 › 行情现价, 都没有即不对)
//     (不齐即不对、不调仓; 一次要清掉多只的全部归属即停下等页面确认, 其间不调仓; 锁仓里已不在持仓的随之清掉);
//     自动归属 / 解除归属由页面点 (按选中的范围; 只此一种算法, 没有逐只的手动处理), 池现金与池外现金页面上划拨,
//     执行调仓按成交回写 (各池跟上本池理论: 持有 / 现金随成交变; 买单没成的余量记为因子的 due, 迟到的成交由对账补给它们, 隔日作废);
//     试算里各池只花自己的钱 (live/engine/trade/Rebal.hpp); 组合文件随组合编辑重读; 池不再有策略即其账作废 (回池外);
//     池成分 / 策略 / 锁仓一变即重对当前快照 (池外未分配进池随之)
//   锁仓 (页面每行的小锁): 整只退出归属、调仓不动 (出各池的持有与理论持股, 池资金随之少了这份市值); 解锁即回池外未分配 (在某池成分里即随对账进池)
//   实盘因子: 有策略 (attrib.json 读回即有) 即起 LiveFactorService, 每帧把新浪当日交它 —— 日内特征库开程序即建、后台一直推进, 不等 Board / 券商;
//     所用各池的成分交新浪补分钟 K 插队 (重开后停机那段的缺口先补它们); 打分不进输入 (score(因子), 与摊平的策略对齐), 由之派生的各因子缓冲本成员与池的成分
//     按 (打分, 资金) 变了才重算 (base::Stage; alpha::portfolios::live_book 按条目), 结果变了才换; 年换手 / 中文名 / 说明与组合计划同时解析
//   行情: 要的码 (持仓、今日清仓、负债、各因子的成员与理论持股、名单里可买的) 订阅给 MarketHub, 订阅快照 (StockLive::watch) 与 Inputs 独立发布;
//     事务另取: 试算现取此刻的; 单笔下单现取该只; 批量下单起一路只取这批盘口的连续流 (见执行调仓). 三处同一个取法 (live/app/service/QuoteFeed.hpp). 盘口列同帧复用其 5 档.
//     快照读到后头一次取齐其各只的行情记作读时现价 (可用保证金按它校准, 见 live/engine/trade/Rebal.hpp). 事务里取行情一律有界 (取不到即该步失败, 不卡)
//   拉取 Pull: 两融条款 (live/engine/pull/Terms.hpp) 与资金流水账本 (live/engine/pull/Ledger.hpp) 同形 — 一件事务里 拉 → 存, 记下拉于; 人点即拉;
//     读到快照后各每天自动至多一次: 还没拉过、拉过满 PullSpec::age 天, 或另该拉 (只条款: 名单 / 持仓 / 负债里有缓存没有的代码); 失败了等明天或人点
//   事务与其中的一单同形 (Job: 起于 · 状态 · 实时一行 · 结局原文); 最近几单之首在跑 = 事务线程正下着它
//   下单: 一单即一件「下单」事务 (调仓的各单在「执行调仓」事务里), 留最近 kOrderCap 单; 步骤 = 「行情」(按新取的盘口定委托价, 按额的单另按它折股) + broker 的各步;
//     请求、取到的盘口、结局各记一条, 各步即本单的步骤
//   事务: 后台一次一件 (下单 / 执行调仓 / 两样拉取 / 现金还款). 事务线程挂 live::trace::Watch + Hooks: 段 / 实时一行 / 记一条照常落交互日志,
//     记的各条另落 output/run/live/task/<时刻>.jsonl (一事务一文件, 留最近 kTaskKeep 个) 并留尾巴给页面; 进度行即其段栈.
//     执行调仓 = 检查一遍 (静默段即停 (live::quiet) → 条款缓存还没有即先拉 → 刷新 → 持仓不齐即停 (免得按读漏的持仓买回) →
//     还有挂单即停 (免得重复下单、冻结的钱券没算进试算) → 试算) →
//     一口气下完试算的各单 (卖 → 现金买, 不等成交): 其间 broker 不自起刷新 (不扫客户端), 盘口只经一路连续流
//     (后台每 0.5s 取一遍这批, 每单取最新的定扫档价; 断流超 5s 即该单现取); 钱券不够的单由下单页的最大可买 / 可卖封顶 → 末了刷新一轮,
//     按刷新前后的持仓变动回写范围内各因子的理论持股 (live/engine/trade/Attrib.hpp).
//     一单没下成 (含任何意外) 只记下、接着下后面的; 停在报出委托之前的 (末步之前) 与买单封顶少买的余量批末按原序重下一轮,
//     仍有没下成的即事务失败、列出各单; 检查一遍里失败即停. 每单下前都核静默段 (单笔下单同)
//   现金还款 = 刷新 → 已清仓仍负债的各只 (持仓里已无、融资负债还在; 持仓着的负债归调仓管) 按欠款从少到多交 broker 指定合约逐笔还 (额度另以客户端的可用金额封顶; 全部还清 = 各合约还到应还, 不留利息尾巴) → 末了刷新一轮
//   错误边界 (live::guard): 各事务、各单、各帧的持仓帧 / 试算; 外部结局与应答畸形一律收成原因文本, 不越界崩进程
//   后台线程各持核心的 shared_ptr (在途的客户端操作做完即退)
#pragma once

#include "lib/base/text/Format.hpp"
#include "lib/base/thread/Stage.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/factor/stat/model/Mode.hpp" // kRankNone
#include "live/app/service/LiveFactorService.hpp"
#include "live/engine/broker/Broker.hpp"
#include "live/engine/broker/Trace.hpp"
#include "live/engine/client/registry/Registry.hpp"
#include "live/engine/pull/Terms.hpp"
#include "live/engine/trade/Attrib.hpp" // PoolOf (池的账)
#include "live/engine/trade/Board.hpp"
#include "live/engine/trade/Rebal.hpp"

#include <array>
#include <concepts>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace data::asset {
struct Info;
}
namespace features {
struct Feature;
}
namespace market::app {
struct MarketHub;
}

namespace live::app {

inline constexpr size_t kOrderCap = 5;   // 留最近几单
inline constexpr size_t kLogTail = 200;  // 事务日志留给页面的条数
inline constexpr size_t kTaskKeep = 500; // 事务日志留几个文件 (一事务一个)

// 万为单位, 定一位小数 (表里按位对齐); sign 带正负号
inline std::string wan(double v, bool sign = false) { return base::fin(sign ? "%+.1fW" : "%.1fW", v, 1e-4); }
inline constexpr const char *kMask = "****"; // 隐私下遮住的一段 (见 LiveHub::priv)

// 两样拉取 (同形, 见文件头), 一样一行: 事务名即按钮名 / 拉过满 age 天即后台重拉 / 拉什么 (按钮悬停) / 拉过之后另该拉的情形 (空 = 无) / 拉于 (旁注悬停)
enum class Pull : uint8_t { Terms,
                            Ledger };
inline constexpr Pull kPulls[2] = {Pull::Terms, Pull::Ledger};
struct PullSpec {
  const char *name;
  int age; // [日]
  const char *hint, *also, *at;
};
const PullSpec &spec(Pull p);

enum class JobSt : uint8_t { Run,
                             Ok,
                             Err };
inline const char *job_name(JobSt s) { return s == JobSt::Run ? "进行中" : s == JobSt::Ok ? "成功"
                                                                                          : "失败"; }

// 一件事 (事务 / 其中的一单): 起于 (当日秒) · 状态 · 实时一行 (覆盖上一行; 做完留着末一行) · 结局原文 (成 = 回报 / 空, 败 = 原因)
struct Job {
  int sec = -1;
  JobSt st = JobSt::Run;
  std::string live, msg;
};

struct OrderJob : Job {
  live::OrderReq o;  // 委托价 (按额的连同股数)「行情」一步才定
  std::string label; // 量: N股 / xW
  size_t at = 0;     // 走到 LiveHub::steps 的哪一步
  live::Placed got;  // 回报 (没成 = 空)
};

struct LogLine {
  double t = 0; // 距事务开头 [s]
  std::string kind, text;
};
struct Task : Job {
  std::string name;
  std::string file; // 本件事务的日志
  std::string step; // 批量下单时本单在批里的位置 (如「卖出 2/5」, 左栏标签的第二级); 细到哪一步看事务线程的段栈
  std::deque<LogLine> log;
};

// 资金: 池 › 策略 (= 组合) › 因子 (= 组合的条目) 的账与理论持股 (见文件头); 池资金 = 池的账 (派生), 份额: 策略占池 (人定, 池内恒和为 1), 因子在策略内等权 (不可配)
//   池序 = 其策略首次出现处, 策略序 = 加入序; 摊平 (左池 › 上策略 › 上因子) 即优先级
struct Fund {
  // 池内秩 r (r16; kRankNone = 无分) 落在因子的哪: 进线内 (未持有可新进) / 缓冲带 (持有可留) / 出线外 (持有即清)
  enum Band : uint8_t { kIn,
                        kKeep,
                        kOut };
  struct Factor {
    alpha::portfolios::PortfolioEntry e;
    std::string key; // 落盘键 = 组合名 + "|" + 条目键
    live::rebal::Bal theo;
    live::rebal::Bal due;                       // 等成交的买入 (今日调仓已下、回写时未成; 迟到的成交对账补给它, 见 live/engine/trade/Attrib.hpp)
    std::string last;                           // 上次调仓 (MM-DD HH:MM); 空 = 没调过
    double in() const { return e.book.in(); }   // 进线: 池内前 in
    double out() const { return e.book.out(); } // 出线: 池内前 out
    Band band_at(float percentile) const { return band(factor::stat::r16_quant(percentile)); }
    Band band(uint16_t r) const {
      return r == factor::stat::kRankNone ? kOut : r >= e.book.enter() ? kIn
                                               : r >= e.book.keep()    ? kKeep
                                                                       : kOut;
    }
  };
  struct Strat {
    std::string name;
    double e = 0;
    std::string why; // 组合不可实盘 (空组合 / 跨池); 空 = 可
    std::vector<Factor> facs;
  };
  struct Pool {
    std::string name;
    live::rebal::Bal held; // 持有 (黏性, ⊇ 本池各因子理论持股; live/engine/trade/Attrib.hpp)
    double cash = 0;       // 池现金 (默认黏性, 可与池外现金互划)
    double e = 0;          // 池资金占总资产 = (Σ 持有 × 快照现价 + 现金) / 总资产 (派生, 随快照重算, 不落盘)
    std::vector<Strat> strats;
    // 策略份额 = 池内的相对分配, 恒和为 1 (一个策略即 100%; 想留钱不动 = 把池现金划回池外):
    //   normalize 按比例归一 (全 0 即等分) ⇄ set(j, v) 策略 j 定为 v, 其余按原比例分剩下的 (其余全 0 即等分)
    void normalize();
    void set(size_t j, double v);
  };
  std::vector<Pool> pools;
  base::Ymd due_on = 0; // 各因子 due 记于哪天 (隔日作废)
  double idle() const { // 池外 (池外未分配 + 锁仓 + 池外现金) 占总资产
    double x = 1;
    for (const Pool &p : pools)
      x -= p.e;
    return x;
  }
};
// 资金树上的一条路径 (池 › 策略 › 因子; 不到的层 = 空)
struct Path {
  const Fund::Pool *pool = nullptr;
  const Fund::Strat *strat = nullptr;
  const Fund::Factor *factor = nullptr;
};
// 摊平的一个因子 = 一条到因子的路径 + 策略序 k (摊平序) / 条目序 leg (= 打分的腿)
struct FactorAt : Path {
  size_t k = 0, leg = 0;
  double share() const { return pool->e * strat->e / static_cast<double>(strat->facs.size()); } // 目标资金占总资产 (策略内等权)
};
std::vector<FactorAt> flat(const Fund &f);
// 逐个因子 (摊平序): fn(池, 策略, 因子); f 只读 ⇄ 可改同一份
template <class F, class Fn>
  requires std::same_as<std::remove_const_t<F>, Fund>
void each(F &f, Fn &&fn) {
  for (auto &p : f.pools)
    for (auto &s : p.strats)
      for (auto &a : s.facs)
        fn(p, s, a);
}
// 各池的账 (池序, 池内因子摊平序; live/engine/trade/Attrib.hpp PoolOf): 只读 ⇄ 可改
template <class F, class P>
  requires std::same_as<std::remove_const_t<F>, Fund>
std::vector<P> books_of(F &f) {
  std::vector<P> o;
  for (auto &p : f.pools) {
    P &b = o.emplace_back(P{&p.name, &p.held, &p.cash, {}, {}});
    for (auto &s : p.strats)
      for (auto &a : s.facs)
        b.theo.push_back(&a.theo), b.due.push_back(&a.due);
  }
  return o;
}
inline std::vector<live::attrib::PoolRef> books(const Fund &f) { return books_of<const Fund, live::attrib::PoolRef>(f); }
inline std::vector<live::attrib::PoolMut> books(Fund &f) { return books_of<Fund, live::attrib::PoolMut>(f); }

// Board 选中的对象 = 本次范围; id = 池名 / 组合名 / 因子键 / 代码 / 归宿池名 (空 = 池外) / 空 (锁仓)
//   范围两用只差两格: 调仓 Rebal (一只 = 全部因子、只动这只; 一份未分配 = 无) ⇄ 归属 Attrib (一只 = 无; 一份池内未分配 = 本池的);
//   其余同: 账户 = 全部; 池 / 策略 / 因子 = 其内的; 锁仓 = 无
struct Focus {
  enum class Kind : uint8_t { Account,
                              Pool,
                              Strat,
                              Factor,
                              Stock,
                              Free,
                              Lock };
  enum class Use : uint8_t { Rebal,
                             Attrib };
  Kind kind = Kind::Account;
  std::string id;
  bool operator==(const Focus &) const = default;
};
// 因子 (池 p · 策略 s 下的 a) 在选中 f 作 u 用的范围里
bool in_scope(const Focus &f, Focus::Use u, const Fund::Pool &p, const Fund::Strat &s, const Fund::Factor &a);
inline bool in_scope(const Focus &f, Focus::Use u, const FactorAt &a) { return in_scope(f, u, *a.pool, *a.strat, *a.factor); }
// 选中 f 在资金树上的路径: 池 / 策略 / 因子 = 到它; 一份池内未分配 = 到其池; 其余 (或已不在树上) = 全空
Path path_of(const Fund &fund, const Focus &f);

// 手动名单只供页面看与下单, 不进试算
struct WatchList {
  std::string name, err;
  std::vector<std::string> codes;
};

// GUI 与事务共享的试算输入; 行情由各自的调用方提供
struct Inputs {
  // 两融条款: 券商的 (缓存) 合本地库的个股 → 合并的条款
  struct Terms {
    std::shared_ptr<const live::terms::Cache> raw;   // 还没拉过 = 空
    std::shared_ptr<const live::terms::Local> local; // 本地库的个股
    std::shared_ptr<const live::Terms> merged;       // raw 空 = 空
    std::string err;                                 // 本地库合不了 (没有两融明细等): 非空即不试算、不调仓
  } terms;
  std::shared_ptr<const Fund> fund;
  // 因子键 → 此刻的缓冲本 (alpha::portfolios::live_book 按条目: 前一批 = 理论持股, 留仓优先、满仓 cap 只、封板不动; 打分没到 / 不可实时的不在)
  //   + 池名 → 成分 (池的 Bar 库轴; 打分没到的不在): 池外未分配对账时进先含它的池 (黏性)
  struct Book {
    std::vector<std::string> members;
    int cap = 0;
    bool operator==(const Book &) const = default;
  };
  struct Universe {
    std::map<std::string, Book> books;
    std::map<std::string, std::set<std::string>> pools;
  };
  std::shared_ptr<const Universe> universe = std::make_shared<const Universe>();
  const Book *book(const std::string &key) const { return find(universe->books, key); }
  const std::set<std::string> *pool(const std::string &name) const { return find(universe->pools, name); }
  template <class M>
  static const typename M::mapped_type *find(const M &m, const std::string &k) {
    const auto i = m.find(k);
    return i == m.end() ? nullptr : &i->second;
  }
  Focus focus;
  live::rebal::Cfg cfg; // lock (锁仓) 随理论持股落 attrib.json
};

// 持仓帧 / 试算两样视图同形: 出了 (ready) / 在等 (wait) / 出错 (err); 出错 = 没出, 在等 = 留着上一份照显 (还没有即没出)
struct BoardView {
  std::shared_ptr<const live::Snapshot> snap; // frame 由这份算出
  std::shared_ptr<const live::Quotes> quotes; // frame 各行的 quote 指进这份
  std::optional<live::board::Frame> frame;
  std::string wait, err;
  bool ready() const { return frame.has_value(); }
};
struct PlanView {
  std::shared_ptr<const Fund> fund; // 目标按这份资金的因子序排列
  std::optional<live::rebal::Plan> plan;
  std::string wait, err;
  bool ready() const { return plan.has_value(); }
};

// ui.json (界面态, lib/disk/Json.hpp; 成员清单在 LiveHub.cpp): 隐私 · 单票上限; 策略与份额随资金落 attrib.json
struct UiFile {
  bool priv = false;
  double cap = 0.0;
  bool operator==(const UiFile &) const = default;
};

class LiveHub {
public:
  struct Core;

  LiveHub();
  ~LiveHub();
  LiveHub(const LiveHub &) = delete;
  LiveHub &operator=(const LiveHub &) = delete;

  // ---- 以下皆 GUI 线程 ----
  bool connected() const { return client_ != nullptr; }
  void connect(size_t client); // 按 live::clients() 的下标建 broker
  const live::Client &client() const;
  // 隐私: 遮住代码、名称与账户金额 (连同其悬停提示), 比例、只数与下单照显; 落盘 output/config/live/ui.json
  bool priv() const { return priv_; }
  void set_priv(bool on);
  // 每帧 (任务级): 本地库变了即重合条款 (合并的条款另交账户中枢, Market 个股名前的 R); 取快照 (新的即对账), 不算有人在看; 两样拉取该拉了即起事务
  void update(const data::asset::Info &info, const rule::Fee &fee);
  // 每帧 (任务级, update 之后; asset::Info 已建, quote 本帧已 frame): 策略所用池的成分交新浪插队 + 新浪当日交实盘因子服务, 取末份打分 (新的一份即重读组合文件);
  //   各因子文件的中文名 / 说明 / 年换手按条目与数据代重读; data = 数据代 (Asset::generation)
  void factors(const features::Feature &feature, market::app::MarketHub &quote, uint64_t data);
  // 每帧 (Board 页可见时, factors 之后; quote 本帧已 frame): 有人在看 + 订阅行情, 输入变了即重算各因子缓冲本 / 持仓帧 / 试算
  void tick(market::app::MarketHub &quote);

  // update / tick 取的快照
  const std::shared_ptr<const live::Snapshot> &snapshot() const { return progress_.snap; }
  const live::Refresh &refresh() const { return progress_; }
  const live::Orphans &orphans() const { return orphans_; }
  int quote_sec() const { return quote_sec_; }
  const live::attrib::Split &split() const { return split_.val; }
  const Inputs &in() const { return *in_; }
  base::Ymd pulled(Pull p) const { return p == Pull::Ledger ? ledger_ : in_->terms.raw ? in_->terms.raw->pulled
                                                                                       : 0; }
  const std::shared_ptr<const Task> &task() const { return task_; } // 还没有事务 = 空
  const live::trace::Spot &task_at() const { return task_at_; }     // 事务线程此刻在哪 (段栈空 = 不在客户端操作里)
  const std::vector<OrderJob> &orders() const { return *jobs_; }    // 新在前
  const std::vector<std::string> &steps() const;                    // 下单各步: 「行情」+ broker 的各步
  const BoardView &board() const { return board_.val; }
  const PlanView &plan() const { return plan_.val; }
  uint64_t board_gen() const { return board_.gen; }
  uint64_t plan_gen() const { return plan_.gen; }
  uint64_t factor_gen() const { return factor_.gen; }
  // 显示名: 本地库有的个股 (交易所 + 代码对得上) 取本地简称 (券商表给的是长简称), 否则 fallback
  const std::string &name_of(const std::string &code, const std::string &fallback) const;
  bool busy() const { return task_ && task_->st == JobSt::Run; } // 有事务在跑
  const LiveFactorService *factor_service() const;               // 实盘因子服务 (未起 = 空; 进度面 = 自身: 建日内特征库 / 打分, building 分在建 ⇄ 例行的一拍)

  // 客户端 (须已连接): 要一轮刷新 (不等) / 定时周期 [s] (0 = 不定时) / 复现画面 (不支持 = 空)
  void req();
  void every(double s);
  std::unique_ptr<live::Mirror> mirror() const;

  std::vector<std::string> lists() const; // 名单文件名 (新在前)
  const std::shared_ptr<const WatchList> &list() const { return list_; }
  void set_list(const std::string &name);                          // 名单文件即重读; 空 = 不看
  void edit_cfg(const std::function<void(live::rebal::Cfg &)> &f); // 改调仓配置 (单票上限落 ui.json)
  void set_focus(Focus f);                                         // 选中 = 本次调仓范围

  // 资金 (见 Fund; 改了即落盘)
  const Fund &fund() const { return *in_->fund; }
  void set_share(const std::string &strat, double v); // 策略占池的份额 (同池其余策略按比例跟着变, 恒和为 1); 因子等权, 不可配
  void set_cash(const std::string &pool, double v);   // 池现金划到 v 元 (差额与池外现金互划)
  void add_strat(const std::string &name);            // 加组合 name 为策略
  void drop_strat(const std::string &name);           // 移除策略: 其因子的理论持股转回本池未分配 (池不再有策略即其账作废)
  void set_lock(const std::string &code, bool on);    // 锁 / 解锁持仓 code (见文件头)
  // 归属 (只此一种算法, 没有逐只的手动处理; 范围 = in_scope(f, Focus::Use::Attrib, ·)): 自动归属 = 范围内各因子按优先级认领本池的未分配 (live::attrib::claim);
  //   解除归属 = 范围内各因子的理论持股全部转回未分配. 须对上了账 (快照齐、无待确认的清掉) 且没事务在跑
  bool can_attribute() const;
  void attribute(const Focus &f);
  void release(const Focus &f);
  // 对账的两道闸 (见文件头): 末份快照不齐的原因 (空 = 齐) / 待确认的清掉 (全部归属要被清掉的各只; 空 = 无) → 清掉或不清
  const std::string &doubt() const { return doubt_; }
  const std::vector<std::string> &wipe() const { return wipe_; }
  void settle_wipe(bool apply);
  // 因子 a 所在策略的末份打分, 须其腿实时且对得上条目; 否则 (未到 / 不可实时 / 腿不计) = 空
  const alpha::portfolios::LiveScore *score(const FactorAt &a) const;
  std::optional<float> pct(const FactorAt &a, const std::string &code) const; // 因子在 code 上的池内分位 (1 = 最好); 无 = 空
  // 因子文件里的: 中文名 (没有 = 文件名主干) / 说明 / 条目缓冲本的年换手 (倍, 单边; 读不到 = 空)
  struct FactorInfo {
    std::string name, note;
    std::optional<double> turn;
  };
  FactorInfo info(const Fund::Factor &f) const;

  // 持仓行可买卖, 表末可作担保品买入的只许买; 按额下一单, 委托价随配置
  void submit(const live::board::Row &row, int side, double yuan, live::Credit credit);
  void pull(Pull p);      // 后台拉 p
  void run();             // 后台执行调仓 (快照须齐、无待确认的清掉)
  void repay(double cap); // 后台现金还款: 已清仓仍负债 (live::orphans, 欠款少的先还) 的融资合约, 共至多 cap 元 (∞ = 全部还清; 客户端另以可用金额封顶)

private:
  using Snap = std::shared_ptr<const live::Snapshot>;
  using Prices = std::shared_ptr<const live::Quotes>;
  using Input = std::shared_ptr<const Inputs>;

  void peek();  // 取核心与 broker 的快照
  void watch(); // 订阅与条款查缺共用的代码集

  std::shared_ptr<Core> c_;
  const live::Client *client_ = nullptr;
  bool priv_ = false;
  std::array<base::Ymd, 2> tried_{}; // 两样拉取 (kPulls 序) 上次自动拉的日子
  live::Refresh progress_;
  live::Orphans orphans_;
  Input in_;
  std::shared_ptr<const WatchList> list_ = std::make_shared<const WatchList>();
  base::Ymd ledger_ = 0;
  std::shared_ptr<const Task> task_;
  live::trace::Spot task_at_;
  std::shared_ptr<const std::vector<OrderJob>> jobs_;
  base::Stage<std::array<int64_t, 3>, int> info_st_;
  struct SplitKey {
    Snap snap;
    Input in;
    bool operator==(const SplitKey &o) const {
      return snap == o.snap && (in == o.in || (in->fund == o.in->fund && in->cfg.lock == o.in->cfg.lock));
    }
  };
  base::Stage<SplitKey, live::attrib::Split> split_;
  base::Stage<std::tuple<Snap, Prices, std::shared_ptr<const live::terms::Local>>, BoardView> board_;
  base::Stage<std::tuple<Snap, Prices, Input>, PlanView> plan_;
  struct Watch {
    std::vector<std::string> syms;
    bool missing = false;
  };
  using WatchKey = std::tuple<Snap, std::shared_ptr<const Fund>, std::shared_ptr<const Inputs::Universe>,
                              std::shared_ptr<const WatchList>, std::shared_ptr<const live::Terms>>;
  base::Stage<WatchKey, Watch> watch_;
  uint64_t sent_ = 0;
  std::shared_ptr<const std::vector<data::api::sina::Quote>> seen_;
  Prices quotes_ = std::make_shared<const live::Quotes>(), px0_; // 订阅最新一份 ⇄ 当前快照首次取齐的一份
  int quote_sec_ = -1;
  std::unique_ptr<LiveFactorService> factors_; // 实盘因子 (首次有策略且新浪当日到了即起)
  base::Sent<LiveFactorRequest> factor_sent_;
  uint64_t portfolio_gen_ = 0;
  uint64_t files_gen_ = 0;
  std::shared_ptr<const LivePlan> live_plan_;
  std::shared_ptr<const LiveFactorResult> factor_out_; // 末份打分 (空 = 未到)
  std::vector<std::string> strats_;                    // 策略 (读回 = 资金序, 新加的接末尾)
  base::Stage<std::pair<std::shared_ptr<const LiveFactorResult>, std::shared_ptr<const Fund>>, int> factor_;
  std::map<std::string, FactorInfo> info_;
  std::shared_ptr<const live::Snapshot> seen_snap_, wipe_snap_; // 看过的快照 / 待确认的清掉据的那份
  std::string doubt_;
  std::vector<std::string> wipe_;
  bool reconcile(const std::shared_ptr<const live::Snapshot> &s, bool force); // 按快照 s 对账 (force = 确认过, 清多少都对); 缺价没对 → false
  void edit_fund(const std::function<void(Fund &)> &f);                       // 改资金 (随即落盘)
  void rebuild();                                                             // 按策略序重读组合文件, 份额与理论持股按名 / 键沿用
  void save_ui() const;
  mutable std::optional<UiFile> ui_saved_; // ui.json 盘上那份 (disk::save_json)
};

} // namespace live::app
