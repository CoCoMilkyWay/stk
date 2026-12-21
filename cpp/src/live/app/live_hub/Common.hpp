// LiveHub 的内部件 (LiveHub.cpp / live_hub/*.cpp 共用): 核心 Core (三份快照 + broker) / 快照的改法 / 落盘的两本账 / 试算的池与因子 + 各段入口
//   LiveHub.cpp = 构造 / 连接 / 每帧 update · factors · tick / 设置; Fund = 资金 (重建 / 对账 / 份额 / 归属 / 锁仓); Quote = 行情 (要的码 / 现价 / 换上); Txn = 事务 (下单 / 调仓 / 现金还款 / 拉取)
#pragma once

#include "live/app/LiveHub.hpp"

#include "alpha/engine/File.hpp"  // load_factor (年换手 / 中文名 / 说明)
#include "alpha/engine/Table.hpp" // factor_dir_of / table_of
#include "base/thread/Detach.hpp"
#include "data/asset/Info.hpp"
#include "disk/Json.hpp"
#include "features/store/Lib.hpp"
#include "live/app/QuoteFeed.hpp"
#include "live/pull/Flows.hpp"
#include "live/trade/Attrib.hpp"
#include "market/app/MarketHub.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <filesystem>
#include <functional>
#include <iterator>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <tuple>
#include <unordered_set>

namespace live::app {

struct LiveHub::Core {
  std::unique_ptr<live::Broker> broker; // connect 时建一次, 之后只读
  std::vector<std::string> steps;       // 下单各步: 「行情」+ broker 的各步, 同 broker 建一次; 只有末步报出委托
  live::trace::Track track;             // 事务线程此刻在哪

  // mu: 三份快照 (改 = 抄一份改了换上)
  std::mutex mu;
  std::shared_ptr<const Inputs> in;
  std::shared_ptr<const Task> task;
  std::shared_ptr<const std::vector<OrderJob>> jobs = std::make_shared<const std::vector<OrderJob>>();
};

namespace detail {

using base::strf;

using Core = LiveHub::Core;
using Lock = std::lock_guard<std::mutex>;

inline double mono() { return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count(); }

// 改核心的一份快照 m: 抄一份, f 改了换上
template <class T, class F>
inline void edit(Core &c, std::shared_ptr<const T> Core::*m, F &&f) {
  Lock lk(c.mu);
  auto x = std::make_shared<T>(*(c.*m));
  f(*x);
  c.*m = std::move(x);
}

// 改正下着的那单 (最近几单之首, 在跑): 同 edit → 改后的本单; 不在下单即不动 → 空
template <class F>
inline std::optional<OrderJob> ordering(Core &c, F &&f) {
  Lock lk(c.mu);
  if (c.jobs->empty() || c.jobs->front().st != JobSt::Run)
    return std::nullopt;
  auto v = std::make_shared<std::vector<OrderJob>>(*c.jobs);
  f(v->front());
  c.jobs = std::move(v);
  return c.jobs->front();
}

inline std::shared_ptr<const Inputs> inputs(Core &c) {
  Lock lk(c.mu);
  return c.in;
}

// 视图 (BoardView / PlanView) 换上重算的 next: 只是在等且已有上一份即留着上一份照显、只换 wait, 否则整份换
template <class V>
inline void settle(V &cur, V next) {
  if (next.wait.empty() || !cur.ready())
    cur = std::move(next);
  else
    cur.wait = std::move(next.wait);
}

// 显示名 (见 LiveHub::name_of): 本地库 l 有的个股 (交易所 + 代码对得上) 取本地简称, 否则 fallback
inline const std::string &local_name(const live::terms::Local &l, const std::string &code, const std::string &fallback) {
  const auto i = l.find(code);
  return i != l.end() && i->second.exch == rule::exch_of(code) && !i->second.name.empty() ? i->second.name : fallback;
}

// 名单的派生: 其中可买的 (随条款)
inline void derive_list(Inputs &x) { x.list.buy = x.terms.merged ? live::rebal::buyable(x.list.codes, *x.terms.merged) : std::vector<live::Sec>{}; }
// 两组的派生: 条款 = 券商的合本地库; 名单
inline void derive(Inputs &x) {
  x.terms.merged = x.terms.raw ? std::make_shared<const live::Terms>(live::terms::merged(x.terms.raw->terms, *x.terms.local)) : nullptr;
  derive_list(x);
}

// 落盘的两本账 (对仗): 池的 (持有 / 现金; 池占比派生不落) ⇄ 因子的 (理论持股 / 等成交的买入 / 上次调仓)
struct PoolBook {
  live::rebal::Bal held;
  double cash = 0;
};
struct FactorBook {
  live::rebal::Bal theo, due;
  std::string last;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(PoolBook, held, cash)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(FactorBook, theo, due, last)

// 资金里沿用的: 池的账 (池名) / 份额 (组合名) / 因子的账 (因子键) + due 记于哪天
struct Saved {
  std::map<std::string, PoolBook> pool;
  std::map<std::string, double> strat;
  std::map<std::string, FactorBook> fac;
  base::Ymd due_on = 0;
};

// attrib.json (程序记, disk/Json.hpp; 资金的全部状态一件, 同存同删): 策略 [{名, 占池份额 e}] (资金序: 池序 → 池内序; 按它重建出同一份资金) ·
//   池的账 {池名: …} · 因子的账 {因子键: …} (空的都不记) · 锁仓 · due 记于哪天
struct StratBook {
  std::string name;
  double e = 0.0;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(StratBook, name, e)
struct AttribFile {
  std::vector<StratBook> strats;
  std::map<std::string, PoolBook> pools;
  std::map<std::string, FactorBook> facs;
  std::set<std::string> lock;
  base::Ymd due_on = 0;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(AttribFile, strats, pools, facs, lock, due_on)

// 试算的池 (池的账: 现金 / 持有) 与因子 (见 live/trade/Rebal.hpp; 占池 = 策略份额 / 因子数) + 范围另限的代码, 随选中 (因子 = 调仓范围 in_scope Rebal):
//   一只 = 只这只; 一份未分配 / 锁仓 = 空 (调仓本就不动它们); 其余不限
struct Trial {
  std::vector<live::rebal::Pool> pools;
  std::vector<std::string> keys; // [因子] 键
  std::vector<live::rebal::Factor> facs;
  std::optional<std::set<std::string>> codes;
};

// ---- 资金 (live_hub/Fund.cpp) ----
std::vector<std::string> strat_names(const Fund &f);
Saved saved_of(const Fund &f);
Fund build(const std::vector<std::string> &order, const Saved &s);
void save_attrib(const Fund &f, const std::set<std::string> &lock);
std::vector<double> shares_of(const Fund &f, const live::Snapshot &s);
const alpha::engine::LiveScore *scored(const alpha::engine::LiveScore *s, const FactorAt &a);
Trial trial_of(const Inputs &in);
std::optional<live::rebal::Plan> plan_of(const Inputs &in, const live::Snapshot &s, const Trial &t);
// ---- 行情 (live_hub/Quote.cpp) ----
std::vector<live::Sec> watch_set(const live::Snapshot *snap, const Inputs &in);
std::optional<double> trade_px(const live::Snapshot &s, const Inputs &in, const std::string &code, int side);
void take(Core &c, const std::shared_ptr<const live::Snapshot> &snap, std::shared_ptr<const live::Quotes> q);
void fetch(Core &c, data::api::sina::Client &cl, const std::shared_ptr<const live::Snapshot> &snap, const std::vector<live::Sec> &secs);
// ---- 事务 (live_hub/Txn.cpp) ----
bool due(Core &c, Pull p, const live::Snapshot &s, base::Ymd d);
void pull_run(Core &c, Pull p);
bool start(const std::shared_ptr<Core> &c, const char *name, std::function<void(Core &)> fn);

} // namespace detail

} // namespace live::app
