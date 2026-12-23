// 实盘: 券商无关的一层. 各客户端适配 (live/engine/client/<客户端>/) 实现 Driver 并登记进 live/engine/client/registry/Registry.hpp, 上层 (live/gui) 只认这里的类型与 Broker
//   类型按 读 (Snapshot 五样) / 拉 (两融条款 / 账本) / 写 (请求 → 回报) 分节, 末了接口
//   Driver (一个客户端一份): 同步, 调用线程跑完; 刷新线程与事务线程会同时调, 自身线程安全
//     接: connect 接上客户端 (换了进程即重接, 接上即可读) → 是谁
//     读: read 一问读齐 Snapshot 的五样 (fills / positions / pendings / debts / account; 适配可让几张表同时在途, 一趟往返)
//     事务: 两样拉 terms / ledger (慢) 与两样写 place (一张限价单, 各步见 steps) / repay (现金还款) 同形; 进度 (段 / 实时一行) 与记一条统一经 live::trace
//     画面: mirror 可选, 给 GUI 复现客户端窗口 (live/engine/broker/Mirror.hpp)
//   Broker (券商无关, 只此一份): 包一个 Driver + 刷新线程; 读由刷新线程发布, 事务由调用线程跑 (段 + 接上 + Driver), 两类同一个接入
//     读: 一轮读进一份局部的 Snapshot, 轮末整份发布 (不可变; 指针换了 = 换了一份), 上层不见半轮也不见两轮的混合;
//       成交与持仓读的那一刻之间又有成交即对不上, 重读至多几遍仍不对照样发布, 留给上层逐只标出 (synced).
//       一轮失败 = 不发布、保留上一份完整的, 原因记在 err / down. 有人在看 (touch) 才转
//       起因: req 要一轮 (不等) / sync 要一轮并等完 / 有人在看而还没刷过或距上轮满 every 秒 /
//       写 (下单 / 现金还款) 成功后隔几秒 (限价单可能稍后才成交). 失败不自动重试, 等下一个起因
//       batch (批量下单期间不扫客户端): 只认 req / sync, 不自起、不排写后的; 单件事务不抑制
//   错误边界 / 当日秒见 live/engine/broker/Base.hpp, 市场见 lib/rule/Sec.hpp
#pragma once

#include "lib/base/time/Date.hpp"
#include "lib/rule/Sec.hpp"
#include "live/engine/broker/Mirror.hpp"
#include "live/engine/broker/Sides.hpp"
#include "live/engine/broker/Trace.hpp"
#include "nlohmann/json.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace live {

struct Sec {
  std::string code, name;
  rule::Exch exch = rule::kExchSz;
};

// ---- 读: Snapshot 五样 ----

// 一只持仓 (券商口径); financed 精简视图没有
struct Position : Sec {
  int64_t balance = 0, available = 0;                    // 证券数量 / 可卖 [股]
  Sides<int64_t> traded;                                 // 今买 / 今卖 [股], 与成交合计同形
  std::optional<int64_t> financed;                       // 融资数量 [股]
  double cost = 0, price = 0, market_value = 0, pnl = 0; // 参考成本价 / 现价 / 市值 / 参考浮动盈亏 (券商口径, ≠ (现价 − 成本价) × 量)
  std::optional<double> position_pct;                    // 仓位 [%]
};

// 一笔委托 (成交 / 挂单共有)
struct Entrust : Sec {
  int sec = -1; // 时刻 (当日秒)
  int side = kBuy;
  double price = 0;
  int64_t qty = 0; // [股]
  std::string order_id;
};

struct Fill : Entrust {
  double amount = 0; // [元]
  std::string fill_id;
};

// 还挂着的委托
struct Pending : Entrust {
  std::string status; // 已报 · 部成 …
  int64_t filled = 0; // 已成 [股]
  int64_t left() const { return qty - filled; }
};

// 一只的成交 / 挂单: 逐笔保留原表行号, 汇总按买卖分侧
struct Activity : Sec {
  struct Flow {
    std::vector<size_t> rows;
    Sides<int64_t> qty;
  };
  Flow filled, open;
  Sides<double> amount; // 成交额 [元]
};

// 一只融资负债
struct Debt : Sec {
  int64_t qty = 0;   // 负债数量 [股]
  double amount = 0; // 负债金额 [元]
};

// 按键索引的表 (键多为代码): list 首见序, at = 键 → 下标
template <class T>
struct Keyed {
  std::vector<T> list;
  std::unordered_map<std::string, size_t> at;
  const T *find(const std::string &key) const {
    const auto i = at.find(key);
    return i == at.end() ? nullptr : &list[i->second];
  }
  bool add(const std::string &key, T r) { // 键已有 → false, 不动
    if (!at.emplace(key, list.size()).second)
      return false;
    list.push_back(std::move(r));
    return true;
  }
};

// 持仓 h 的今买 / 今卖与成交合计相符; 余额为 0 的不核
bool synced(const Position &h, const Activity *a);

// 信用账户 (读时)
struct Account {
  double assets = 0, debt = 0, net = 0; // 担保资产 / 负债总额 / 净资产
  double avail = 0, cash = 0, rate = 0; // 可用保证金 / 现金 / 融资年利率
};

// 客户端读到的一份: 五样同一轮读齐才整份发布 (见文件头); 负债、信用账户与持仓同轮, 可用保证金按读时校准即以这一份为准
struct Snapshot {
  std::vector<Fill> fills; // 时间序
  Keyed<Position> positions;
  std::vector<Pending> pendings;
  Keyed<Debt> debts; // 按代码
  Account account;
  int at = -1;              // 本轮读完于 (当日秒); Driver::read 不填, Broker 填
  Keyed<Activity> activity; // 成交首见序, 其后为只有挂单的

  Snapshot(std::vector<Fill> f, Keyed<Position> h, std::vector<Pending> o, Keyed<Debt> d, Account a);
  std::span<const Activity> traded() const { return {activity.list.data(), n_traded_}; }

  int64_t balance(const std::string &code) const {
    const Position *p = positions.find(code);
    return p ? p->balance : 0;
  }

private:
  size_t n_traded_ = 0;
};

// 已清仓仍负债: 融资负债里本只已无持仓 (余额 0) 的, 负债金额升序 (现金还款按此序还)
struct Orphans {
  std::vector<const Debt *> list;
  double amount = 0;
};
Orphans orphans(const Snapshot &s);

// ---- 拉: 两融条款 / 账本 ----

// 两融条款 (一只)
struct Term : Sec {
  std::optional<double> ratio; // 融资保证金比例; 不在标的表 = 无
  bool financeable = false;    // 融资标的且融资状态正常
  double rate = 0;             // 担保折算率; 不在担保品表 = 0
  bool pledgeable = false;     // 担保状态正常 (可作担保品买入)
};
using Terms = Keyed<Term>; // 按代码, 代码序

// 资金流水一行 (券商口径, 截至上一交易日): 日期升序、同日按发生序; balance = 记账后的资金余额,
//   发生金额 0 的行 (申购配号等) 不动资金、其 balance 不算数; 股数为本行带的证券变动 (买卖 / 划入 / 入账等, 无 = 0)
struct CashFlow {
  base::Ymd date = 0;
  std::string code, name; // 无证券的行 (利息 / 转账) 为空; 名称 = 证券现名 (改名后旧行随之变)
  double price = 0, qty = 0;
  std::string kind; // 业务名称
  double amount = 0, balance = 0;
};

// 一笔历史成交 (券商口径, 截至上一交易日): 成交日 + 同当日成交
struct Deal : Fill {
  base::Ymd date = 0;
};

// 资金流水账本的一段 (同段同拉, 截至上一交易日): 资金流水 (原序) + 历史成交 ((日, 时刻) 序); 资金流水没有时刻, 历史成交没有现金 / 负债 / 利息 / 转账, 缺一不可
struct Ledger {
  std::vector<CashFlow> flows;
  std::vector<Deal> deals;
};

// ---- 写: 下单 / 现金还款 (请求 → 回报) ----

enum class Credit : uint8_t { Plain,    // 普通 (担保品买卖)
                              Margin }; // 融资买入
inline const char *credit_name(Credit c) { return c == Credit::Margin ? "融资" : "普通"; }

// 一张限价单: price = 委托价 (未舍入, 客户端按其报价精度舍入); qty = 股数 (客户端按其最大可买 / 可卖封顶)
struct OrderReq : Sec {
  int side = kBuy;
  Credit credit = Credit::Plain;
  double price = 0;
  int64_t qty = 0;
};
nlohmann::json to_json(const OrderReq &o);

// 委托回报: 实际股数 / 价, 回报原文
struct Placed {
  int64_t qty = 0;
  double price = 0;
  std::string msg;
};

// 现金还款: codes 各只 (按给的序) 的融资合约逐笔指定合约还, 至多共 cap 元 (∞ = 各合约还到应还; 客户端另以其可用金额封顶)
struct RepayReq {
  std::vector<std::string> codes;
  double cap = 0;
};
nlohmann::json to_json(const RepayReq &r);

// 还款回报 (一笔): 证券 / 合约编号 / 该合约应还 (本金 + 费用 + 利息) / 实还 [元] / 回报原文
struct Repaid : Sec {
  std::string contract;
  double due = 0, amount = 0;
  std::string msg;
};

// ---- 接口 ----

// 客户端适配 (见文件头); 同步, 自身线程安全; 外部失败 → Fail
class Driver {
public:
  virtual ~Driver() = default;

  virtual std::string connect() = 0;

  virtual Snapshot read() = 0; // 成交 / 持仓 / 挂单 / 融资负债 / 信用账户

  virtual Terms terms() = 0;                                // 两融条款全表
  virtual Ledger ledger(base::Ymd from) = 0;                // from 日起 (含; 0 = 开户起) 至昨日的账本
  virtual Placed place(const OrderReq &o) = 0;              // 停在失败的那一步
  virtual std::vector<Repaid> repay(const RepayReq &r) = 0; // 停在失败的那一笔 (此前各笔已还, 各记一条)

  // place 的各步名 (即其段名, 序即其序); 只有末步报出委托 (place 停在此前 = 什么都没报, 原样重下不会重复)
  virtual std::vector<std::string> steps() const = 0;
  virtual std::unique_ptr<Mirror> mirror() { return nullptr; } // 不支持复现画面 = 空
};

// 刷新进度与末份成功快照一并取
struct Refresh {
  std::shared_ptr<const Snapshot> snap; // 还没成功刷过 = 空
  trace::Spot at;                       // 刷新线程此刻在哪 (段栈空 = 闲)
  std::string who;                      // 最近一次接入的客户端标识
  std::string err;                      // 上一轮失败原因
  std::string down;                     // 上一轮接不上原因 (空 = 在线)
  double every = 0;                     // 定时周期 [s], 0 = 不定时
};

// 券商无关的客户端 (见文件头); 刷新线程持核心的 shared_ptr, 析构只置停 (在途的一问做完即退)
class Broker {
public:
  struct Core;

  explicit Broker(std::unique_ptr<Driver> d);
  ~Broker();
  Broker(const Broker &) = delete;
  Broker &operator=(const Broker &) = delete;

  Refresh refresh() const;

  void touch();                           // GUI 每帧: 有人在看
  void req();                             // 要一轮 (不等)
  std::shared_ptr<const Snapshot> sync(); // 要一轮并等到快照; 失败 → Fail
  void every(double s);                   // 定时周期 [s], 0 = 不定时

  Terms terms();
  Ledger ledger(base::Ymd from);
  Placed place(const OrderReq &o);
  std::vector<Repaid> repay(const RepayReq &r);
  // 批量下单期间: 只跑要的轮 (req / sync), 不自起刷新、不排写后的; fn 跑完 (成败都) 即恢复
  void batch(const std::function<void()> &fn);

  std::vector<std::string> steps() const;
  std::unique_ptr<Mirror> mirror() const;

private:
  std::shared_ptr<Core> c_;
};

} // namespace live
