// 实盘: 一键调仓试算 — 各因子 (缓冲本成员等权) 的目标并成账户目标, 未分配的持仓不动; 先卖, 再现金补到目标 (纯函数)
//
// 名单: output/config/live/lists/<名>.csv, 每行首列一个 6 位代码 (可有 code 表头), 行序即排名 (首行最高); 按修改时间新在前.
//   只供 Board 看与手动下单 (买了进未分配), 不进试算.
// 因子 Factor (Board 的 池 › 策略 › 因子 摊平, 按优先级): 占池 weight (策略份额 / 因子数) · 满仓只数 cap · 缓冲本此刻的成员 members (无打分 = 空) · 理论持股 theo · 在不在本次范围 on · 所在池 pool.
// 池 Pool (live/trade/Attrib.hpp 池的账): 池现金 cash · 持有 held; 池资金 = Σ 持有 × 现价 + 池现金 (与因子目标同一份行情现价); 买入只花各池自己的钱 (见「买」).
//   因子目标: 范围内且有成员的 = 各成员等权一份 (池资金 × weight / cap, 按参考价取整步长); 否则 = 理论 (不动). 范围另限代码 codes 时只改那些代码.
//   未分配 free = 实际 − Σ 理论 (对账后 ≥ 0, 见 live/trade/Attrib.hpp): 调仓不动.
//   锁仓 Cfg::lock: 整只不进试算 — 不算未分配、不进因子目标 (成员里剔掉, 其槽空着), 不卖 (按目标 / 手拖 / 按比例都不动).
//   账户目标 want = Σ 因子目标 + 未分配; 单票上限 Cfg::cap (占总资产): 超了按比例削范围内因子的目标 (整步长向下), 记 capped.
//   动哪些: 限代码 = 那些; 因子全在范围且不限代码 = 全部; 否则 = 范围内因子持有 / 要持有的. want 只列动的 (含目标 0 的).
// 配置 Cfg: 卖的方式 how + 卖一侧 sell (部分 × 范围) + 买的范围 buy, unit 最小调仓单元 (元, 不足即不做)、pct 本次用掉卖后现金的比例 (0–100)、
//   cap 单票上限、price 委托价、sells {代码: 卖出股数} (整步长、连同零股的整步长, 或全部可卖; 手拖与按比例用)、lock {锁仓的代码}.
// 卖一侧 Side = 部分 × 范围:
//   部分 Parts {own, fin}: 持仓的自有部分 / 融资部分 (融资部分 = min(负债数量, 持仓)); 自有卖了进现金, 融资卖了还负债.
//   范围 Scope: 全部 / 融资标的 / 非融资标的 (按合并后的两融条款); 卖 = 动哪些持仓, 买 = 补哪些.
// 卖的方式 How (kHows 一行一个):
//   按目标  试算自定, 不看 sells: 动的各只卖到账户目标 (目标 0 = 清, 超配达偏离带以上的减到目标, 按能成单的档向下取); 按市值减不分部分;
//           有融资负债的不卖 (卖了回款先还负债 = 被迫降杠杆), 记 frozen 待手动卖
//   手拖    逐只拖各持仓的卖出滑杆 (sells; 手动卖, 有负债的照卖); 不认部分与范围
//   按比例  卖出总 bar 按同一比例分给范围内各持仓的所选部分, 写进各只滑杆 (可再逐只调; 手动卖):
//             只融资 = 卖到盖住融资部分 (去杠杆); 只自有 = 有自有部分的持仓整只卖 (混合持仓回款先还其负债, 只卖自有部分做不到, 见「卖出还款」);
//             两部分 = 整只卖. 卖满 (全部可卖) 不管最小单元, 其余照守 (见 Hold::span / part / full)
// 买: 只用现金 (换手不融资: 融资有成本, 杠杆手动融资买入加). 动的各只补到账户目标: 可作担保品买入的 (否则不可买: 不在担保品表 / 担保状态非正常 / 北交所)、
//   在买的范围内的, 缺口 = (目标 − 卖后持仓) × 参考价; 不足最小单元即不补; 已持有的另须缺口超过偏离带.
//   偏离带 = kRebalBand (lib/rule/Fee.hpp) × 现总资产: 留仓偏离目标不过它不动 (补仓 / 减仓都守), 建仓 / 清仓不受它限 —— 与回测调仓缓冲本同一条.
//   池的钱 (与对账 / 回写同口径, live/trade/Attrib.hpp): 预算_池 = (池现金 + 归本池的卖出回款) × pct; 卖单回款先归范围内要减它的因子 (理论 − 目标) 所在的池, 余下从末位池按持有让, 再余下归池外 (不花);
//     一只的缺口按池分: 范围内各因子在它上的缺口 (目标 − 理论) 所在的池 (都没有缺口按目标分; 都不归池即不补).
//   补齐率: 各池 a_池 = min(1, 预算_池 / 本池缺口 (含费用)); 一只补 Σ 池 a_池 × 本池那份; 合计另不超卖后账户现金 × pct (超了同比缩);
//     补的额不足最小单元的那只不补. 总补齐率 = 补的 / 缺口.
// 卖出还款 (券商行为, 国金实测, 控制不了): 担保品卖出一只有融资负债的票, 回款先自动偿还本只的负债 (负债额 − min(回款, 负债额),
//   负债股数按额同比减), 余下才进现金. 故混合持仓 (有负债也有自有部分) 只卖自有部分做不到: 卖后剩下的反倒大半成了自有.
//   实测 5 只中 4 只吻合; 600218 卖 200 股只还了 70 元 (疑为部成), 未核实.
// 试算:
//   卖出: 股数 (超过可卖按全部可卖) × 参考价计额, 回款 = 额 − 滑点 − 费用; 卖单 fin = min(回款, 本只负债额) = 还款, R = Σ;
//     现金 C' = 现金 + 回款 − R, 负债按还款减 (见上), 可用保证金 X' = 按卖后持仓与负债重算 (见末段「可用保证金」) + 回款 − R.
//   委托价: 买 n 股按 n × 参考价的额定价 (与下单同算); 一单 a 元买 n × 委托价 ≤ a 的最大整步长股数.
//     最小单元 = max(起买股数, unit / 参考价) 取整步长的股数 × 其委托价, 即恰能买出这些股的最小额.
//   成本 = 各单按 5 档吃出的滑点 (相对参考价, 竞价中计 0) + 费用 (Config 费率 Fee::tax: 佣金 / 过户费双向、印花税卖).
//   账户 现 / 调仓后 两栏同形: 预期总资产 = 现总资产 − 成本 − R, 预期净资产 = 现净资产 − 成本, 预期负债 = 现负债 − R,
//     持仓市值 = 总资产 − 现金, 杠杆 = 持仓市值 / 净资产, 维持担保比例 = 总资产 / 负债. 现总资产 = 读时现金 + 现持仓市值.
//     融资持仓 = Σ 融资部分股数 × 现价 (调仓后 = 卖后按还款后的负债重算), 自有持仓 = 持仓市值 − 融资持仓.
//     调仓后的可用保证金只在没有买单时出 (只卖): 即卖后 X'.
//   抵消 save = 各因子各自下单的额 − 净额下单的额: 同票一买一卖不必成交.
//
// 可用保证金 (券商口径) X = 现金 + S − 负债利息, 持仓部分
//   S = Σ 折算率 × 非融资部分市值 + Σ g(融资部分市值 − 负债金额) − Σ 负债金额 × 融资保证金比例,
//   融资部分股数 = min(负债数量, 持仓), g(x) = 折算率 × x (浮盈) / x (浮亏).
//   公式与券商口径差几千元, 现值按读时校准: X = 读时客户端 X + S(现在) − S(读时); 读时现价 px0 由上层在快照读到后即取.
//   持仓里不在条款表的 (已调出担保品 / 标的) 折算率 0; 负债没动的那只其比例项前后抵消, 还款的票缺融资保证金比例时只留空卖后 X'.
#pragma once

#include "live/broker/Broker.hpp"
#include "live/trade/Quote.hpp"

#include "nlohmann/json.hpp"

#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace live::rebal {

using Prices = std::map<std::string, double>; // 代码 → 价
using Bal = std::map<std::string, int64_t>;   // 代码 → 股
// b 里代码 c 的股数 (没有 = 0)
inline int64_t at(const Bal &b, const std::string &c) {
  const auto i = b.find(c);
  return i == b.end() ? 0 : i->second;
}

// 部分 (见文件头): 自有 / 融资
struct Parts {
  bool own = true, fin = true;
  bool any() const { return own || fin; }
};
// 范围 (见文件头): 全部 / 融资标的 / 非融资标的
enum class Scope : uint8_t { All,
                             Fin,
                             NonFin };
inline constexpr const char *kScopeNames[3] = {"全部", "融资标的", "非融资标的"};
inline bool in_scope(Scope s, bool financeable) { return s == Scope::All || (s == Scope::Fin) == financeable; }
// 卖一侧 = 部分 × 范围
struct Side {
  Parts parts;
  Scope scope = Scope::All;
};

// 卖的方式 (见文件头): name 单选的名字 / hint 悬停 / parts · scope 认不认卖一侧的部分 · 范围
enum class How : uint8_t { Target,
                           Hand,
                           Bar };
struct HowSpec {
  const char *name, *hint;
  bool parts, scope;
};
inline constexpr HowSpec kHows[] = {
    {"按目标", "卖出由试算自定 (不看各只卖出滑杆): 动的各只卖到账户目标 (各因子目标 + 未分配), 目标外的清掉, 超配的减到目标\n有融资负债的不卖 (卖了回款先还负债 = 被迫降杠杆), 列为待手动卖", false, true},
    {"手拖", "逐只拖各持仓的卖出滑杆 (手动卖, 有负债的照卖); 不看部分与范围", false, false},
    {"按比例",
     "卖出总 bar 按同一比例分给范围内各持仓的所选部分, 写进各只卖出滑杆 (可再逐只调; 手动卖)\n"
     "• 只融资 = 卖到盖住融资部分 (回款先还本只负债; 去杠杆)\n"
     "• 只自有 = 有自有部分的持仓整只卖: 混合持仓 (有负债也有自有部分) 回款先还其负债, 只卖自有部分做不到; 其卖出标橙\n"
     "• 两部分 = 整只卖",
     true, true},
};
inline const HowSpec &spec(How h) { return kHows[static_cast<int>(h)]; }

struct Cfg {
  How how = How::Target;
  Side sell;
  Scope buy = Scope::All;
  double unit = 5000, pct = 100, cap = 0.08;
  PriceMode price = PriceMode::Sweep;
  std::map<std::string, int64_t> sells; // 只存 > 0
  std::set<std::string> lock;           // 锁仓的 (整只不动)
  rule::Fee fee;                        // 费率 (= Config::fee, 不落盘)
};

// 不可买的原因; 可买 → 空
std::string why(const Term *t);

// 试算的一单: 限价单 (委托价按试算时的盘口, 下单时按新取的盘口再定) + 参考价计的额 / 滑点 / 费用 / 5 档吃满
//   + 融资腿额 fin (卖 = 回款先还本只负债, 负债 −; 买恒 0: 换手只用现金)
struct Order : OrderReq {
  double amount = 0, slip = 0, fee = 0, fin = 0;
  bool full = false;
};

// 一腿: want = 想做的额, 不成单即 skip 为原因
struct Leg {
  double want = 0;
  std::optional<Order> order;
  std::string skip;
};

struct Hold {
  std::string code, name;
  bool financeable = false;
  std::optional<double> ratio, rate; // 融资保证金比例 / 担保折算率 (同 Target: 不在两融条款即无)
  double value = 0, sellable = 0;
  // 持仓 / 可卖 / 非融资持仓 (= 持仓 − 融资部分, 融资部分 = min(负债数量, 持仓)) [股]; 可卖不含今日买入的 (T+1)
  int64_t bal = 0, avail = 0, own = 0;
  double debt = 0; // 本只融资负债额 [元]; > 0 即卖出回款先还它 (见文件头「卖出还款」)
  // 卖出总 bar 的三段口径 [股] (按比例时; 否则皆 0): span = 计入 bar 全长的 (卖的范围内 = 持仓, 外 = 0) ⊇ part = 其中所选部分
  //   (只融资 = 融资部分, 只自有 = 有自有部分即持仓, 两部分 = 持仓) ⊇ full = 其中今日卖得满的 (盖住所选部分的可卖股数, 至多可卖).
  //   part − full = T+1 未解禁 (今日买入), span − part = 所选部分里没有仓位; 拖 bar 即各只卖 part 的同一比例, 至多 full
  int64_t span = 0, part = 0, full = 0;
  double price = 0;
  int64_t lot = 0, step = 0, sell = 0; // sell = 卖出股数 (sells 里的, 或按目标自定的)
  Leg leg;                             // 卖
  std::string stay;                    // 按目标该减而没减的原因 (偏离带内 / 有融资负债待手动卖); 空 = 无
};

// 能成单的卖出股数里离 x 最近的 (down = 不超过 x 的最大的): 0 不卖、起卖股数 (够起买股数且够 unit 元) 起按步长递增 (或连同零股)、
//   全部可卖 (够 unit 元才有; by_bar = 按比例卖: 不管 unit, 卖满即可零碎)
//   零股: 沪深主板 / 创业板步长 100, 不足 100 的零股只能一次卖完 ⇒ 部分卖出的股数 ≡ 0 或 ≡ 可卖 % 100 (连同全部零股); 科创板步长 1
int64_t snap(const Hold &h, double unit, double x, bool down = false, bool by_bar = false);

// 池与因子只借用本次试算的输入, 目标才持有自己的股数
struct Factor {
  const std::string &key; // 回写按键认因子
  double weight = 0; // 占池 (策略份额 / 因子数)
  int cap = 0;       // 满仓只数
  const std::vector<std::string> *members = nullptr;
  const Bal &theo;
  bool on = false;
  size_t pool = 0; // 所在池 (plan 的 pools 下标)
};
// 一个池 (见文件头)
struct Pool {
  double cash = 0;
  const Bal &held;
};

// 一次试算的截面: 资金序, 只借用同一份输入。codes 无 = 不限, 空集 = 不动。
struct Trial {
  const Terms &terms;
  const Cfg &cfg;
  std::vector<Pool> pools;
  std::vector<Factor> factors;
  std::optional<std::set<std::string>> codes;
};

// 要买的一只 (动的各只里目标高于卖后持仓的): 不可买 why / 不补 skip / 补的一腿
struct Target {
  std::string code, name, why, skip;
  bool financeable = false;
  std::optional<double> ratio, rate, held, need; // held = 卖后市值, need = 缺口额
  Leg leg;
};

struct Sheet {
  double assets = 0, net = 0, debt = 0, cash = 0, mv = 0; // mv = 持仓市值 = 总资产 − 现金
  double fin = 0;                                         // 其中融资持仓 (各只融资部分 min(负债数量, 持仓) × 价); 自有持仓 = mv − fin
  std::optional<double> X;                                // 调仓后只在没有买单时出 (= 卖后 X'); 有买单不出 (要按买后持仓与负债重算)
  double lev = 0;
  std::optional<double> maint;
};

struct Plan {
  Sheet now, exp;
  double use = 0, cost = 0, R = 0;  // 买入额 / 成本 / 卖出还款
  double C = 0;                     // 卖后现金
  std::optional<double> X;          // 卖后可用保证金 (还款的票缺融资保证金比例时无)
  double alpha = 1, save = 0;       // 总补齐率 / 抵消
  std::vector<double> budget, fill; // [池] 预算 (池现金 + 归本池的卖出回款) × pct / 补齐率 (含合计的缩)
  int picked = 0, gaps = 0;         // 下了买单的只数 / 补得了的缺口只数
  std::vector<Bal> tgt;             // [因子] 目标股数
  Bal free, want;                   // 未分配 / 账户目标 (只列动的)
  std::set<std::string> capped, frozen;
  std::vector<Hold> holds;
  std::vector<Target> targets;
  std::vector<Order> orders; // 卖单在前
  int sec = -1;              // 行情最新当日秒

  int64_t target(const std::string &code, int64_t balance) const {
    const auto i = want.find(code);
    return i == want.end() ? balance : i->second;
  }
};

bool covers(const Snapshot &s, const Quotes &quotes); // 持仓与负债各只的行情齐了
// 读时与此刻的行情 (执行时同一份); 行情还没覆盖到 → 无
std::optional<Plan> plan(const Snapshot &s, const Quotes &px0, const Quotes &quotes, const Trial &trial);
// 读时的账户 (与试算的「现」栏同一式, 价 = 快照里的券商现价; 可用保证金 = 客户端的): 试算没出时的「现」栏 / 归属的一帧 (live/trade/Attrib.hpp split)
Sheet now_of(const Snapshot &s);
// 卖出股数: 按目标 = 试算自定的, 否则 c.sells 里的; 至多可卖 (试算未随配置重算时, 滑杆照配置显示)
int64_t selling(const Hold &h, const Cfg &c);
// 卖出总 bar (按比例) 的读 ⇄ 写, 三段口径见 Hold::span / part / full:
//   gauge  各段额: all = Σ span (全长) / part = Σ max(part, full) / cap = Σ full (可拖上限) / got = Σ min(卖出, full) (显示)
//   spread 拖到 pct (0–100, 占全长) → 新的卖出设置: 各持仓卖其 part 的同一比例 r, 至多 full, 合计恰为 pct × 全长;
//          按能成单的档向下取 (snap, 照守最小单元; 卖满不管), 剩下不足一个最小单元且已过半的即卖满; 其余代码的设置照旧
struct Gauge {
  double all = 0, part = 0, cap = 0, got = 0;
};
Gauge gauge(const Plan &p, const Cfg &c);
std::map<std::string, int64_t> spread(const Plan &p, const Cfg &c, double pct);

nlohmann::json to_json(const Plan &p);
nlohmann::json to_json(const Cfg &c);

std::vector<std::string> lists();                            // 名单名, 新在前
std::vector<std::string> read_list(const std::string &name); // 名单 → 代码 (去重保序); 不在 / 读不回 (非 6 位代码: 报错, 不动) → Fail

} // namespace live::rebal
