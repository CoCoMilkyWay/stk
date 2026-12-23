// 实盘: 资金归属 — 持仓分到各池与其因子 (纯函数)
//   池的账 = 持有 held (黏性: 一只进了池即按市值全归它, 直到卖出; ⊇ 本池各因子的理论持股) + 现金 cash (默认黏性: 卖出回款全归本池, 买入从此扣; 可与池外现金互划)
//     池资金 = Σ 持有 × 现价 + 现金 (纯派生); 因子按优先级排 (Board 总览次序: 左池 › 上策略 › 上因子), theo 同序; 理论持股 / 持有只存 > 0 的
//   未分配 = 池里没被本池因子认领的 (持有 − Σ 本池理论) ⇄ 池外的 (实际 − Σ 池持有 − 锁仓); 调仓都不动. 锁仓的整只退出归属 (上层)
//   归属的一帧 split (快照 × 各池的账 × 锁仓, 价 = 快照里的券商现价) = 账户 (rebal::now_of) + 各只现价 / 融资占比 + 各处未分配 + 锁仓 + 池外现金:
//     Board 总览 / 自动归属同读它; 试算的未分配同一式 free_of. 改归属的四样:
//     对账  实际少于 Σ 池持有 (手动卖 / 外部变动) 从末位池起让, 让出的按卖出价 (扣税费) 全进该池现金; 池内理论多于持有从末位因子起让;
//           池外未分配先补给还在等成交的因子 (due: 今日调仓已下、回写时未成的买入; 按序补进其理论与池持有, 本池现金付成交额 + 税费),
//           余下在某池的成分里即进该池 (黏性, 不动现金). 读漏一行会把它的归属清掉 (清了回不来), 故两道闸:
//           快照须齐 (whole) 才对; 一次要清掉 kWipe 只以上的全部归属即先停下, 由人确认 (上层)
//     回写  执行调仓后本只实际变动 e 股, 分给范围内要买 / 要卖它的因子: 同票一买一卖先内部划转 (min(Σ 买, Σ 卖)),
//           净额按各自缺口比例分 (整步长向下, 余数依序补给没满的); 多出的买入落池外未分配, 多出的卖出由对账让;
//           各池随后跟上本池理论 follow: 持有 += 本池 Σ 理论的变动, 现金 −= 变动 × 成交价 (买付税费, 卖回款扣税费全进池);
//           买单没成的余量记为要它的因子的 due (上层; 下一次调仓整份换, 隔日作废), 迟到的成交由对账补给它们
//     认领  自动归属 (页面按范围点, 逐池): 范围内各因子按序认领本池的未分配 — 候选 = 缓冲带内 (未跌出出线) 的, 秩降序; 本因子没持有的才认,
//           每只至多一个槽位 (每只额 / 现价, 整步长), 满仓即止; 融资部分照常认
//     划拨  池现金 ⇄ 池外现金 (上层直改池现金)
#pragma once

#include "lib/rule/Fee.hpp"
#include "live/engine/trade/Rebal.hpp" // Bal / Prices

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <set>
#include <span>
#include <string>
#include <vector>

namespace live::attrib {

using rebal::at;
using rebal::Bal;
using rebal::Prices;

inline constexpr double kWhole = 0.003; // 现金 + Σ 持仓市值 与担保资产之差至多占担保资产
inline constexpr size_t kWipe = 3;      // 一次清掉几只以上的全部归属即停下等人确认
inline constexpr size_t kNoPool = SIZE_MAX;

// 一个池的账 (见文件头; 只读 ⇄ 可改同形): 名 · 持有 · 现金 · 本池各因子的理论持股 / 等成交的买入 (优先级序, 同序)
template <class B, class C>
struct PoolOf {
  const std::string *name;
  B *held;
  C *cash;
  std::vector<B *> theo, due;
};
using PoolRef = PoolOf<const Bal, const double>;
using PoolMut = PoolOf<Bal, double>;

// 快照齐不齐 (可否对账): 各持仓的今买 / 今卖与当日成交相符 (live::synced), 且 现金 + Σ 持仓市值 与担保资产差不过 kWhole. 齐 → 空, 否则 → 原因
std::string whole(const Snapshot &s);

// bal − Σ parts (> 0 的; lock 的除外): 池里的未分配 (持有 − Σ 本池理论) / 池外的未分配 (实际 − Σ 池持有) / 试算的未分配 (实际 − Σ 理论) 同一式
Bal free_of(const Bal &bal, std::span<const Bal *const> parts, const std::set<std::string> &lock);

// 归属的一帧 (见文件头)
struct Split {
  rebal::Sheet account;              // 账户 (rebal::now_of)
  Prices prices;                     // 持仓各只的现价
  std::map<std::string, double> fin; // 持仓里融资部分 (min(负债数量, 持仓)) 的占比; 只存 > 0 的
  std::map<std::string, Bal> free;   // 未分配: 池名 → 池里的; "" = 池外的
  std::vector<std::string> locks;    // 锁仓的 (持仓里的, 持仓序)
  double out_cash = 0;               // 池外现金 = 账户现金 − Σ 池现金 (池现金超出账户现金即负: 融资垫的)
  double fin_of(const std::string &c) const;
  const Bal &free_in(const std::string &pool) const; // 没有 = 空
};
Split split(const Snapshot &s, std::span<const PoolRef> pools, const std::set<std::string> &lock);

// 对账要动现金的两样 (对账前先备好它们的价): 让出 sold = Σ 池持有多于实际 bal 的各只 → 多的股数 ⇄ 补成 filled = 池外未分配里有因子在等成交的各只 → 可补的股数
Bal sold(std::span<const PoolRef> pools, const Bal &bal);
Bal filled(std::span<const PoolRef> pools, const Bal &bal, const std::set<std::string> &lock);
// 对账 (见文件头): sell / buy = sold / filled 各只的卖出 / 买入价; home(c) = 池外未分配 c 进哪个池 (kNoPool = 不进);
//   cleared 给了即交回全部归属被清掉的代码 (原 Σ 池持有 > 0、对后实际 = 0). 改了 → true
bool reconcile(std::span<const PoolMut> pools, const Bal &bal, const std::set<std::string> &lock, const Prices &sell, const Prices &buy, const rule::Fee &fee,
               const std::function<size_t(const std::string &)> &home, std::vector<std::string> *cleared = nullptr);

// 回写: 账按试算的因子序对齐, 范围外或已移除的为空; 本只实际变动 e 股
void write_back(std::span<Bal *const> theo, std::span<const rebal::Allocation> xs, const std::string &code, int64_t e);
// 回写后池 p 跟上本池理论 (见文件头): was = 回写前本池 Σ 理论; px = 变动各只的成交价; traded[c] = 账户在 c 上实际成交的方向 (+1 买 / −1 卖 / 0 = 只内部划转, 不付税费)
void follow(const PoolMut &p, const Bal &was, const Prices &px, const std::map<std::string, int> &traded, const rule::Fee &fee);
// 池 p 的 Σ 理论
Bal theo_of(const PoolRef &p);

// 认领: 一个因子的候选 (同序于 theo)
struct Want {
  std::vector<std::string> cands; // 缓冲带内的, 秩降序
  int cap = 0;                    // 满仓只数
  double per = 0;                 // 每只额 [元]
};
struct Claim {
  size_t factor = 0;
  std::string code;
  int64_t qty = 0;
};
// 各因子按序认领未分配 free; prices = 各只现价 (没有的不认)
std::vector<Claim> claim(std::span<const Want> wants, std::span<const Bal *const> theo, Bal free, const Prices &prices);

} // namespace live::attrib
