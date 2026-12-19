// 实盘: 资金归属 — 持仓分到各因子的理论持股 (纯函数)
//   因子按优先级排 (Board 总览次序: 左池 › 上策略 › 上因子), theo 同序; 理论持股只存 > 0 的
//   归属只此一种算法, 没有逐只的手动处理: 未分配 = 实际 − Σ 理论 (不在池里 / 没有因子认领的, 调仓不动); 锁仓的整只退出归属 (上层).
//   归属的一帧 split (快照 × 理论持股 × 锁仓, 价 = 快照里的券商现价) = 账户 (rebal::now_of) + 各只现价 / 融资占比 + 未分配 free_of + 锁仓:
//     Board 总览 / 自动归属 / 锁仓扣份额同读它; 试算的未分配同一式 free_of. 改理论持股的三样:
//     对账  实际少于 Σ 理论 (手动卖 / 外部变动) 从末位起让, 让完为止. 读漏一行会把它的归属清掉 (清了回不来), 故两道闸:
//           快照须齐 (whole) 才对; 一次要清掉 kWipe 只以上的全部归属即先停下, 由人确认 (上层)
//     回写  执行调仓后本只实际变动 e 股, 分给范围内要买 / 要卖它的因子: 同票一买一卖先内部划转 (min(Σ 买, Σ 卖)),
//           净额按各自缺口比例分 (整步长向下, 余数依序补给没满的); 多出的买入落未分配, 多出的卖出先吃未分配 (对账再从末位让)
//     认领  自动归属 (页面按范围点, 逐池): 范围内各因子按序认领本池的未分配 — 候选 = 缓冲带内 (未跌出出线) 的, 秩降序; 本因子没持有的才认,
//           每只至多一个槽位 (每只额 / 现价, 整步长), 满仓即止; 融资部分照常认
#pragma once

#include "live/Rebal.hpp" // Bal / Prices

#include <cstddef>
#include <cstdint>
#include <map>
#include <set>
#include <span>
#include <string>
#include <vector>

namespace live::attrib {

using rebal::Bal;
using rebal::Prices;

inline constexpr double kWhole = 0.003; // 现金 + Σ 持仓市值 与担保资产之差至多占担保资产
inline constexpr size_t kWipe = 3;      // 一次清掉几只以上的全部归属即停下等人确认

// 快照齐不齐 (可否对账): 各持仓的今买 / 今卖与当日成交相符 (live::synced), 且 现金 + Σ 持仓市值 与担保资产差不过 kWhole. 齐 → 空, 否则 → 原因
std::string whole(const Snapshot &s);

// 未分配 = 实际 bal − Σ 理论 (> 0 的; 锁仓 lock 的除外)
Bal free_of(const Bal &bal, std::span<const Bal *const> theo, const std::set<std::string> &lock);

// 归属的一帧 (见文件头)
struct Split {
  rebal::Sheet account;              // 账户 (rebal::now_of)
  Prices prices;                     // 持仓各只的现价
  std::map<std::string, double> fin; // 持仓里融资部分 (min(负债数量, 持仓)) 的占比; 只存 > 0 的
  Bal free;                          // 未分配 (free_of)
  std::vector<std::string> locks;    // 锁仓的 (持仓里的, 持仓序)
  double fin_of(const std::string &c) const;
};
Split split(const Snapshot &s, std::span<const Bal *const> theo, const std::set<std::string> &lock);

// 对账: bal = 实际持仓; cleared 给了即交回全部归属被清掉的代码 (原 Σ 理论 > 0、对后 = 0). 改了 → true
bool reconcile(std::span<Bal *const> theo, const Bal &bal, std::vector<std::string> *cleared = nullptr);

// 回写: 范围内的各因子 (theo / tgt 同序) 在 code 上实际变动 e 股
void write_back(std::span<Bal *const> theo, std::span<const Bal *const> tgt, const std::string &code, int64_t e);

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
