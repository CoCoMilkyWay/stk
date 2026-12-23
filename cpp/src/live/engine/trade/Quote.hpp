// 实盘: 5 档盘口, 相对参考价算滑点; 委托价与整手规则 (下单与调仓试算同用)
//   Quote::book = 各方向吃的那侧 (Sides): 买 +1 吃卖盘 (价位往上), 卖 −1 吃买盘 (价位往下); 空档已滤掉
//   滑点按方向计, 正 = 成本. 持仓表各额 (kNotionals) 与试算各单同一式
#pragma once

#include "data/engine/api/Sina.hpp"
#include "live/engine/broker/Sides.hpp"

#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>

namespace live {

struct Level {
  double price = 0, volume = 0;
};

struct Quote {
  int sec = -1;     // 行情时刻: 当日秒
  double price = 0; // 现价 (micro price, 见 sina::Quote); 未开盘 / 停牌取昨收
  double last_close = 0;
  Sides<std::array<Level, data::api::sina::kLevels>> levels;
  Sides<size_t> count;
  std::span<const Level> book(int s) const { return {levels[s].data(), count[s]}; }
};
Quote quote_of(const data::api::sina::Quote &q);
using Quotes = std::unordered_map<std::string, Quote>; // 代码 → 行情

inline constexpr std::array<double, 3> kNotionals = {1e4, 5e4, 15e4}; // 吃 n 元

// 委托价: 扫档 (对手盘累计恰好吃满该额那档) / 对手价 / 对手价再朝成交方向偏 1% / 本方价
enum class PriceMode : uint8_t { Sweep,
                                 Opp,
                                 Opp1,
                                 Own };
inline constexpr const char *kPriceModeNames[4] = {"扫档", "对手价", "对手价 ±1%", "本方价"};

// 吃 n 元: 预期成交价、滑点 [bp] 与成本 [元]
struct Slip {
  double price, pct, cost;
  bool full; // 5 档吃满; 否则实际更差
};

bool auction(const Quote &q);              // 集合竞价: 盘口只给虚拟撮合价, 卖一 ≤ 买一 (锁定 / 交叉), 此时滑点无意义
std::optional<double> ref(const Quote &q); // 参考价 = 现价 (含昨收兜底); 都无 → 无
// 方向 s 做 notional 元按 mode 定委托价 (未舍入); 该侧空盘 → 无.
// 竞价中盘口只一档虚拟撮合价: 扫档 / 对手价 / 本方价都取它, 对手价 ±1% 照偏 (集合竞价按单一价成交, 偏出去不多花钱、更易成)
std::optional<double> order_price(const Quote &q, int s, PriceMode mode, double notional);
// 方向 s 按额 yuan 元、委托价 price 折股 (手数 = lib/rule/Sec.hpp 板块的 Lot): 向下取整步长; 卖出不足起卖量即抬到起卖量 (可卖不足由客户端的最大可卖封顶)
int64_t shares_of(std::string_view code, int s, double yuan, double price);
// 无参考价 / 竞价中 / 对手盘空 → 无
std::optional<Slip> slip(const Quote &q, int s, double notional);

} // namespace live
