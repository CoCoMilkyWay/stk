// 实盘各层的底: 错误边界 + 当日秒 + 费率 (券商无关, 适配、上层与账户同用)
//   客户端状态与预期不符 (界面没弹出 / 应答不认识 / 回报失败) 是外部结局, 不是本程序的错: fail 先在当时的段下记一行 (live/engine/broker/Trace.hpp)
//   再抛 Fail, 在各轮 / 各事务 / 各单的边界 (guard) 收成原因文本; 应答畸形时库里抛的异常同样收下, 绝不越过边界崩掉进程.
//   本程序自身的不变式一律 assert
// 编码: 方向 买 +1 / 卖 −1 (live/engine/broker/Sides.hpp); 股数 int64_t; 时刻 int 当日秒 (0..86399, −1 = 无);
//   交易所 / 板块 / 新浪码 / 轴码 = lib/rule/Sec.hpp
#pragma once

#include "lib/base/text/Format.hpp"
#include "lib/rule/Fee.hpp"
#include "live/engine/broker/Sides.hpp"
#include "live/engine/broker/Trace.hpp"

#include <exception>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>

namespace live {

// ---- 错误边界 ----

struct Fail {
  std::string why;
};
[[noreturn]] void fail(std::string why);
using base::strf;
std::optional<double> parse_num(std::string_view s); // 整串是数 (可带尾随空白) → 值; 空 / 非法 → 无 (客户端各处的数字文字同一解析)
// ok 不成立即 fail: 原因原样, 或 printf 格式 + 参数 (只在不成立时才拼, 逐行逐格的校验照用; 参数只收标量与 C 串)
inline void need(bool ok, std::string_view why) {
  if (!ok)
    fail(std::string(why));
}
template <class... A>
  requires(sizeof...(A) > 0)
void need(bool ok, const char *fmt, const A &...a) {
  static_assert(((std::is_arithmetic_v<std::decay_t<A>> || std::is_enum_v<std::decay_t<A>> || std::is_pointer_v<std::decay_t<A>>) && ...),
                "need 的格式参数只收标量与 C 串");
  if (!ok)
    fail(strf(fmt, a...));
}
// 一个错误边界 (各轮 / 各事务 / 各单 / 后台线程): 跑 fn, 外部结局收成原因文本, 空 = 成了.
//   Fail 原样; 别的异常 (客户端 / 行情应答畸形时 JSON 取值、数值转换抛的) 一并收下、先记一行 fail, 不让它越过边界崩掉进程
template <class F>
std::string guard(F &&fn) {
  try {
    fn();
    return {};
  } catch (const Fail &f) {
    return f.why.empty() ? std::string("(无原因)") : f.why;
  } catch (const std::exception &e) {
    trace::ev("fail", {{"why", e.what()}});
    return e.what()[0] ? std::string(e.what()) : std::string("(无原因)");
  }
}

// ---- 当日秒 ----

int sec_now();                       // 本地当日秒 0..86399 (HH:MM:SS 见 base::hms)
int parse_sec(std::string_view str); // HH:MM:SS → 当日秒 (非法 → -1)
// 只收单不撮合的静默段 (lib/rule/AClock.hpp 开盘撮合 / 午休) 的原因, 不在其中 = 空: 盘口是静止的挂单 (不交叉, 不按竞价看),
// 按它定的扫档 / 对手价到开撮时多已不对, 开撮头几秒盘口又最薄 —— 不下单. 集合竞价 (盘口交叉) 照下, 见 live/engine/trade/Quote.hpp order_price
std::string quiet(int sec);

// ---- 金额 ----

inline constexpr double kCent = 0.005; // 金额相等的容差 [元] (客户端各处的金额只到分)
// 一笔的税佣 (lib/rule/Fee.hpp 同一份费率表; 调仓试算与账户日内回推同用)
inline double fee(double amount, int s, const rule::Fee &f) { return amount * f.tax(side_of(s)); }

} // namespace live
