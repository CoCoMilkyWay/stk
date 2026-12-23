// Text — 事件研究的读法 (Beta → Risk 页 ⇄ 实验报告 beta/engine/risk/Fit.hpp 同一份): 期限 / 风险解除 / 卖出方案 / 实际卖出时点的名字 + 超额 / 占比的写法 (不可算 = —)
#pragma once

#include "beta/engine/risk/Study.hpp"
#include "lib/base/text/Format.hpp"

#include <cstdint>
#include <string>

namespace beta::risk {

// 期限 h → T+1开 / T+N (h < 0 = 无 → —) ⇄ 风险解除的期限 (kH = 期限末仍未解除 → T+250后)
inline std::string term_name(int h) { return h < 0 ? std::string(base::kNa) : h == 0 ? std::string("T+1开")
                                                                                     : "T+" + std::to_string(kTerms[static_cast<size_t>(h)].n); }
inline std::string release_name(int h) { return h >= kH ? term_name(kH - 1) + "后" : term_name(h); }
// 卖出方案 p → T+d开 / T+d收 ⇄ 实际卖出时点 (exit_slot) → T+k开 / T+k收
inline std::string plan_name(int p) { return base::strf("T+%d%s", plan_day(p), plan_open(p) ? "开" : "收"); }
inline std::string exit_name(int8_t s) { return base::strf("T+%d%s", exit_day(s), exit_close(s) ? "收" : "开"); }
// 超额 (带号: 一位 ⇄ 整数) / 占比 (整数)
inline std::string pct(double x) { return base::fin("%+.1f%%", x, 100.0); }
inline std::string pct0(double x) { return base::fin("%+.0f%%", x, 100.0); }
inline std::string share(double x) { return base::fin("%.0f%%", x, 100.0); }

} // namespace beta::risk
