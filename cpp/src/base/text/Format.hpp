#pragma once

#include <cstdarg>
#include <cstddef>
#include <string>

// 成文 (业务无关, 全仓唯一): printf 格式成串 strf / vstrf + 数值成文 (金额 / 计数 / 字节 / 千分位 / 时长; 非有限值一律 kNa)
//   + 定宽数值 fmt_width (任意 float 塞进恰好 n 个字符, UI 表格 / 日志对齐, 精度换宽度).
// 实现在 src/base/text/Format.cpp (依赖 NaN/Inf 判定 → precise-math TU; 调用方是不是 precise 都对).
namespace base {

// printf 格式 → 串 (长度不限)
std::string strf(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
std::string vstrf(const char *fmt, va_list ap);

// ---- 数值成文 (GUI 各页 / Agent 文本 / 状态行 / 日志同一份) ----
inline constexpr const char *kNa = "—"; // 不可算的数
// 有限值乘 k 后按 f 写 (f 只收一个浮点), 非有限 → kNa: 下列各写法与各处带单位的定式 (bp / % / 万) 的唯一底座
std::string fin(const char *f, double x, double k = 1.0);
// 金额 [元]: 按 万亿 / 亿 / 万 / 元 取档, 档内三位有效 (≥ 100 → 0 位小数, ≥ 10 → 1 位, 其余 2 位; 元档 0 位); sign = 正数带 "+"; |v| < 0.5 → "0"
std::string money(double yuan, bool sign = false);
// 计数: 千进 K / M / G (一位小数), 不足千写整数
std::string count(double n);
// 字节: 1024 进 B / KB / MB / GB (B 整数, KB / MB 一位小数, GB 两位)
std::string bytes(double b);
// 千位分隔的整数 (3,512)
std::string thou(double v);
// 时长 [s]: 10s 内一位小数, 其后整秒 / 分秒 / 时分 (3.2s / 45s / 2m03s / 1h02m)
std::string dur(double sec);

// 指数段就地压缩: "e+10" → "e10", "e-05" → "e-5"
void fmt_compress_exp(char *buf);

// 任意 float → 恰好 n 字符 (右对齐; n ≥ 3, cap > n), 任何正负/大小/小数都放得下, 精度换宽度.
// 逐级退让, 取首个放得下的:
//   1. 定点 (小数位从多到少; 默认须留 ≥ 1 位非零数字, 否则 "0.0" 会把小量抹成零 → 落到 SI;
//      fixed_zero_ok = true 时放得下就接受全零 —— 有界量如百分比 [0,100] 用这个, 0.04 → "0.0" 而非 "40m")
//        1.234 → "1.23"  -1.234 → "-1.2"  237 → " 237"  12.3 (n=3) → " 12"  0.05 (n=3) → "0.1"
//   2. SI 后缀 (千进位, 尾数 ∈ [1,1000) 进位自动升级, 1e-24..1e27)
//        5e10 → " 50G"  1e-5 → " 10u"  -5e10 → "-50G"  0.004 (n=3) → " 4m"  999.9 (n=3) → " 1k"
//   3. e 记法 (指数压缩):  3e38 → "3e38"
//   4. 仅指数 (尾数舍掉):  -3e38 (n=4) → "-e38"  1e-30 (n=4) → "e-30"
//   5. 放不下: 全 '#'  (n=3 时负大数 / 极端指数会落到这里)
//   nan → "nan", ±inf → "inf"/"-inf" (挤不下 "-in"), 0 → "0"
void fmt_width(char *out, size_t cap, float v, int n, bool fixed_zero_ok = false);

} // namespace base
