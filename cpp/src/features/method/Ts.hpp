#pragma once

// =============================================================================
// 时序归一化 (namespace ts): 与 method/Cs.hpp 对仗, 声明在字段表 SRC 列 TS(node, port, Tf)
// =============================================================================
//   元素预变换 Tf (TS 行末参; 无参, 元素级, 单调, 逐值纯函数 → 落盘时 RowWriter 直接套用), 各带逆 raw (落盘值 → 原值):
//     None     x → x                     ⇄ y → y
//     Log      x → sign(x)·log1p(|x|)    ⇄ y → sign(y)·expm1(|y|)   (与 cs::Log 同式; 重尾量 (量/额) 压尾)
//     Asinh    x → asinh(x)              ⇄ y → sinh(y)              (≈ 小值线性 / 大值对数, 不需要 log1p 的保号技巧)
//     Tanh     x → tanh(x)               ⇄ y → atanh(y)             (有界 (-1,1))
//     Sqrt     x → sign(x)·sqrt(|x|)     ⇄ y → sign(y)·y²           (幂变换 α = 0.5 固定; Tf 无参)
//     【fast-math 契约】落盘热路径 TU 走 -ffast-math, 这里不做 isnan/isfinite: NaN 靠硬件算术透传 (与 Fund/Valuation 同约);
//     cs::Log 的 "非 finite → NaN" 在 precise TU 里, 此处 ±inf 原样传
//
//   消费方式:
//     编译期: store::RowWriter (store/Store.hpp) 按 TS(node, port, Tf) 展开 ts::Tf::apply(值) 写槽位
//     运行期: raw(TfId, 落盘值) 按列的 Tf 还原原值 (引擎外要原价 / 原量的读端: K 线叶 alpha::engine::BCols) ⇄ apply(TfId, 原值) 正向 (Features → Transform 的 TS 一步)
//     元数据: FieldInfo.ts_tf (features/schema/Tier.hpp, 进指纹) / ColMeta.ts_tf (Feature.hpp, GUI 列)
// =============================================================================

#include <cassert>
#include <cmath>
#include <cstdint>

namespace features::ts {

// ---- 全集 (X-macro: enum + 名字表 + 运行期逆 由此展开; 加项 = 加一行 + 一个 struct) ----
#define TS_TFS(X)   \
  X(None, "无")     \
  X(Log, "对数")    \
  X(Asinh, "asinh") \
  X(Tanh, "tanh")   \
  X(Sqrt, "开方")

// ---- 元素预变换 apply ⇄ 逆 raw (逐值; 落盘热路径内联) ----
struct None {
  static constexpr float apply(float x) { return x; }
  static constexpr float raw(float y) { return y; }
};
struct Log {
  static inline float apply(float x) { return std::copysign(std::log1p(std::fabs(x)), x); }
  static inline float raw(float y) { return std::copysign(std::expm1(std::fabs(y)), y); }
};
struct Asinh {
  static inline float apply(float x) { return std::asinh(x); }
  static inline float raw(float y) { return std::sinh(y); }
};
struct Tanh {
  static inline float apply(float x) { return std::tanh(x); }
  static inline float raw(float y) { return std::atanh(y); }
};
struct Sqrt {
  static inline float apply(float x) { return std::copysign(std::sqrt(std::fabs(x)), x); }
  static inline float raw(float y) { return std::copysign(y * y, y); }
};

// ---- 枚举 + 名字表 (元数据 / GUI) ----
#define TS_ENUM_ONE(name, label) name,
enum class TfId : uint8_t { TS_TFS(TS_ENUM_ONE) Count };
#undef TS_ENUM_ONE

#define TS_NAME_ONE(name, label) label,
inline constexpr const char *kTfNames[] = {TS_TFS(TS_NAME_ONE)};
#undef TS_NAME_ONE

#define TS_TOKEN_ONE(name, label) #name,
inline constexpr const char *kTfTokens[] = {TS_TFS(TS_TOKEN_ONE)};
#undef TS_TOKEN_ONE

// ---- 运行期两向: 列的 Tf → 原值 x 的落盘值 apply ⇄ 落盘值 y 的原值 raw ----
#define TS_RUN_ONE(name, label, fn, v) \
  case TfId::name:                     \
    return name::fn(v);
inline float apply(TfId tf, float x) {
  switch (tf) {
#define TS_APPLY_ONE(name, label) TS_RUN_ONE(name, label, apply, x)
    TS_TFS(TS_APPLY_ONE)
#undef TS_APPLY_ONE
  case TfId::Count:
    break;
  }
  assert(false && "未知 ts::TfId");
  __builtin_unreachable();
}
inline float raw(TfId tf, float y) {
  switch (tf) {
#define TS_RAW_ONE(name, label) TS_RUN_ONE(name, label, raw, y)
    TS_TFS(TS_RAW_ONE)
#undef TS_RAW_ONE
  case TfId::Count:
    break;
  }
  assert(false && "未知 ts::TfId");
  __builtin_unreachable();
}
#undef TS_RUN_ONE

} // namespace features::ts
