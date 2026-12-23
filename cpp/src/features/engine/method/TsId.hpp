#pragma once

#include <cstdint>

namespace features::ts {

// 字段表与界面只读编号和名字; Ts.hpp 按同一张表分派变换。
#define TS_TFS(X)   \
  X(None, "无")     \
  X(Log, "对数")    \
  X(Asinh, "asinh") \
  X(Tanh, "tanh")   \
  X(Sqrt, "开方")

#define TS_ENUM_ONE(name, label) name,
enum class TfId : uint8_t { TS_TFS(TS_ENUM_ONE) Count };
#undef TS_ENUM_ONE

#define TS_NAME_ONE(name, label) label,
inline constexpr const char *kTfNames[] = {TS_TFS(TS_NAME_ONE)};
#undef TS_NAME_ONE

#define TS_TOKEN_ONE(name, label) #name,
inline constexpr const char *kTfTokens[] = {TS_TFS(TS_TOKEN_ONE)};
#undef TS_TOKEN_ONE

} // namespace features::ts
