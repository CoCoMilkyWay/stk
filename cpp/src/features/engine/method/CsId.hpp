#pragma once

#include <cstdint>

namespace features::cs {

// ---- 全集 (X-macro: enum + 名字表 + 分派表 由此展开; 加方法 = 加一行 + 一个 struct) ----
#define CS_TFS(X)       \
  X(None, "无")         \
  X(Reciprocal, "倒数") \
  X(Log, "对数")

#define CS_METHODS(X)           \
  X(None, "无")                 \
  X(Rank, "Rank")               \
  X(NormRank, "NormRank")       \
  X(WinsorRank, "WinsorRank")   \
  X(NeutralRank, "NeutralRank") \
  X(Demean, "Demean")           \
  X(Z, "Z")                     \
  X(WinsorZ, "WinsorZ")

#define CS_ENUM_ONE(name, label) name,
enum class TfId : uint8_t { CS_TFS(CS_ENUM_ONE) Count };
enum class MethodId : uint8_t { CS_METHODS(CS_ENUM_ONE) Count };
#undef CS_ENUM_ONE

#define CS_NAME_ONE(name, label) label,
inline constexpr const char *kTfNames[] = {CS_TFS(CS_NAME_ONE)};
inline constexpr const char *kMethodNames[] = {CS_METHODS(CS_NAME_ONE)};
#undef CS_NAME_ONE

#define CS_TOKEN_ONE(name, label) #name,
inline constexpr const char *kTfTokens[] = {CS_TFS(CS_TOKEN_ONE)};
inline constexpr const char *kMethodTokens[] = {CS_METHODS(CS_TOKEN_ONE)};
#undef CS_TOKEN_ONE

} // namespace features::cs
