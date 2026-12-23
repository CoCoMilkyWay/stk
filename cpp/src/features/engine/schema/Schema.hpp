// 读端按档与层号查询字段；生成表仅由 Meta.cpp 和写端展开。
#pragma once

#include "data/engine/orders/Validity.hpp"
#include "features/engine/method/TsId.hpp"
#include "features/engine/schema/Identity.hpp"
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace features {

// ============================================================================
// 字段元数据枚举 (X-macro: 一处定义 → enum + to_str(en/cn) + 全值表)
// ============================================================================
// 值 = 落盘/GUI 稳定编号, 不要改已有值; 加新项追加即可.

struct EnumStr {
  const char *en;
  const char *cn;
};

#define ENUM_ENTRY(name, value, cn) name = value,
#define ENUM_CASE(name, value, cn) \
  case decltype(t)::name:          \
    return {#name, cn};
#define ENUM_VALUE(name, value, cn) E_t::name,
#define DEFINE_ENUM(E, LIST)                   \
  enum class E : uint8_t { LIST(ENUM_ENTRY) }; \
  inline constexpr EnumStr to_str(E t) {       \
    switch (t) { LIST(ENUM_CASE) }             \
    return {"?", "未知"};                      \
  }                                            \
  inline constexpr auto k##E##s = [] {         \
    using E_t = E;                             \
    return std::array{LIST(ENUM_VALUE)};       \
  }();

// 数据类型 (由字段表 SRC 列推出, 见下 SRC_KIND_*)
#define FEATURE_DATA_TYPES(X) \
  X(TS, 0, "时序")            \
  X(CS, 1, "截面")            \
  X(LB, 2, "标签")            \
  X(META, 3, "元数据")

DEFINE_ENUM(FeatureDataType, FEATURE_DATA_TYPES)

#undef DEFINE_ENUM
#undef ENUM_VALUE
#undef ENUM_CASE
#undef ENUM_ENTRY

// data::orders::ValidType 定义在 data/engine/orders/Validity.hpp, 只补 to_str
inline constexpr EnumStr to_str(data::orders::ValidType t) {
  switch (t) {
  case data::orders::kValidAll:
    return {"ALL", "全部"};
  case data::orders::kValidData:
    return {"DATA", "数据"};
  case data::orders::kValidDepth:
    return {"DEPTH", "深度"};
  }
  return {"?", "未知"};
}

// 存储类型: _Float16 (内存/磁盘减半, F16C/AVX-512 FP16/NEON 硬件转换, ±65504, ~3.3 位有效数字)
using FeatureFloat = _Float16;

// 每列 {code, valid, kind, ts_tf, settle} (由字段表 SRC 列推出); 列下标 = 存储列
struct FieldInfo {
  const char *code;
  data::orders::ValidType valid;
  FeatureDataType kind;
  ts::TfId ts_tf; // TS 行落盘前套用的元素变换 (改变落盘值 → 进指纹); 非 TS 行 None
  bool settle;    // 盘后列: 行值含收盘后才可知的信息 (L_1day 的 onSettle 节点 TS 列 + 同档同层继承它的 CS 列), emit 晚于同层盘中列;
                  // 只定读端 as-of (level_asof), 不改落盘值 → 不进指纹
};

// 层表项: 运行时按 (档, 层) 取 rows / n_fields / fingerprint; 档缺的层 fields == nullptr (见 has_level)
struct LevelInfo {
  const char *level_name;  // "L_sec" / "L_1min" / "L_5min" / .. / "L_1day": 文件名 features_<name>.bin
  size_t rows;             // T
  size_t n_fields;         // F
  const FieldInfo *fields; // [n_fields]
  uint64_t fingerprint;    // 字段表指纹
};

// 运行时层表访问 (定义在 features/engine/schema/Meta.cpp — 唯一依赖字段表的元数据 TU)
bool has_level(TierId tier, size_t level);
const LevelInfo &level_info(TierId tier, size_t level); // 档缺该层 → assert
size_t last_level(TierId tier);                         // 档内最后一层 (落盘层序末位 = 本日 commit 标记)
// 字段 code → 该档该层的列下标 (按名取列的唯一入口); 找不到 = 字段表与消费方脱节, assert. tf 给了即核落盘变换 (直读原值的读者按它解码)
size_t level_col(TierId tier, size_t level, std::string_view code, std::optional<ts::TfId> tf = std::nullopt);
// 直读的列集写法 (选池日行 / 价格库 / 成本模型 / K 线同一份): 名 + 落盘变换 (恒核; 读者按它解码原值) → 列下标
struct ColDef {
  const char *code;
  ts::TfId tf = ts::TfId::None;
};
std::vector<size_t> level_cols(TierId tier, size_t level, std::span<const ColDef> defs);
// Bar 档各层的 K 线列 (全仓一处): 有成交 · 开高低收 (不复权) · 额 (对数落盘); 列名 = 本层式 (L_1min 裸名 / 分钟箱 <f>_<n>min / 日 <f>_day)
enum KCol : size_t { kKTs,
                     kKOpen,
                     kKHigh,
                     kKLow,
                     kKClose,
                     kKAmount,
                     kKCols };
std::string kline_code(size_t level, std::string_view f); // 本层式化名: close → close_5min
std::vector<size_t> kline_cols(size_t level);             // Bar 档 level 层 [KCol] 的列下标

} // namespace features
