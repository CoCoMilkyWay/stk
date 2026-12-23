#pragma once
// 元数据列: 基建标志 ts_valid / cs_valid (META), ts_valid 由 core::Ts 写, cs_valid 由 core::Cs 写 (Bar 档 L_1min / 分钟箱层 / L_1day, 各层对仗). 编码/解码 → features/engine/schema/MetaCol.hpp
//   ts_valid = 行内有成交 (bar1m volume > 0) ? metacol::pack(false, 1) : 0. 无盘口, 符号位 (depth) 恒不置.
//            L_1min 行稠密 (每分钟都写, 特征列 ALL 不受本列门控), 本列只是"有成交"信息位 + 标签 entry / exit 的推进条件.
//   cs_valid = 当日成员 ? 1 : 0 —— 日频常量 (盘前一次写满全部行, 逐行存, CS 行自足), 成员 = pool::Panel (见 features/engine/pool/Panel.hpp):
//              all = 当日活跃 (与 Fund live 口同一份): 在市 (已上市 ∧ 未退市 ∧ 当日非停牌) ∧ 申万一级行业已知 (全部盘前可知; 含北交所 / 次新);
//              子池 = 当日在池. 只看本资产 + 日频 PIT 输入 → TS 资产局部纯函数, 不破一致性红线.
//              截面 (CS 列) 只在它上面算.

// ---- 落盘列 (CMake 扫描汇总到 FieldsGenerated.inc, 格式见 features/engine/schema/Wiring.hpp) ----
#define FIELDS_L_1min_Meta(X, CAT1)                                                                                                                \
  X(ts_valid, CAT1, AUTO, "TS Valid", "时序有效", "0=该分钟无成交 (行仍写, 特征稠密); 1=有成交", R"(\mathbf{1}_{\mathrm{trade}})", META(ts_valid)) \
  X(cs_valid, CAT1, AUTO, "CS Valid", "截面有效", "当日成员=1 (all: 在市∧行业已知; 子池: 当日在池) 否则 0 (整日常量); 截面只看此列", R"(\mathbf{1}_{\mathrm{pool},D})", META(cs_valid))

// 分钟箱层与 L_1min 对仗: ts_valid = 本箱有成交 (箱内任一分钟有成交), cs_valid 同一日频常量
#define BAR_BIN_META(X, CAT1, n)                                                                                                                               \
  X(ts_valid, CAT1, AUTO, "TS Valid", "时序有效", "0=该 " #n " 分钟箱无成交 (行仍写, 特征稠密); 1=有成交", R"(\mathbf{1}_{\mathrm{trade},k})", META(ts_valid)) \
  X(cs_valid, CAT1, AUTO, "CS Valid", "截面有效", "当日成员=1 (all: 在市∧行业已知; 子池: 当日在池) 否则 0 (整日常量); 截面只看此列", R"(\mathbf{1}_{\mathrm{pool},D})", META(cs_valid))
#define FIELDS_L_5min_Meta(X, CAT1) BAR_BIN_META(X, CAT1, 5)
#define FIELDS_L_15min_Meta(X, CAT1) BAR_BIN_META(X, CAT1, 15)
#define FIELDS_L_30min_Meta(X, CAT1) BAR_BIN_META(X, CAT1, 30)
#define FIELDS_L_60min_Meta(X, CAT1) BAR_BIN_META(X, CAT1, 60)

// L_1day (整日箱) 与分钟箱层对仗: ts_valid = 当日有成交, cs_valid 同一日频常量
#define FIELDS_L_1day_Meta(X, CAT1)                                                                                                                \
  X(ts_valid, CAT1, AUTO, "TS Valid", "时序有效", "0=当日无成交 (行仍写, 特征稠密); 1=有成交", R"(\mathbf{1}_{\mathrm{trade},D})", META(ts_valid)) \
  X(cs_valid, CAT1, AUTO, "CS Valid", "截面有效", "当日成员=1 (all: 在市∧行业已知; 子池: 当日在池) 否则 0 (整日常量); 截面只看此列", R"(\mathbf{1}_{\mathrm{pool},D})", META(cs_valid))
