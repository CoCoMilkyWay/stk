#pragma once
// 元数据列: 基建标志 ts_valid / cs_valid (META), ts_valid 由 core::Ts 写, cs_valid 由 core::Cs 写, 两层都落. 无节点 (不进 DAG):
//   metacol        编码/解码唯一事实源 → features/engine/schema/MetaCol.hpp (稳定头, 消费端不依赖本节点文件)
//   MetaTracker  状态机 + 编码语义 → node/meta/Meta.hpp (两档共用; Lob 档每笔另喂 on_tick)
//   cs_valid = 当日成员 (pool::Panel, 见 features/engine/pool/Panel.hpp) = 同池 Bar 库第 D 日 L_1day 行的 cs_valid (all: 当日活跃; 子池: 当日在池)

#include "features/engine/node/meta/Meta.hpp"

// ---- 落盘列 (CMake 扫描汇总到 FieldsGenerated.inc, 格式见 features/engine/schema/Wiring.hpp) ----
#define FIELDS_L_sec_Meta(X, CAT1)                                                                                                                                    \
  X(ts_valid, CAT1, AUTO, "TS Valid", "时序有效", "0=无事件; ±micro price, 负=该秒盘口有更新", R"(\pm P_t^{micro} \cdot \mathbf{1}_{\mathrm{data}})", META(ts_valid)) \
  X(cs_valid, CAT1, AUTO, "CS Valid", "截面有效", "当日成员=1 (all: 当日活跃; 子池: 当日在池) 否则 0 (整日常量, 与事件无关); 截面只看此列", R"(\mathbf{1}_{\mathrm{pool},D})", META(cs_valid))

#define FIELDS_L_1min_Meta(X, CAT1)                                                                                                                                         \
  X(ts_valid, CAT1, AUTO, "TS Valid", "时序有效", "0=该分钟无成交 (行仍写, 特征稠密); ±1 有成交, 负=该分钟盘口有更新", R"(\pm\mathbf{1}_{\mathrm{trade}})", META(ts_valid)) \
  X(cs_valid, CAT1, AUTO, "CS Valid", "截面有效", "当日成员=1 (all: 当日活跃; 子池: 当日在池) 否则 0 (整日常量, 与事件无关); 截面只看此列", R"(\mathbf{1}_{\mathrm{pool},D})", META(cs_valid))
