// TabTable — 特征表 (Table 页)
//   1. Scope: 池 / 档 / 层下拉 (Common.hpp render_scope, 与 NodeTime 页同一份 Feature::Selection, Features 自持)
//   2. Filters: 多维过滤
//   3. Features: 选主特征与对比特征 (Distribution / Transform 的输入); 列表一行一列 (表头 / 提示 / 绘制 / 排序 / 落地 JSON
//      同一份), Cat2 / Stat / Range / Dist / PSD 列 = Preview 成品
#pragma once

#include "features/app/analysis/Preview.hpp"
#include "features/schema/Levels.hpp" // TierId
#include "lib/base/thread/Stage.hpp"

#include <vector>

namespace features {
struct Feature;
}
namespace features {
struct ColMeta;
}
namespace state {
struct SharedData;
}

namespace features::gui {

// ============================================================================
// Table Tab UI State
// ============================================================================

struct TabTableState {
  // 基序 = cat_l1 分组 + 组内拓扑聚类 (凝聚聚类较重, 只在档 / 层 / 过滤行集变化时重算); 重算即触发列宽贴合
  struct OrderKey {
    TierId tier = TierId::Bar;
    int level = -1;
    std::vector<int> rows;
    bool operator==(const OrderKey &) const = default;
  };
  base::Stage<OrderKey, std::vector<int>> order;

  // 列宽贴合: 预览列 (Cat2 / Stat / Range / Dist / PSD) 定宽, 其余列 FixedFit 只在列首次出现那几帧量内容, 之后宽度冻结;
  // 且 ScrollX 下视野外的列被跳过提交, 根本量不到 → 行集变了必须显式 TableSetColumnWidthAutoAll
  // (它顺带置 CannotSkipItemsQueue 强制这批列提交). 行侧平时走 clipper 只提交视野内行, 贴合请求若用 clipper 帧的
  // 窄测量会先缩后弹 (抽搐) → 贴合窗全程全行提交, 首帧只喂测量, 中段两帧才发请求, 尾帧落定 (见 TabTable.cpp 贴合窗).
  int fit_frames = 0; // >0 = 贴合窗剩余帧数 (每帧递减, 窗内全行提交)
};

// ============================================================================
// Render Function
// ============================================================================

void render_tab_table(state::SharedData &data, const app::Preview &pv, TabTableState &ui_state);

// (需持 preview 锁) 一列的有效 Cat2: 字段表人工 token 覆盖, 否则按预览值域探测 (无预览 = "?"); 指向静态串或字段表串 (稳定).
// Table 页显示 / 过滤 / 排序与 OrderFlow legend 标注 / 轴归类同一口径
const char *effective_cat2(const ColMeta &f, const app::Preview::Cell &cell);

// 当前层过滤后的行集 (metadata 下标, 升序; 与表格 "Showing n / m" 同一口径, 不含排序).
// 内部短锁读 preview cells (Cat2 过滤要有效值). Correlation 热图取同一行集
void filtered_feature_indices(const Feature &feature, const app::Preview &pv, std::vector<int> &out);

// 特征表落地 JSON (给人看, 一行一特征): run/features/<池>/<档>/cache/features.json (各层全部行, 元数据下标序,
// 不受过滤/排序影响; 键 = 列表的 JSON 键 (Stat / Range 无预览不落键, Dist / PSD 曲线不落)).
// 预览跑完 (→ Done) 时由 TaskFeatures 调
void save_feature_table_json(const state::SharedData &data, const app::Preview &pv);

} // namespace features::gui
