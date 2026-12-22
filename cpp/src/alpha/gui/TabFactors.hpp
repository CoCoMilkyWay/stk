// Alpha→Factors: 因子基 output/alpha/factors/<层>/ (全局) × 本池权重 output/alpha/weights/<池>/<层>/ 的整体面板. 顶部 = 作用域 / 后端 / 持有期 +
// Cancel / Rescan + 状态 + 三组对仗的批量 (Run / Search / Delete 各 selected ⇄ all; 一个服务, 一个请求 = 文件作业表); 表头行 = 计数 + 因子编辑器开关 (浮动窗口:
// 源串手写 + 插入算子 / 特征, 即时解析成着色树卡片; 关了即清空) + 过滤 (字段 ≥ / ≤ 值, 一条一个气泡); 下面 = 表 (一行一权重, 多权重因子折成父行 + 可展开的子行: BROKEN 红 + 原因,
// 名字悬停 = 表达式卡片 / 结构规模 / 选定持有期的 Stat 列 / 耗时; 点行选中 (Ctrl 多选 / Shift 片选) → Run / Search 批量的对象, 锚点给 Inspect 页;
// 双击行 = 编辑该因子基, 右键 = 编辑 / 复制为新因子 / 删除).
// 表的模型 (快照 / 默认 / 选中修剪 / 显示序) 由 sync_factors 每帧写进 FactorView, 两页读同一份
#pragma once

#include "alpha/app/FactorsService.hpp"
#include "alpha/app/SampleService.hpp"
#include "alpha/gui/FactorView.hpp"
#include "lib/factor/search/Config.hpp"
#include "lib/kit/table/Sheet.hpp" // SheetSort

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace alpha::app {
struct PortfolioState; // alpha/app/PortfolioState.hpp
}

namespace alpha::gui {

// 表的列, 显示序 = 枚举序 (列表 kCols 一行一列): 固定列与 Stat 列 (指标表里的一项) 穿插
enum Col : int { kColType,
                 kColNameEn,
                 kColNameCn,
                 kColHoldSrc,
                 kColFrame,
                 kColPeriod,
                 kColStatus,
                 kColTime,
                 kColCover,
                 kColHoldCmp,
                 kColMono, // ---- Stat 列 ----
                 kColLsAnn,
                 kColLsSr,
                 kColRic,
                 kColRicIr,
                 kColRicPos,
                 kColRac,
                 kColTurn, // ---- Stat 列 ----
                 kColTod,
                 kColLayers,
                 kColBuffer,
                 kColIcPdf,
                 kColAlphaPdf,
                 kColOps,
                 kColFeats,
                 kColSlots,
                 kColN };

// 本帧要开的弹窗 (表格 / 编辑器里置, EndTable 后开): Save 确认 / 删除确认 / 不能加 / 换收益口径确认
enum class Popup : uint8_t { None,
                             Save,
                             Delete,
                             Refuse,
                             Ret };

// 表的过滤条件一条 (一个气泡; 多条 = 且): 字段 ≥ / ≤ 值, 值取当前 Hold, 无值的行不过.
// 落盘 output/config/alpha/ui.json "filters" = [{"field", "op": ">=" | "<=", "v"}…] (任务载入 / 改了即写)
struct FactorFilter {
  std::string field; // 字段名 (filter_field_ok)
  bool ge = true;    // ≥ (否则 ≤)
  double v = 0.0;
  bool operator==(const FactorFilter &) const = default;
};
bool filter_field_ok(std::string_view field);

struct TabFactorsState {
  // ---- 编辑器 (浮动窗口, 关了即清空): 源串手写 (空白随意, 可多行缩进), 每帧解析 → 着色树卡片 / 错误; 插入 ▾ = 选算子 / 特征插到光标 (有选区 = 新算子包住选区) ----
  bool editor_open = false;
  char expr_buf[8192] = "";  // 表达式源串 (模板: 参数一律写裸键 = 自由参数)
  char name_buf[64] = "";    // name_en = 文件名主干, 必填
  char name_cn_buf[64] = ""; // name_cn, 必填, 汉字 / [A-Za-z0-9#] ≤10 字 (≤30 字节)
  char note_buf[256] = "";
  char pick_buf[64] = "";   // 插入 ▾ 里的过滤框 (打开时清空)
  int sel_a = 0, sel_b = 0; // 源串选区 [a, b) (无选区 a = b = 光标; 文本框活动时每帧记)
  int set_cursor = -1;      // 插入后: 文本框重新聚焦, 光标落到这 (−1 = 无)
  std::string add_msg;      // 上次 Add / Save / 删除 的结果
  // 两种模式: edit_file 空 = 添加模式 (Add 新文件, 查重); 非空 = 编辑模式 (双击行 / 右键 编辑 载入的文件; Save 覆盖 / 删除该文件).
  // 载入 = 模板 (多行缩进) + name_en + name_cn + note; 右键 复制为新因子 = 同样载入但留在添加模式; 新因子 = 清空回添加模式
  std::string edit_file;
  std::vector<std::string> del_files; // 删除确认的对象 (Delete selected / all, 右键 删除, 编辑器 删除)
  Popup popup = Popup::None;
  std::string popup_msg;                                  // Refuse 的正文 / Save 确认的改动清单
  std::string ret_file;                                   // Ret 的对象文件 (确认后清空该文件结果, 按新口径重搜)
  factor::stat::Ret ret_from = factor::stat::Ret::Excess; // 该文件现口径
  int search_pts = factor::search::kInit;                 // Search 力度 (单槽采样点数, 拖动条; Search selected / all 共用)
  // ---- 表 ----
  std::vector<std::string> expanded;            // 展开的多权重因子文件
  kit::SheetSort sort{kColMono, true};          // 表头排序 (列 = Col); 默认 mono 降序 (分层是因子最要紧的)
  std::vector<FactorFilter> filters;            // 过滤条件 (气泡序)
  bool filters_dirty = false;                   // 本帧增删了过滤条件 (任务落盘后清)
  FactorFilter filter_draft{"mono", true, 0.9}; // 过滤行编辑中的一条
  bool scroll_anchor = false;                   // 表滚到锚点行 (组合条目点选的权重; 画到即清)
};

// 每帧两页之前调: 服务 epoch 变才拷行快照 → 叠采样 (快照 / 采样时刻 / 采样缓存代变才重叠) → 换作用域即作废选中, Hold 回 T+1 → 本作用域的表扫完后定一次默认锚点 (当前 Hold 下
// rIC 最高的有效权重, 都无该 Hold 的 stat → 表序第一个) → 修剪重扫后没了的选中 (忙时 rows 可能还是旧的, 不判) → 显示序 (过滤后; 按文件分组, 代表行 = 在自身 *h 下 score 最高的有效权重, 与 Hold 无关; 组按代表行排, 展开组的子行紧随按同一键排)
// 叠采样 (采样手动): 择时口径且 Run 过的权重行, 各持有期换成采样缓存里该时刻的统计 (还没算出 / 算不出 / 该行不开仓的持有期 = 空, 调仓时刻照钉); tod~ 恒取 Run 的 (全部开仓行)
void sync_factors(app::FactorsService &service, const app::SampleService &sampler, FactorView &v, const TabFactorsState &ui, const FactorsUIContext &ctx);
// 采样手动时该交给 SampleService 的 (调用方内容变才发): 表的显示序里择时口径且 Run 过的权重, 按因子分组; 自动 / 非日内层 → nullopt
std::optional<app::SampleSpec> sample_spec(const FactorView &v, const FactorsUIContext &ctx);

// 返回本帧要发的作业表 (jobs 空 = 只重扫: Rescan / Add / Save / 删除后); Cancel 就地 service.request_cancel().
// 开 / 清仓一行之后 = 采样: 日内最优 ⇄ 手动 (日内层才有; 手动 = 一排等高柱一行一柱, 光标吸附到行, 点 / 拖定 v.sample; 后跟采样进度)
// 作业 (因子级, 与当前 Hold 无关; 各按表的显示序; selected = 选中行所在文件, all = 过了过滤的全部文件 (暗灰段不算), 一对只差对象):
//   · Run selected    选中的可评文件 × 不搜                               · Run all    过滤后的可评文件 × 不搜
//   · Search selected 选中的可搜文件 × 本层全部持有期 × 拖动条的力度       · Search all 过滤后的可搜文件 × 同左
//   · 换收益口径 该文件 × 本层全部持有期 × 拖动条的力度  (Delete selected / all 不发作业: 删完重扫)
// backend = AlphaHub::backend (首帧按 GPU 可用性定); pui: 1. 区右侧组合两小框 (PortfolioBoxes render_portfolio_boxes)
std::optional<app::FactorsSpec> render_tab_factors(app::FactorsService &service, const app::SampleService &sampler, FactorView &v, TabFactorsState &ui, int &backend,
                                                   app::PortfolioState &pui, const FactorsUIContext &ctx);

} // namespace alpha::gui
