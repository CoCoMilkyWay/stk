// Alpha→Factors: 因子基 output/factors/<层>/ (全局) × 本池权重 output/weights/<池>/<层>/ 的整体面板. 顶部 = 作用域 / 后端 / 持有期 (+ 是否本池搜索目标) +
// Run / Run all / Search / Search all / Search 未搜 / Cancel / Rescan + 状态 (一个服务, 一个请求 = 文件作业表); 中间 = 加因子构建器 (从根往里逐槽下拉选算子 / 特征,
// 参数手填或勾成自由参数, 即时校验); 下面 = 过滤行 (字段 ≥ / ≤ 值, 一条一个气泡) + 表 (一行一权重, 多权重因子折成父行 + 可展开的子行: BROKEN 红 + 原因,
// 名字悬停 = 表达式卡片 / 结构规模 / 选定持有期的 Stat 列 / 耗时; 首列勾选 → 模板载入构建器编辑, 点行选中 (Ctrl 多选 / Shift 片选) → Run / Search 批量的对象, 锚点给 Inspect 页).
// 表的模型 (快照 / 默认 / 选中修剪 / 显示序) 由 SyncFactors 每帧写进 FactorView, 两页读同一份
#pragma once

#include "gui/engine/services/FactorsService.hpp"
#include "gui/task_alpha/ui/FactorView.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace GUI::Engine {
struct PortfolioUIState; // PortfolioBoxes.hpp
}

namespace GUI::Alpha {

// 构建器的一个槽: 未选 / 特征叶 / 算子 (带 arity 个子槽 + 参数). 从外到内填: 先选根算子, 再逐槽往里选
struct BuildNode {
  int op = -1;                 // factor::expr::kOps 下标; -1 = 叶
  std::string feat;            // 叶: 特征 code (空 = 未选)
  std::vector<BuildNode> args; // 算子: arity 个子槽
  factor::Param p;             // 算子参数 (选中时按 Check.hpp 默认表填, 之后手改)
  uint8_t free = 0;            // 自由参数位 (expr::kFreeD / K / K2 / H / W): 源串打裸键名, 由 Search 搜
  std::string tag[3];          // 自由 d / k / w 的绑定名 (expr::tag_ix 下标; 空 = 独立), 源串打 键:名
};

// 表的列, 显示序 = 枚举序 (列表 kCols 一行一列): 固定列与 Stat 列 (指标表里的一项) 穿插
enum Col : int { Edit,
                 Type,
                 NameEn,
                 NameCn,
                 HoldSrc,
                 Frame,
                 Period,
                 Status,
                 Time,
                 Cover,
                 HoldCmp,
                 Mono, // ---- Stat 列 ----
                 LsAnn,
                 LsSr,
                 Ric,
                 RicIr,
                 RicPos,
                 Rac,
                 Turn, // ---- Stat 列 ----
                 Layers,
                 Buffer,
                 IcPdf,
                 AlphaPdf,
                 Ops,
                 Feats,
                 Slots,
                 kColN };

// 本帧要开的弹窗 (表格里置, EndTable 后开): Save 确认 / 删除确认 / 不能加 / 换收益口径确认
enum class Popup : uint8_t { None,
                             Save,
                             Delete,
                             Refuse,
                             Ret };

// 表的过滤条件一条 (一个气泡; 多条 = 且): 字段 ≥ / ≤ 值, 值取当前 Hold, 无值的行不过.
// 落盘 output/config/alpha/ui.json "filters" = [{"field", "op": ">=" | "<=", "v"}…] (任务载入 / 改了即写)
struct FactorFilter {
  std::string field; // 字段名 (FilterFieldOk)
  bool ge = true;    // ≥ (否则 ≤)
  double v = 0.0;
};
bool FilterFieldOk(std::string_view field);

struct FactorsUIState {
  // ---- 构建器 ----
  BuildNode build;           // 根
  char name_buf[64] = "";    // name_en = 文件名主干, 必填
  char name_cn_buf[64] = ""; // name_cn, 必填, 汉字 / [A-Za-z0-9#] ≤10 字 (≤30 字节)
  char note_buf[256] = "";
  char filter_buf[64] = ""; // 下拉里的过滤框 (打开时清空)
  std::string add_msg;      // 上次 Add / Save / 删除 的结果
  // 两种模式: edit_file 空 = 添加模式 (Add 新文件, 查重); 非空 = 编辑模式 (表格首列勾选的那个文件, 同时只勾一个; Save 覆盖 / 删除该文件).
  // 勾选 → 模板载入构建器 + name_en + name_cn + note; 取消勾选 → 回添加模式但构建器内容保留 (当模板)
  std::string edit_file;
  Popup popup = Popup::None;
  std::string popup_msg;                                  // Refuse 的正文 / Save 确认的改动清单
  std::string ret_file;                                   // Ret 的对象文件 (确认后清空该文件结果, 按新口径重搜)
  factor::stat::Ret ret_from = factor::stat::Ret::Excess; // 该文件现口径
  // ---- 表 ----
  std::vector<std::string> expanded; // 展开的多权重因子文件
  int sort_col = Mono;               // 排序列 (Col; −1 = 不排); 默认 mono 降序 (分层是因子最要紧的)
  bool sort_asc = false;
  std::vector<FactorFilter> filters;            // 过滤条件 (气泡序)
  bool filters_dirty = false;                   // 本帧增删了过滤条件 (任务落盘后清)
  FactorFilter filter_draft{"mono", true, 0.9}; // 过滤行编辑中的一条
  // 列宽贴合 (对仗 TabOperators)
  uint64_t fit_epoch = ~0ull;
  double fit_last_time = 0.0;
  int fit_frames = 0;
};

// 每帧两页之前调: 服务 epoch 变才拷行快照 → 换作用域即作废选中 → 本作用域的表扫完后定一次默认 (Hold = 多数权重的 *h, 锚点 = 该 Hold 下
// rIC 最高的有效权重, 都无该 Hold 的 stat → 表序第一个) → 修剪重扫后没了的选中 (忙时 rows 可能还是旧的, 不判) → 锚点变则 Hold 跟到它的
// hold_src → 显示序 (过滤后; 按文件分组, 代表行 = 当前 Hold 下 score 最高的有效权重; 组按代表行排, 展开组的子行紧随按同一键排)
void SyncFactors(FactorsService &svc, FactorView &v, const FactorsUIState &ui, const FactorsUIContext &ctx);

// 返回本帧要发的作业表 (jobs 空 = 只重扫: Rescan / Add / Save / 删除后); Cancel 就地 svc.RequestCancel().
// 作业 (各按表的显示序):
//   · Run        选中行所在文件 × 不搜             · Run all    全部可评文件 × 不搜
//   · Search     选中行所在文件 × 当前 Hold        · Search all 全部可搜文件 × 本池搜索目标, prune (只剩本轮搜的档)
//   · Search 未搜 各可搜文件 × 目标里它没搜过的档   · 换收益口径 该文件 × 本池搜索目标, prune
// backend = EngineHub::backend (首帧按 GPU 可用性定); pui: 1. 区右侧组合两小框 (PortfolioBoxes RenderPortfolioBoxes)
std::optional<FactorsSpec> RenderTabFactors(FactorsService &svc, FactorView &v, FactorsUIState &ui, int &backend, PortfolioUIState &pui, const FactorsUIContext &ctx);

} // namespace GUI::Alpha
