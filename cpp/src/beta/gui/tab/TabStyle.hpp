// Beta→Style: 风格篮子的参数优选 (StyleService; 原料 = all.bar 库), 选定的子池写 output/config/beta/pools.json.
//   右表 = 风格 (features/engine/schema/Pool.hpp kStyleDefs, 名后计 落地 / 选中 的池数),
//     点一行 = 打开 (至多一个) = 按左上参数网格 (单选维 (端 / 只数 / 周期 / 权重) / 划分维 (ST / 板块 / 融资) / 过滤维 各维多选, 笛卡尔积; 见 schema/Pool.hpp Grid) 逐组选池回测,
//     其下列全A 两条 (池表首两池, 行情页同一条, 随网格勾选的权重) + 各组的线 (全程切片为空的组不列):
//     中文名 (各段按维, 不起作用的段灰; 落地蓝 / 新选橙 / 去掉红) | 平均年化 | 中位年化 | 平均夏普 | 中位夏普 (滚动一年窗) | 夏普分位 (累计中位夏普逐日截面分位的平均) | 最大回撤 | 年换手 (区间整段), 底色 = 组内名次;
//     点行 = 选中 ↔ 去掉 (选中的行底色亮; 图上点线同一份; 全A 两池钉住不动); 有选池态 (落地 / 新选 / 去掉) 的线恒在前, 各自按表头排序 (缺省夏普分位降序); 只画可见行;
//   左 = 网格条 (开关按钮: 左键翻转 / 右键只留它, 过滤维为下拉多选) + 状态 + 改动 (+新 / −去) [确认…] 弹窗列出改动,
//     写 output/config/beta/pools.json = 落地 / [撤销] 回落地; 中 = 各线累计中位夏普 (每日 = 自首窗到该日 各滚动一年窗夏普的中位; 末日值 = 右表中位夏普):
//     任一日的截面 = 到该日为止的名次; 一时的极端行情只占少数窗, 压不动中位; 只计满一年的窗 (年化平均在对数空间平均);
//     底 = 区间条 (同 Market 行情页; 底线 = 全A 等权全程净值): 选回测区间, 右表 / 图只算区间内 (只重算绩效, 篮子账不重跑);
//     [含晚起] 开关: 缺省不列晚于区间起点与本风格最早建仓一个月仍未建仓的组 (切片中途才有成分, 如纯科创板), 名次只在列出的线内排;
//     线色 = 中位夏普组内名次 (绿好 → 红差; 好的画在上), 悬停网格条某一维 = 按该维取值着色 (两值 = 蓝 / 橙, 多值 = 色环等分; 按钮字色即图例),
//       悬停到其中一个取值 = 该取值的线提到最上 (不透明加粗), 其余淡出;
//     细线 = 未选 (合计点数超上限按步长抽点), 粗线 = 有选池态 (缺省按态着色), 灰 = 全A, 悬停 (图上最近一条 / 表行) = 白粗线 + 逐维拆解提示 (features/gui/widget/PoolTip.hpp) + 表行亮, 粗线 / 悬停线尾标名;
//       图上悬停时右表滚到该行居中, 悬停止回原位 (shared/gui/chart/HoverSync.hpp)
//   右表与 Market 各页同宽 (sheet_width)
#pragma once

#include "beta/app/service/StyleService.hpp" // StyleRequest
#include "features/engine/schema/Pool.hpp"   // Spec / Grid
#include "lib/base/thread/Stage.hpp"
#include "lib/base/time/Date.hpp"
#include "shared/gui/chart/DayAxis.hpp" // DayRange
#include "shared/gui/chart/HoverSync.hpp"
#include "shared/gui/table/Sheet.hpp" // SheetSort

#include <array>
#include <cstdint>
#include <string>
#include <vector>

namespace beta::gui {

// 打开的风格 + 参数网格 (进请求) + 选池的落地 (= pools.json) / 改动中的选中 + 悬停 / 视图 + 结果派生
struct TabStyleState {
  enum Mark : uint8_t { kMarkNone,
                        kMarkGone,
                        kMarkKept,
                        kMarkNew };
  using Rows = std::vector<uint32_t>;
  struct ViewKey {
    uint32_t gen;
    bool late;
    bool operator==(const ViewKey &) const = default;
  };
  struct MarkKey {
    uint32_t gen;
    uint64_t pick_gen;
    bool operator==(const MarkKey &) const = default;
  };
  struct OrderKey {
    uint64_t view_gen, marks_gen;
    kit::SheetSort sort;
    bool operator==(const OrderKey &) const = default;
  };
  struct View {
    size_t n_late = 0;
    Rows shown;                                        // 列出的线 (表 / 图只看这些)
    std::array<float, features::pool::kParts> slots{}; // 各名段最宽 (字号倍数)
    std::vector<float> ranks;                          // [线 · 绩效列] 组内名次 (0 最好, 1 最差, NaN = 不可算 / 未列)
    Rows paint;                                        // 按中位夏普从差到好画
  };

  int open = -1;                            // 打开的风格 (pool::Style; −1 = 无)
  features::pool::Grid grid;                // 风格维 = 打开的风格
  base::Sent<app::StyleRequest> sent;       // 上次发出的
  bool loaded = false;                      // 读过 output/config/beta/pools.json
  std::vector<features::pool::Spec> landed; // = 文件 (池表序)
  std::vector<features::pool::Spec> chosen; // 改动中的选中 (落地序, 新选的接在后; 确认 = 写文件)
  uint64_t pick_gen = 1;                    // landed / chosen 每改一次 +1
  kit::HoverSync<uint32_t> sync;            // 图 ↔ 右表的悬停联动 (键 = StyleResult::lines 下标)
  int dim = -1;                             // 上帧悬停的网格维 (−1 = 无): 线按该维的取值着色
  int val = -1;                             // 上帧悬停的该维取值 (−1 = 无): 该取值的线提到最上, 其余淡出
  base::Ymd lo = 0, hi = 0;                 // 回测区间 [lo, hi] (0 = 不限; 进请求)
  kit::DayRange range;                      // 区间条 (d0 / d1 每帧由 lo / hi 在结果日轴上换算) + 拖动态
  bool late = false;                        // 列晚起的组 (晚于区间起点与本风格最早建仓一个月仍未建仓, 如纯科创板; 缺省不列: 起点不同, 绩效不可比)
  uint32_t fit_gen = 0;                     // 上次 fit 的结果 (gen)

  base::Stage<uint32_t, std::vector<std::string>> names;
  base::Stage<ViewKey, View> view;
  base::Stage<MarkKey, std::vector<Mark>> marks;
  base::Stage<OrderKey, Rows> order;
};

// GUI 线程每帧: 首次读 output/config/beta/pools.json (落地 = 选中)
void sync_style_pools(TabStyleState &ui);
// 整页 (左 = 网格条 / 状态 / 改动 + 累计中位夏普图 + 区间条, 右 = 风格表); 打开的风格 / 网格 / 区间 / 费率 (Config::fee, 篮子线一律净) 变 → 发请求.
// 返回 本帧写了 pools.json (调用方请求进程内重启)
bool render_tab_style(app::StyleService &service, const rule::Fee &fee, TabStyleState &ui);

} // namespace beta::gui
