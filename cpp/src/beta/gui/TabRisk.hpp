// Beta→Risk: 公告风控的事件研究 (RiskService; 引擎 beta/risk): 条件表 (beta/risk/Cond.hpp) 的各条件 × 日层持有期 → 收益 / 卖出期限结构 / CAR / 首个可卖日
//   持有视角 (事件前已持有), 收益一律超额; 顶条 = 池 (与费率 Config::fee 进请求) + 图例
//   两表同因子表的紧凑版式: 一行一字高, 格里只写档 / 名, 读数一律在悬停
//   迷你期限图 (格内一字高; 横轴 = 期限 T+1开, T+1 … T+100 逐日, 对数刻度 + 刻度竖线; 收益图纵轴各图自己铺满, 零线在范围内才画; 悬停 = 放大图 + 刻度期限的读数表):
//     收益期限 = 毛 (理想) 自零线起的面积 + 净细线 (最优卖出方案的卖法; 两种卖法不单列, 无方案只画毛) + 毛 → 净 的损耗带 ⇄ 卖出期限 = 名义价点的成交占比柱 (底起 可卖 / 封跌停 / 停牌, 合计 100%)
//   上 = 条件表: 条件 | 组 | 事件 | 强度 | 周期 | 低开 | 次日 (严重) | 最优卖出 (悬停 = 全部方案) | 收益期限 (各事件的中位, T+10 起邻期平滑显示) | 卖出期限; 强度弱的行整行淡出; 悬停条件名 = 情形 + 关键词 + 按年事件数; 点行 = 选中 (下两块随它); 表头排序 (缺省 = 条件表序)
//   下左 = 选中条件的理想 CAR (自基准行收盘起的后复权收盘超额路径, 不看可成交; 中位 / 25% / 75% 分位); 头一行 = 分类档与最优卖出, 悬停 = 读数 + 次日开盘 / 首个可卖日的分布
//   下右 = 选中条件的事件表: 事件日 | 代码 | 名称 | 首篇标题 | 收益期限 (本事件) | 首可卖 (缺省事件日降序);
//     悬停标题 = 所并各篇, 双击 = 浏览器开首篇附件
#pragma once

#include "beta/app/RiskService.hpp"
#include "lib/base/thread/Service.hpp" // Sent
#include "lib/kit/table/Sheet.hpp"     // SheetSort
#include "lib/rule/Fee.hpp"

#include <cstdint>
#include <optional>
#include <vector>

namespace data::asset {
struct Info;
}
namespace beta::gui {

struct TabRiskState {
  risk::Filter filter;               // 进请求 (费率每帧取 Config::fee)
  base::Sent<app::RiskRequest> sent; // 上次发出的
  int cond = 0;                      // 选中的条件
  uint32_t fit_gen = 0;              // CAR 图上次 fit 的 (结果, 条件)
  int fit_key = -1;
  // 派生: 条件表随 (结果, 表头排序), 事件表随 (结果, 条件, 表头排序)
  uint32_t of_gen = 0;
  std::optional<kit::SheetSort> of_sort;
  std::vector<uint32_t> order; // 条件表行序 (条件下标)
  uint32_t ev_gen = 0;
  int ev_key = -1;
  std::optional<kit::SheetSort> ev_sort;
  std::vector<uint32_t> events; // 事件表行序 (Study::rows 下标)
};

// 整页; 过滤 / 费率变 → 发请求
void render_tab_risk(app::RiskService &service, TabRiskState &s, const rule::Fee &fee, const data::asset::Info &info);

} // namespace beta::gui
