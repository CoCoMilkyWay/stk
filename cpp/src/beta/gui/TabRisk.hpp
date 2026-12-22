// Beta→Risk: 公告风控的事件研究 (RiskService; 引擎 beta/risk): 条件表 (beta/risk/Cond.hpp) 的各条件 × 日层持有期 → 收益分布 / CAR / 次日开盘与首个可卖日
//   顶条 = 视角 (持有 / 买入) · 卖出 (首个可交易 / 首个可交易收盘) · 基准 (原始 / 超额) · 统计量 (条件表的读数) | 池 · 板块 · 区间 (全部 / 样本内 / 样本外 + 切分年) · 对齐 (当晚 / 盘前);
//     后四项与费率 (Config::fee) 进请求, 其余只换读数
//   上 = 条件表 (可成交收益): 条件 | 组 | 事件 | 各持有期 (统计量) | 次日开盘卡 | 次日停牌 | 首日可卖 | 5 日内可卖; 悬停读数 = 整个分布, 悬停条件名 = 情形 + 关键词 + 按年事件数;
//     点行 = 选中 (下两块随它); 表头排序 (缺省 = 条件表序)
//   下左 = 选中条件的理想 CAR (自基准行收盘起的后复权收盘路径, 不看可成交; 中位 + 25–75% 带; 原始 / 超额随顶条) + 次日开盘 / 首个可卖日的分布
//   下右 = 选中条件的事件表: 事件日 | 代码 | 名称 | 首篇标题 | 各持有期 (可成交, 随顶条) | 首可卖 (缺省事件日降序); 悬停标题 = 所并各篇, 双击 = 浏览器开首篇附件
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
  int view = risk::kViewHold, exit = risk::kExitFirst, ref = risk::kExcess, stat = 0;
  int cond = 0;         // 选中的条件
  uint32_t fit_gen = 0; // CAR 图上次 fit 的 (结果, 条件, 基准)
  int fit_key = -1;
  // 表序派生: 条件表随 (结果, 读数, 表头排序), 事件表随 (结果, 条件, 读数, 表头排序)
  uint32_t of_gen = 0;
  int of_key = -1;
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
