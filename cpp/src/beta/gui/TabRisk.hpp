// Beta→Risk: 公告风控的事件研究 (RiskService; 引擎 beta/risk): 条件表 (beta/risk/Cond.hpp) 的各条件 × 日层持有期 → 收益 / 卖出期限结构 / CAR / 首个可卖日
//   持有视角 (事件前已持有), 收益一律超额; 顶两条 = 训练 (⇄ 停止; 风控模型 output/beta/risk.json + 实验报告 output/run/beta/risk/report.md) + 盘上模型的摘要 (同 Alpha → Cost 页)
//     ⇄ 池 (与费率 Config::fee 进请求) + 状态; 迷你图的图例 = 列名后括号里的单字 (收益: 毛 净 损 · 卖出: 可 封 停)
//   两表同因子表的紧凑版式: 一行一字高, 格里只写档 / 名, 读数一律在悬停
//   迷你期限图 (格内一字高; 横轴 = 期限 T+1开, T+1 … T+250 逐日, 对数刻度 + 刻度竖线; 收益图纵轴各图自己铺满, 零线在范围内才画; 悬停 = 放大图 + 刻度期限的读数表):
//     收益期限 = 毛 (理想) 自零线起的面积 + 净细线 (最优卖出方案的卖法; 两种卖法不单列, 无方案只画毛) + 毛 → 净 的损耗带 ⇄ 卖出期限 = 名义价点的成交占比柱 (底起 可卖 / 封跌停 / 停牌, 合计 100%)
//   左 = 检索框 + 条件表 (满高, 宽贴合内容, 格距收窄 · 表头小一号): 标 (风控标志 beta/gui/RiskBadge.hpp: 字 = 风控类别 · 边与字的色 = 强度 · 红底 = 次日危险) | 条件 | 事件 (过滤后的整数 + 过滤比例; < 50 标红; 全市场不足 50 件的条件不列) | 强度 (同档危险在前) | 最大跌幅 (预期: 中位曲线谷底) | 解除 (T+XX) | 次日 (危险) | 最优卖出 (T+X开 / 收 @ 名义点毛超额; 悬停 = 全部方案) | 预期卖出 (照最优方案的实际卖出时点中位 @ 净超额; 悬停 = 累计已卖出) | 卖出两列的 @ 与 % 整列对齐 (跌绿涨红) | 收益 (收益期限, 各事件的中位, T+10 起邻期平滑显示) | 卖出 (卖出期限);
//     强度弱的行整行淡出; 悬停条件名 = 情形 + 关键词 + 重叠 + 按年事件数; 点行 = 选中 (右两块随它); 表头排序跌幅为本: 数值列先降序, ▼ = 跌得最多 / 最差在前 (缺省 = 强度 ▼: 强在前, 同档危险在前, 再按谷底深度)
//   右上 = 选中条件的理想 CAR (自基准行收盘起的后复权收盘超额路径, 不看可成交; 中位 / 25% / 75% 分位); 头一行 = 分类档 / 最优卖出 / 预期卖出, 悬停 = 读数 + 次日开盘 / 首个可卖日的分布
//   右下 = 选中条件的 事件表 ⇄ 审阅清单 (顶上档位条切换):
//     事件表: 事件日 | 代码 | 名称 | 收益 (本事件的收益期限) | 首可卖 | 首篇标题 (末列吃余宽截断, 无横滚; 缺省事件日降序); 悬停标题 = 所并各篇, 双击 = 浏览器开首篇附件
//     审阅清单 (调关键词; 不受池筛, 不去重): 命中 (看误报) / 被挡 (看误杀) / 同组他中 (看漏召): 发布日 | 代码 | 名称 | 词 | 标题 (末列吃余宽截断, 无横滚; 发布日降序, 可检索标题); 悬停标题 = 该篇命中 / 被挡的各条件, 双击开附件
#pragma once

#include "beta/app/service/RiskService.hpp"
#include "features/gui/PoolTip.hpp"    // PoolMarks
#include "lib/base/thread/Service.hpp" // Sent
#include "lib/base/thread/Stage.hpp"
#include "lib/kit/table/Sheet.hpp" // SheetSort

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}
namespace beta::gui {

struct TabRiskState {
  struct CondKey {
    uint32_t gen;
    kit::SheetSort sort;
    std::string search;
    bool operator==(const CondKey &) const = default;
  };
  struct EventKey {
    uint32_t gen;
    int cond;
    kit::SheetSort sort;
    bool operator==(const EventKey &) const = default;
  };
  struct ReviewKey {
    uint32_t gen;
    int cond, view;
    std::string search;
    bool operator==(const ReviewKey &) const = default;
  };

  risk::Filter filter;                      // 进请求 (费率每帧取 Config::fee)
  features::gui::PoolMarks pools;           // 池下拉的行标 (打开时现数)
  std::shared_ptr<const risk::Facts> facts; // 进请求: 个股历史事件的快照 (asset::Info 的事件换代才重拷)
  uint32_t train = 0;                       // 进请求: 训练次数 (点训练 = 已训练完的 + 1, 停止 = 拨回)
  base::Sent<app::RiskRequest> sent;        // 上次发出的
  int cond = 0;                             // 选中的条件
  float cond_w = 0.0f;                      // 条件表上帧的内容宽 (左栏随之贴合; 0 = 未量)
  std::string cond_search;                  // 条件表的检索 (条件名 / 组 / 关键词 / 情形含之)
  int view = 0;                             // 右下: 0 = 事件表, 1 + risk::Review = 审阅清单
  std::string review_search;                // 审阅清单的检索 (标题含之)
  uint32_t fit_gen = 0;                     // CAR 图上次 fit 的 (结果, 条件)
  int fit_cond = -1;

  using Rows = std::vector<uint32_t>;
  base::Stage<CondKey, Rows> cond_rows;     // 条件下标
  base::Stage<EventKey, Rows> event_rows;   // Study::rows 下标
  base::Stage<ReviewKey, Rows> review_rows; // Events::docs 下标
};

// 整页 (费率 = Config::fee, 个股事件 / 简称 = asset::Info, 池下拉调序 → move_pool); 过滤 / 费率变 → 发请求
void render_tab_risk(app::RiskService &service, TabRiskState &ui, state::SharedData &data);

} // namespace beta::gui
