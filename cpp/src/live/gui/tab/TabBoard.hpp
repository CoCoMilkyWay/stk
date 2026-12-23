// TabBoard — 持仓 · 调仓页 (须已连接): 左栏 仓位总览 + 控件分组 + 持仓表 + 事务日志 / 右栏选中行的行情图
//   左栏小一号字 (kFontScale)、紧凑间距, 一屏放下总览、调仓与持仓; 各表格内边距随栏宽收放 (放得下用满, 放不下压到 1px, 仍放不下则长表头折两行)
//   样式 = 主题 + 共用小件 (shared/gui/widget/Widget.hpp): 总览的块 = 面板 (账户深 → 池中 → 策略浅), 选中描白细边; 表格 kSheetFlags; 现 / 调仓后 = 分段按钮
//   仓位总览 (资金口径见 LiveHub.hpp Fund; 百分比一律占总资产, 管总暴露): 顶行 = 现 / 调仓后 (各因子按理论持股 / 试算的目标) · 读法;
//     其下账户一大块 = 整个账户持仓: 头 (总资产 · 持仓 · 杠杆) + 账户构成条 (各池 · 锁仓 · 池外未分配 · 池外现金, 实 = 已归属、淡 = 未分配与池现金, 悬停各段看额) +
//     池并排成列 (宽按池资金占比分, 有保底), 列内策略竖叠, 策略内因子一行一个, 各列对齐:
//     因子行 = 名 · 实际权重 (理论持股的市值占总资产; 目标 = 策略内等权, 不可配) · 持仓条 · 持有 / 满仓 · 年换手; 持仓条 = 池内排名 (左端多头 = 排名最前, 右端空头, 线性), 亮段 = 进线内、暗段 = 进线到出线,
//       小竖线 = 进 / 出线, 每只一个圈落在条上 (实心 = 持有, 橙圈 = 含融资, 空心 = 要新买, 淡 = 要卖; 挨得近的上下错开); 策略首行为列头
//     池列末一行 = 本池未分配 (池持有里没被本池因子认领的) · 池现金, 侧栏 = 锁仓 (有才出) + 池外未分配 · 池外现金 (两处同形: 持仓占比 · 现金占比, 现金负标橙)
//     点任一块即选中 (= 调仓范围): 白细边 = 选中, 青竖条 = 在本次范围内的因子; 选中一只时持有 / 要持有它的因子与其未分配描青框
//     悬停按所指之物各给一张小卡: 因子名 = 中文名 · 文件 · 层 · 说明; 实际权重 = 实际 / 目标市值与每只; 持仓条与持有数 = 逐只排名与本次动作;
//       年换手 = 倍数与年成本; 策略 / 池 / 账户头 = 自有 · 融资 · 现金; 未分配 / 锁仓 = 逐只额
//   控件分组一行一组, 状态行定高 (不随内容增减, 免得持仓表的按钮在手底下挪):
//     选中: 所选对象的参数 (路径可点回上层): 账户 = 各池资金占比 (派生) · 池外与池外现金 · 单票上限 · 加策略; 池 = 池资金 · 池现金 (与池外现金互划) · 各策略占池份额 (同池恒和 100%, 拖一个其余按比例跟着变; 只一个即恒 100%); 策略 = 份额 · 各因子实际 / 目标权重 · 移除策略;
//       因子 = 实际 / 目标权重 · 进 / 出线等只读 · 持有的各只; 池内未分配 = 为何没被认领 · 各只; 以上各带 自动归属 / 解除归属 (范围 = 所选, 即时生效不确认);
//       一只 = 小锁 · 各因子的理论 → 目标 · 未分配 · 账户目标对上限 (归属只此一种算法, 没有逐只的手动处理); 池外未分配 = 各只; 锁仓 = 各只 (小锁逐只解锁).
//       份额 / 池现金滑杆松手才生效
//     数据: 刷新 / 定时 / 两样拉取 (两融条款 · 资金流水, 同形: 按钮 + 拉于) / 隐私, 刷新进度; 下单: 委托价 / 买入方式, 最近两单的步骤条;
//     调仓: 卖 / 买两行同形, 列对齐 (侧 | 方式 | 部分 | 范围 | 比例 | 其余; 口径见 live/engine/trade/Rebal.hpp):
//       卖 = 方式 (live::rebal::kHows 单选) · 部分 (自有 / 融资) · 范围 · 卖出总 bar · 最小单元;
//       买 = 补到目标 (恒) · 现金 (恒) · 范围 · 现金买入比例 · 执行 (范围 = 选中的对象); 方式不认的格置灰;
//       试算状态 (对账没过时占这一行: 待确认的清掉 = 各只 · 清掉 / 不清, 或持仓不齐的原因; 其间不调仓) + 试算表与事务;
//     试算表与账户表的表头按等式分组铺底色 (同组 = 一个和的各分项, 和在紧邻列; 相邻组异色), 列序让同一等式的列相邻;
//     账户: 现 / 调仓后 / 变动% (净资产 / 负债 / 总资产 / 现金 / 持仓市值 / 融资持仓 / 自有持仓 / 可用保证金 / 杠杆 / 维持担保), 调仓后与现不同的格标色, 变动按该列好坏着色 (好红坏绿; 现值近 0 时超 ±1000% 只写 >+1000% / <-1000%);
//       其下一行现金还款: 已清仓仍负债 (live::orphans: 持仓里已无、融资负债还在; 只数 · 合计, 悬停列各只) · 还款比例 bar (全长 = 合计, 默认 现金够还到的, 灰 = 现金不够; 100% = 全部还清不留利息尾巴) · 现金还款 (欠款少的先还; 先确认; 事务见 LiveHub.hpp)
//   持仓表: 持仓 × 当日成交 × 行情 (live/engine/trade/Board.hpp), 今日清仓的排在后、名称灰; 在账户目标里的名称青. 上方一行 = 名单 · 只看选中的 (选中池 / 策略 / 因子 / 未分配 / 锁仓时)
//     名称 = 本地库简称 (交易所 + 代码对得上的个股; LiveHub::name_of), 名前 = 风控标志 (beta/gui/widget/RiskBadge.hpp; 按持有它的池的标定, 无 = 全市场), 本地库没有的 (ETF / REIT 等) 取券商的长简称; 负债 / 表外挂单的名称同
//     表末 = 账户目标里未持有的, 再接名单里未持有的 (按名单序), 能出的列照持仓出, 可买的 (有行情) 另出买入按钮 (卖出按钮禁用) 与当日%; 这次不入的名称灰.
//     选中池 / 策略 / 因子 / 未分配 / 锁仓时不相干的行淡 (勾「只看选中的」即不出); 选中一只只亮它. 点代码 = 选中这只 (调仓范围 = 本只), 点行 = 看行情.
//     首列小锁 (持仓行才有): 点 = 锁仓 / 解锁, 即时生效 (口径见 LiveHub.hpp 锁仓); 锁仓的归属格只写「锁仓」, 卖出滑杆禁用.
//     点表头排序 (标识与数值列, 三态, 不排 = 帧序; 今日清仓、空值恒在后).
//     各格只说这一格的事, 余下的放悬停: 名称 = 总市值 · 所属 (持有它的池 / 池外) · 名单序 · 不补 / 不卖的原因; 当日盈亏 % 与金额两列并排, 盈亏% 悬停看金额; 融 = 折算率 / 保证金比例;
//     目标 = 账户目标市值与差 (红 = 单票封顶); 归属 = 持有 / 要持有它的各因子 (色点 + 池内排名前 x%, ▲▼ = 本次加减) 与未分配 (空心圈 + 金额), 悬停各因子的市值变化; 页面上只说金额, 不说股数;
//     融资·可卖 = 两根细条 (占市值); 金额 = 买 / 卖 [万] (卖的这只有融资负债: 橙, 回款先还它), 悬停 = 成本拆分与原因.
//     合计行当日% = 当日盈亏 / 昨净资产 (现金 + 总市值 − 负债 − 当日盈亏).
//   下单: 买卖镜像三档滑点各一按钮 (自左而右 买 15W/5W/1W、卖 1W/5W/15W), 填充 = 该额的滑点色
//     (绿 < kSlipOk ≤ 黄 < kSlipHi ≤ 红, 竞价 / 无行情不填); 悬停看 价格 (micro price) / 预期成交价 / 滑点 bp / 成本 (元).
//     默认锁住 (勾上该列表头的「解锁」才下得了单), 解锁后点了直接下, 不再确认; 手动买入的进池外未分配 (在某池成分里即随对账归池);
//     买入方式只管买入 (默认普通; 融资买入 = 手动加杠杆), 卖出一律担保品卖出; 有事务在跑即都不收
//   卖出滑杆按股数线性走 (0 … 全部可卖), 拖动时就地 snap 到能成单的股数 (live::rebal::snap): 0 不卖、
//     first 起按步长递增或连同零股 (first 够起买股数且够最小调仓单元)、全部可卖 (够最小调仓单元才有; 按比例卖的不管), 取最近的;
//     本只有融资负债且在卖即滑块标橙 (担保品卖出回款先还本只负债, 见 live/engine/trade/Rebal.hpp「卖出还款」); 按目标时卖出由试算自定, 滑杆只显示
//   卖出总 bar 与各只滑杆双向同步 (三段口径见 Hold::span / part / full): 全长 = 卖的范围内全部持仓, 自左 可拖 | 橙 T+1 未解禁 | 灰 所选部分没有仓位;
//     拖总 bar = 范围内各持仓的所选部分卖同一比例、至多卖满;
//     按能成单的档向下取 (覆盖各只; 没卖满的照守最小单元; 剩下不足一个最小单元且已过半的即卖满, 不留碎股);
//     总 bar 显示 = Σ min(卖出, 卖满) 额 / Σ 其持仓额, 由各只滑杆算出; 拖不过上限 Σ 可卖额 / Σ 持仓额, 上限 < 100% (今日买入的不可卖) 即标色: 本次做不满
//   行情图 = Market 的个股面板 (market/gui/widget/Chart.hpp), 本地资产库就绪才有
//   隐私 (LiveHub::priv): 代码 / 名称 / 状态 / 盈亏 / 市值 / 目标各列 (含合计, 合计只数照显)、总览与选中行的金额、账户对照与试算摘要的金额、
//     各单与挂单的代码名称、事务日志、行情图标题遮成 kMask; 比例、只数、下单与卖出各列照显
#pragma once

#include "live/app/hub/LiveHub.hpp"
#include "market/gui/widget/Chart.hpp"
#include "shared/gui/table/Columns.hpp" // Fit (自适应表)
#include "shared/gui/table/Sheet.hpp"

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

namespace beta::app {
class RiskHub;
}
namespace state {
struct SharedData;
}

namespace live::gui {

inline constexpr double kSlipOk = 10, kSlipHi = 20; // [万分之一]
inline constexpr float kFontScale = 0.85f;          // 左栏字号 / 基准字号

struct Pick : live::rebal::Allocation {
  std::string code;
  std::optional<float> pct;
};

struct TabBoardState {
  struct OrderKey {
    uint64_t board = 0, plan = 0;
    kit::SheetSort sort;
    bool operator==(const OrderKey &) const = default;
  };
  struct Factors {
    struct Exposure {
      double mv = 0;
      size_t count = 0;
    };
    struct Row {
      std::vector<Pick> picks; // 排名序
      Exposure now, exp;
      double fin = 0;
    };
    struct Stock {
      std::vector<const Pick *> owners;      // 指向排好序的 picks, 按资金序
      const app::Fund::Pool *pool = nullptr; // 风控取首个持有它的池
      int64_t free = 0;
      bool pooled = false;
    };
    struct Pool {
      double held = 0, free = 0;
      std::vector<std::pair<std::string, double>> unassigned; // 市值序
    };
    std::vector<app::FactorAt> fs;
    std::vector<Row> rows;
    std::unordered_map<std::string, Stock> stocks;
    std::map<std::string, Pool> pools;
    double locked = 0;
    const Stock &stock(const std::string &code) const {
      static const Stock none;
      const auto i = stocks.find(code);
      return i == stocks.end() ? none : i->second;
    }
  };
  struct Lines {
    struct Amount {
      live::Sides<double> yuan;
      bool pending = false, failed = false, owed = false;
      std::string tip;
    };
    struct Legs {
      const live::rebal::Hold *hold = nullptr;
      const live::rebal::Target *target = nullptr;
      const live::Term *buy = nullptr; // 候选行可买的条款
      Amount amount;
    };
    std::unordered_map<std::string, Legs> by_code;
    std::vector<live::board::Row> tail; // 目标在前, 名单在后
  };
  base::Stage<OrderKey, std::vector<size_t>> order;
  base::Stage<std::tuple<uint64_t, uint64_t, uint64_t>, Factors> factors;
  base::Stage<std::tuple<uint64_t, uint64_t, std::shared_ptr<const app::WatchList>, bool>, Lines> lines;
  std::string sel;                                   // 选中的代码 (行情图看它)
  bool fin = false;                                  // 持仓行买入走融资
  bool armed = false;                                // 解锁买卖
  bool run = false;                                  // 执行调仓待确认
  bool pay_ask = false;                              // 现金还款待确认
  bool exp = false;                                  // 总览看调仓后 (各因子按试算的目标)
  bool only = true;                                  // 持仓表只看选中的
  std::optional<int> every;                          // 定时刷新 [s] 输入框编辑中的值 (无 = 显示当前周期)
  std::optional<double> unit;                        // 最小调仓单元输入框编辑中的值 (无 = 显示当前配置)
  std::optional<float> pay;                          // 还款比例拖过的值 [%] (无 = 默认 现金够还到的; 还了即复原)
  std::optional<std::pair<std::string, float>> drag; // 拖着的份额滑杆 (标识, 值 [%]): 松手才交中枢
  std::map<std::string, std::string> pools;          // 池名 → 显示名 (子池表的别名; 头一回用到即查)
  market::gui::StockState stock;
  float split = 0.66f;                     // 左右分栏比
  kit::Fit pos_fit, account_fit, plan_fit; // 持仓 / 账户 / 试算表
};

void render_tab_board(state::SharedData &data, app::LiveHub &hub, market::app::MarketHub &quote, const beta::app::RiskHub &risk, TabBoardState &ui);

} // namespace live::gui
