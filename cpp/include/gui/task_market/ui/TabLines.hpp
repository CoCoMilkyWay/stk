// Market 的行情页 Lines (NAV / VAL / MARGIN / FLOW / CTA, 左栏子页选): 一行一对线 (Line), 五页同一份派生 / 选中 / 区间.
//   组合 (因子 / 策略两组的来源) 由 PortfolioBoxes.hpp 编辑; 篮子账不依赖组合 (all 标签库建好即算): 无组合时 NAV 只少因子 / 策略两组, 其余各页照常
//   行情页 (横轴同叠加图 / CTA / 价格库: x = 日下标 · kSlots + 行末槽 (竞价并入首根), 刻度只到日 YY/MM/DD):
//   NAV 右表 = 顶部类别条选一组看 (指数 / 行业 / 概念 / 自选 / 因子 / 策略 / 外盘, 七组同形: 一行一对线, 见 RowGroup), 点行 = 选中 (同 VAL 行高亮; 跨组保留) = 主图画该行两条线, 主图例默认只显理想列;
//     默认不选 (空图). 列 = 中文名 (线色; 悬停看名) | 当日涨幅 | Δ5日线 | 只数 | 总市值 | 换手 | 资金流入 | 可成交年化 | 理想年化 | 夏普 (可成交列) | 年换手;
//     近况两列 (Recent; 篮子行 = Market 篮子历史的日线 + 新浪当日, 因子 / 策略 = 净值日末点) 按涨跌着色, 不随区间;
//     只数 / 总市值 (只篮子行) = 当日成员表 (Census::members / cap): 成员只数 / 末日收盘成员总市值 (加权线当日接上 × 当日涨跌), 不着色;
//     换手 / 资金流入 (只篮子行) = 新浪当日 成交额占总市值 / 净流入占成交额 (Day::flow, 分钟涨跌法), 流入按正负着色, 悬停格看分子分母金额;
//     账户行四列 = 账户自身: 持仓只数 / 此刻净资产 (Holdings::now) / 今日成交额 ÷ 净资产 / (买入 − 卖出) ÷ 成交额 (券商成交; 未连券商 → -);
//     篮子组 (指数 / 行业 / 概念) 表上一行过滤条 (BasketFilter, 各页共用): 只数 / 总市值区间 + |流入| 下限, 一项一个按钮 (名 + 当前条件摘要, 设了 = 按下色),
//       点开 = 预设 (点即设) + 精确输入; 选中 / 展开行恒列;
//     右栏定宽 (各页同宽, 不随内容): 各页右表同一骨架 (sheet), 列宽按内容最紧 (数值右对齐不补宽, 表头取短名, 名超 kNameCells 格截断补 …),
//       名列伸满余宽, 内容超宽 → 横滚 (名列钉住);
//     篮子行 / 账户行可展开 (名前 ▸, 至多一行, 各页同一份): 展开行钉在表头下 (不随滚动), 其下先列成分行 = 历史末日收盘定的成员表 (Census::cons, 默认权降序;
//       账户 = 持仓 Holdings 里资产轴上的个股, 默认市值降序; 表头排序时按同列), 再列其余行; 成分行与篮子行同一种行 (LinesRow: 一对线 = 后复权收盘, 两条同一条; 行情键 = 个股; 估值腿 = 个股账),
//       列同一张表, 能算的填 (近况 = 个股新浪当日 + 价格库日脊末段; 总市值 / 换手 / 流入 = 个股新浪当日 + 基本面; NAV 数值列 / VAL 各口名次在成分之间;
//       FLOW = 与篮子行同一查法 QuoteHub::of: 选中的有个股历史各日齐, 其余只当日), 其余 "-";
//       名悬停看权占比 / 行业 / 估值; 点成分行 = 同篮子行的选中 (NAV 主图画线 + 日内栏 / FLOW 图叠加, 线色按 id 定色相; VAL 选为标的), 收起后选中的照画;
//     自选 (各页类别条都有, 排在概念后): 篮子行 / 成分行可加, 全局一份 (output/config/market/watch.json, 自选序); 各页右表首列 = 星列 (点星 = 加入 / 移出),
//       名格右键同; 自选组的行 = 引原行 (选中 / 展开同一份, 篮子行照样 ▸ 展开), 数值列名次在自选之间; 找不到的键 (概念换快照没了) 在表上一行计数, 可一键移出;
//     表头悬停 = 该列说明 (同一格式: 列名 = 全称 + 算法 / 数据 / 显示 / 适用 四行);
//     其余数值列底色 = 同组同列截面名次 (好绿 → 差红: 年化 / 夏普高好, 年换手低好; 同 VAL 配色); 表头点排序 (组内, 升 → 降 → 原序; 名列按色相; VAL 表同);
//     原序下子池 / 自选行左键 / 中键拖动调序 (子池 = 改池表序 pools.json, 即进程内重启; 全A 两行钉首)
//   NAV 日内栏 (类别条旁 "日内" 开关, 默认开): 主图上方占左栏 1/3 高 (日内 : 主图 = 1 : 2), 选中的篮子行 / 成分行同主图线色叠加日内收盘线
//     (RenderOverlay 涨跌幅: Market 篮子历史同一份, 当日由新浪快照合成; 对首日前收的涨跌幅, 横网格 (含 0 轴) 涨跌幅小字内标在右壁,
//      线名中文小字贴线尾, 读数看十字光标); 只一条另带现价十字 (标涨跌幅 / 时刻);
//     0 轴上叠每分钟净流入半透明红绿柱 (日轴各日, 同 FLOW 口径; 只选一条看它, 否则看全A.等);
//     「交易」开关 (日内旁, 默认开): 日内栏与主图的账户线上叠成交点 (账本的历史成交 + 券商今日成交; 日内栏 5 分钟一档、主图 30 分钟一档, 档内同只合并;
//       日内栏 = 净买红 ▲ / 净卖绿 ▼, 大小随买卖总额 (按图内最大), 主图 = 红 / 绿小圆点; 悬停看该档各只买 / 卖额与股数)
//   主图 / 日内栏贴边 (窄内边距, 不标轴名), 图区让给线
//   悬停联动 (NAV 主图 / 日内栏 / FLOW 图 ↔ 右表, 同 Beta→Style: gui/util/HoverSync.hpp): 图上悬停最近一条线 = 右表该行底色亮并滚到居中
//     (悬停止回原位; 主图另出行的悬停提示); 右表悬停一行 = 图上该行的线白粗线画在最上; 主图与日内栏互相跟着亮
//   主图例 = 左上自绘矩阵 (同 VAL): 行 = 选中行 (名 = 线色), 列 = 可成交 | 夏普 | 理想 | 夏普 | 年换手 (因子 / 策略行 = 有冲击 / 无冲击; 年化 / 夏普按线随区间);
//     线格 = 色块 + 区间年化, 点色块单独隐 / 显一条, 点名 / 列头开关整行 / 整列; 悬停一行 = 同图上悬停的联动, 名格看名
//     组合策略线 (有冲击 / 无冲击两条) = 各因子独立回测 (PortfolioService 的账 PortfolioLedger,
//     各自的层, 净值引擎 Realize: 每行开 1/h̄ 一批 (全日平均满仓), 收益在平仓行实现; 可成交 / 顺延在标签里) 的逐行增量等权聚合: 每个交易日在当日有数据的 n 个因子间等分 (按实现日),
//     因子增量 = 毛收益 − 建仓冲击 − 固定冲击份数 · 固定冲击 − 两侧量 · 税佣 (占净值), 记在行末 (收益 = 平仓行, 成本 = 建仓行;
//       已实现口径, 与池指数对齐); 净值 = 同一格 (日, 行末槽) 内各因子的增量 (同因子格内先复利) 按份额加和, 逐格复利连乘.
//       单因子线 / 篮子可成交线同式 (一腿) ⇒ 单因子线 ≡ 只含它的组合.
//       只算 G20 多头 (无冲击 = 不扣). 成本按 Δw (Stat 账集流水 (factor/Stat/Book.hpp)), 冲击段 = 各因子自己的主段, 不可选:
//       成本口径 (Config::cost) 取盘口段 (分钟层) = 两侧量 × 该段的买 / 卖冲击; 否则固定段, 两侧量都按 Config::fee.impact; 另加两侧佣金 + 卖出印花;
//       篮子 / 个股可成交线同一账核与五列 (固定段), 可成交线扣成本, 理想线不扣;
//       年换手 = 自首次建仓起的单边 (倍/年: Σ 增仓量 / 其后交易日数 × 每年交易日; 组合 = 各因子增仓量按当日份额加权, 不计因子间对冲)
//     篮子线 (指数 / 行业 / 概念) = 篮子表三段 (shared/Basket.hpp BasketTable: 各子池 (全A.等 / 全A.加 起头), 按池参数的权重
//       / SW2021 一级, 总市值加权 / 东财题材概念 (全A 内切, 成分按最近一份快照倒推全史), 总市值加权):
//       日轴 = 篮子账日 ∪ 因子日 ∪ 日脊 (价格库: all.bar 库段 + 基本面补段) ∪ 当日 (接得上日脊才并): 首日开盘前一点 (前收) + 每日收盘一点;
//       每条成对 = 可成交 (T+1 标签: 封板不建仓 / 平仓顺延; 止于标签库末日) + 理想 (价格指数, 不看可成交: Market 篮子历史同一份, 画到此刻:
//       补段各日 + 当日随新浪快照接在线末; 成分行 = 后复权收盘, 叠加的个股同样补到此刻), 两者之差 = 可成交拖累; 年换手 = 篮子账的增仓量同式 (成分再平衡 + 进出; 指数线本身不扣成本)
//     分钟线: 选中的篮子行 / 成分行 (及 VAL 标的) 的两条线画到分钟 (价格库的日脊逐日分钟收盘, 与 CTA 同一份库; 当日 = 新浪分钟根; 各日以当日收盘为锚, 日末点 = 日线,
//       年化 / 夏普 / 配色照读日末视图); 该行分钟价未到时主图不画它 (VAL 整图不画), 到了一次画成分钟线; 画线按像素列抽稀 (首 / 低 / 高 / 末), 与逐点画逐像素一致
//     单因子线: 该因子单独的 G20 多头净值, 成对 = 有冲击 (它自己的冲击段) + 无冲击, 年换手 = 它自己的
//     y = 净值 (恒贴合视野内的线, 上下各留跨度的 20%; 可切 log, 按对数跨度留); 底部区间条选日段 [d0, d1) (各页一份, 默认 NAV 近 1 月 / VAL 近 10 年; 两边竖把手吸附到月初 / 段内按日平移, 拖动中即生效, 把手旁标起止日; 双击段内回全段;
//       主图左上角档位 1周 / 1月 / 1年 / 10年 (对仗日内栏档位, 图例矩阵在其下) = 末日往前推该段, 当前区间正是某档则该钮按下), 各线在区间起点归一 (起点 = 1), 年化按区间复利折算;
//     主图 x 恒 = 区间 (NAV / VAL 同): 主图上滚轮 = 右端钉在区间末日 (默认 = 最新一日) 只挪左端缩放区间, 区间条 / 档位条同步; 不拖动平移 (平移在区间条段内拖);
//     年化 / 夏普只数该线在区间内的活跃日 (日末净值, 活跃日内无点的日收益 0): 夏普 = 日收益 mean / sd × √每年交易日;
//     主图内容的历史部分 (新结果到 / 区间 / VAL 选中 / 滚动窗; 当日随快照动不算) / 页 / log / 主图例显隐 / 右表选中 任一变 → 重新 fit (LinesFitKey); 每条可见线在视野内的末点右侧标小字名;
//     只显示一条线时 (VAL = 价格线) 同日内栏画现价十字: 过视野内末点的横 / 竖虚线 (区间涨跌色), 右壁标区间涨跌, 底壁标日期
//   页: NAV = 上面的资金曲线; VAL = 估值 (同一布局, log 共用, 区间各一份; 行 = NAV 篮子三组 + 自选的同一份): 右侧类别条 (指数 / 行业 / 概念 / 自选) 选一组, 表格单选一个标的 = 池 / 申万一级行业
//     (全A 内按上一行 ind_l1 切) / 概念 / 展开行的成分股 (再点 = 取消); 默认不选 (空图); 列 = 中文名 (悬停看名) | 只数 | 总市值 | 可成交 | 理想 | 夏普 | 年换手 (同 NAV)
//     | 区间末 EP / BP / SP / CP / DY 的 N 年估值分位; 名后权重钮 (篮子行 等 / 加, 默认 = 篮子自己的; 点 = 本行估值换另一种权重: 分位 / Band 随之,
//     见 Ledger::alt; ui.flip 与 MARGIN 同一份),
//     底色 = 该分位在同组同口内的截面名次, 便宜绿 → 贵红),
//     主图 = 标的理想线 P (篮子 = 价格指数: 行业 / 概念 = 总市值加权, 子池 (含全A) = 池参数的权重; 成分股 = 后复权收盘; 区间起点 = 1, 与 NAV 同一切片; 同 NAV 画到分钟)
//     + 同口径的滚动 EP / BP / SP / CP / DY Band (篮子 = 同权重, 成分股 = 本只; 篮子与个股同一套: 两本账同一作业出, 见 LinesView.hpp)
//     (默认只开 BP; band / 等值线只在 P 的日末点上): 价格 band y_t = P_t · v_t / q_j(t), v = 收益率 (高 = 便宜), q_j(t) = 过去 N 年窗内 v 按贵度 (−v) 的 kBandQs 分位
//     (N = 右图例滑条, 即时重算; 正值窗内 ≡ 倍数口径 P · m_q / m); band 间填色 (最便宜档以下绿 → 最贵档以上红, 低 alpha 渐变), 指数线在上;
//     不可算 / v ≤ 0 / 窗内有 v ≤ 0 的点断开, q_j ≤ 0 的档单独断开;
//     绝对估值等值线 (默认关; 很淡的灰, 不进 fit): 倍数 m = 1 / v (PE / PB / PS / PCF / P/D), y_t = P_t · v_t · m,
//     档 = 该标的全史倍数区间 (两头剔极端分位) 20 档等分, 不随区间 / 视野变; v ≤ 0 断开; 悬停最近一条高亮 + 提示该档倍数 / 当日倍数 / 指数到该线的涨跌;
//     主图例 = 左上自绘矩阵 (对仗 Inspect 期限结构): 行 = 口, 列 = 当前收益率 | 当前倍数 | N 年分位 | Band | 等值线, 点色块 / 行头 / 列头开关, 悬停高亮;
//     主图恒贴合: x = 区间, y 看价格线 + 开着的 band 线 (同 NAV 留白; 等值线不撑); 滚轮同 NAV, 左键横向框选 = 区间改成该段 (任意日, 区间条同一份), 双击 = 回全段
//   页 MARGIN = 两融 (VAL 同一布局 / 同一单选标的 / 同一滑条, 区间各一份): 口 = 融资 RZ / 融券 RQ 余额占比 v (个股 余额 / 总市值 按篮子权重平均, 同 VAL: .加 = Σ余额 / Σ总市值, .等 = 个股均值; 成分股 = 本只);
//     市值 / 余额 = 成分之和 (不看权重);
//     列 = 中文名 | 只数 | 区间末 总市值 | 融资 / 融券余额 (亿元) | 融资 / 融券占比 | 两口 N 年分位 (分位 = 占比本身, 高 = 占比高; 占比 / 分位底色 = 组内名次, 低绿 → 高红);
//     主图两轴 (余额不随价格走, 不换算成价格): 左轴 = 当前口的占比 v (%) + 其滚动分位 Band (y = 窗内 kBandQs 分位档的占比本身, 占比低档以下绿 → 高档以上红);
//     右轴 = 标的理想线 P (背景淡线, 同 VAL 画到分钟; log 开关作用于它); 两口单选 (默认融资), 无等值线 / 刻度 / 现价十字;
//     主图例 = 行 = 口, 列 = 当前占比 | 余额 | N 年分位 | Band (= 该口占比线 + Band, 点 = 切到该口)
//   页 FLOW = 篮子日内资金流 (只这一张图, 不看区间): 左 = 选中的篮子行 / 成分行 (NAV 同一份选中) 的累计净流入叠加 (RenderOverlay 累计净流入, 与日内栏同一张图:
//     日轴 = 行情日及其前 n − 1 个交易日, n = 档 日内 / 2日 … 5日; 自首日开盘逐分钟累计, 跨日接续; y = 占近 5 日日均成交额 % (默认; 分母盘前已定) / 金额 亿元;
//     开收盘开关 (默认关) = 计入首根 (开盘集合竞价并入) / 末根 (收盘集合竞价), 图与右表同一份; 当日随新浪快照动);
//     右表 = 类别条 (指数 / 行业 / 概念 / 自选) + 过滤条 + 点行选中; 列 = 中文名 | 只数 | 总市值 | 换手 | 资金流入 (同 NAV) | 日轴各日净流入占当日成交额 | 档内合计净流入 | 合计占比 (按正负着色, 悬停格看金额)
//   页 CTA = 单标的 中线 + 分层 模型的滚动调参回测 (CtaService; 不看页区间): 标的 = 右表单选 (与 VAL 同一份选中: 篮子行 / 成分行), 价格 = all.bar 库合成落盘的 1 分钟价;
//     右栏 = 中栏 + 右表各半; 右表列 = 中文名 | 理想 | 夏普 (同 NAV 数值列);
//     中栏 = 设定 (优化目标 / 中线模型 / 滚动窗 / 方向 / 目标波动 / 不交易带; 改了即重算; 分层固定, 费率 = 系统设置) + 参数轨迹 (折叠; 各参数 ÷ 首日值随时间, 所用 / 最高点, x 同两图) + 光标处所用参数 + 全期指标 (策略 vs 买入持有);
//     左 = 上下两图共一条 x (有效根下标, 无隔夜空档; 刻度标日, 放大到几日内标时刻; 每像素取末根): 上 = 仓位色 (多 = 收盘线以上 / 空 = 以下, 越满越浓) + 收盘
//     + 中线 + 档线 (满仓随中线走; 分层 = 已减份冻结 + 持有份随 ATR 伸缩, 加满才重新随中线) + 买 / 卖标记 (每点的买 / 卖各合成一个)
//     + PB Band (图例开关, 默认关; VAL 标的滚动分位同一份, 偏离 v / q_j 乘本图各日收盘); 下 = 策略 / 持有净值 (log); 光标 = 常显的可拖竖线 (中栏参数跟着走);
//     底 = 区间条 (同 NAV / VAL, x = 有根的日): 选段 = 两图 x 视野的整日段, 两向同步; 净值图恒以视野首根的前一根 = 1 (视野一变即重新对齐, 不重算回测)
#pragma once

#include "gui/engine/services/PortfolioService.hpp"
#include "gui/engine/ui/PortfolioBoxes.hpp" // PortfolioUIState (当前组合)
#include "gui/quote/QuoteHub.hpp"
#include "gui/task_market/services/CtaService.hpp" // cta::Spec / CtaRequest (CTA 页)
#include "gui/task_market/ui/LinesView.hpp"        // 派生 → 当日尾 / 滚动分位 / 末点分位 → 视图
#include "gui/task_market/ui/QuotesPanel.hpp"      // OverlayState / Source / Recent / Flow (NAV 日内栏 + 近况列 / FLOW 页)
#include "gui/util/Chart.hpp"                      // DayRange (区间条)
#include "gui/util/HoverSync.hpp"                  // 图 ↔ 右表悬停联动
#include "gui/util/Reorder.hpp"                    // Move (右表拖动调序)
#include "gui/util/Sheet.hpp"                      // SheetCell (右表格)
#include "gui/util/Stage.hpp"                      // 各级缓存
#include "shared/Basket.hpp"                       // kGroupPool / kBasketGroups

#include <algorithm>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace GUI::Account {
class AccountHub;
}

namespace GUI::Market {

using namespace Engine;
using namespace Quote;

// 主图 fit 键: 主图画的全部内容的历史部分 (各线 / 滚动分位 / 末点分位 / 标的 / 区间; 当日尾随快照动不算) + 页 + log + 24h + NAV 右表选中
// + 上帧主图例各线显隐; 与上次 fit 的不同 → 本帧 fit
struct LinesFitKey {
  uint64_t hist = 0, roll = 0, pct = 0; // LinesDerived::hist_gen / 二级两份 gen
  int pin = -1;                         // VAL / MARGIN 标的 (行号)
  int d0 = 0, d1 = 0;                   // 区间
  int page = 0;                         // LinesPage
  bool log = false, clock24 = false;
  std::map<std::string, Quote::Ref> rows; // NAV 选中 (VAL / MARGIN 空)
  std::string shown;                      // 上帧主图例各线显隐
  bool operator==(const LinesFitKey &) const = default;
};

// 区间条: DayRange [d0, d1) (der.dates 下标; 把手吸附月初 / 末尾, VAL 主图框选任意日, 主图左上角档位 = 末日往前推一档; 日轴变 → 页的默认档) + VAL 框选态
struct LinesRange : DayRange {
  XZoom zoom; // VAL 主图横向框选
};

// 行情页 (= Market 左栏 ASSET 之后的五个子页; 同一个右图例位; 类别条按页各一份; 页表 kPageDefs 见 LinesCommon.hpp)
enum LinesPage : int { kPageNav,
                       kPageVal,
                       kPageMargin,
                       kPageFlow,
                       kPageCta,
                       kPages };
// 右表行的选中方式 (页表按页指定; 同方式的页共用一份选中)
enum PickMode : int { kPickMany,  // 多选 (NAV / FLOW)
                      kPickOne }; // 单选, 再点 = 取消 (VAL / MARGIN / CTA)
inline constexpr int kPicks = 2;

// CTA 页: 设定 (进请求; 标的 = kPickOne 那一行) + 三图同一 x 视野 + 区间条 + 光标
struct CtaState {
  cta::Spec spec;
  Sent<CtaRequest> sent; // 上次发出的
  bool editing = false;  // 数值框编辑中 (spec 未定, 不发请求)
  Quote::Ref fit;        // x 视野所属的标的: 换标的即回全段, 只改设定保留缩放
  double x0 = 0, x1 = 1; // 三图 x 视野 (有效根下标)
  DayRange range;        // 区间条 (有根的日下标; 每帧由 x 视野定, 拖了反写视野)
  bool fit_y = true;     // 价格轴跟随视野内数据 (框选放大后 = 用框的 y)
  bool boxing = false;   // 价格图上框选进行中
  XZoom zoom;            // 净值 / 回撤图横向框选 (两图同画)
  int cursor = -1;       // 光标 (三图上可拖的竖线) 所在有效根 (−1 = 未放; 换标的重放)
  bool nav_log = true;   // 净值图 y 轴: log / 绝对
  struct Seg {           // 视野内指标 (中栏): 所属结果 + 根段 [i0, i1) → 持有 / 策略; 段 / 结果变了才重算
    const CtaResult *of = nullptr;
    uint32_t gen = 0;
    size_t i0 = 0, i1 = 0;
    cta::Stat hold, strat;
  } seg;
  struct Gate { // 估值线 (进请求; band 宽度随估值): 所属日脊 / 估值版本 → [日脊] 贵线 / 便宜线对收盘的倍数; 键变了才重建
    const void *spine = nullptr;
    uint64_t der = 0, roll = 0;
    std::shared_ptr<const std::vector<float>> up, dn;
  } gate;
};

// 篮子组 (指数 / 行业 / 概念) 右表的行过滤 (各页共用, 按组各一份): 只数 / 总市值 [亿元] ∈ [lo, hi] (hi 0 = 不限), |资金流入| ≥ flow (%; 0 = 不限);
// 设了的条件缺值 (未到 / 无新浪行情日) 即不过; 选中 / 展开行恒列
struct BasketFilter {
  int n_lo = 0, n_hi = 0;
  float cap_lo = 0.f, cap_hi = 0.f;
  float flow = 0.f;
};

// 当日四列 (NAV / FLOW 右表全四列, VAL 只数 / 总市值; 不随区间)
enum TodayCol : int { kTodayMembers,
                      kTodayCap,
                      kTodayTurn,
                      kTodayFlow };
inline constexpr int kTodays = 4;
// 篮子行 / 成分行的当日: [TodayCol] + 成交额 [亿元] (换手 / 流入悬停的分子分母); 因子 / 策略行 / 未到 → NaN; 成分行无只数
struct SheetToday {
  static constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
  double v[kTodays] = {kNaN, kNaN, kNaN, kNaN};
  double amount = kNaN;
};
// 一页右表一组的列与格 (每帧只过滤 / 排序 / 画): 键 = 列与格的全部来源, 变了才整组重填 (过滤 / 排序 / 选中不在键里)
struct LinesSheetKey {
  int g = -1;                  // 组
  uint64_t view = 0;           // 视图 gen (含派生 = 价格库发布: 行 / 近况 / 只数 / 总市值 / 成分 / 资金流历史日; 含当日尾 = 当日: 近况 / 当日四列 / 资金流当日)
  size_t infos = 0;            // 基本面档案数 (首次载入)
  std::vector<misc::Ymd> days; // 资金流段的日轴 (无资金流段 = 空)
  bool ends = false;           // 资金流段计入开收盘
  float font = 0.f;            // 字号 (格宽)
  uint32_t ink = 0;            // 字色 (主题)
  bool operator==(const LinesSheetKey &) const = default;
};
// 列 = 名之后各段依次的列 (名次方向 good: +1 高好 / −1 低好 / 0 = 不排); 名次 = 同列在表内两块 (组内行 / 成分行) 各自的截面名次
struct LinesSheet {
  std::vector<SheetCol> cols;          // [列]
  std::vector<int> good;               // [列] 名次方向
  std::vector<int> seg_n;              // [段] 该段的列数 (悬停按段分派)
  size_t R = 0;                        // 组内行数
  std::vector<int> at;                 // [表行] 行号: 组内行 [0, R) + 展开行在本组时其下的成分行 (成分组前 n_cons 行)
  std::vector<SheetCell> cells;        // [表行][列]
  std::vector<SheetToday> today;       // [表行] 当日 (过滤条 / 悬停)
  std::vector<std::vector<Flow>> flow; // 资金流段: [表行][日轴各日 + 合计] (悬停)
  size_t nc() const { return cols.size(); }
};

// 多选里带行情键的行至多几行: 各连分钟全史, 价格库留的另四份给单选标的 / 两处个股面板 (ASSET / Live) / 日内栏 0 轴的全A.等
inline constexpr size_t kQuotedPicks = Quote::PriceLib::kKeepMinutes - 4;
// 行选中 (LinesRow::id → 行情键; 默认空): 属于组合 of, 换组合 → 整份清空; 多选 (NAV / FLOW) = 选中文件, 改了即存
struct LinesPick {
  std::string of;
  std::map<std::string, Quote::Ref> rows[kPicks]; // [PickMode] 选中行 (kPickOne 至多一个; 多选里带行情键的至多 kQuotedPicks 行)
  std::string open;                               // 展开行 (篮子 / 账户; 至多一行, 各页同一份; 空 = 无)
  // 方式 m (kPicks = 全部) 选中的个股 (全局 id, 升序)
  std::vector<uint32_t> stocks(int m) const {
    std::vector<uint32_t> o;
    for (int k = 0; k < kPicks; ++k)
      if (m == kPicks || m == k)
        for (const auto &[id, ref] : rows[k])
          if (ref.is(Quote::kStock))
            o.push_back(ref.key);
    std::ranges::sort(o);
    o.erase(std::unique(o.begin(), o.end()), o.end());
    return o;
  }
};

// 行情页 (五页共用) 的 UI 态: 三级缓存 + 选中 / 区间 / 显隐 + 自选 + 叠加图档位 + CTA 设定
struct LinesState {
  Stage<LinesDerKey, LinesDerived> der;
  Stage<LinesLiveKey, LinesLive> live;  // 理想线的当日尾
  Stage<LinesRollKey, LinesRolls> roll; // VAL / MARGIN 标的的滚动分位
  Stage<LinesPctKey, LinesPct> pct;     // VAL / MARGIN 表格各格的末点
  Stage<LinesViewKey, LinesView> view;
  Stage<LinesSheetKey, LinesSheet> sheet[kPages]; // [LinesPage] 右表格
  LinesRange range[kPages];                       // [LinesPage] 区间 (各页一份; 视图按当前页的切)
  LinesPick pick;
  bool pick_loaded = false;       // 读过选中文件
  HoverSync<std::string> hover;   // NAV 主图 / 日内栏 / FLOW 图 ↔ 右表的悬停联动 (键 = LinesRow::id)
  bool watch_loaded = false;      // 读过自选文件
  std::vector<std::string> watch; // 自选键 (= 文件, 自选序; 改了即存)
  std::optional<Move> pool_move;  // 右表指数组拖定的池表移动 (pool_order 的位置; 由 TaskMarket 交 move_pool)
  int band_years = kBandYearsDef; // VAL / MARGIN 滚动窗 N (年; 右图例滑条, 两页同一份)
  int margin_on = kValRz;         // MARGIN 主图在画的口 (两口单选, 主图例切; −1 = 都关)
  WeighFlip flip;                 // VAL / MARGIN 估值换权重的篮子行 (右表权重钮切; 各页同一份, 不存盘)
  bool log_y = false;
  std::set<std::string> reveal;                                                   // 待在主图例里回默认显隐的线 ID (行刚选中; 画到时消费; 理想列显, 可成交列隐)
  std::string shown_key;                                                          // 上帧主图各线显隐 (进 fit 键)
  LinesFitKey fit_key;                                                            // 上次 fit 的键 (BeginPlot 没起来不记: 下帧照 fit)
  int cat[kPages] = {kGroupPool, kGroupPool, kGroupPool, kGroupPool, kGroupPool}; // [LinesPage] 右表类别条选中组 (RowGroup)
  BasketFilter filter[kBasketGroups] = {{}, {}, {.n_hi = 500, .flow = 5.f}};      // [BasketGroup] 默认: 指数 / 行业不滤, 概念 只数 ≤ 500 且 |流入| ≥ 5%
  bool intraday = true;                                                           // NAV 日内栏
  bool trades = true;                                                             // NAV 日内栏 / 主图的账户线叠成交点
  OverlayState overlay;                                                           // 叠加图 (日内栏 / FLOW) 与资金流段的档位
  CtaState cta;
};

// 自选文件 output/config/market/watch.json (GUI 线程读写; NAV 右表星列 / 右键增删): { "watch": [ "sw01.加", "BK0493.加", "600512.SH", … ] }
//   条目 = 自选键 (LinesRow::watch), 文件序 = 自选序 (新加的排末尾, 右表自选组原序下可拖动调); 与组合无关, 全局一份
std::vector<std::string> LoadWatch();                  // 文件不存在 = 空; 格式不对 → assert
void SaveWatch(const std::vector<std::string> &watch); // 原子替换

// 选中文件 output/config/market/ui.json (GUI 线程读写; NAV / FLOW 点行 / Clear / 换组合即存): { "portfolio": "<组合>", "nav": [ "pf_sw01_cap", "stk_123", … ] }
//   portfolio = LinesPick::of, nav = 多选的行 id (行情键读时由 RowRef 还原); 单选 / 展开不存
LinesPick LoadPick();                 // 文件不存在 = 空; 格式不对 → assert
void SavePick(const LinesPick &pick); // 原子替换

// GUI 线程每帧: 首次读自选文件 (有自选 → 各页右表类别条先选自选)
void SyncLinesWatch(LinesState &ui);
// 行情页 page (LinesPage). pf = 当前组合 (名 / 解析结果); fee = 费率 (冲击 + 税佣; 账的可成交线 / CTA 成本同一份); mk = 行情 (本帧已 frame; nullptr = AssetInfo 未建, 日内栏 / 指数行业近况 / 成分行当日空着;
// 本页要的个股全历史 / 分钟价登记给它); infos = 基本面档案 (成分行名 / 估值); cta = CTA 页的服务 (算 mk 价格库发布的分钟价, mk 空时同空);
// acct = 账户一侧的当日一路: 账户行的悬停 / 持仓 (成分 + 当日四列; 账户的全史 / 当日走 mk) / 成交点两档 (「交易」开时叠在日内栏 / 主图的账户线上).
// 返回值: 1 = Recompute (弃缓存重算), -1 = Cancel, 0 = 无
int RenderTabLines(int page, PortfolioService &svc, CtaService *cta, const PortfolioUIState &pf, LinesState &ui, const Fee &fee, Quote::QuoteHub *mk, const StockInfos &infos,
                   const Account::AccountHub &acct);

} // namespace GUI::Market