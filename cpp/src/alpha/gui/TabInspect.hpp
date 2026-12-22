// Alpha→Inspect: 单因子展示页. 对象 = Factors 页表格里点行高光的那一个 (FactorView::anchor); 数据 = app::InspectService
// 对它算出的一级 Row[H][T] (沿时间) + 二级 HoldStat (每持有期).
//
// 布局: 顶部 2:1 两栏. 左 = 头信息 (◂ ▸ 按表的显示序切相邻有效权重 / 中文名 英文名 / 口径 / 规范串 (按语法着色, 按词折行) / note) + 控件行 (只改怎么画, 不发请求:
//   ◂ Hold ▸ 周期名 hold_name + 开 / 清仓 hold_pts (时点 / 价分色; 箭头循环切, 不用下拉; Hold 与 Factors 页同一个) + 口径 toggle (超额 | 绝对: 左上分层与右上 K 线同一个) + 窗口滑条) + 作用域行 (样本内 / 外切换 (按钮名即当前一侧, 分色) + 池显示名 / 评估期 / 规模
//   + Recompute / Cancel) + 状态行 (进度 + 消息, 长消息栏内折行); 右 = 选定持有期的 stat 面板
//   (hold_stat_panel: 按组分列, 定义 / 着色与因子表同一份).
//   整页 (头部文字 + 四图) 画的是**现结果**的因子: 切因子后服务不清旧 result, 旧的继续画, 头部标 "→ 新因子 (计算中…)", 新结果发布时一次性覆盖, 不闪
//   成本只进期限结构 (右下): 分层 / IC / 顶部 stat 全是毛价格收益 (与 Factors Run 同), 拿来看分层 / 拟合形状; 成本与仓位映射另做.
//   服务一次算出毛口径一级 Row[H][T] + 二级 HoldStat[H] + 各持有期的换手流水 TurnStat[H] (各金额段同一份量 + 各段冲击), 换 Hold / 超额|绝对 / 改费率都只是切片
//   (UI 读结果快照派生 / 现算), 不发请求, 零延时
// 下面 2×2 四图 (各图细框, 无轴名, 刻度在图外小一号 (lib/kit/chart/Chart.hpp ThinPlot); 轴义见标题 / 悬停):
//   左上 分层滚动对数累计 (1×3 子图共 y 轴, 无缝相接, 刻度 %): 左 5/7 时序 = 20 组沿交易日的 前 W 日 Σ ln(1 + 日收益) 按 W 日复利年化 (ann_log)
//        (InspectResult::nav 日收益; W = 控件行窗口滑条 (交易日, 对数刻度), 起点前不足 W 日按 0 补; W 拉满 = days → 从起点的对数累计:
//        全部线同一系数 → 线间差 / 斜率比不变, 匀速 = 直线, 末点 = 全段对数年化; W < days 时图上淡色带标出光标日的窗口 [光标 − W, 光标];
//        拖滑条只做前缀差 (HoldDer::lay_cum), 不发请求;
//        净值引擎 Realize: 每个开仓行开 1/h̄ 一批 (择时口径只调仓时刻那行), 收益在平仓行实现; 可成交 / 顺延在标签里; 控件行 口径 选 超额 e = lv − market | 绝对 lv;
//        组号 / 秩按权重的方向读 (反向 = 组倒序, 秩 kRankMax − r16): G20 恒是做多端).
//        分层 / LS 同一口径同一 y 轴 (不平移; LS = ½ (G20 − G1), 与单组同一资金尺度), y 范围按显示的线定 (
//        图例 (对仗 Portfolio, 逐列定宽): "LS 100%" (顶底 = 整组) / "LS 50%" … + 全段对数年化 + 夏普 + 年换手 (三项恒为全段, 不随窗口);
//        夏普 = 日收益年化 Sharpe; 年换手 = 该级两端 Δw 换手 (InspectResult::turn[hold].lv[级] → turn_ann); LS 随模式: 超额 = 两端超额之差的一半, 绝对 = 两端原值之差的一半; 两模式换手同一份). 分层色 = G1 冷蓝 / G20 暖橙, 中心中性灰, 线性底坡 + 两侧反向 tanh 台阶: 边上 2 组近全色, 第 3 组过半, 再往里渐淡到中心灰 (单调)
//        尾部 (Stat Row::tail): G20 / G1 内更极端的 50% / 20% / 5% 再各一条分层线 (饱和顶 / 底色, 越极端越细) + 一条尾部 LS
//        (白, 越极端越细); 相邻尾部分层线之间填淡色带 (G20↔50% / 50%↔20% / 20%↔5%, 越极端越重), 底侧同;
//        一级一个图例项 ("LS 50%" …, 列与 LS 100% 对齐) 管该级分层 + 色带 + LS, 默认隐藏; y 范围只按显示的簇合成, 开关图例即重贴
//        时序上一条可拖光标 (cursor_day, 锚在交易日边界, 双击落点, 默认末日; 与右上 K 线共享, 拖哪边另一边同步; 不做 hover 列表)
//        中 1/7 光标日截面 = 各组左图线在光标日的值 (与左图同一量) 的横柱, 按组号在 y 范围里均匀排
//        (G1 下 … G20 上), x 范围随显示中的柱 (图例 / 光标) 自动贴满;
//        柱色按组号 (与左图同一组色, 两边对得上), 柱长非单调处一眼可见
//        右 1/7 光标日窗口分布 = 各组在截面柱同一窗口 [光标 − W, 光标) 内的日收益 (nav, 与左图同一份样本) 的横向箱须, 逐槽与截面柱对齐:
//        细须 P1–P99 / 粗须 P5–P95 / 箱 P25–P75 / 中位 / 均值 (%, 不折年; x 轴 0 恒居中, 左右尾直接可比); 看各组是否靠少数几天的长尾撑起;
//        截面柱与分布两栏同一张悬停卡 (组 · 窗口年化 · 日收益的均值 / 中位 / 分位 / 极值 / 偏度 / 峰度); 三图双击都回默认视野
//   右上 资产 K 线 (因子具体怎么交易的; 对仗 OrderFlow 的图 2): 头行一条资产轴 + 下面选中资产的分钟 K 线.
//        R(t) = r16(x) / kRankMax ∈ [0,1] (CS = 截面秩, TS = 自身分位; 与组号同向: 1 = G20 侧), 色 = lerp(G1 蓝 → G20 橙)
//        资产轴: 光标日池内 (截面门控 g) 资产的日内均 R 降序 (左 = G20 侧), 一资产一格, 格色 = R 组色; 光标 (按下即选, 按住拖动连续换 / ◂ ▸ 步进)
//        选资产, 选中沿全局 id 粘住 (拖光标只换序不换资产, K 线不重载); 未选 / 换池轴 → 光标日 R 最高者 (无池内资产 → 全区间有效刻
//        最多者), 结果一到就有 K 线
//        K 线: 选中资产沿全部交易日的分钟 OHLC (KlineService 逐日流式, 画已发布前缀, 不等全载), 每根色 = 持仓 R(t−1) 组色 (R(t) 在第 t 根收尾才可知); 池外段 (出 CS 池 /
//        当日无成交, 秩不入评估, valid% 也不计) 用不看池的秩 (rx_all) 淡色显示, 因子无输出 = 暗灰; 蜡烛一律实心.
//        价随控件行口径 (与左上分层同一个开关), 都是前复权 (末日 = 原价, 跨日按前收拼接, 除权日无缺口):
//          超额 = 个股 ÷ 池等权逐行指数 I (同一流里现算: 池内有成交资产逐行收益的等权均值复利; 与标签的池基准同为"池内等权", 但按蜡烛 close 逐行, 不按持有期记账):
//                 o / I(t−1), h l c / I(t) (实体 = 该根超额, 高低夹住实体), 再 × I(末根) 使末根 = 前复权价; 蜡烛走势 = 截面秩所预测的相对池收益. 不叠指数线 (按定义恒平)
//          绝对 = 前复权蜡烛 + 下两条指数线
//        换资产 → x 保留 zoom, y 按窗口内蜡烛重贴; 换结果 / 双击 → x 复位到全段历史 (不按个股上市区间); 光标 = 与左上图同一个 cursor_day (同色, 锚在日边界), 光标日染淡色竖带
//        叠加 池等权指数线 (绝对口径; 同一个 I): 每帧按视野内个股首根蜡烛重锚 (该刻指数 = 该根 close), zoom / 平移跟着对齐; 显示时参与 y 贴合 (开关图例即重贴)
//        (默认隐藏, 点图例显; 带着全区间历史, 看不出近期)
//        再叠加滚动重锚指数线 (绝对口径; 青, 默认显), L = 5 天 (周级): line_t = EMA_L(P)_{t−L} · exp(EMA_S(log(I_t / EMA_L(I)_{t−L}))),
//        P = 个股 close 前值填充到分钟格, I = 指数, S = 10 分钟; = "个股若跟着指数近期走应在的价", 自发贴住蜡烛, 蜡烛 − 线 = 个股相对指数的近期偏移. UI 现算, 不发请求
//        再叠加累计 rIC (右轴, 默认显): 当前 Hold 的逐行 rIC 沿全部行累加 (非 ok 行持平), 右轴贴合视野内这段; 斜率 = 该段因子有效性, 与蜡烛对着看.
//        线色按回撤渐变: 新高 = 蓝, 回撤越深越红 (√(回撤 / 全段最大回撤))
//   左下 两半对仗 (同一张 plot_dist): 左 rIC 分布 = 逐行 rank IC (ok 行) → KLL → PDF (与顶部 stat 同一组样本); 右 因子分布 = 池内有效格的 alpha
//        → KLL → 截尾 PDF. 各带 PDF 光滑拟合 (λ 自适应 sd) / mean / 时序背景 (rIC(t) | 截面均值 alpha(t)); 右半另按组边界竖切分组 (G1~G20 组色)
//   右下 两半 (各层同形; 日层只一行 = 收盘建仓那一点):
//        左 调仓缓冲热力图: 选定 Hold 的全部本 (横 = 缓冲率 N, 纵 = 持仓率: 持秩前 1 / 2 / 5 / 10 / 20 / 40 / 60 / 80%, 自上而下), 与因子表 buf~ 同一份 buf_grid 与版式;
//           头行只有指标单选按钮; 悬停格 = 该本的建仓 / 清仓规则 + 账; 定尺寸子窗, 不撑宽本格
//           指标四选一 (年换手 / 毛多头 / 净多头 / 持仓只数; 成本 = Config 口径段与费率), 色 = 毛 / 净多头以 0 为中性 (±30% 饱和, 正红负绿), 年换手 / 持仓只数 (恒正) 中性 → 红 (按本图最大值), 日均持仓不足 kBufMinHold 只暗灰,
//           框 = 最优本 (净多头); 涨跌停都不交易; 锚点型 Hold 从不交接, 各列同一份; 来源同期限结构
//        右上 期限结构 (见下), 右下 日内 rIC: 当前 Hold 全部开仓行的逐行 rIC 按行号沿全部交易日取均值 (只计 ok 行) → 因子一天里哪些时刻有效;
//           择时口径 (Table.hpp timed: CS × 日内层) 取均值最高的那行作调仓时刻 (高亮), 整页其余各图与 stat 都只在该时刻调仓 (每日一批; 服务一遍算完);
//           点有值的柱 = 把当前 Hold 的调仓时刻钉到该行 (TabInspectState::pin, 框 = 钉住的柱), 进请求 key 即自动重算; 再点钉住的柱 / 控件行「自动」= 回日内 rIC 最高;
//           Factors 页 采样: 手动 时改跟它 (在那一行开仓的持有期都钉它, 框 = 它), 本页不手点; 日内 rIC 本身恒看全部开仓行, 不随钉的变;
//           横轴 = 钟点 (09:15–15:00 连同午休), 底色分出 开盘集合竞价 / 开盘撮合 / 连续竞价 / 午休 / 收盘集合竞价; 一行一柱落在行末时刻 (宽 = 行长, 封顶横轴的 1/40);
//           TS 口径另叠 G20 / G1 各时刻的平均占用率 (Y2 %): 时序分位的端组随日内时刻挤满 / 挤空, 只看 IC 会漏
//        期限结构: 全部持有期 (1m … T+20) 的 多空 (= ½ (做多端组超额 + 做空端组的 −做多超额)) / 缓冲多头 (该段净多头最优的调仓缓冲本)
//        均值折线 (PCHIP 圆滑) → 这个因子预测哪个频段; y 轴 0 恒居中 (半幅随可见线).
//        两线 × (毛 + 全部金额段) 一次画全 (无冲击淡, 有成本深), 图例 = 右下矩阵 (行 = 多空 / 缓冲多头 / 池均, 列 = 金额段; 点格 / 行头 / 列头切), 默认只显 无冲击 + 首个金额段;
//        另画池均线 ("池均 无冲击" = InspectResult::pool_ann: 池等权做多的绝对算术年化, 随结果算一次). 口径 = 全库全时刻池化 (Σ 组内超额 / Σ 组样本数), 不是逐资产.
//        净线 <amt>w = 毛 − 该本该持有期的均摊换手成本 (成本都使线下移; 账目同一式 pnl: 多空 = 两端均的流水, 缓冲多头 = 该本的流水).
//        TurnStat[h] = Stat 账集流水 (Book.hpp), 与 Run 同一份 book_rows: 两端按 Δw, 两侧各付成本模型在价点的 <amt>w 冲击及
//        Config 费率 (冲击 + 税佣), 原值扣, 不被截面去均值吃掉), UI 现算. 毛用 HoldStat:
//        Inspect 算过用算的, 没算过用 Factors 表里 (stat: 毛 + 换手流水, 同一份 TurnStat) 的, 所以进页即有
// 触发: 高光因子 (文件 / 规范串 / 作用域) 或钉住的调仓时刻变 且 服务空闲 → 自动起算 (auto_inspect, Factors / Inspect 两页都每帧调: 在 Factors 页点行
//   即开算, 不等切页; 缓存命中只补特征); Recompute 按钮 = 弃缓存整体重读.
#pragma once

#include "alpha/app/InspectService.hpp"
#include "alpha/app/KlineService.hpp"
#include "alpha/gui/FactorView.hpp"
#include "alpha/gui/Layers.hpp"
#include "lib/base/thread/Stage.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

namespace alpha::gui {

// 从结果快照派生, 四级对仗: 结果 → 持有期 → 光标日 → 资产 (各级键含结果 gen, 选项变才重算)
// 结果级 (与持有期无关)
struct ResDer {
  std::vector<float> occ_top, occ_bot; // [S] TS 口径: 各行池内有效格落 G20 / G1 (所评方向) 的占比沿交易日的均值 (无样本 NaN); CS 口径空 (恒 1/20)
  int fallback = -1;                   // 全区间池内有效刻最多的资产 (池轴下标; −1 = 无一有效格): 光标日无池内资产时的默认
};
// 持有期级: 分层 / LS 线 (alpha/gui/Layers.hpp) + K 线叠加 / 日内 rIC
struct HoldDer : layers::LayerDerived {
  std::vector<float> ic_series; // 逐行 rank IC (ok 行, 时序) = ic_agg 的样本; 左下左半背景
  std::vector<float> ic_cum;    // [T] 逐行 rank IC 累计 (非 ok 行持平): 右上 K 线右轴叠加
  std::vector<float> ic_dd;     // [T] ic_cum 距此前最高 (含起点 0) 的回撤 ≥ 0: 累计线着色
  float ic_dd_max = 0.f;        // ic_dd 全段最大值 (着色归一)
  std::vector<float> tod_ic;    // [S] 全部开仓行的逐行 rank IC 按行号 (t mod S) 沿交易日的均值 (InspectResult::tod_ic; 无样本 NaN): 右下 日内 rIC
  int tod_row = -1;             // 择时口径的调仓时刻 (HoldStat::row; −1 = 每行一批)
};
// 光标日级: 资产轴
struct DayDer {
  std::vector<int> order;    // [n] 池轴下标 (日内均 R 降序, 左 = G20 侧)
  std::vector<uint32_t> gid; // [n] 对应全局 id
  std::vector<float> r;      // [n] R ∈ [0,1]
};
// 资产级: 选中资产的 R(t); 本级 gen = 其 K 线流的请求代 (KlineRequest::gen ⇄ KlineStream::pub)
struct AssetDer {
  std::vector<float> r;     // [T] 池内秩 R ∈ [0,1], < 0 = 池外 / 无值
  std::vector<float> r_all; // [T] 不看池的秩 (池外段靠它淡色显示), < 0 = 因子无输出
};
// 滚动重锚指数线 (K 线流已发布前缀上现算; 与流里的蜡烛同为后复权价位)
struct RefLine {
  int t0 = 0, t1 = 0;      // 定义域 [t0, t1): t0 = 首根有效蜡烛 + L, t1 = 已发布日数 × seg
  std::vector<float> line; // [T], 定义域外无意义
};

struct TabInspectState {
  bool absolute = false;                 // 口径 (左上分层 + 右上 K 线): 超额 (false) | 绝对 (true)
  int cursor_day = -1;                   // 左上时序的光标日 (0 = 起点 … days = 末日); -1 / 越界 → 末日. 右侧截面柱按它取值
  int window = 0;                        // 左上滚动窗口 (交易日); 0 / ≥ days = 全段
  BufMetric buf_metric = BufMetric::Net; // 右下调仓缓冲热力图的指标
  std::string last_key;                  // 上次发出的请求 key (取消后自动起算不反复重起)
  rule::HoldRows pin;                    // 日内 rIC 上手点的调仓时刻 (择时口径; 各持有期, −1 = 取日内 rIC 最高); 进请求 key, 点了即自动重算; 采样手动时让位于它
  std::string pin_of;                    // pin 所属 (锚点行 × 池 × 层); 换了即清空
  bool oos = false;                      // 样本外 (InspectAsk::oos); 进请求 key, 切了即自动重算
  // 派生四级 (+ K 线流上的重锚线)
  base::Stage<uint64_t, ResDer> by_res;                          // 键 = 结果 gen
  base::Stage<std::tuple<uint64_t, int, bool>, HoldDer> by_hold; // 键 = (结果 gen, Hold, 绝对)
  base::Stage<std::tuple<uint64_t, int>, DayDer> by_day;         // 键 = (结果 gen, 光标日)
  base::Stage<std::tuple<uint64_t, int>, AssetDer> by_asset;     // 键 = (结果 gen, 池轴下标)
  base::Stage<std::tuple<uint64_t, size_t>, RefLine> by_ref;     // 键 = (K 线代 = by_asset.gen, 已发布日数)
  // ---- 右上 资产 K 线 ----
  uint32_t asset_gid = ~0u; // 选中资产 (全局 id; ~0u = 未选 → 光标日 R 最高者); 跨结果经 read_scope.axis.sub_of 找回, 不在 A 轴内 → 重选
  bool ax_scrub = false;    // 在资产条上按下且未松开: 每帧选中鼠标所指格
  uint64_t kline_x_res = 0; // x 视野已复位到全段的结果 gen (换结果 → 复位; 换资产保留 zoom)
};

// 自动起算 (Factors / Inspect 两页都每帧调, 不管哪页在前: Factors 页点行高光即起算): 锚点是有效权重 且 服务空闲 且 请求 key (因子 / 作用域)
// 与现结果和上次请求都不同 → 返回该行的起算 (不重读; 调用方 make_inspect_req + request)
std::optional<app::InspectAsk> auto_inspect(app::InspectService &isvc, const FactorView &v, TabInspectState &ui, const FactorsUIContext &ctx);

// 返回本帧手动发的起算 (Recompute); Cancel 就地 isvc.request_cancel(). v 非 const: 页内 ◂ ▸ 切锚点, Hold 两页同一个.
// ksvc: 右上 K 线流 (页内按资产级派生直接 request, 不经返回值)
std::optional<app::InspectAsk> render_tab_inspect(app::InspectService &isvc, app::KlineService &ksvc, FactorView &v, TabInspectState &ui, const FactorsUIContext &ctx);

} // namespace alpha::gui
