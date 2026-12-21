// Market 的行情页 Lines (NAV / VAL / MARGIN / FLOW / CTA, 左栏子页选): 一行一对线 (Line), 五页同一份派生 / 选中 / 区间 / 自选.
//   面向用户的口径 (各页的列 / 图 / 交互) 只在页表 kPageDefs 的页说明与各列表头说明 (lines/Common.hpp / lines/Sheet.cpp); 这里只记结构:
//   数据: lines/View.hpp 五级缓存 (派生 → 当日尾 / 滚动分位 / 末点分位 → 视图) + 右表一级 (区间无关的段整表填, 读视图的段随视图重填)
//   组合 (因子 / 策略两组的来源) 由 PortfolioBoxes.hpp 编辑; 篮子账不依赖组合 (all 标签库建好即算): 无组合时 NAV 只少因子 / 策略两组, 其余各页照常
//   横轴 (主图 / 叠加图 / CTA / 价格库同一编码): x = 日下标 · kSlots + 行末槽 (竞价并入首根), 刻度只到日
//   左栏 (PageLayout): 主图 + 区间条 (NAV 上方可叠日内栏) | 只一张叠加图 (FLOW) | CTA 三图 + 区间条 + 中栏; 右栏 = 右表 (各页同一骨架, 定宽)
//   选中 (PickMode): 多选 (NAV / FLOW, 落盘) | 单选标的 (VAL / MARGIN / CTA); 展开行 / 自选 / 估值换权重 / log 各页同一份, 区间各页一份
//   各图 ↔ 右表悬停联动 (kit/chart/HoverSync.hpp); 主图内容的历史部分 / 区间 / 页 / log / 24h / 显隐任一变才重 fit (LinesFitKey; 当日尾随快照动不算)
//   区间 = 视野所含的整日段 (ViewBar: 主图 / CTA 同一件, 视野为主, 区间条由它推出)
#pragma once

#include "alpha/app/PortfolioService.hpp"
#include "alpha/app/PortfolioState.hpp" // PortfolioState (当前组合)
#include "base/container/Reorder.hpp"   // Move (右表拖动调序)
#include "base/thread/Stage.hpp"        // 各级缓存
#include "disk/Disk.hpp"                // Node (右表序文件)
#include "features/pool/Basket.hpp"     // kGroupPool / kBasketGroups
#include "kit/chart/DayAxis.hpp"        // DayRange (区间条)
#include "kit/chart/HoverSync.hpp"      // 图 ↔ 右表悬停联动
#include "kit/table/Sheet.hpp"          // SheetCell (右表格)
#include "market/app/CtaService.hpp"    // cta::Spec / CtaRequest (CTA 页)
#include "market/app/MarketHub.hpp"
#include "market/gui/chart/Panel.hpp" // OverlayState (NAV 日内栏 / FLOW 页 / 资金流段)
#include "market/gui/lines/View.hpp"  // 派生 → 当日尾 / 滚动分位 / 末点分位 → 视图

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace market::gui {

using namespace alpha::engine;
using namespace quote;

// 主图 fit 键: 主图画的全部内容的历史部分 (所画各行的线 (持着) / 滚动分位 / 标的 / 区间; 当日尾随快照动不算) + 页 + log + 24h
// + 上帧主图例各线显隐; 与上次 fit 的不同 → 本帧 fit
struct LinesFitKey {
  std::vector<std::shared_ptr<const Line>> lines; // 所画各行 (画层序) 的两线
  uint64_t roll = 0;                              // 滚动分位 gen (VAL / MARGIN band)
  int pin = -1;                                   // VAL / MARGIN 标的 (行号)
  int d0 = 0, d1 = 0;                             // 区间
  int page = 0;                                   // LinesPage
  bool log = false;
  int clock = 0;     // ClockMode (NAV)
  std::string shown; // 上帧主图例各线显隐
  bool operator==(const LinesFitKey &) const = default;
};

// 主图的视野 + 区间条 (ViewBar: 视野吸附到整日, 区间 [d0, d1) = 日并集轴下标; 区间条把手吸附月初 / 末尾, 主图左上角档位 = 末日往前推一档; 日轴变 → 页的默认档)
using LinesRange = kit::ViewBar<kit::XView>;
// 日并集轴第 k 日的日界 (主图视野 / 区间条同一条)
inline double lines_edge(int k) { return day_edge(static_cast<size_t>(k)); }

// 行情页 (= Market 左栏 ASSET 之后的五个子页; 同一个右图例位; 类别条按页各一份; 页表 kPageDefs 见 lines/Common.hpp)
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

// CTA 视野内指标: 结果 (指针 + 代) × 根段 [i0, i1) → 持有 / 策略
struct CtaSegKey {
  const app::CtaResult *of = nullptr;
  uint32_t gen = 0;
  size_t i0 = 0, i1 = 0;
  bool operator==(const CtaSegKey &) const = default;
};
struct CtaSeg {
  cta::Stat hold, strat;
};
// CTA 估值线: 日脊 × 滚动分位 (gen; 含日轴 / 标的估值腿 / 窗长) → [日脊] 贵线 / 便宜线对收盘的倍数 (指针不变 = 请求不重发)
struct CtaGateKey {
  std::shared_ptr<const std::vector<base::Ymd>> spine;
  uint64_t roll = 0;
  bool operator==(const CtaGateKey &) const = default;
};
struct CtaGate {
  std::shared_ptr<const std::vector<float>> up, dn;
};
// CTA 页: 设定 (进请求; 标的 = kPickOne 那一行) + 三图同一 x 视野 + 区间条 + 光标
struct CtaState {
  cta::Spec spec;
  base::Sent<app::CtaRequest> sent;              // 上次发出的
  bool editing = false;                          // 数值框编辑中 (spec 未定, 不发请求)
  kit::ViewBar<kit::KeyedView<quote::Ref>> view; // 三图 x 视野 (有效根下标; 参数轨迹图只随它; 日内可缩) + 区间条 (有根的日下标); 键 = 所属标的: 换标的即回全段, 只改设定保留缩放
  int cursor = -1;                               // 光标 (三图上可拖的竖线) 所在有效根 (−1 = 未放; 换标的重放)
  bool nav_log = true;                           // 净值图 y 轴: log / 绝对
  base::Stage<CtaSegKey, CtaSeg> seg;            // 视野内指标 (中栏)
  base::Stage<CtaGateKey, CtaGate> gate;         // 估值线 (进请求; band 宽度随估值)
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
  double v[kTodays] = {kNaN, kNaN, kNaN, kNaN};
  double amount = kNaN;
};
// 一页右表一组的列与格 (每帧只过滤 / 排序 / 画; 同 ASSET 资产表两级: 整表 ⇄ 只重填一部分列):
//   键 = 区间无关的来源, 变了才整组重填; 读区间视图的段 (SegOps::part) 只随视图 gen 重填其列 + 名次 (过滤 / 排序 / 选中不在键里)
struct LinesSheetKey {
  int g = -1;                  // 组
  uint64_t der = 0, live = 0;  // 派生 gen (价格库发布: 行 / 近况 / 只数 / 总市值 / 成分 / 资金流历史日) / 当日尾 gen (当日: 近况 / 当日四列 / 资金流当日)
  size_t infos = 0;            // 基本面档案数 (首次载入)
  std::vector<base::Ymd> days; // 本页走势列的叠加图日轴 (OverlayAxis; 资金流段同一条)
  bool ends = false;           // 资金流段计入开收盘
  kit::SheetStyle style;
  bool operator==(const LinesSheetKey &) const = default;
};
// 格 (SheetGrid) 的列 = 各段依次的列 (星 / 名 / 权重钮不进格); 首段 = 走势 (同 ASSET 走势列: 格只占位, 线在 TabLinesState::spark 逐行按源留, 画到 / 排序到才算);
//   部分键 = 视图 gen (读区间视图的段的列重填); 名次 = 同列在表内两块 (组内行 / 成分行) 各自的截面名次
struct LinesSheet : kit::SheetGrid {
  std::vector<int> seg_n;              // [段] 该段的列数 (悬停按段分派)
  size_t R = 0;                        // 组内行数
  std::vector<int> at;                 // [表行] 行号: 组内行 [0, R) + 展开行在本组时其下的成分行 (成分组前 n_cons 行)
  std::vector<SheetToday> today;       // [表行] 当日 (过滤条 / 悬停)
  std::vector<std::vector<Flow>> flow; // 资金流段: [表行][日轴各日 + 合计] (悬停)
};

// 多选里带行情键的行至多几行: 各连分钟全史, 价格库留的另四份给单选标的 / 两处个股面板 (ASSET / Live) / 日内栏 0 轴的全A.等
inline constexpr size_t kQuotedPicks = quote::PriceLib::kKeep - 4;
// 行选中 (LinesRow::id → 行情键; 默认空): 属于组合 of, 换组合 → 整份清空; 多选 (NAV / FLOW) = 选中文件, 改了即存
//   选中文件 output/config/market/ui.json (GUI 线程读写; NAV / FLOW 点行 / Clear / 换组合即存): { "portfolio": "<组合>", "nav": [ "pf_sw01_cap", "stk_123", … ] }
//   portfolio = of, nav = 多选的行 id (一条目一行; 行情键读时由 row_ref 还原); 单选 / 展开不存
// 选中文件 ui.json 的形 (disk/Json.hpp): 组合 + 多选行 id; 右表列表的形 { "<field>": [ 行 id … ] }
struct PickFile {
  std::string portfolio;
  std::vector<std::string> nav;
  bool operator==(const PickFile &) const = default;
};
using ListFile = std::map<std::string, std::vector<std::string>>;
struct LinesPick {
  std::string of;
  std::map<std::string, quote::Ref> rows[kPicks]; // [PickMode] 选中行 (kPickOne 至多一个; 多选里带行情键的至多 kQuotedPicks 行)
  std::string open;                               // 展开行 (篮子 / 账户; 至多一行, 各页同一份; 空 = 无)
  mutable std::optional<PickFile> saved;          // 盘上那份
  void load();                                    // 文件不存在 = 空; 格式不对 → 删件, 空 (disk::load_json)
  void save() const;                              // 原子替换 (同盘上即不写)
  // 两种方式选中的个股 (全局 id, 升序)
  std::vector<uint32_t> stocks() const {
    std::vector<uint32_t> o;
    for (const std::map<std::string, quote::Ref> &m : rows)
      for (const auto &[id, ref] : m)
        if (ref.is(quote::kStock))
          o.push_back(ref.key);
    std::ranges::sort(o);
    o.erase(std::unique(o.begin(), o.end()), o.end());
    return o;
  }
};
// 右表人定序的一份列表 (GUI 线程读写, 改了即存; 与组合无关, 全局一份; 与选中文件同一写法 { "<field>": [ … ] }, 一条目一行; 条目 = 行 id, 同选中文件):
//   自选 watch.json { "watch": [ "pf_sw01_cap", "stk_123", "fx_HSI", … ] }: 文件序 = 自选序 (星列 / 右键增删, 新加的排末尾; 右表自选组原序下可拖动调)
//   外盘自选 foreign_watch.json { "foreign_watch": [ … ] }: 外盘各标签的菱形列加入 / 移出 (只记成员, 显示照品种表序; 由此再星标进全局自选)
//   其余各组的行序固定 (外盘 = 品种表序), 不落盘
struct LinesList {
  disk::Node file;
  const char *field;
  std::vector<std::string> v;
  mutable std::optional<ListFile> saved; // 盘上那份
  void load();                           // 文件不存在 = 空; 格式不对 → 删件, 空 (disk::load_json)
  void save() const;                     // 原子替换 (同盘上即不写)
  bool has(const std::string &k) const { return std::ranges::find(v, k) != v.end(); }
  void flip(const std::string &k);                       // 加入 (排末尾) ↔ 移出, 即存
  void move(const std::string &a, const std::string &b); // a 挪到 b 的位置 (其间的顺移), 即存
};

struct PlotMemo; // 主图跨帧件: 各线的抽稀点 / 上帧图例矩阵 (lines/Plot.cpp)
// 行情页 (五页共用) 的 UI 态: 各级缓存 + 选中 / 区间 / 显隐 + 自选 + 叠加图档位 + CTA 设定
struct TabLinesState {
  base::Stage<LinesDerKey, LinesDerived> der;
  base::Stage<LinesLiveKey, LinesLive> live;  // 理想线的当日尾
  base::Stage<LinesRollKey, LinesRolls> roll; // VAL / MARGIN 标的的滚动分位
  base::Stage<LinesPctKey, LinesPcts> pct;    // VAL / MARGIN 表格各格的末点
  base::Stage<LinesViewKey, LinesView> view;
  kit::SheetStage<LinesSheetKey, uint64_t, LinesSheet> sheet[kPages]; // [LinesPage] 右表格
  SparkCol spark[kPages];                                             // [LinesPage] 右表走势列
  ClockCache clock;                                                   // NAV 主图的墙钟横轴 (日并集轴 × ClockMode 的折叠)
  LinesRange range[kPages];                                           // [LinesPage] 区间 (各页一份; 视图按当前页的切)
  bool loaded = false;                                                // 读过选中文件与两份列表 (首帧)
  LinesPick pick;
  LinesList watch{disk::WatchFile, "watch"};                        // 自选
  LinesList foreign_watch{disk::ForeignWatchFile, "foreign_watch"}; // 外盘自选
  kit::HoverSync<std::string> hover;                                // NAV 主图 / 日内栏 / FLOW 图 ↔ 右表的悬停联动 (键 = LinesRow::id)
  int fcat = 0, fsub = 0;                                           // 外盘组两级标签: 一级 (0 = 外盘自选, 余 = 类型一级按品种表序) / 二级 (该一级下的二级按品种表序)
  std::optional<base::Move> pool_move;                              // 右表指数组拖定的池表移动 (pool_order 的位置; 由 TaskMarket 交 move_pool)
  int band_years = kBandYearsDef;                                   // VAL / MARGIN 滚动窗 N (年; 右图例滑条, 两页同一份)
  int margin_on = kValRz;                                           // MARGIN 主图在画的口 (两口单选, 主图例切; −1 = 都关)
  WeighFlip flip;                                                   // VAL / MARGIN 估值换权重的篮子行 (右表权重钮切; 各页同一份, 不存盘)
  bool log_y = false;
  bool nav_lg_open = false;                                                                                                                                       // NAV 主图例展开 (净 / 毛与夏普列; 折起只留年换手)
  std::set<std::string> reveal;                                                                                                                                   // 待在主图例里回默认显隐的线 ID (行刚选中; 画到时消费; 理想列显, 可成交列隐)
  std::string shown_key;                                                                                                                                          // 上帧主图各线显隐 (进 fit 键)
  LinesFitKey fit_key;                                                                                                                                            // 上次 fit 的键 (BeginPlot 没起来不记: 下帧照 fit)
  std::shared_ptr<PlotMemo> plot;                                                                                                                                 // 主图跨帧件
  int cat[kPages] = {features::pool::kGroupPool, features::pool::kGroupPool, features::pool::kGroupPool, features::pool::kGroupPool, features::pool::kGroupPool}; // [LinesPage] 右表类别条选中组 (RowGroup)
  BasketFilter filter[features::pool::kBasketGroups] = {{}, {}, {.n_hi = 500, .flow = 5.f}};                                                                      // [BasketGroup] 默认: 指数 / 行业不滤, 概念 只数 ≤ 500 且 |流入| ≥ 5%
  bool intraday = true;                                                                                                                                           // NAV 日内栏
  bool trades = true;                                                                                                                                             // NAV 日内栏 / 主图的账户线叠成交点
  OverlayState overlay;                                                                                                                                           // 叠加图 (日内栏 / FLOW) 与资金流段的档位
  CtaState cta;
};

// 行情页 page (LinesPage); 首帧读选中文件与三份列表 (读回的选中行回默认显隐; 有自选 → 各页右表类别条先选自选; 外盘组行序补齐品种表). pf = 当前组合 (名 / 解析结果); fee = 费率 (冲击 + 税佣; 账的可成交线 / CTA 成本同一份); mk = 行情 (本帧已 frame;
// 本页要的个股全历史 / 分钟价登记给它; 账户行的悬停 / 持仓 (成分 + 当日四列) / 成交点两档 (「交易」开时叠在日内栏 / 主图的账户线上) 取本帧 Today::extra.account);
// infos = 基本面档案 (成分行名 / 估值); cta = CTA 页的服务 (算 mk 价格库发布的分钟价).
// 返回值: 1 = Recompute (弃缓存重算), -1 = Cancel, 0 = 无
int render_tab_lines(int page, alpha::app::PortfolioService &service, app::CtaService &cta, const alpha::app::PortfolioState &pf, TabLinesState &ui, const rule::Fee &fee, app::MarketHub &mk, const data::asset::StockInfos &infos);

} // namespace market::gui