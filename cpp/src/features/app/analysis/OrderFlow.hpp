// OrderFlow — GUI OrderFlow tab 数据面: 三路发布物 (worker 建, GUI 读) + GUI 态 (UI)
//
// 主库 = 图1 VWAP / 候选轴所在库 (Lob 或 Bar 档皆可); 图2 日轴 = all + overlay 各库落盘日的并集, 各库画各自有的日
// 三路只有形状 + 查询, 构建全在 OrderFlowService 的同名 lane:
//   Min   (图2, 网格 L_1min) 单资产全日轴: all Bar 库日 K 底图 + overlay (≥ L_1min 的任意 ColRef; 分钟 K 也是 overlay)
//           分批流式, PrefixPub 单调前缀发布: 数组满容量预留后只 push_back → data() 恒稳定, GUI 画已发布前缀
//   Sec   (图1, 网格 L_sec)  单 (day, asset): 日文件逐笔重放订单簿 → 秒级盘口 + 全簿热力图 + overlay (尾挂主库 vwap); Latest 整件发布
//   Pick  锚点日全资产 PIT 状态 → GUI 资产筛选; Latest 整件发布
//   三路同一判据 = 发布代追上请求代 (Min: prefix(gen).ready / Sec · Pick: result->gen == gen); 未追上时 Sec / Pick 旧件照画
// overlay 两图同构 (Overlay): 点 = 尾部对齐 (行 emit 时刻), x = 日起点 + 网格行 (行末秒 − 1)
//   (细于网格的源每格留最后一个有效行). 各源按自己的 (库, 层) 读、按 column_set 门控 (与分析页同一 IO 契约)
// UI = GUI 线程私有, 按图分组 min / sec / pick: 期望态 Want (键变 → gen++ → request) + 视图态 + 渲染缓存 Stage (键变才重建)
// 买卖对仗 = 下标 Side (Bid / Ask), 不写两份: 一档价 best[s] / 深度累计 cum[s] / 内沿 edge[s]
#pragma once

#include "data/engine/asset/Event.hpp"          // EventMarks
#include "features/engine/schema/Levels.hpp"    // ColRef / LibId / LibMask (稳定层, 不依赖字段表)
#include "features/engine/schema/TimeIndex.hpp" // kLSecRows / kL1minRows (稳定形状常量, 不依赖字段表)
#include "lib/base/thread/PrefixPub.hpp"
#include "lib/base/thread/Progress.hpp"
#include "lib/base/thread/Service.hpp" // Latest
#include "lib/base/thread/Stage.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/rule/Sec.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <optional>
#include <set>
#include <span>
#include <tuple>
#include <utility>
#include <vector>

namespace data::asset {
struct Item;
}

namespace features::app {

namespace orderflow {
inline constexpr size_t kSecCap = kLSecRows;          // ~15300 秒/日 (图1 X 跨度)
inline constexpr size_t kMinCap = kL1minRows;         // ~255 分钟/日 (图2 每日 X 跨度)
inline constexpr size_t kMaxFeatures = 8;             // overlay 特征多选上限 (两图同限)
inline constexpr size_t kMaxLines = kMaxFeatures + 1; // overlay 线上限 (选中 + 图1 尾挂 vwap)
inline constexpr float kTickSize = 0.01f;             // 最小价位 (元)

// 热力图阈值 (log10 元): 滑条区间 / 显示精度 (= 自动阈值直方图分辨率) / 无数据兜底
inline constexpr float kHeatmapLogThrMin = 3.0f; // 1千元
inline constexpr float kHeatmapLogThrMax = 7.0f; // 1千万元 (满色)
inline constexpr int kHeatmapLogThrBins = 40;
inline constexpr float kHeatmapLogThrStep = (kHeatmapLogThrMax - kHeatmapLogThrMin) / kHeatmapLogThrBins; // 0.1
inline constexpr float kHeatmapLogThrDefault = 5.0f;                                                      // 10万元

// 日内时段边界 (L_sec 秒下标): 开盘竞价 [0,600) / 盘前5分钟 [600,900)
// / 连续竞价 [900,15120) / 收盘竞价 [15120,15300)
inline constexpr size_t kSegAuctionOpenEnd = rule::aclock::fold(rule::aclock::kOpenMatch, rule::aclock::kOpenCall);    // 600
inline constexpr size_t kSegPreopenEnd = rule::aclock::fold(rule::aclock::kAmOpen, rule::aclock::kOpenCall);           // 900
inline constexpr size_t kSegAuctionCloseBegin = rule::aclock::fold(rule::aclock::kCloseCall, rule::aclock::kOpenCall); // 15120
static_assert(kSegAuctionOpenEnd == 600 && kSegPreopenEnd == 900 && kSegAuctionCloseBegin == 15120);
inline constexpr std::array<size_t, 3> kSegBounds = {kSegAuctionOpenEnd, kSegPreopenEnd, kSegAuctionCloseBegin};
} // namespace orderflow

// Want — 期望态 → 请求代: 键变 (或未发过) → gen++, 调用方随即 request; 发布面以 gen 配对
template <class K>
struct Want {
  std::optional<K> key;
  uint32_t gen = 0;
  bool set(const K &k) {
    if (key == k)
      return false;
    key = k;
    ++gen;
    return true;
  }
};

struct OrderFlow {
  // 两侧下标 (买卖对仗)
  enum Side : size_t { kBid = 0,
                       kAsk = 1 };
  template <class T>
  using PerSide = std::array<T, 2>;

  // ==========================================================================
  // Overlay — 一图的特征 overlay (两图同构): 各线的列 + 点集 + 已发布点数 / 值域
  //   worker: begin (换代) → put (追加; 同 X 覆盖留末个, 值域累加) → publish (值域 relaxed, 点数 release)
  //   GUI:    count (acquire) 之内的点可读; y_lo / y_hi 随之
  // ==========================================================================
  struct Overlay {
    struct Line {
      std::vector<double> x, y;   // 只含有效点 (哨兵 / NaN 跳过)
      float lo = 0.0f, hi = 0.0f; // worker: 本代至今值域
      std::atomic<size_t> n{0};   // 已发布点数
      std::atomic<float> pub_lo{0.0f}, pub_hi{0.0f};
    };
    std::vector<ColRef> refs; // [size()] 各线的列 (legend / 轴分流 / 配色按此取)
    std::array<Line, orderflow::kMaxLines> line;

    size_t size() const { return refs.size(); }
    size_t count(size_t i) const { return line[i].n.load(std::memory_order_acquire); }
    float y_lo(size_t i) const { return line[i].pub_lo.load(std::memory_order_relaxed); }
    float y_hi(size_t i) const { return line[i].pub_hi.load(std::memory_order_relaxed); }

    void begin(std::vector<ColRef> cols);
    void put(size_t i, double x, float v);
    void publish();
  };

  // ==========================================================================
  // Min (图2) — 单资产全日轴: K线 + overlay; 进度 done/total = 天
  // ==========================================================================
  struct Min : base::Progress, base::PrefixPub {
    enum Ohlc : size_t { kOpen = 0,
                         kHigh,
                         kLow,
                         kClose }; // 与 K 线列 kKOpen 起四列同序 (读计划固定列)

    std::vector<base::Ymd> dates;            // 日轴: 库集各库落盘日的并集 (库集变了随之重扫; 发布代配对期间稳定)
    std::vector<double> x;                   // K线 (all Bar 库日 K) 有效行: x = day_x(日) + 该行所跨分钟的中点 (日 K = 日中)
    std::array<std::vector<double>, 4> ohlc; // [Ohlc] 与 x 1:1
    double half_width = 0.0;                 // 一根 K 线半宽 (X 单位; 换代时随 OHLC 层定)
    Overlay feature;                         // 与 K线同 X 网格

    // 坐标换算 (纯算术; dates 读取需发布代配对)
    static size_t day_of(double gx) { return static_cast<size_t>(gx) / orderflow::kMinCap; }
    static double day_x(size_t d) { return static_cast<double>(d * orderflow::kMinCap); }
    base::Ymd date_of(double gx) const {
      const size_t d = day_of(gx);
      return d < dates.size() ? dates[d] : 0;
    }
  };

  // ==========================================================================
  // Sec (图1) — 单 (day, asset) 秒级盘口重放结果
  // ==========================================================================
  struct Sec {
    // 热力图 (全簿): 逐有效秒全部可见价位 → 按价位合并矩形 (额不变则延长; 时段边界处断开, 矩形不跨段)
    struct Heat {
      struct Rect {
        uint32_t t0, t1; // [t0, t1) 秒
        int32_t amount;  // 元, SIGNED 恒非 0: + bid (矩形 [价 − tick, 价]) / − ask ([价, 价 + tick])
      };
      struct Level {
        float price;
        size_t off;                     // 首个矩形在全体矩形拼接序中的下标 (HeatColor 按此对齐)
        std::vector<Rect> rects;        // t0 升序, 首尾不重叠
        const Rect *at(size_t t) const; // 覆盖秒 t 的矩形 (无 = nullptr)
      };
      std::vector<Level> levels; // 价升序
      size_t n_rects = 0;

      // 价落在 [lo, hi] 的价位下标区间 [first, last) (价升序二分)
      std::pair<size_t, size_t> span(double lo, double hi) const;
      static std::pair<double, double> rect_y(float price, int32_t amount) { // 矩形价区间 [y0, y1]
        const double p = static_cast<double>(price), tick = static_cast<double>(orderflow::kTickSize);
        return amount > 0 ? std::pair{p - tick, p} : std::pair{p, p + tick};
      }
    };

    uint32_t gen = 0; // 请求代
    base::Ymd date = 0;
    size_t n_orders = 0; // 当日逐笔条数

    // 秒序列 (秒末终值; 稀疏, 只存重放出有效盘口的秒, x 升序; 各列 1:1, 行 = 下标)
    std::vector<double> x;             // 交易秒下标 [0, 15300)
    std::vector<double> mid;           // 竞价交叉秒 = 预撮合参考价, 其余 = (bid1 + ask1) / 2
    PerSide<std::vector<double>> best; // 一档价 (元); 竞价交叉秒 NaN (断线不画)
    std::vector<double> ref;           // 预撮合参考价 (订单簿竞价分支): > 0 = 竞价且簿交叉, 其余恒 0
    std::vector<double> matched;       // 元, 参考价位虚拟匹配额
    std::vector<double> imbalance;     // 元, SIGNED: + 买剩, − 卖剩
    double y_lo = 0.0, y_hi = 0.0;     // 初始 Y 视野 (连续竞价秒 bid1..ask1 极值 ± 余量; 双击复位同口径)

    Heat heat;
    float auto_log_thr = orderflow::kHeatmapLogThrDefault; // 当日自动阈值: GUI 换件时取作初值 → 色块浓度跨日/跨资产一致
    Overlay feature;                                       // 与图2 同源, X = 行末秒 − 1

    size_t size() const { return x.size(); }
    size_t row_at(double gx) const; // 所在秒有快照取之, 否则右邻有效秒 (越末取末行); 空 = SIZE_MAX
  };

  // ==========================================================================
  // Pick — 锚点日全资产 PIT 状态
  //   状态源 = all Bar 库承接日 (日轴前一日) L_1day 行 (Fund 节点): risk_warn / list_age / delist_age / industry_l1
  //   —— 承接格无源 (轴首 / 不在 all Bar 库轴) 读不到状态, 不进候选; 当日有无分钟不论 (停牌照列).
  //   候选轴 = 主库轴 (无选中 = all Bar, 单库 = 该库); 轴外资产恒不可判读
  // ==========================================================================
  struct Pick {
    struct Meta {
      uint8_t industry_l1 = 0; // SW2021 一级行业 ID (0 = 未知), 见 data::fund::kSw2021L1Names
      uint8_t risk_warn = 0;   // 0=正常 1=ST 2=*ST 3=退市整理期
      int8_t listing = -1;     // 0=在市 1=已退市 (与 Listed 筛选值同义) −1=未上市
      bool has_data = false;   // 状态可判读 (承接日 L_1day 行有源; false = 其余字段无意义)
    };
    uint32_t gen = 0; // 请求代
    base::Ymd date = 0;
    std::vector<Meta> meta; // [全局轴] asset_idx 直接下标
  };

  // ==========================================================================
  // GUI 派生 (UI 里 Stage 的值; 各自 build, 调用方 Stage::update 键变才重建)
  // ==========================================================================

  // HeatColor — Sec 热力图 + 阈值 → 每矩形颜色 (与矩形拼接序 1:1, 下标 = Level::off + k; 0 = 透明)
  struct HeatColor {
    std::vector<uint32_t> color;
    void build(const Sec &src, float log_thr);
  };

  // Profile — 锚点秒的全簿截面 → 纵向深度图 (图1右)
  //   数据源 = 热力图合并矩形 (全簿, 不受 30 价位限制): 每价位二分找覆盖锚点秒的矩形.
  //   竞价交叉簿三态: 纯买区 (< edge[Ask]) / 纯卖区 (> edge[Bid]) / 重合区 [edge[Ask], edge[Bid]]
  struct Profile {
    struct Curve {
      std::vector<double> x, y; // x = 累计额 (万元), y = 价
    };
    std::vector<double> price, amount; // 逐价位净额 (价升序; amount SIGNED 元: + 买 − 卖)
    PerSide<Curve> cum;                // 累计曲线: 自内沿向外 (Bid 价降序 / Ask 价升序), 各自独立点集
    PerSide<double> edge{};            // 内沿价: 最高买价位 / 最低卖价位 (交叉: edge[Ask] < edge[Bid]; 0 = 该侧空)
    double cum_max = 0;                // 两侧累计额最大值 (万元, X 轴范围)
    void build(const Sec &src, size_t t);
  };

  // EventMarks — 选中资产的历史事件 (asset::Info::events) → 图2 日轴 X, 按组分行
  //   日 → 日轴: 单点落在 d0 起首个日轴日 (非交易日公告顺延), 早于轴首 / 晚于轴末丢; 区间裁到日轴, 与日轴无交丢
  struct EventMarks {
    struct Mark {
      double x0, x1; // [首日起点, 末日终点) (图2 X)
      uint32_t ev;   // events 下标
    };
    std::span<const data::asset::Event> events;                    // 选中资产的事件 (asset::Info 内; seq 配对期间稳定)
    std::array<std::vector<Mark>, data::asset::kEventGroups> lane; // 按组, 各行 x0 升序
    void build(const std::vector<base::Ymd> &dates, std::span<const data::asset::Event> evs);
  };

  // MissingDays — 已发布前缀中该资产无 K 线的日下标 → 图2 淡黄竖条
  struct MissingDays {
    std::vector<size_t> days;
    void build(const Min &src, const base::PrefixPub::Prefix &pre);
  };

  // Filter — 资产筛选条件 (空集 = 该维不筛, 对仗 Market → ASSET); 改一次 epoch +1
  struct Filter {
    std::set<int> st;            // risk_warn 取值 0..3
    std::set<int> listed{0};     // Meta::listing 取值 (默认在市)
    std::set<rule::Board> board; // 板块 (lib/rule/Sec.hpp)
    std::set<int> industry;      // SW2021 一级行业 ID
    uint64_t epoch = 0;
    bool passes(const Pick::Meta &m, rule::Board board) const; // has_data 是前置条件
  };

  // Roster — 资产表的静态派生: 显示序 (市场 → 代码) + 板块
  struct Roster {
    std::vector<size_t> order;      // 全部 asset_idx 按 市场 → 代码
    std::vector<rule::Board> board; // [asset_idx]
    void build(const std::vector<data::asset::Item> &items);
  };

  // Cands — 通过筛选的 asset_idx (Roster 序)
  struct Cands {
    std::vector<size_t> idx;
    void build(const Pick &src, const Roster &roster, const Filter &filter);
  };

  // ==========================================================================
  // 三路期望态键 (GUI 快照, 服务按键发请求; 键变 → 换代)
  //   features = 同一组选中列各截到图的网格 (图2 ≥ L_1min / 图1 ≥ L_sec; 截断 kMaxFeatures)
  //   main  = 主库 (选中列所在的唯一库, 无选中 = all Bar): 图1 VWAP / 候选轴
  // ==========================================================================
  struct MinKey {
    size_t asset = SIZE_MAX;
    std::vector<ColRef> features;
    LibMask libs = 0; // 日轴库集 (all Bar + overlay 各库); 变了 → 重扫日轴
    bool operator==(const MinKey &) const = default;
  };
  struct SecKey {
    LibId main = kAllBar;
    base::Ymd date = 0;
    size_t asset = SIZE_MAX;
    std::vector<ColRef> features;
    bool operator==(const SecKey &) const = default;
  };
  struct PickKey {
    LibId main = kAllBar;
    base::Ymd date = 0;
    bool operator==(const PickKey &) const = default;
  };

  // ==========================================================================
  // UI — GUI 线程私有, 按图分组 (请求代 want.gen 与发布面配对)
  // ==========================================================================
  struct UI {
    size_t asset = 0;          // 选中资产 (全局轴下标)
    bool asset_chosen = false; // 首个候选就绪时自动选一次 (之后尊重用户选择)

    struct MinView {
      Want<MinKey> want;
      double anchor_x = 0.0;
      base::Ymd anchor_date = 0;               // GUI 自持副本 (dates 重建期间仍可用; 0 = 未设)
      double click_x = 0.0, click_time = -1.0; // 待定单击: 释放处 X + 释放时刻 (< 0 = 无); 过了双击判定窗才落为锚点
      bool rescan = false;                     // 日轴重扫在途 (库集变了 / 首次): 期间 dates 不可读
      // X 域 (= 日数 × kMinCap): 自持副本, 换代在途时照画空图不撤轴; 只在域本身变了 (重扫日期) 才复位视野
      double x_max = 0.0, x_applied = 0.0;
      // Y1 = 可见 X 区间内 K 线贴合 (RangeFit): 发布变了 / X 视野变了 → 重贴; 只动 Y 轴不重贴 (手动 Y 缩放保留)
      size_t fit_days = SIZE_MAX;                                    // 上次贴合 Y1 时的已发布日数
      bool fit_y = false;                                            // 上帧 X 视野变了 → 本帧贴合 Y1
      double view_x0 = 0.0, view_x1 = 0.0;                           // 上帧 X 视野
      unsigned event_groups = (1u << data::asset::kEventGroups) - 1; // 显示的事件组 (位 = EventGroup)
      base::Stage<std::pair<uint32_t, size_t>, MissingDays> missing; // (请求代, 已发布日数)
      base::Stage<std::pair<uint32_t, uint64_t>, EventMarks> events; // (请求代, asset::Events::seq): 换资产 / 重扫日轴 / 基本面重建都失效
    } min;

    struct SecView {
      Want<SecKey> want;
      size_t anchor = SIZE_MAX;    // 锚点 = 秒下标 (跨日/换资产稳定; SIZE_MAX = 未设)
      uint32_t shown = UINT32_MAX; // 视图已按此代复位
      double y0 = 0.0, y1 = 0.0;   // 当前 Y 视野 (每帧快照; 深度图同步)
      bool heat_on = true;
      float log_thr = orderflow::kHeatmapLogThrDefault;          // 区间 [kHeatmapLogThrMin, MAX]; 换件时取该件 auto_log_thr
      base::Stage<std::pair<uint32_t, float>, HeatColor> heat;   // (件代, 阈值)
      base::Stage<std::pair<uint32_t, size_t>, Profile> profile; // (件代, 锚点秒)
    } sec;

    struct PickView {
      Want<PickKey> want;
      Filter filter;
      base::Stage<size_t, Roster> roster;                                 // 资产数
      base::Stage<std::tuple<uint32_t, uint64_t, uint64_t>, Cands> cands; // (件代, 筛选版本, roster 代)
    } pick;
  };

  Min min;                 // 图2 流式前缀 (MinLane 写)
  base::Latest<Sec> sec;   // 图1 整件 (SecLane 发)
  base::Latest<Pick> pick; // 资产状态整件 (PickLane 发)
  UI ui;
};

} // namespace features::app
