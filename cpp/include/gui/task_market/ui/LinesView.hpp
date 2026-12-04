// Market 行情页 (NAV / VAL / MARGIN / FLOW / CTA) 的派生层 (GUI 线程, 只算不画): PortfolioService 的账 + 价格库的历史 + 当日 → 三级缓存, TabLines 只读末级画
//   派生 LinesDerived (结果 / 内容 / 费率 / 成分组 / 价格库发布变) → 旁支当日尾 LinesLive (当日变) + 二级两份: 滚动分位 LinesRolls (VAL / MARGIN 标的 / 窗长变)
//   + 末点分位 LinesPct (窗长 / 区间末 / 估值行变; 不随区间起点) → 区间视图 LinesView (区间 / 当日尾变)
//   各级一个入口 MakeLines{Derived, Live, Roll, Pct, View}; 各级的键 = 它读的东西 (上级的部分以 gen 代表; gui/util/Stage.hpp): 来源变 → 本级重算
//   行只一种 LinesRow (篮子 / 因子 / 策略 / 成分股 / 账户): 两条线 + 可选的行情键 (近况 / 当日 / 资金流 / 日内叠加) + 可选的估值腿 (估值分位 / band);
//     构造只两种, 互为对仗: 有行情键 (篮子 / 成分 / 账户: 腿 = 该侧账 quotes[side] 的键线 (账户无账), 理想 = 该侧价格线) ↔ 无行情键 (因子 / 策略: 腿集扣 / 不扣成本)
//   线的来路只两种 (LineSrc): 腿集合成 (腿 = 账的一线) / 价格指数 → 点位 → 投到日并集轴 → Line; 按线源逐线沿用
//   理想线画到此刻: 价格历史接在账末之后补到日脊末 (价格库发布的), 当日接得上再接当日尾 (LineTail; 只几个点, 随快照只重算尾, 线不动)
//   组的属性只在组表 kGroupDefs
#pragma once

#include "define/Annual.hpp"

#include "gui/engine/services/PortfolioService.hpp"
#include "gui/quote/Account.hpp" // Holdings / Equity (账户行)
#include "gui/quote/Quote.hpp"   // PriceView / Series / Tape / Live / Side / 槽代数 (价格指数 / 日内形 / 行情键 / 横轴)
#include "shared/AssetInfo.hpp"  // StockInfos (成分行名 / 悬停)
#include "shared/Basket.hpp"     // kGroupPool / kBasketGroups

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Market {

using namespace Engine;
using namespace Quote;

// 横轴格 x = 日下标 · kDayW + 分钟槽 (同叠加图 / CTA / 价格库; 竞价并入首根); 横轴编码只在这里
inline constexpr size_t kDayW = static_cast<size_t>(kSlots);
inline constexpr size_t kOpen = 0, kClose = kDayW - 1; // 槽: 首根 / 末根
inline constexpr double kStartDx = 0.5;                // 线的起点 (前收) 在首日首根前几格: 首行可在首根就有增量
constexpr double x_of(size_t di, double slot) { return static_cast<double>(di * kDayW) + slot; }

// 一条线 (全段原值: 净值 / 点位; 归一只在切片): 画图点 + 日并集轴上的日末视图 (年化 / 夏普 / 近况 / 配色同读它) + 年换手
//   点: x 严格升序, 首点 = 首个活跃日首根前 kStartDx 格的起点 (前收 = 前一日末), 其后各点在所在日的行末槽;
//   带日内形的线 (LineSrc::minutes) 各日换成该日各槽 (锚 = 当日末点, 末点不变 ⇒ 日末视图同不带);
//   日末视图: 活跃日 [f, l] (起点所在日 ~ 末点所在日); end(k) = 第 k − 1 日末点位 (k = f 为前收; 活跃日内无点的日持平, l 之后持平),
//   d = 活跃日的日收益前缀 Daily (define/Annual.hpp; 下标同 e): 窗 = 前缀相减 → 复利年化 / Sharpe
struct Line {
  std::vector<double> x, y;
  int f = 0, l = -1;                                      // 无点 = e 空; 只有起点 = l = f − 1
  std::vector<double> e;                                  // [l − f + 2]: 下标 k − f
  std::vector<Daily> d;                                   // 同上
  double turn = std::numeric_limits<double>::quiet_NaN(); // 年换手 (腿集增仓量自首次建仓起、在有腿的日上的日均 × 每年交易日, 倍/年; 价格指数 / 无仓位 = NaN)
  double end(int k) const {
    if (e.empty() || k < f)
      return std::numeric_limits<double>::quiet_NaN();
    return e[static_cast<size_t>(std::min(k, l + 1) - f)];
  }
  // 点 j 的点位所属日 (日并集轴下标): 起点 = 前一日 f − 1 (可为 −1 = 轴外)
  int day(size_t j) const { return j == 0 ? f - 1 : static_cast<int>(x[j]) / static_cast<int>(kDayW); }
};
// 线的当日尾 (理想线接当日, 见 LinesLive): 当日 k (日并集轴下标, 在线末日之后; < 0 = 无尾) 的点接在线末点之后 (带日内形 = 各有根槽, 否则此刻一点),
//   r = 当日日收益 (对线末点); 日末视图: 线末日之后至 k 持平, k 末 = 尾末点
struct LineTail {
  int k = -1;
  std::vector<double> x, y;
  double r = 0.0;
};
// 线 + 尾 (切片读的整条; 不拷): 点 = 线的点 + 尾的点, 日末视图 / 前缀和同 Line 接到尾
struct LineRef {
  const Line *c = nullptr;
  const LineTail *t = nullptr; // nullptr = 无尾
  bool tail() const { return t && t->k >= 0; }
  size_t size() const { return c->x.size() + (tail() ? t->x.size() : 0); }
  double x(size_t j) const { return j < c->x.size() ? c->x[j] : t->x[j - c->x.size()]; }
  double y(size_t j) const { return j < c->x.size() ? c->y[j] : t->y[j - c->x.size()]; }
  int day(size_t j) const { return j < c->x.size() ? c->day(j) : t->k; }
  int l() const { return tail() ? t->k : c->l; }
  double end(int k) const { return tail() && k > t->k ? t->y.back() : c->end(k); }
  // 日收益前缀: 活跃日 [f, k) (k ∈ [f, l + 1])
  Daily daily(int k) const {
    Daily o = c->d[static_cast<size_t>(std::min(k, c->l + 1) - c->f)];
    if (tail() && k > t->k)
      o.add(t->r);
    return o;
  }
};

// 成对线的两条 (一行两条, 同色, 理想列淡), 按来源分两种, 成本不是开关: 可成交 = 账 (能否成交 + 恒扣成本) / 理想 = 价格 (不看成交, 不扣成本).
//   有行情键的行 (篮子 / 成分股) 两种都有; 因子 / 策略只有账, 账户只有价格: 缺的那一位放另一条 (主线), 两位同一条.
// 行选中 → 主图例里理想列显、可成交列隐 (点图例再显)
enum PairLine : int { kTrade,   // 可成交 (账, 净)
                      kIdeal }; // 理想 (价格; 无价格 = 主线即账)
inline constexpr int kPairLines = 2;

// 腿 = 账的一线 (逐行增量 + 增仓量 + 估值); b = nullptr = 无; alt = 估值取另一种权重 (Ledger::alt; 只篮子行的估值腿, 见 val_leg)
struct LinesLeg {
  const PortfolioLedger *b = nullptr;
  size_t line = 0;
  bool alt = false;
  bool operator==(const LinesLeg &) const = default;
};
// 估值腿 lg 第 m 口 [账日]
inline const float *leg_val(const LinesLeg &lg, int m) { return lg.b->val_of(lg.line, m, lg.alt); }
// 线源 (线的身份): 腿集合成 legs (恒净: 毛 − Fee::cost(该期流水, 账的口径段), 费率 fee) / 价格 price; 都空 = 空线.
//   price = 该标的的全史 (前收链接续): legs 空 = 全由它 (篮子 = 价格指数, 个股 = 后复权), 否则接在腿集之后 (账末之后各日)
//   minutes = 日内形 (该标的连分钟的全史; 有行情键的行两条都带, 见 LinesDerived::rows): 有该日分钟根的日子按它画到分钟
// 源对象由 LinesDerived 持有 (价格库发布), 地址活过下一次派生 ⇒ 按地址比即按对象比; 日轴不变时同线源的线沿用上一份
struct LineSrc {
  std::vector<LinesLeg> legs;
  Fee fee; // 腿集扣成本的费率 (无腿 = 默认, 线源相等 ⇒ 同一份线)
  const Quote::Series *price = nullptr;
  const Quote::Series *minutes = nullptr; // minutes->minute
  bool operator==(const LineSrc &) const = default;
};
// 一行 = 一对线, 全段 (右表一行). 主图例列 = cn | 口径 | 区间年化 | 区间夏普 | 年换手 (补空格对齐);
// NAV 右表 = cn | 近况两列 + 当日四列 | 两条年化 | 可成交列夏普 | 年换手; en 只在悬停时显示; 排版 / 近况 / 年化 / 夏普在渲染时拼
struct LinesRow {
  std::string id;                                                                  // 选中键 (LinesPick); 线的 ImGui ID = id + 线后缀
  std::string en, cn;                                                              // 名 / 中文名 (超长截断)
  std::string tag;                                                                 // 线尾小字 (主图口径后缀另拼; 日内栏 / FLOW 图线名同此)
  std::string hover;                                                               // 悬停 (en 起头 + 详情)
  PoolId pool = kAllPool;                                                          // 子池篮子 = 其池 (悬停另列逐维拆解); 其余 kAllPool
  LineSrc src[kPairLines];                                                         // [PairLine] 线源
  std::shared_ptr<const Line> line[kPairLines];                                    // [PairLine] 线 (非空; 不含当日尾; 两线源相同 → 同一条)
  float hue = std::numeric_limits<float>::quiet_NaN();                             // 色相 ∈ [0, 1) (见 LinesDerived::rows); NaN = 未定 (灰); 策略不取
  Quote::Ref ref;                                                                  // 行情键 (篮子 / 成分 / 账户); 因子 / 策略 = 无
  LinesLeg val;                                                                    // 估值腿 (篮子账 / 个股账的一线)
  std::string watch;                                                               // 自选键: 篮子 = 切片代码 + .等 / .加, 个股 = 代码; 因子 / 策略 / 账户 = 空 (不可自选)
  bool opens() const { return ref.is(Quote::kBasket) || ref.is(Quote::kAccount); } // 可展开成分 (篮子 = 成员, 账户 = 持仓)
};
// 估值换权重的行 (VAL / MARGIN 右表逐行切, 行 id; 默认空 = 各按篮子自己的权重)
using WeighFlip = std::set<std::string>;
// 行 r 在用的估值腿: 篮子行在 flip 里 → 另一种权重
inline LinesLeg val_leg(const LinesRow &r, const WeighFlip &flip) {
  LinesLeg lg = r.val;
  lg.alt = lg.b && r.ref.is(Quote::kBasket) && flip.contains(r.id);
  return lg;
}

// 行组 (右表类别条 = 前 PageDef::groups 组; 成分行只挂在展开的篮子行下): 前 kBasketGroups 组 = 篮子目录三组 (BasketGroup), 其后 自选 / 因子 / 策略 / 外盘 / 成分 / 账户
enum RowGroup : int { kGroupWatch = kBasketGroups,
                      kGroupFactor,
                      kGroupStrat,
                      kGroupForeign,
                      kGroupKid,
                      kGroupAccount };
inline constexpr int kRowGroups = kGroupAccount + 1;
static_assert(kBasketGroups == 3);
// 组表 [RowGroup]: 类别条名 / 主图画层 (升序画, 后画在上; −1 = 不画: 自选 = 别组行的副本) / 配色 (一起按相似度定色相, 见 LinesDerived::rows;
// 否则行自带色相) / 强调 (定色 + 线加粗) / 可自选 (自选行的来源) / 右表过滤条
struct GroupDef {
  const char *name;
  int layer;
  bool paint, accent, watch, filter;
};
inline constexpr GroupDef kGroupDefs[kRowGroups] = {
    {"指数", 0, true, false, true, true},
    {"行业", 1, true, false, true, true},
    {"概念", 2, true, false, true, true},
    {"自选", -1, false, false, false, false},
    {"因子", 4, true, false, false, false},
    {"策略", 5, false, true, false, false},
    {"外盘", 7, false, false, true, false},
    {"成分", 3, false, false, true, false},
    {"账户", 6, false, false, false, false},
};
static_assert([] {
  int seen = 0;
  for (int g = 0; g < kRowGroups; ++g) {
    const GroupDef &x = kGroupDefs[g];
    if (x.filter && g >= kBasketGroups)
      return false;
    if (x.layer >= 0) {
      if (seen >> x.layer & 1)
        return false;
      seen |= 1 << x.layer;
    }
  }
  return true;
}(),
              "组表: 画层不重, 过滤条只在篮子组 (BasketFilter [BasketGroup])");
// 按画层逐组 f(g) (主图 / 日内栏 / FLOW 图同一序)
template <class F>
void for_each_layer(F &&f) {
  for (int z = 0; z < kRowGroups; ++z)
    for (int g = 0; g < kRowGroups; ++g)
      if (kGroupDefs[g].layer == z)
        f(g);
}
// NAV 右表一行的数值列 (前两列下标 = PairLine)
enum NavNum : int { kNumTrade,  // 可成交列区间年化
                    kNumIdeal,  // 理想列区间年化
                    kNumSharpe, // 可成交列区间夏普
                    kNumTurn }; // 年换手
inline constexpr int kNavNums = 4;
static_assert(int{kNumTrade} == int{kTrade} && int{kNumIdeal} == int{kIdeal});
inline constexpr int kNavGood[kNavNums] = {1, 1, 1, -1}; // [NavNum] 好的方向: 年化 / 夏普高好, 年换手低好

// 一行的位置 der.rows[g][r] (g < 0 = 无; VAL 标的同此)
struct LinesAt {
  int g = -1;
  size_t r = 0;
  bool operator==(const LinesAt &) const = default;
};
// 配色的来源: 配色组各行的 (id, 理想线) + 成员重合 (篮子普查) + 可否定色; 与上一份同 → 色相照搬
struct LinesPaintKey {
  std::vector<std::pair<std::string, const Line *>> rows;
  const Quote::Census *census = nullptr;
  bool ready = false;
  bool operator==(const LinesPaintKey &) const = default;
};

// 一级: 派生 (结果 / 内容 / 费率 / 成分组 / 价格库发布变才重算): 全段. 各线按线源沿用上一份 (LineSrc), 色按配色来源沿用 (LinesPaintKey)
struct LinesDerived {
  std::vector<misc::Ymd> dates;                                    // 日并集轴 (横轴 day 下标) = 各账日 ∪ 日脊 ∪ 当日 (live; 接得上日脊才并)
  std::vector<LinesRow> rows[kRowGroups];                          // [RowGroup][行]:
                                                                   //   组             | 行情键    | 可成交 / 有冲击线           | 理想 / 无冲击线         | 估值腿
                                                                   //   指数/行业/概念 | 篮子线    | 篮子账该线合成 (不扣成本)   | 价格指数 (篮子历史该线) | 篮子账该线
                                                                   //   成分           | 个股 id   | 个股账该只合成 (后复权收盘) | 同可成交 + 个股历史     | 个股账该只
                                                                   //   因子           | -         | 该因子账扣成本合成          | 同腿不扣                | -
                                                                   //   策略           | -         | 全部因子账扣成本合成        | 同腿不扣                | -
                                                                   //   外盘           | 品种号    | 同理想                      | 外盘的价格历史          | -
                                                                   //   账户           | 账户 0    | 同理想                      | 账户的价格历史          | -
                                                                   //   自选           | 同原行    | 同原行                      | 同原行                  | 同原行
                                                                   //   篮子三组 / 成分 / 外盘 / 账户 = 有行情键的行 (腿 = quotes[side] 的键线; 外盘 / 账户无账); 因子 / 策略 = 无行情键的行 (腿集 = 因子账)
                                                                   //   有行情键的行两条线都带日内形 = 价格库发布里该键的分钟收盘 (NAV 选中的 / VAL 标的才有)
                                                                   //   个股历史只价格库留着的个股有 (选中的; 其余成分的理想线 = 可成交线, 同一条);
                                                                   //     理想线的当日尾 = LinesLive
                                                                   //   指数 / 行业 / 概念 = [篮子表段内序] (源没算成也列, 线空); en = BasketTable::code, cn = tag = 切片名 (超长截断) + .等 / .加, hover = en + 全名;
                                                                   //   成分 = 展开行的成分 (前 n_cons 行, 右表挂在展开行下: 篮子 = Census::cons, 权降序; 账户 = 持仓里资产轴上的, 市值降序)
                                                                   //     + 其余选中 / 自选的个股 (收起后照画, 升序); en | cn = 代码 | 简称, hover = 代码 + 权占比 (账户 = 仓位) + 行业 / 估值
                                                                   //   因子 = [items 序, 只含算成的] 该因子单独的 G20 多头; id = PortfolioEntry::key,
                                                                   //     en | cn = 因子文件主干 | 中文名 (超长截断), hover = en + 全名 + 池 层 持有期 冲击段 规范串
                                                                   //   策略 = 一行, 组合 G20 多头; en | cn = 组合名 | G20 多头
                                                                   //   外盘 = [品种表序] 各品种 (gui/quote/Foreign.hpp; 价格库没有该品种的历史也列, 线空); en | cn = 新浪码 | 中文名, hover = 交易所 / 形 / 投影口径;
                                                                   //     带日内形 (A 股钟投影的分钟收盘); 色相按品种号散开
                                                                   //   账户 = 价格库有账户全史才一行 (时间加权净值指数, 带日内形; 当日尾同别的行情键; 可展开 = 持仓); 色相固定
                                                                   //   自选 = 账户行 (有则钉首) + [自选键序] 可自选组里同自选键行的副本 (同 id: 选中 / 展开与原行同一份; 线 / 色共用; 不进 index,
                                                                   //     主图只画原行); 名次在自选之间 (视图按组排); 找不到的键 (概念换快照没了 / 代码不在资产轴) 记 watch_lost
                                                                   //   色: 配色组 (指数 / 行业 / 概念 / 因子) 的行一起按相似度 s = max(成员重合, 残差相关) 建 Ward 树, 叶序相邻两行色相差 ∝ 树上分开处两侧平均 1 − s
                                                                   //     (OKLCH 定亮定艳色环); 因子没到齐 / 价格指数未就绪 → 全灰. 右表名列排序 = 色相序 (相似的挨着)
                                                                   //     成员重合 = Census::overlap (只篮子之间), 残差相关 = 理想线末段日收益对全A.加回归的残差相关; 成分 = 按全局 id 黄金角散开
  std::map<std::string, LinesAt> index;                            // 行 id → 位置 (选中解析)
  int n_ready = 0, n_error = 0, n_wait = 0;                        // 已算成 / 算失败 / 未到的因子数
  size_t n_cons = 0;                                               // 成分组前 n_cons 行 = 展开行的成分
  std::vector<std::string> watch_lost;                             // 找不到行的自选键 (自选序)
  std::vector<std::shared_ptr<const PortfolioLedger>> books;       // [因子行] 因子账 (因子 / 策略行的腿)
  Quote::PerMarket<std::shared_ptr<const PortfolioLedger>> quotes; // [Side] 行情两侧的账 (有行情键的行的腿 / 估值腿; 同有同无, 同日轴; 没算成 = 空)
  std::shared_ptr<const Quote::PriceView> view;                    // 理想线的价格历史 / 日内形 / 成分表的源 (价格库在用的发布; 空 = 未发布)
  std::shared_ptr<const Quote::Holdings> hold;                     // 账户的持仓 (账户行的成分 / 当日四列; 空 = 无)
  misc::Ymd live = 0;                                              // 当日 (接得上日脊才有; 已并进日轴)
  std::vector<int32_t> val_at;                                     // [日并集轴] 两侧账的行 (估值的源下标; −1 = 账无该日 / 没算成)
  LinesPaintKey paint;                                             // 配色的来源
  uint64_t hist_gen = 0;                                           // 各行线变的次数 (主图 fit 键: 当日尾随快照动不重 fit)
  uint64_t axis_gen = 0;                                           // 日并集轴 / 两侧账变的次数 (val_at 的来源; 滚动分位键)
  uint64_t val_gen = 0;                                            // 各组行数 / 估值行 (位置 + 估值腿) / axis_gen 变的次数 (末点分位键)
  LinesAt at(const std::string &id) const {
    const auto it = index.find(id);
    return it == index.end() ? LinesAt{} : it->second;
  }
  const LinesRow &row(const LinesAt &a) const { return rows[a.g][a.r]; }
  // 篮子全表的普查 (成分 / 成员重合); 价格库用不了 / 未发布 → nullptr
  const Quote::Census *census() const { return view ? view->census.get() : nullptr; }
  // 有行情键的行 r 的日内形未到 (价格库未发布 / 发布里没有该键的结论): 其线此时只有日线, 主图等它到了一次画成分钟线
  bool minute_wait(const LinesRow &r) const { return r.ref.ok() && !(view && view->covers(r.ref, true)); }
};

// 一级旁支: 理想线的当日尾 (派生 / 当日变才重算, 只几个点): 有行情键、理想线接着价格历史、派生的当日 (live) 有该键当日的行
struct LinesLive {
  std::vector<LineTail> tail[kRowGroups]; // [RowGroup][行]
  double acct_now = 0.0;                  // 账户线末点对应的净资产 (接上当日 = Holdings::now, 否则回放末日 Equity::nav)
};

// 二级: VAL / MARGIN 标的的滚动分位 (只随标的 / 窗长). 每口 v (估值五口 = 收益率 EP / BP / SP / CP / DY, 两融两口 = 余额占比 RZ / RQ)
// 按贵度 −v (升 = 贵) 逐日在过去 N 自然年 (含当日; N = band_years) 窗内取 kBandQs 分位 (band 两页同一画法);
// 当日分位的键: 估值口 = 贵度 (高 = 贵), 两融口 = v 本身 (高 = 占比高); 估值史 (首个可算日起) 不满 1 年 → 不画 (不足 N 年先扩张窗)
inline constexpr int kBandYearsDef = 1, kBandYearsMax = 15;
inline constexpr int kBandQ = 7;
inline constexpr double kBandQs[kBandQ] = {0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95};
// 绝对估值等值线的档: 标的全史倍数 m (= 1 / 收益率) 区间两头各剔 kContourTrim 分位 (近 0 收益率的日子倍数极大, 不让它撑开区间), kContours 等分
inline constexpr int kContours = 20;
inline constexpr double kContourTrim = 0.02;
// 标的一口 [日并集轴] (窗内按距今天数加权, 见 LinesView.cpp roll_w). 标的全日 ↔ 末点分位 LinesPct 各行一日, 分位同一定义 pct_of
struct LinesRoll {
  std::vector<float> q[kBandQ]; // 窗内贵度 kBandQs 加权分位处的收益率 (便宜 → 贵 = 降序; NaN = 史不满 1 年 / 账无该日)
  std::vector<float> pct;       // 当日键在窗内的加权分位 (%, 估值口高 = 贵 / 两融口高 = 占比高; NaN = 同上 / 当日不可算)
  std::vector<uint8_t> band;    // 当日 band 可画 (窗内可算点收益率全 > 0, 价格全有解; 分位照算不受限)
  std::vector<double> levels;   // 等值线倍数 (升序, kContours 档); 空 = 全史不可算
};
using LinesRolls = std::array<LinesRoll, kPoolVals>; // [PoolVal]
// 二级 (另一份): 各估值行各口截至区间末的末个可算日 (视图按区间起点取舍: 落在区间内 (含起点前收日) 才用)
struct LinesLastPct {
  int k = -1;                                            // 该日 [日并集轴]; −1 = 无
  double pct = std::numeric_limits<double>::quiet_NaN(); // 估值分位 (%; 同 LinesRoll::pct 的定义)
};
using LinesLastPcts = std::array<LinesLastPct, kPoolVals>; // [PoolVal]
struct LinesPct {
  std::vector<LinesLastPcts> rows[kRowGroups]; // [RowGroup][行]; 无估值腿的行全无
};

// 三级: 区间视图 (派生 / 滚动分位 / 区间变才重算), 与 LinesDerived 逐组对仗
// 线 c (+ 尾) 在日段 [d0, d1) 的切片 (不拷数据): 源点 [j0, j1) = 区间前末点 (无则自身首点) + 区间内各点, 首点 x 钉到 x0, y / base (base = 区间起点前收) → 起点 1
struct LinesSlice {
  LineRef c;
  size_t j0 = 0, j1 = 0; // 空 = j0 == j1
  double x0 = 0.0, base = 1.0;
  float ann = std::numeric_limits<float>::quiet_NaN();    // 区间复利年化 (%; 不足一日 = NaN)
  float sharpe = std::numeric_limits<float>::quiet_NaN(); // 区间日频夏普年化 (不足两日 / 日收益无波动 = NaN)
  size_t size() const { return j1 - j0; }
  double x(size_t i) const { return std::max(c.x(j0 + i), x0); }
  double y(size_t i) const { return c.y(j0 + i) / base; }
  int day(size_t i) const { return c.day(j0 + i); }
};
// 右表一格的值 + 它在同组同列内的截面名次 (NAV 数值列 / VAL · MARGIN 估值分位 / MARGIN 区间末数同一份)
struct Ranked {
  double x = std::numeric_limits<double>::quiet_NaN();    // NaN = 不可算
  double rank = std::numeric_limits<double>::quiet_NaN(); // ∈ [0, 1]: 0 = 好 (NAV 见 kNavGood; VAL = 便宜; MARGIN = 占比低), 并列取中, 组内只一个 = 0.5; NaN = 不可算 / 不排
};
// MARGIN 右表的区间末数 (估值行; 区间内 (含起点前收日) 末个有总市值的日, 见 Ledger::cap): 总市值 | 两融两口余额 [亿元] | 两融两口余额占比; 只占比有名次
enum MarginNum : int { kMarCap,
                       kMarBal,
                       kMarPct = kMarBal + kMarginVals };
inline constexpr int kMarginNums = kMarPct + kMarginVals;
// 一口 band 的档线 (VAL / MARGIN 主图 / CTA 价格图同一形同一画法 PlotBand): y[j] 逐点升序 (下 → 上; NaN = 断开),
// segs = y 全有限的连续段 [i0, i1) (填色按段画: PlotShaded 不跳 NaN)
struct BandLines {
  std::vector<double> y[kBandQ];
  std::vector<std::pair<int, int>> segs;
  BandLines() = default;
  explicit BandLines(size_t n) {
    for (std::vector<double> &v : y)
      v.assign(n, std::numeric_limits<double>::quiet_NaN());
  }
  size_t size() const { return y[0].size(); }
  // 点 i (升序逐点放) 的各档 = s · m_j (m 见 BandSrc::band); 各档全有限 → 并进连续段
  void put(size_t i, double s, const double (&m)[kBandQ]) {
    bool all = true;
    for (int j = 0; j < kBandQ; ++j)
      y[j][i] = s * m[j], all &= std::isfinite(y[j][i]);
    if (!all)
      return;
    const int ii = static_cast<int>(i);
    if (segs.empty() || segs.back().second != ii)
      segs.push_back({ii, ii + 1});
    else
      ++segs.back().second;
  }
};
// 一口 band 的源 (VAL / MARGIN 标的 band / CTA PB Band 与估值线同一份): 日并集轴 + 轴日 → 估值账行 + 该口 v [账行] + 该口滚动分位
struct BandSrc {
  const std::vector<misc::Ymd> &dates;
  const std::vector<int32_t> &at;
  const float *v; // nullptr = 无估值腿
  const LinesRoll &roll;
  bool margin; // 两融口
  // 日 day 的轴下标 (不在轴上 → −1)
  int k_of(misc::Ymd day) const {
    const auto it = std::ranges::lower_bound(dates, day);
    return it != dates.end() && *it == day ? static_cast<int>(it - dates.begin()) : -1;
  }
  // 轴日 k 的 v / 估值分位 (k < 0 / 账无该日 / 不可算 = NaN)
  double v_at(int k) const { return v && k >= 0 && at[static_cast<size_t>(k)] >= 0 ? v[at[static_cast<size_t>(k)]] : std::numeric_limits<double>::quiet_NaN(); }
  bool rolled(int k) const { return k >= 0 && static_cast<size_t>(k) < roll.pct.size(); } // 滚动分位覆盖轴日 k (空腿 = 全不覆盖)
  double pct(int k) const { return rolled(k) ? roll.pct[static_cast<size_t>(k)] : std::numeric_limits<double>::quiet_NaN(); }
  // 轴日 k 的 band 各档 m (升序 = 下 → 上): 估值口 = 对价格的倍数 v / q_j (便宜 → 贵; 价格档 = P · m; v ≤ 0 / 窗内有无解点 → false, q_j ≤ 0 的档 NaN);
  //   两融口 = 分位档的占比本身 (低 → 高). 无分位 → false
  bool band(int k, double (&m)[kBandQ]) const {
    if (!rolled(k) || !std::isfinite(roll.q[0][static_cast<size_t>(k)]))
      return false;
    const size_t kk = static_cast<size_t>(k);
    if (margin) { // q 按贵度升 = 占比降: 反过来即占比升序
      for (int j = 0; j < kBandQ; ++j)
        m[j] = roll.q[kBandQ - 1 - j][kk];
      return true;
    }
    const double x = v_at(k);
    if (!(x > 0.0) || !roll.band[kk])
      return false;
    for (int j = 0; j < kBandQ; ++j)
      m[j] = roll.q[j][kk] > 0.f ? x / roll.q[j][kk] : std::numeric_limits<double>::quiet_NaN();
    return true;
  }
};
// 估值腿 lg (空 = 无) 第 b 口的 band 源; r = 该腿的滚动分位 (MakeLinesRoll)
inline BandSrc band_src(const LinesDerived &d, const LinesLeg &lg, int b, const LinesRolls &r) {
  return {d.dates, d.val_at, lg.b ? leg_val(lg, b) : nullptr, r[static_cast<size_t>(b)], margin_val(b)};
}

// VAL / MARGIN 标的的一口 band (PoolVal): 标的理想线切片的日末点上, x = LinesView::band_x
//   估值口 = 价格空间 (y 与价格线同轴); 两融口 = 占比空间 (%, 与价格线分轴: 余额不随价格走, 不换算)
struct LinesBand {
  bool ok = false;                                       // 区间内有分位点 (否则其余空)
  BandLines lines;                                       // 估值口 = P · v / q_j (v = 当日收益率), 便宜 → 贵; 两融口 = 分位档的占比 (%), 占比低 → 高
  std::vector<double> unit;                              // 估值口: P · v (v ≤ 0 / 不可算 = NaN; 不看分位): 倍数 m (= 1 / v) 的绝对估值等值线 y = unit · m
  std::vector<double> levels;                            // 估值口: 等值线倍数 (= LinesRoll::levels)
  std::vector<double> ratio;                             // 两融口: 当日占比 (%; 不可算 = NaN)
  double now = 0.0, pct = 0.0;                           // 区间末个有分位点的收益率 / 余额占比 · 估值分位 (%, 见 LinesRoll::pct)
  double bal = std::numeric_limits<double>::quiet_NaN(); // 两融口: 同日余额 (亿元, Ledger::bal)
};
struct LinesView {
  std::vector<std::array<LinesSlice, kPairLines>> slice[kRowGroups]; // [RowGroup][行][PairLine]
  std::vector<std::array<Ranked, kNavNums>> num[kRowGroups];         // [RowGroup][行][NavNum] NAV 右表数值列
  std::vector<std::array<Ranked, kPoolVals>> pct[kRowGroups];        // [RowGroup][行][PoolVal] VAL / MARGIN 表格: 区间末个可算日的估值分位 (%)
  std::vector<std::array<Ranked, kMarginNums>> margin[kRowGroups];   // [RowGroup][行][MarginNum] MARGIN 表格: 区间末数
  std::vector<Quote::EquityPt> acct;                                 // 账户线的读数 [账户理想线切片点] (悬停; 窗 = 区间, Quote::EquityWalk; 空 = 无)
  std::vector<double> band_x, band_p;                                // VAL / MARGIN 标的理想线切片的日末点 x / 点位 (各口 band 共用; 未选 → 空)
  LinesBand band[kPoolVals];                                         // [PoolVal] 标的的
};

// 各级缓存 (Stage) 的键
struct LinesDerKey {
  uint64_t gen = 0, items = 0;                  // PortfolioService::result_gen / PortfolioUIState::items_gen
  std::shared_ptr<const Quote::PriceView> view; // 价格库在用的发布
  misc::Ymd live = 0;                           // 当日 (接得上日脊才有)
  Fee impact;                                   // 费率 (冲击 + 税佣)
  size_t infos = 0;                             // 基本面档案数 (成分行名 / 悬停; 首次载入)
  std::string open;                             // 展开行 (篮子 / 账户)
  std::vector<uint32_t> stocks;                 // 选中的个股 (升序)
  std::vector<std::string> watch;               // 自选键 (自选序)
  std::string account;                          // 账户行的悬停
  std::shared_ptr<const Quote::Holdings> hold;  // 账户的持仓
  bool operator==(const LinesDerKey &) const = default;
};
struct LinesLiveKey {
  uint64_t der = 0;                        // 派生 gen
  std::shared_ptr<const Quote::Live> live; // 本帧当日 (含账户的)
  bool operator==(const LinesLiveKey &) const = default;
};
struct LinesRollKey {
  uint64_t axis = 0; // LinesDerived::axis_gen
  LinesLeg leg;      // VAL / MARGIN 标的在用的估值腿 (val_leg)
  int years = 0;     // 窗长
  bool operator==(const LinesRollKey &) const = default;
};
struct LinesPctKey {
  uint64_t val = 0; // LinesDerived::val_gen
  int years = 0;    // 窗长
  int d1 = 0;       // 区间末
  WeighFlip flip;   // 估值换权重的行
  bool operator==(const LinesPctKey &) const = default;
};
struct LinesViewKey {
  uint64_t der = 0, live = 0, roll = 0, pct = 0; // 派生 gen / 当日尾 gen / 滚动分位 gen / 末点分位 gen
  LinesAt pin;                                   // VAL / MARGIN 标的
  int d0 = 0, d1 = 0;                            // 区间
  WeighFlip flip;                                // 估值换权重的行
  bool operator==(const LinesViewKey &) const = default;
};

// 一级: items / name = 当前组合, view = 价格库在用的发布 (空 = 未发布), live = 当日 (接得上日脊才有, 否则 0);
// open / stocks = 展开行 (篮子 / 账户) / 选中的个股 (成分组); watch = 自选键 (自选组; 其中的个股也进成分组); account / hold = 账户行的悬停 / 持仓;
// d = 上一份 (按线源沿用) → 本份
void MakeLinesDerived(const std::vector<PortfolioItem> &items, const std::string &name, const PortfolioResult &res,
                      const std::shared_ptr<const Quote::PriceView> &view, misc::Ymd live, const Fee &fee, const std::string &open,
                      const std::vector<uint32_t> &stocks, const std::vector<std::string> &watch, const std::string &account,
                      const std::shared_ptr<const Quote::Holdings> &hold, const StockInfos &infos, LinesDerived &d);
// 行 id → 行情键 (同 LinesRow::ref): 篮子 = 篮子表里同 id 的, 个股 = id 里的全局 id, 外盘 = 品种表里同码的, 账户 = 账户 0; 因子 / 策略 / 找不到 → 无
Quote::Ref RowRef(const std::string &id);
// 旁支: 当日 y (日期 = d.live; 空 / d.live = 0 → 全无尾) 各行理想线的当日尾
void MakeLinesLive(const LinesDerived &d, const Quote::Live *y, LinesLive &t);
// 二级: VAL / MARGIN 标的在用的估值腿 lg (val_leg) 各口 [PoolVal], 窗长 years; 空腿 → 空
void MakeLinesRoll(const LinesDerived &d, const LinesLeg &lg, int years, LinesRolls &r);
// 二级: 区间末 d1 (日并集轴下标) 之前各估值行 (在用的估值腿, flip 见 val_leg) 各口的末个可算日, 窗长 years
void MakeLinesPct(const LinesDerived &d, int d1, int years, const WeighFlip &flip, LinesPct &p);
// 三级: 区间 [d0, d1) (日并集轴下标); t = 当日尾; pin / roll / pct = 二级的; flip = 估值换权重的行 (MARGIN 区间末占比 / 标的 band)
void MakeLinesView(const LinesDerived &d, const LinesLive &t, int d0, int d1, const LinesAt &pin, const LinesRolls &roll, const LinesPct &pct,
                   const WeighFlip &flip, LinesView &v);

} // namespace GUI::Market