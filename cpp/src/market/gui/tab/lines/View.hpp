// Market 行情页 (NAV / VAL / MARGIN / FLOW / CTA) 的派生层 (GUI 线程, 只算不画): PortfolioService 的账 + 价格库的历史 + 当日 → 三级缓存, TabLines 只读末级画
//   派生 LinesDerived (结果 / 内容 / 费率 / 成分组 / 价格库发布变; 只读历史 PriceView::at) → 旁支当日尾 LinesLive (各行的行情源变; 只经 Frame::of)
//   + 二级两份: 滚动分位 LinesRolls (VAL / MARGIN 标的 / 窗长变)
//   + 末点分位 LinesPcts (窗长 / 区间末 / 估值行变; 不随区间起点) → 区间视图 LinesView (区间 / 当日尾变)
//   各级一个入口 MakeLines{Derived, Live, Roll, Pct, View} (键, [上级,] 本级): 键 = 它读的东西, 键变 → 本级重算; 上级整份以其 gen 代表 (lib/base/thread/Stage.hpp),
//     上级的部分以其身份代表 (日轴 + 两类账 LinesAxis / 估值行 LinesVals / 线: 派生时内容不变即沿用上一份的指针, 键持着它 ⇒ 所指活着)
//   行只一种 LinesRow (篮子 / 因子 / 策略 / 成分股 / 账户), 一张扁平表; 组 = 行号表 (自选组只引别组的行号); 下游各级一律按行号 [行] 存
//     行 = 两条线 + 可选的行情键 (近况 / 当日 / 资金流 / 日内叠加) + 可选的估值腿 (估值分位 / band);
//     构造只两种, 互为对仗: 有行情键 (篮子 / 成分 / 账户: 腿 = 该类账 LinesAxis::quotes[side] 的键线 (账户无账), 理想 = 该类价格线) ↔ 无行情键 (因子 / 策略: 腿集扣 / 不扣成本)
//   线的来路只两种 (LineSrc): 腿集合成 (腿 = 账的一线) / 价格指数 → 点位 → 投到日并集轴 → Line; 按线源缓存 (同源即同一条)
//   理想线画到此刻: 价格历史接在账末之后补到日脊末 (价格库发布的), 当日接得上再接当日尾 (LineTail; 只几个点, 随快照只重算尾, 线不动)
//   组的属性只在组表 kGroupDefs
#pragma once

#include "lib/rule/Annual.hpp"
#include "lib/rule/ValRoll.hpp" // 估值滚动窗 / band 档表

#include "alpha/app/service/PortfolioResult.hpp"
#include "data/engine/asset/Info.hpp"           // StockInfos (成分行名 / 悬停)
#include "features/engine/pool/BasketTable.hpp" // kGroupPool / kBasketGroups
#include "market/engine/quote/base/Account.hpp" // Holdings / Equity (账户行)
#include "market/engine/quote/base/Quote.hpp"   // Frame / PriceView / Series / Kind / 槽代数 (价格指数 / 日内形 / 行情键 / 横轴)

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace alpha::portfolios {
struct PortfolioItem;
}

namespace market::gui {

using namespace alpha::factors;
using enum alpha::portfolios::PoolVal;
using alpha::portfolios::kMarginVals;
using alpha::portfolios::kPoolVals;
using alpha::portfolios::margin_val;
using namespace quote;

// 横轴 x = 日并集轴的多日横轴 (Bars.hpp slot_x: 日下标 · kSlots + 分钟槽, 同叠加图 / CTA / 价格库; 竞价并入首根)

// 一条线 (全段原值: 净值 / 点位; 归一只在切片): 画图点 + 日并集轴上的日末视图 (年化 / 夏普 / 近况 / 配色同读它) + 年换手
//   点: x 严格升序, 首点 = 首个活跃日日界 (kEdge) 上的起点 (前收 = 前一日末; 首行可在首根就有增量), 其后各点在所在日的行末槽;
//   连续日线只存日末点, 稀疏 / 多拍线另存原点; 分钟形状只挂在画出的切片上
//   日末视图: 活跃日 [f, l] (起点所在日 ~ 末点所在日); end(k) = 第 k − 1 日末点位 (k = f 为前收; 活跃日内无点的日持平, l 之后持平),
//   日收益每 kBlock 日记一份前缀, 窗端不足一块的从最近的前缀接着加
struct Line {
  std::vector<double> x, y;
  int f = 0, l = -1;     // 无点 = e 空; 只有起点 = l = f − 1
  std::vector<double> e; // [l − f + 2]: 下标 k − f
  static constexpr size_t kBlock = 16;
  std::vector<rule::Daily> prefix;
  double turn = kNaN; // 年换手 (腿集增仓量自首次建仓起、在有腿的日上的日均 × 每年交易日, 倍/年; 价格指数 / 无仓位 = NaN)
  size_t size() const { return x.empty() ? e.size() : x.size(); }
  double x_at(size_t j) const { return !x.empty() ? x[j] : j ? slot_x(static_cast<size_t>(f) + j - 1, kLastSlot)
                                                             : day_edge(static_cast<size_t>(f)); }
  double y_at(size_t j) const { return x.empty() ? e[j] : y[j]; }
  double ret(size_t i) const { return e[i - 1] > 0 ? e[i] / e[i - 1] - 1.0 : 0.0; }
  rule::Daily daily(size_t i) const {
    rule::Daily w = prefix[i / kBlock];
    for (size_t j = i / kBlock * kBlock + 1; j <= i; ++j)
      w.add(ret(j));
    return w;
  }
  double end(int k) const {
    if (e.empty() || k < f)
      return kNaN;
    return e[static_cast<size_t>(std::min(k, l + 1) - f)];
  }
  // 点 j 的点位所属日 (日并集轴下标): 起点 = 前一日 f − 1 (可为 −1 = 轴外)
  int day(size_t j) const { return j == 0 ? f - 1 : static_cast<int>(day_at(x_at(j))); }
};
// 线的当日尾 (理想线接当日, 见 LinesLive): 当日 k (日并集轴下标, 在线末日之后; < 0 = 无尾) 的点接在线末点之后 (带日内形 = 各有根槽, 否则此刻一点),
//   r = 当日日收益 (对线末点); 日末视图: 线末日之后至 k 持平, k 末 = 尾末点
struct LineTail {
  int k = -1;
  std::vector<double> x, y;
  std::vector<bool> est; // [点] 估值 (缺口的估价, Bars::guess; 同 Overlay::est)
  double r = 0.0;
};
// 线 + 尾 (切片读的整条; 不拷): 点 = 线的点 + 尾的点, 日末视图 / 前缀和同 Line 接到尾
struct LineRef {
  const Line *c = nullptr;
  const LineTail *t = nullptr; // nullptr = 无尾
  bool tail() const { return t && t->k >= 0; }
  size_t size() const { return c->size() + (tail() ? t->x.size() : 0); }
  double x(size_t j) const { return j < c->size() ? c->x_at(j) : t->x[j - c->size()]; }
  double y(size_t j) const { return j < c->size() ? c->y_at(j) : t->y[j - c->size()]; }
  bool est(size_t j) const { return j >= c->size() && t->est[j - c->size()]; }
  int day(size_t j) const { return j < c->size() ? c->day(j) : t->k; }
  int l() const { return tail() ? t->k : c->l; }
  double end(int k) const { return tail() && k > t->k ? t->y.back() : c->end(k); }
  // 日收益前缀: 活跃日 [f, k) (k ∈ [f, l + 1])
  rule::Daily daily(int k) const {
    rule::Daily o = c->daily(static_cast<size_t>(std::min(k, c->l + 1) - c->f));
    if (!tail())
      return o;
    for (int j = c->l + 1; j < std::min(k, t->k); ++j)
      o.add(0.0);
    if (k > t->k)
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
  const alpha::app::PortfolioLedger *b = nullptr;
  size_t line = 0;
  bool alt = false;
  auto operator<=>(const LinesLeg &) const = default;
};
// 估值腿 lg 第 m 口 [账日]
inline const float *leg_val(const LinesLeg &lg, int m) { return lg.b->val_of(lg.line, m, lg.alt); }
// 线源 (线的身份): 腿集合成 legs (恒净: 毛 − Fee::cost(该期流水, 账的口径段), 费率 = LinesDerived::fee) / 价格 price; 都空 = 空线.
//   price = 该标的的全史 (前收链接续): legs 空 = 全由它 (篮子 = 价格指数, 个股 = 后复权), 否则接在腿集之后 (账末之后各日)
// 源对象由 LinesDerived 持有 (价格库发布), 地址活过下一次派生 ⇒ 按地址比即按对象比
struct LineSrc {
  std::vector<LinesLeg> legs;
  const quote::Series *price = nullptr;
  auto operator<=>(const LineSrc &) const = default;
};
// 一行 = 一对线, 全段 (右表一行). 主图例列 = cn | 口径 | 区间年化 | 区间夏普 | 年换手 (补空格对齐);
// NAV 右表 = cn | 近况两列 + 当日四列 | 两条年化 | 可成交列夏普 | 年换手; en 只在悬停时显示; 排版 / 近况 / 年化 / 夏普在渲染时拼
struct LinesRow {
  std::string id;                                                                  // 行的唯一键 (选中 / 展开 / 自选同用; 有行情键的行 = row_id); 线的 ImGui ID = id + 线后缀
  int g = -1;                                                                      // 所在组 (RowGroup; 自选组只引行号, 不是哪行的组)
  std::string en, cn;                                                              // 名 / 中文名 (超长截断)
  std::string tag;                                                                 // 线尾小字 (主图口径后缀另拼; 日内栏 / FLOW 图线名同此)
  std::string hover;                                                               // 悬停 (en 起头 + 详情)
  features::PoolId pool = features::kAllPool;                                      // 子池篮子 = 其池 (悬停另列逐维拆解); 其余 kAllPool
  LineSrc src[kPairLines];                                                         // [PairLine] 线源
  std::shared_ptr<const Line> line[kPairLines];                                    // [PairLine] 线 (= LinesDerived::lines 里该源的; 不含当日尾; 两线源相同 → 同一条)
  float hue = kNaN;                                                                // 色相 ∈ [0, 1) (见 LinesDerived::group); NaN = 未定 (灰); 策略不取
  quote::Ref ref;                                                                  // 行情键 (篮子 / 成分 / 账户); 因子 / 策略 = 无
  LinesLeg val;                                                                    // 估值腿 (篮子账 / 个股账的一线)
  bool opens() const { return ref.is(quote::kBasket) || ref.is(quote::kAccount); } // 可展开成分 (篮子 = 成员, 账户 = 持仓)
};
// 估值换权重的行 (VAL / MARGIN 右表逐行切, 行 id; 默认空 = 各按篮子自己的权重)
using WeighFlip = std::set<std::string>;
// 行 r 在用的估值腿: 篮子行在 flip 里 → 另一种权重
inline LinesLeg val_leg(const LinesRow &r, const WeighFlip &flip) {
  LinesLeg lg = r.val;
  lg.alt = lg.b && r.ref.is(quote::kBasket) && flip.contains(r.id);
  return lg;
}

// 行组 (右表类别条 = PageDef::groups 位集里的组, 按组序; 成分行只挂在展开的篮子行下): 前 kBasketGroups 组 = 篮子目录三组 (BasketGroup), 其后 外盘 / 自选 / 因子 / 策略 / 成分 / 账户
enum RowGroup : int { kGroupForeign = features::pool::kBasketGroups,
                      kGroupWatch,
                      kGroupFactor,
                      kGroupStrat,
                      kGroupKid,
                      kGroupAccount };
inline constexpr int kRowGroups = kGroupAccount + 1;
static_assert(features::pool::kBasketGroups == 3);
// 组表 [RowGroup]: 类别条名 / 主图画层 (升序画, 后画在上; −1 = 不画: 自选 = 引别组的行) / 配色 (一起按相似度定色相, 见 LinesDerived::group;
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
    {"外盘", 7, false, false, true, false},
    {"自选", -1, false, false, false, false},
    {"因子", 4, true, false, false, false},
    {"策略", 5, false, true, false, false},
    {"成分", 3, false, false, true, false},
    {"账户", 6, false, false, false, false},
};
static_assert([] {
  int seen = 0;
  for (int g = 0; g < kRowGroups; ++g) {
    const GroupDef &x = kGroupDefs[g];
    if (x.filter && g >= features::pool::kBasketGroups)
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
// 行可进自选 (所在组可自选; 自选键 = 行 id)
inline bool watchable(const LinesRow &r) { return kGroupDefs[r.g].watch; }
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

// 配色的来源: 配色组各行的 (id, 近期日末点位) + 成员重合 (篮子普查) + 可否定色; 与上一份同 → 色相照搬
struct LinesPaintKey {
  std::vector<std::string> rows;
  std::vector<double> ends;
  const quote::Census *census = nullptr;
  bool ready = false;
  bool operator==(const LinesPaintKey &) const = default;
};

// 日并集轴 + 行情两类的账 (日轴之上的估值来源: 滚动分位 / 末点分位 / band; 不可变, 派生时日轴与两类账都同上一份 → 沿用其指针)
struct LinesAxis {
  std::vector<base::Ymd> dates;                                                // 日并集轴 (横轴 day 下标) = 各账日 ∪ 日脊 ∪ 当日 (live; 接得上日脊才并)
  quote::PerMarket<std::shared_ptr<const alpha::app::PortfolioLedger>> quotes; // [Kind] 行情两类的账 (有行情键的行的腿 / 估值腿; 同有同无, 同日轴; 没算成 = 空)
  std::vector<int32_t> val_at;                                                 // [日并集轴] 两类账的行 (估值的源下标; −1 = 账无该日 / 没算成)
};
// 估值行 (行号升序 + 其估值腿; 连同 LinesAxis = 末点分位的全部来源; 派生时同上一份 → 沿用其指针)
using LinesVals = std::vector<std::pair<int, LinesLeg>>;

// 一级: 派生 (结果 / 内容 / 费率 / 成分组 / 价格库发布变才重算): 全段. 行 = 一张扁平表, 组 = 行号表;
//   线按线源缓存 (lines; 日轴 / 费率不变即沿用上一份), 色按配色来源沿用 (LinesPaintKey), 日轴 + 两类账 / 估值行按内容沿用 (身份即版本, 下游键持它)
struct LinesDerived {
  std::shared_ptr<const LinesAxis> axis;                                 // 日并集轴 + 两类账 (派生过即有)
  rule::Fee fee;                                                         // 腿集扣成本的费率 (冲击 + 税佣)
  std::vector<LinesRow> rows;                                            // [行] 全部行 (行号 = 下游各级的下标; 自选组不另建行)
  std::vector<int> group[kRowGroups];                                    // [RowGroup] 组内各行的行号 (组内序):
                                                                         //   组             | 行情键    | 可成交 / 有冲击线           | 理想 / 无冲击线         | 估值腿
                                                                         //   指数/行业/概念 | 篮子线    | 篮子账该线合成 (不扣成本)   | 价格指数 (篮子历史该线) | 篮子账该线
                                                                         //   成分           | 个股 id   | 个股账该只合成 (后复权收盘) | 同可成交 + 个股历史     | 个股账该只
                                                                         //   因子           | -         | 该因子账扣成本合成          | 同腿不扣                | -
                                                                         //   策略           | -         | 全部因子账扣成本合成        | 同腿不扣                | -
                                                                         //   外盘           | 品种号    | 同理想                      | 外盘的价格历史          | -
                                                                         //   账户           | 账户 0    | 同理想                      | 账户的价格历史          | -
                                                                         //   自选           | 同原行    | 同原行                      | 同原行                  | 同原行
                                                                         //   篮子三组 / 成分 / 外盘 / 账户 = 有行情键的行 (腿 = axis->quotes[side] 的键线; 外盘 / 账户无账); 因子 / 策略 = 无行情键的行 (腿集 = 因子账)
                                                                         //   有行情键的行两条线都带日内形 = 价格库发布里该键的分钟收盘 (NAV 选中的 / VAL 标的才有)
                                                                         //   个股历史只价格库留着的个股有 (选中的; 其余成分的理想线 = 可成交线, 同一条);
                                                                         //     理想线的当日尾 = LinesLive
                                                                         //   指数 / 行业 / 概念 = [篮子表段内序] (源没算成也列, 线空); en = BasketTable::code, cn = tag = 切片名 (超长截断) + .等 / .加, hover = en + 全名;
                                                                         //   成分 = 展开行的成分 (前 n_cons 行, 右表挂在展开行下: 篮子 = Census::cons, 权降序; 账户 = 持仓里资产轴上的, 市值降序)
                                                                         //     + 其余选中 / 自选的个股 (收起后照画, 升序); en | cn = 代码 | 简称, hover = 代码 + 权占比 (账户 = 仓位) + 行业 / 估值
                                                                         //   因子 = [items 序, 只含算成的] 该因子单独的缓冲多头 (条目的缓冲本 m × n); id = PortfolioEntry::key,
                                                                         //     en | cn = 因子文件主干 | 中文名 (超长截断), hover = en + 全名 + 池 层 持有期 冲击段 规范串
                                                                         //   策略 = 一行, 组合缓冲多头; en | cn = 组合名 | 缓冲多头
                                                                         //   外盘 = [品种表序 (固定)] 各品种 (market/engine/quote/base/Foreign.hpp; 价格库没有该品种的历史也列, 线空); en | cn = 新浪码 | 简称, hover = 全名 / 类型 / 所名 / 形 / 复权;
                                                                         //     线只取本轴的日根 (不在日脊上的日并进其后首个轴日; 墙钟上另画原始根); 色相按品种号散开
                                                                         //   账户 = 价格库有账户全史才一行 (时间加权净值指数, 带日内形; 当日尾同别的行情键; 可展开 = 持仓); 色相固定
                                                                         //   自选 = 账户行 (有则钉首) + [自选序] 可自选组里同 id 的行 (引原行的行号: 选中 / 展开 / 线 / 色即原行; 主图只按原组画);
                                                                         //     名次在自选之间 (右表按表排); 找不到行的 id (概念换快照没了 / 不在资产轴) 记 watch_lost
                                                                         //   色: 配色组 (指数 / 行业 / 概念 / 因子) 的行一起按相似度 s = max(成员重合, 残差相关) 建 Ward 树, 叶序相邻两行色相差 ∝ 树上分开处两侧平均 1 − s
                                                                         //     (OKLCH 定亮定艳色环); 因子没到齐 / 价格指数未就绪 → 全灰. 右表名列排序 = 色相序 (相似的挨着)
                                                                         //     成员重合 = Census::overlap (只篮子之间), 残差相关 = 理想线末段日收益对全A.加回归的残差相关; 成分 = 按全局 id 黄金角散开
  std::map<std::string, int> index;                                      // 行 id → 行号 (选中解析)
  std::map<LineSrc, std::shared_ptr<const Line>> lines;                  // 线源 → 线 (各行的线都是这里的; 同源即同一条)
  std::shared_ptr<const LinesVals> vals;                                 // 估值行 (派生过即有)
  int n_ready = 0, n_err = 0, n_wait = 0;                                // 已算成 / 算失败 / 未到的因子数
  size_t n_cons = 0;                                                     // 成分组前 n_cons 行 = 展开行的成分
  std::vector<std::string> watch_lost;                                   // 找不到行的自选 id (自选序)
  std::vector<std::shared_ptr<const alpha::app::PortfolioLedger>> books; // [因子行] 因子账 (因子 / 策略行的腿)
  std::shared_ptr<const quote::PriceView> view;                          // 理想线的价格历史 / 日内形 / 成分表的源 (价格库在用的发布; 空 = 未发布)
  base::Ymd live = 0;                                                    // 当日 (接得上日脊才有; 已并进日轴)
  LinesPaintKey paint;                                                   // 配色的来源
  const std::vector<base::Ymd> &dates() const { return axis->dates; }
  // 行 id 的行号; 无 → −1
  int at(const std::string &id) const {
    const auto it = index.find(id);
    return it == index.end() ? -1 : it->second;
  }
  const LinesRow &row(int i) const { return rows[static_cast<size_t>(i)]; }
  // 账户行的行号; 无 → −1
  int account() const { return group[kGroupAccount].empty() ? -1 : group[kGroupAccount][0]; }
  // 篮子全表的普查 (成分 / 成员重合); 价格库用不了 / 未发布 → nullptr
  const quote::Census *census() const { return view ? view->census.get() : nullptr; }
};

// 一级旁支: 理想线的当日尾 (派生 / 各行行情源变才重算, 只几个点): 理想线接着价格历史、其源 (Frame::of) 当日接得上的行
struct LinesLive {
  std::vector<quote::Source> src; // [行] 有行情键的行: 其行情源 (当日尾 / 右表 / 走势列同读它, 见 LinesCtx::src); 其余行 = 空
  std::vector<LineTail> tail;     // [行]
  uint64_t gen = 0;
  std::vector<uint64_t> changed; // [行] 行情源末次变动
  std::array<uint64_t, kRowGroups> group{};
  std::shared_ptr<const quote::Holdings> hold;
};

// 二级: VAL / MARGIN 标的的滚动分位 (只随标的 / 窗长; 滚动窗 = lib/rule/ValRoll.hpp). 每口 v (估值五口 = 收益率 EP / BP / SP / CP / DY, 两融两口 = 余额占比 RZ / RQ)
// 按贵度 −v (升 = 贵) 逐日在过去 N 自然年 (含当日; N = band_years) 窗内取 valroll::kBandQs 分位 (band 两页同一画法);
// 当日分位的键: 估值口 = 贵度 (高 = 贵), 两融口 = v 本身 (高 = 占比高); 估值史 (首个可算日起) 不满 1 年 → 不画 (不足 N 年先扩张窗)
inline constexpr int kBandYearsDef = 1, kBandYearsMax = 15;
// 绝对估值等值线的档: 标的全史倍数 m (= 1 / 收益率) 区间两头各剔 kContourTrim 分位 (近 0 收益率的日子倍数极大, 不让它撑开区间), kContours 等分
inline constexpr int kContours = 20;
inline constexpr double kContourTrim = 0.02;
// 标的一口 [日并集轴]. 标的全日 ↔ 末点分位 LinesPcts 各行一日 (lines/Valuation.cpp)
struct LinesRoll {
  std::vector<float> q[rule::valroll::kBandQ]; // 窗内贵度 valroll::kBandQs 加权分位处的收益率 (便宜 → 贵 = 降序; NaN = 史不满 1 年 / 账无该日)
  std::vector<float> pct;                      // 当日键在窗内的加权分位 (%, 估值口高 = 贵 / 两融口高 = 占比高; NaN = 同上 / 当日不可算)
  std::vector<uint8_t> band;                   // 当日 band 可画 (窗内可算点收益率全 > 0, 价格全有解; 分位照算不受限)
  std::vector<double> levels;                  // 等值线倍数 (升序, kContours 档); 空 = 全史不可算
};
using LinesRolls = std::array<LinesRoll, kPoolVals>; // [PoolVal]
// 二级 (另一份): 各估值行各口截至区间末的末个可算日 (视图按区间起点取舍: 落在区间内 (含起点前收日) 才用)
struct LinesLastPct {
  int k = -1;        // 该日 [日并集轴]; −1 = 无
  double pct = kNaN; // 估值分位 (%; 同 LinesRoll::pct 的定义)
};
using LinesPcts = std::vector<std::array<LinesLastPct, kPoolVals>>; // [行][PoolVal]; 无估值腿的行全无

// 日内形 = 视窗内各日的槽和收盘价, 锚在各日末点。两条线日槽相同即共用。
struct MinutePath {
  struct Point {
    uint32_t slot;
    float close;
  };
  std::vector<Point> points;
  std::vector<float> anchor;  // [日 - first]
  std::vector<uint32_t> ends; // 各有点日的末点 (切片下标)
  std::vector<uint32_t> lod;  // [切片下标] 各日首 / 低 / 高 / 末
  int first = 0;
};

// 三级: 区间视图 (派生 / 滚动分位 / 区间变才重算), 与 LinesDerived 逐行对仗
// 线 c (+ 尾) 在日段 [d0, d1) 的切片 (不拷数据): 源点 [j0, j1) = 区间前末点 (无则自身首点) + 区间内各点, 首点 x 钉到 x0, y / base (base = 区间起点前收) → 起点 1
struct LinesSlice {
  LineRef c;
  size_t j0 = 0, j1 = 0; // 空 = j0 == j1
  double x0 = 0.0, base = 1.0;
  float ann = kNaN;    // 区间复利年化 (%; 不足一日 = NaN)
  float sharpe = kNaN; // 区间日频夏普年化 (不足两日 / 日收益无波动 = NaN)
  uint64_t live = 0;
  std::shared_ptr<const MinutePath> path;
  size_t history() const { return std::min(j1, c.c->size()); }
  size_t past_size() const { return path ? 1 + path->points.size() : std::max(j0, history()) - j0; }
  size_t size() const { return path ? 1 + path->points.size() + j1 - history() : j1 - j0; }
  bool minute(size_t i) const { return path && i && i <= path->points.size(); }
  size_t raw(size_t i) const { return !path || !i ? j0 + i : history() + i - 1 - path->points.size(); }
  double x(size_t i) const { return minute(i) ? path->points[i - 1].slot : std::max(c.x(raw(i)), x0); }
  int day(size_t i) const { return minute(i) ? static_cast<int>(path->points[i - 1].slot / kSlots) : c.day(raw(i)); }
  double level(size_t i) const {
    if (!minute(i))
      return c.y(raw(i));
    const int k = day(i);
    return c.c->end(k + 1) * (static_cast<double>(path->points[i - 1].close) / path->anchor[static_cast<size_t>(k - path->first)]);
  }
  double y(size_t i) const { return level(i) / base; }
  bool est(size_t i) const { return !minute(i) && c.est(raw(i)); }
};
// MARGIN 右表的区间末数 (估值行; 区间内 (含起点前收日) 末个有总市值的日, 见 Ledger::cap): 总市值 | 两融两口余额 [亿元] | 两融两口余额占比; 只占比有名次
enum MarginNum : int { kMarCap,
                       kMarBal,
                       kMarPct = kMarBal + kMarginVals };
inline constexpr int kMarginNums = kMarPct + kMarginVals;
// 一口 band 的档线 (VAL / MARGIN 主图 / CTA 价格图同一形同一画法 plot_band_lines): y[j] 逐点升序 (下 → 上; NaN = 断开),
// segs = y 全有限的连续段 [i0, i1) (填色按段画: PlotShaded 不跳 NaN)
struct BandLines {
  std::vector<double> y[rule::valroll::kBandQ];
  std::vector<std::pair<int, int>> segs;
  BandLines() = default;
  explicit BandLines(size_t n) {
    for (std::vector<double> &v : y)
      v.assign(n, kNaN);
  }
  size_t size() const { return y[0].size(); }
  // 点 i (升序逐点放) 的各档 = s · m_j (m 见 BandSrc::band); 各档全有限 → 并进连续段
  void put(size_t i, double s, const double (&m)[rule::valroll::kBandQ]) {
    bool all = true;
    for (int j = 0; j < rule::valroll::kBandQ; ++j)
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
  const std::vector<base::Ymd> &dates;
  const std::vector<int32_t> &at;
  const float *v; // nullptr = 无估值腿
  const LinesRoll &roll;
  bool margin; // 两融口
  // 日 day 的轴下标 (不在轴上 → −1)
  int k_of(base::Ymd day) const {
    const size_t k = base::index(dates, day);
    return k < dates.size() ? static_cast<int>(k) : -1;
  }
  // 轴日 k 的 v / 估值分位 (k < 0 / 账无该日 / 不可算 = NaN)
  double v_at(int k) const { return v && k >= 0 && at[static_cast<size_t>(k)] >= 0 ? v[at[static_cast<size_t>(k)]] : kNaN; }
  bool rolled(int k) const { return k >= 0 && static_cast<size_t>(k) < roll.pct.size(); } // 滚动分位覆盖轴日 k (空腿 = 全不覆盖)
  double pct(int k) const { return rolled(k) ? roll.pct[static_cast<size_t>(k)] : kNaN; }
  // 轴日 k 的 band 各档 m (升序 = 下 → 上): 估值口 = 对价格的倍数 v / q_j (便宜 → 贵; 价格档 = P · m; v ≤ 0 / 窗内有无解点 → false, q_j ≤ 0 的档 NaN);
  //   两融口 = 分位档的占比本身 (低 → 高). 无分位 → false
  bool band(int k, double (&m)[rule::valroll::kBandQ]) const {
    if (!rolled(k) || !std::isfinite(roll.q[0][static_cast<size_t>(k)]))
      return false;
    const size_t kk = static_cast<size_t>(k);
    if (margin) { // q 按贵度升 = 占比降: 反过来即占比升序
      for (int j = 0; j < rule::valroll::kBandQ; ++j)
        m[j] = roll.q[rule::valroll::kBandQ - 1 - j][kk];
      return true;
    }
    const double x = v_at(k);
    if (!(x > 0.0) || !roll.band[kk])
      return false;
    for (int j = 0; j < rule::valroll::kBandQ; ++j)
      m[j] = roll.q[j][kk] > 0.f ? x / roll.q[j][kk] : kNaN;
    return true;
  }
  // n 点的档线 (VAL / MARGIN 主图 / CTA PB Band / CTA 估值线同一核): 点 i 在轴日 k(i), 档 = s(i) · m (s = 价格; 两融口 / 只要倍数时为常数)
  template <class K, class S>
  BandLines lines(size_t n, const K &k, const S &s) const {
    BandLines o(n);
    double m[rule::valroll::kBandQ];
    for (size_t i = 0; i < n; ++i)
      if (band(k(i), m))
        o.put(i, s(i), m);
    return o;
  }
};
// 日轴 ax 上估值腿 lg (空 = 无) 第 b 口的 band 源; r = 该腿的滚动分位 (make_lines_roll)
inline BandSrc band_src(const LinesAxis &ax, const LinesLeg &lg, int b, const LinesRolls &r) {
  return {ax.dates, ax.val_at, lg.b ? leg_val(lg, b) : nullptr, r[static_cast<size_t>(b)], margin_val(b)};
}

// VAL / MARGIN 标的的一口 band (PoolVal): 标的理想线切片的日末点上, x = LinesView::band_x
//   估值口 = 价格空间 (y 与价格线同轴); 两融口 = 占比空间 (%, 与价格线分轴: 余额不随价格走, 不换算)
struct LinesBand {
  bool ok = false;             // 区间内有分位点 (否则其余空)
  BandLines lines;             // 估值口 = P · v / q_j (v = 当日收益率), 便宜 → 贵; 两融口 = 分位档的占比 (%), 占比低 → 高
  std::vector<double> unit;    // 估值口: P · v (v ≤ 0 / 不可算 = NaN; 不看分位): 倍数 m (= 1 / v) 的绝对估值等值线 y = unit · m
  std::vector<double> levels;  // 估值口: 等值线倍数 (= LinesRoll::levels)
  std::vector<double> ratio;   // 两融口: 当日占比 (%; 不可算 = NaN)
  double now = 0.0, pct = 0.0; // 区间末个有分位点的收益率 / 余额占比 · 估值分位 (%, 见 LinesRoll::pct)
  double bal = kNaN;           // 两融口: 同日余额 (亿元, Ledger::bal)
};
// 逐行的值 (NaN = 不可算); 名次在右表按表现排 (LinesSheet)
struct LinesView {
  std::vector<std::array<LinesSlice, kPairLines>> slice; // [行][PairLine] (NAV 数值列只经 nav_num 读它)
  std::vector<std::array<double, kPoolVals>> pct;        // [行][PoolVal] VAL / MARGIN 表格: 区间末个可算日的估值分位 (%)
  std::vector<std::array<double, kMarginNums>> margin;   // [行][MarginNum] MARGIN 表格: 区间末数
  std::vector<quote::EquityPt> account;                  // 账户线的读数 [账户理想线切片点] (悬停; 窗 = 区间, market::quote::EquityWalk; 空 = 无)
  std::vector<double> band_x, band_p;                    // VAL / MARGIN 标的理想线切片的日末点 x / 点位 (各口 band 共用; 未选 → 空)
  LinesBand band[kPoolVals];                             // [PoolVal] 标的的
};
// 行 r 的 NAV 数值列 k (NavNum; s = 该行两线的切片): 两线区间年化 / 可成交线区间夏普 / 可成交线年换手
inline double nav_num(const LinesRow &r, const std::array<LinesSlice, kPairLines> &s, int k) {
  return k == kNumSharpe ? s[kTrade].sharpe : k == kNumTurn ? r.line[kTrade]->turn
                                                            : s[static_cast<size_t>(k)].ann;
}

// 各级缓存 (Stage) 的键 = 各级入口的参数 (上级整份以 gen 代表, 上级的部分以其身份代表; 实物另传)
struct LinesDerKey {
  uint64_t gen = 0, items = 0;                  // PortfolioService::res_gen / app::PortfolioState::items_gen
  std::string name;                             // 当前组合 (策略行)
  std::shared_ptr<const quote::PriceView> view; // 价格库在用的发布 (空 = 未发布)
  base::Ymd live = 0;                           // 当日 (接得上日脊才有, 否则 0)
  rule::Fee fee;                                // 费率 (冲击 + 税佣)
  size_t infos = 0;                             // 基本面档案数 (成分行名 / 悬停; 首次载入)
  std::string open;                             // 展开行 (篮子 / 账户)
  std::vector<uint32_t> stocks;                 // 选中的个股 (升序; 成分组)
  std::vector<std::string> watch;               // 自选 (行 id, 自选序; 自选组, 其中的个股也进成分组)
  std::shared_ptr<const quote::Holdings> hold;  // 展开账户时的成分
  bool operator==(const LinesDerKey &) const = default;
};
// 历史随派生 gen, 当日随帧的当日三路摊平 (盘口和订阅码不进线的键)
struct LinesLiveKey {
  uint64_t der = 0;
  quote::Live live;
  bool operator==(const LinesLiveKey &) const = default;
};
struct LinesRollKey {
  std::shared_ptr<const LinesAxis> axis; // 日轴 + 两类账 (LinesDerived::axis; 持着 ⇒ 腿所指的账活着)
  LinesLeg leg;                          // VAL / MARGIN 标的在用的估值腿 (val_leg; 空腿 → 空)
  int years = 0;                         // 窗长
  int lo = 0, hi = 0;                    // 本页所读口段
  bool operator==(const LinesRollKey &) const = default;
};
struct LinesPctKey {
  std::shared_ptr<const LinesAxis> axis; // 同上
  std::shared_ptr<const LinesVals> vals; // 估值行 (LinesDerived::vals)
  size_t rows = 0;                       // 行数 (结果按行对齐; 估值行不变而行增减也得重排)
  int years = 0;                         // 窗长
  int d1 = 0;                            // 区间末 (日并集轴下标)
  WeighFlip flip;                        // 估值换权重的行 (val_leg)
  int lo = 0, hi = 0;
  bool operator==(const LinesPctKey &) const = default;
};
struct LinesViewKey {
  uint64_t der = 0, roll = 0, pct = 0;
  int pin = -1;       // VAL / MARGIN 标的 (行号; −1 = 无)
  int d0 = 0, d1 = 0; // 区间 (日并集轴下标)
  WeighFlip flip;     // 估值换权重的行 (MARGIN 区间末占比 / 标的 band)
  int lo = 0, hi = 0;
  bool nums = false;     // 右表读区间统计, 逐行切片
  std::vector<int> plot; // 画分钟形状的行
  bool operator==(const LinesViewKey &) const = default;
};

// 一级: items = 当前组合的条目 (键的 items 代), res = 组合 / 行情两类的账 (键的 gen 代), infos = 基本面档案 (键的 infos 数); d = 上一份 (按线源沿用) → 本份
void make_lines_derived(const LinesDerKey &key, const std::vector<alpha::portfolios::PortfolioItem> &items, const alpha::app::PortfolioResult &res, const data::asset::StockInfos &infos, LinesDerived &d);
// 行情键 ⇄ 有行情键的行的 id (互逆; 落盘的选中 / 自选同用): 篮子 = pf_ + 切片代码 + 权重后缀 (概念换快照线号会变, 切片代码不变) / 个股 = stk_ + 全局 id
//   / 外盘 = fx_ + 新浪码 (品种表增删不错位) / 账户 = account; 因子 / 策略 / 找不到的 id (含盘上读回的不合写法 / 轴外下标) → 无
std::string row_id(quote::Ref r);
quote::Ref row_ref(const std::string &id);
// 旁支: 各行的行情源 (逐行 Frame::of 一次; 源没换的行不动) + 理想线的当日尾; f = 键所取的帧, full = 派生换了 (各行重算)
void make_lines_live(const LinesLiveKey &key, bool full, const quote::Frame &f, const LinesDerived &d, LinesLive &t);
// 二级: 标的估值腿各口 [PoolVal] 的滚动分位 (只读键)
void make_lines_roll(const LinesRollKey &key, LinesRolls &r);
// 二级: 区间末之前各估值行各口的末个可算日; d = 行 (估值换权重按行 id)
void make_lines_pct(const LinesPctKey &key, const LinesDerived &d, LinesPcts &p);
// 三级: 区间视图; t = 当日尾, r / p = 二级的
void make_lines_view(const LinesViewKey &key, const LinesDerived &d, const LinesLive &t, const LinesRolls &r, const LinesPcts &p, LinesView &v, bool full);

namespace detail {
std::vector<size_t> days_on(const std::vector<base::Ymd> &axis, const std::vector<base::Ymd> &src);
Line build_line(const std::vector<base::Ymd> &axis, const LineSrc &s, const rule::Fee &fee);
void intraday(const std::vector<base::Ymd> &axis, const quote::Series &m, LinesSlice &s, const LinesSlice *other);
void append_tail(LineTail &o, const Line &c, size_t k, const quote::Day &y, bool minutes);
void paint(LinesDerived &d, const LinesDerived &o);
} // namespace detail

} // namespace market::gui