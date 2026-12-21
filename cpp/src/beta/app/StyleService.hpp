// StyleService — Beta→Style 页的单 worker: 一个风格的参数网格 (features/schema/Pool.hpp Grid) 逐组选池 → 篮子的滚动一年绩效 (平均 / 中位) 与累计中位夏普 + 其逐日截面分位的平均 (打分)
//   原料带 = 每进程代一份 (pool::strip, 与选股表共用; 新落盘日增量补); 风格的次序 (pool::rank) 与篮子账 (权重归 0, 两权重同一趟) 均由 base::Lru 跨风格留存
//   (随原料带增量补行 / 换代清空): 改网格 / 切风格只算新出现的成员
//   全A = 池表首两池 (pool::all_a, 行情篮子同一条; 切片内在市全取, 日频), 两权重
//   请求 = 网格 (风格维只勾打开的那一个) + 回测区间 (只改区间 = 账全在, 只重算绩效); 新请求覆盖旧的. 进度: Loading = 原料 / 键的行数, Running = 待算的篮子数
// 线程模型 (lib/base/thread/Service.hpp, 随对象): 整件发布 Latest<StyleResult> (UI 经 latest)
#pragma once

#include "features/pool/Select.hpp"
#include "lib/base/container/Lru.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/base/thread/Progress.hpp"
#include "lib/base/thread/Service.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/rule/Fee.hpp"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <vector>

namespace beta::app {

struct StyleRequest {
  uint32_t gen = 0;
  features::pool::Grid grid;
  base::Ymd lo = 0, hi = 0; // 回测区间 [lo, hi] (0 = 不限: 自首日 / 到末日)
  rule::Fee fee;            // Config::fee: 篮子线一律净 (毛 − 税佣, 与行情篮子的可成交线同口径); 只改费率 = 账全在, 只重算绩效
  bool operator==(const StyleRequest &) const = default;
};

// 区间 [d0, d1) 内: 起点 = max(首个有仓日, d0 + 1) (基日 d0 = 区间首日, 净值 1);
// 滚动窗: 以日 t 收尾 = [首个晚于 dates[t] 前推一年的日, t], 基日 = 窗起 − 1; 只计满一年的窗 (基日不早于起点 − 1).
// 年 = 基日到 t 的日历跨度 / 365.25
// 一条线在区间内的绩效: 年化 / 夏普 = 各滚动窗的平均与中位; 回撤 / 换手 = 整段 (自起点)
struct StyleStat {
  float ann = std::numeric_limits<float>::quiet_NaN();        // 各窗对数年化的平均, 换回简单收益 (≈ 区间年化复合)
  float ann_med = std::numeric_limits<float>::quiet_NaN();    // 各窗年化收益的中位
  float sharpe = std::numeric_limits<float>::quiet_NaN();     // 各窗夏普 (无风险 0) 的平均
  float sharpe_med = std::numeric_limits<float>::quiet_NaN(); // 各窗夏普的中位 (= 累计中位夏普的末日值)
  float sharpe_pct = std::numeric_limits<float>::quiet_NaN(); // 累计中位夏普的逐日截面分位 (全部线中, 1 = 最高) 在区间内有值各日的平均 (打分)
  float mdd = std::numeric_limits<float>::quiet_NaN();        // 最大回撤 (≥ 0; 峰自基日起)
  float turn = std::numeric_limits<float>::quiet_NaN();       // 年化单边换手 (增仓量 / 年)
};

// 一条篮子线 (一组参数): 累计中位夏普与绩效
struct StyleLine {
  features::pool::Spec spec;
  size_t first = 0;       // 首个有仓日 (全程; 无 → 日数)
  size_t from = 0;        // 首个满一年的窗的收尾日 (无 → d1, 年化 / 夏普 NaN)
  std::vector<float> med; // [日] 累计中位夏普: 收尾日 from … 该日 各窗夏普的中位 (from 前 / 区间外 NaN)
  StyleStat stat;
};

struct StyleResult {
  uint32_t gen = 0; // = 请求的
  features::pool::Grid grid;
  std::string lack;                          // 算不了的原因 (空 = 有结果)
  std::vector<base::Ymd> dates;              // 日轴 (全程)
  size_t d0 = 0, d1 = 0;                     // 回测区间 [d0, d1) (dates 下标; = 请求的 [lo, hi])
  std::vector<float> nav;                    // [日] 全A 等权全程净值 (区间条底线)
  std::vector<StyleLine> lines;              // 网格序 (specs_of); 全程切片为空的组不列
  size_t empty = 0;                          // 不列的组数
  StyleLine bench[features::pool::kWeights]; // [Weight] 全A (spec 不用)
};

class StyleService : public base::Service<StyleService, StyleRequest>, public base::Latest<StyleResult> {
  friend base::Service<StyleService, StyleRequest>;

public:
  static constexpr const char *kName = "StyleWorker";
  StyleService() { start(); }
  ~StyleService() { stop(); }

private:
  static constexpr base::Phase kStart = base::Phase::Loading;
  static constexpr size_t kKeepRanks = 3, kKeepPerfs = 1024; // 留在内存的风格次序数 / 篮子账数
  Progress &board() { return *this; }
  bool run(StyleRequest &req);
  bool reply(const StyleRequest &req, std::string lack, std::shared_ptr<StyleResult> out = nullptr); // 盖上请求的身份 + 原因 → post
  // 区间 [d0, d1) 内逐日: 有累计中位夏普的线按其截面排名 (并列取均秩) → 分位 (1 = 最高); 各线对有值的日取平均 → stat.sharpe_pct
  void rank_pct(std::vector<StyleLine> &lines, size_t d0, size_t d1);
  // 风格 st 补到 strip_ 末行的次序 (提到最新); 取消 / 库判废 → nullptr
  std::shared_ptr<const features::pool::Orders> ranks(const features::store::Lib &lib, features::pool::Style st, const features::pool::Tick &tick);

  base::exec::ForkJoin pool_{base::exec::hw()};                    // 键: 每线程一行的列读 + 排序; 篮子: 每线程一组参数的成员 / 权
  std::shared_ptr<const features::pool::Strip> strip_;             // 上次用的原料带 (空 = 未装)
  base::Lru<features::pool::Style, features::pool::Orders> ranks_; // 风格次序 (原料带重建清空, 补行随用随补)
  base::Lru<features::pool::Spec, features::pool::Perf> perfs_;    // 篮子账 [成员 (权重归 0)] (跨风格留存, 随 strip_ 换代清空)
  std::shared_ptr<const features::pool::Perf> bench_;              // 全A 的账 (随 strip_ 换代清空)
};

} // namespace beta::app