#pragma once
// 选池引擎: all.bar L_1day 日行 → 原料带 Strip (每进程代一份) → 次序 Order → 逐行成员 (features/engine/schema/Pool.hpp 的一组参数) → 篮子账 Perf (Style 页) / 选股表 Picks (池表各子池)
//   行 r = all.bar 第 r 个已落盘日; 行 r 的键 / 资产态 = L_1day 行 r (= r+1 盘前态); 交易日 d 的成员 = 源行 src_of(周期, d) 选出的, 无前视
//   次序 (选股只看次序) = 风格键升序 (现排, 同风格的池共用); 调优 (Style 页) 与落地 (选股表) 同一条行扫: 调优次序整列留存 (rank), 落地当行即选 (picks)
//   持仓权 (篮子账 / 行情篮子 / 回测池篮子同一份, Strip::omega): 源行的目标权 (等权 1 / 加权 收盘总市值) 随其后各日收益漂移; 日频 = 目标权;
//     漂移两份各自自洽: 价 (grow, 行情价格指数 / 画像) ⇄ 账 (gain = 账集前一批的续持收益, 账集目标权; 不换源的日无交易)
//   交易日 d 的收益 = close_d / 前收 − 1 (前收 = 行 d−1 的 pre_close, 已除权; d 无成交 → 0) ⇒ grow = 后复权收盘价, 不看可成交 (与行情侧价格指数同口径)
#include "features/engine/pool/Panel.hpp" // Temp (实盘临时日)
#include "features/engine/schema/Pool.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "lib/base/container/Csr.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/base/thread/Progress.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/factor/stat/model/Label.hpp" // LabelData
#include "lib/factor/stat/model/Lines.hpp" // BookLines (选池账)

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace features::pool {

// all.bar L_1day 日行 (原料带 / 行情篮子合成同一张列表): 列序 = DayCol; 首段 = 日层 K 线列 (KCol 同序) + 前收 = 行情篮子日根读的前 kQuoteCols 列; 切片列按维序, 过滤逐项一列;
// 末四列 = 截面门控 cs_valid + T+1 标签 (lb_t1 做多 / lb_nom_t1 名义 / lb_entry_ok 建仓可成交码, lib/rule/Label.hpp): 选池回测的可成交账 (标签有效判据与评估装载同一份 metacol::lab_ok)
enum DayCol : size_t { kColTs = kKTs,
                       kColOpen = kKOpen,
                       kColHigh = kKHigh,
                       kColLow = kKLow,
                       kColClose = kKClose,
                       kColAmount = kKAmount,
                       kColPre = kKCols,
                       kQuoteCols,
                       kColShares = kQuoteCols,
                       kColInd,
                       kColListAge,
                       kColDelistAge,
                       kColSusp,
                       kColSlice,
                       kColCs = kColSlice + kSlices - 1 + kFilters,
                       kColLab,
                       kColNom,
                       kColEntry,
                       kDayCols };
std::vector<size_t> day_cols(size_t n = kDayCols); // 前 n 列的库列下标

// 周序号 (周一起)
int64_t week_of(base::Ymd d);
// d 之后首个交易日: rows (升序) 内取 upper_bound, 超出末日取次个工作日 (节假日待日历同步后纠正)
base::Ymd next_day(std::span<const base::Ymd> rows, base::Ymd d);
// 调仓日历 (选股表 / 篮子账 / 行情篮子 / 回测池篮子同一份): 交易日 d 的成员源行 = rows (升序) 里 d 之前的末行 (日频) / d 所在周之前的末行 (周频);
//   无 → SIZE_MAX
size_t src_of(Rebal rb, std::span<const base::Ymd> rows, base::Ymd d);
// 相邻交易日 prev → d 换源 (d 起回到新源的目标权; 行情补段无原料带行时用)
bool rebal_at(Rebal rb, base::Ymd prev, base::Ymd d);

// 续算判据: 已做的日 done 是此刻日轴 now 的非空前缀
bool extends(std::span<const base::Ymd> done, std::span<const base::Ymd> now);
// all.bar 库 + 已落盘日 (Style 页 / 行情篮子 / CTA 同一段开场): lack 非空 = 用不了 (未建 / 落盘不足 2 日), 以用处 what 开头
struct AllBar {
  store::Lib lib;
  std::vector<base::Ymd> dates;
  std::string lack;
};
AllBar all_bar(std::string_view what);

// 资产类: 行 r 的在市资产 (见 schema/Pool.hpp; 各划分列有类) 按各切片维的类归一类 (混合进制, 末维最低位; 过滤维的类 = 中的项的位集); 切片 = 若干类的并
inline constexpr size_t slice_radix(int k) { return kDimDefs[kDimSt + k].kind == kKindFilter ? size_t{1} << dim_size(kDimSt + k) : static_cast<size_t>(dim_size(kDimSt + k)); }
inline constexpr size_t kClasses = [] {
  size_t n = 1;
  for (int k = 0; k < kSlices; ++k)
    n *= slice_radix(k);
  return n;
}();
static_assert(kClasses <= UINT16_MAX, "类号与不在市标记须放得进 uint16_t");
inline constexpr uint16_t kOut = static_cast<uint16_t>(kClasses); // 不在市
bool covers(const Spec &s, size_t c);                             // 类 c 在 s 的切片内

using Aid = uint16_t; // all.bar 轴下标

// 一行的次序: seq [len] = 有限键资产按 (键, 下标) 升序 + 在市者在 seq 里的位置 pos 按 (类, 位置) 升序 (类段长 n [kClasses])
//   n_listed = 类内在市数 (原料带的, 覆盖率的分母); 全市场只读 cls (Strip::row)
struct Order {
  const uint16_t *cls = nullptr;      // [A] 类号
  const uint16_t *n_listed = nullptr; // [kClasses]
  const Aid *seq = nullptr;           // [len]
  size_t len = 0;
  const uint16_t *n = nullptr; // [kClasses]
  const Aid *pos = nullptr;    // [Σ n]
  size_t A = 0;
};

struct Strip;
// 持仓权的漂移序列: 价 = 收盘价链 grow ⇄ 账 = 标签续持收益链 gain (与 Stat 账集前一批的漂移同式)
enum class Drift : uint8_t { Price,
                             Book };
// 一个风格逐行的次序 (行宽 A)
struct Orders {
  std::vector<Aid> seq;      // [行 · A]
  std::vector<uint16_t> len; // [行] seq 长
  std::vector<uint16_t> n;   // [行 · kClasses]
  std::vector<Aid> pos;      // [行 · A] (行尾 Σ n 之后不用)
  size_t rows() const { return len.size(); }
  void resize(size_t R, size_t A);
  Order row(const Strip &t, size_t r) const;
};

// 原料带: all.bar 全轴 × 已落盘日
struct Strip {
  data::fund::PoolAxis axis;      // all.bar 轴 (全局唯一轴源)
  std::vector<base::Ymd> dates;   // 行 = 已落盘日 (升序)
  uint64_t line = 0;              // 谱系: 同谱系 = 同轴且日轴互为前缀 (增量补行沿用, 重建换新)
  std::vector<uint16_t> cls;      // [行 · A] 类号 (不在市 = kOut)
  std::vector<uint16_t> n_listed; // [行 · kClasses] 类内在市数
  std::vector<uint8_t> ind;       // [行 · A] 申万一级 (0 = 未知; 在市者已知)
  std::vector<float> mcap;        // [行 · A] 收盘总市值 = close_day × total_shares (缺 → 0)
  std::vector<float> grow;        // [行 · A] 累计增长 Π_{0 < k ≤ 行} (1 + 日收益) (首行 1) = 后复权收盘价 (除权除息日不断)
  std::vector<float> gain;        // [行 · A] 账的累计增长 Π_{0 < k ≤ 行} (1 + 行 k−1 的续持收益) (首行 1; 行 k−1 无标签 → 不变): 账集前一批漂移的同一式
  factor::stat::LabelData t1;     // 行收盘建仓的 T+1 逐格标签 (解码 metacol::lab_bits)
  std::vector<uint8_t> eo;        // [行 · A] 建仓价点的可成交码 (kEoBuy | kEoSell; 门控外 = 0)
  std::vector<float> pre;         // [A] 末行前收 (续行的收益)
  size_t A() const { return axis.size(); }
  size_t days() const { return dates.size(); }
  size_t row_of(base::Ymd d) const;        // d 的行 (须在)
  base::Ymd holding_after(size_t r) const; // 行 r 收盘建仓对应的持仓交易日 (= r+1 日; 末行 = next_day)
  Order row(size_t r) const;               // 行 r 的类号 (无次序: 只够全市场选)
  // 资产 a 行 r → q 的收益比 grow_q / grow_r
  float rel(size_t r, size_t q, size_t a) const {
    const size_t n = A();
    return grow[q * n + a] / grow[r * n + a];
  }
  // 资产 a 在行 q 收盘的持仓权 = 源行 r 的目标权 (等权 1 / 加权 mcap) × 漂移 d 的 r → q 增长比 (r ≤ q; r = q → 目标权)
  float omega(size_t r, size_t q, size_t a, Weight w, Drift d) const;
};
// all.bar 库 lib 的原料带: 每进程代一份, 已落盘日多出的行增量补 (轴变 / 旧行不再是前缀 → 重建; 进度 Loading = 行数); 取消 / 库判废 → nullptr
std::shared_ptr<const Strip> strip(const store::Lib &lib, std::span<const base::Ymd> dates, const std::atomic<bool> &cancel, base::Progress &prog);
// 只读末尾 n 行 (风控日结), 不占全期原料带的缓存
std::shared_ptr<const Strip> strip_tail(const AllBar &bar, size_t n, const std::atomic<bool> &cancel, base::Progress &prog);
// 风格 st 的次序 rk 补到 t 的末行 (rk 已排的行 = t 的同谱系前缀行; 只用原料带的风格不读库; 进度 Loading = 行数); 取消 / 库判废 → false (rk 不变)
bool rank(const store::Lib &lib, const Strip &t, Style st, base::exec::ForkJoin &ex, const std::atomic<bool> &cancel, base::Progress &prog, Orders &rk);

// 选股: 次序 = s 的风格的; 行内切片, 有限键覆盖率 (次序内 / 切片内在市) < kCover → 空 (键未到齐时不按残缺截面截两端, 不建仓);
//   否则自次序的一端往里取前 N: 低端 / 高端 (并列时低端取下标小的, 高端取下标大的; 不足 N 则全取)
//   取法按代价二选一 (结果相同): 沿次序扫 / 按类段收拢 (pos); 全市场 = 切片内在市全取 (不看次序)
inline constexpr float kCover = 0.8f;
class Selector {
public:
  explicit Selector(const Spec &s);
  Style style() const { return s_.style(); }
  void at(const Order &o, std::vector<Aid> &out) const; // out = 成员 (资产下标升序)

private:
  Spec s_;
  std::vector<uint8_t> in_;   // [类号 (含 kOut)] 在切片内
  std::vector<uint16_t> cls_; // 切片内的类
};

// 篮子账 (两种权重同一趟, 键 = 权重; 账集 = lib/factor/stat/book/Book.hpp target_rows, 与因子账 / 行情篮子同一份): 行 r 收盘建仓的一批
//   (持仓日 r + 1) 的成员 = pick(源行 src_of(rb, 行, r + 1 日)) (换源才重选), 目标权 = Strip::omega (源行目标权随价漂移到行 r 收盘);
//   收益 = 真持有成员 (建仓价点可买, 或沿交接链回走 ≤ kChainDays 日到可买) 按目标权归一的 T+1 标签 (次日仍是成员 = 续持取名义值);
//   流水 = 两侧量 + 卖不出的量 (不付冲击; 与行情篮子账同形同口径, 净 = BookLines::net)
struct Perf : factor::stat::BookLines { // 线 = Weight, 期 = 日 (收益记平仓日 / 流水记建仓日; 首日 / 未建仓 0)
  size_t first = 0;                     // 首个有仓日 (无 → days)
};
using Pick = std::function<void(size_t r, std::vector<Aid> &out)>;
void perf(const Strip &t, Rebal rb, const Pick &pick, Perf &b);

// 选股表 (池表全部子池同一份): 原料带的行 r → 子池参数在行 r 选出的成员 (all.bar 轴下标升序; 周频池也逐行选)
//   子池库成员 (features/engine/pool/Panel.hpp) / 篮子成员 (features/engine/pool/Basket.hpp members: 行情篮子 / 回测池篮子) 同读它
struct Picks {
  std::shared_ptr<const Strip> strip; // 行 = strip->dates
  std::vector<base::Csr<Aid>> rows;   // [p − 1] 行 → 成员
  // 子池 p (≥ 1) 在交易日 d 的源行 (按池的周期; 无 → SIZE_MAX) / 行 r 选出的成员 / d 的成员 (无源 = 空)
  size_t src(PoolId p, base::Ymd d) const;
  std::span<const Aid> row(PoolId p, size_t r) const;
  std::span<const Aid> of(PoolId p, base::Ymd d) const;
  // 交易日 d 所在的子池: in [A] |= 各子池 d 的成员之位
  void pools(base::Ymd d, std::span<PoolMask> in) const;
};
// all.bar 库 lib 的选股表: 每进程代一份, 随原料带增量补行 (原料带重建 → 重建; 进度 Loading = 原料带行数 / 新行数); 取消 / 库判废 → nullptr
std::shared_ptr<const Picks> picks(const store::Lib &lib, std::span<const base::Ymd> dates, const std::atomic<bool> &cancel, base::Progress &prog);
// 行情续段: dates 从最早调仓源行起, grow 为该行全轴的价格链 (浮点逐日接续, 不从 1 重新起算)。不占全期缓存。
std::shared_ptr<const Picks> price_picks(const store::Lib &lib, std::span<const base::Ymd> dates, std::span<const float> grow, const std::atomic<bool> &cancel, base::Progress &prog);
// 账的尾窗从交接前带的周频源行起读。个股只取原料带, 不选池。
struct BookSeed {
  std::vector<float> grow, gain;
};
std::shared_ptr<const Picks> book_picks(const store::Lib &lib, std::span<const base::Ymd> dates, bool baskets, const BookSeed &seed,
                                        const std::atomic<bool> &cancel, base::Progress &prog);
// 子池 p (≥ 1) 在交易日 d 的成员 (= picks(lib)->of(p, d)): 只读源行那一日 (原料带行 / 键 / 选股都是逐行的, 同一份核), 不建全史; 无源 = 空; 库判废 → assert
//   tmp = 实盘的临时日 (行接在已落盘日之后, 源行落在其上即读内存行)
std::vector<Aid> picks_at(const store::Lib &lib, std::span<const base::Ymd> rows, PoolId p, base::Ymd d, const Tmp &tmp);

} // namespace features::pool
