// Lob 档管线 (逐笔 → 订单簿源): 档的源 TierFeed<lob::Tier> + 档入口表 lob_ops. 本 TU fast-math.
#include "features/compute/Pipeline.hpp"

#include "data/asset/Asset.hpp"
#include "features/lob/Core.hpp"
#include "features/lob/book/Replay.hpp"

#include <algorithm>
#include <cassert>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace features::compute {

// 软源: 预取只把当天日文件里本档资产的帧读进 page cache, TS 的 decode 只吃缓存不等磁盘 (TS 不等预取)
template <>
struct TierFeed<lob::Tier> {
  using Core = lob::Core;
  static constexpr bool kHardFeed = false;
  static constexpr const char *kUnit = "单";
  static constexpr size_t kGroup = 1; // 订单簿工作区每 worker 一份, 资产只能逐个推进

  // 源日历: 回测日历 ≤ 末个已编码日, 止于首个待编码日之前 (有归档未编码 ⇒ 数据将至, 不落默认张量;
  //   raw 缺口日 = 无源可编, 在轴内落默认张量)
  static std::vector<base::Ymd> source_dates(const SourceCtx &src) {
    assert(src.asset.backtest.start == src.start_date && "回测日历与配置起点不符 (改配置后没重算覆盖?)");
    std::vector<base::Ymd> dates;
    for (const data::asset::Asset::BacktestDay &day : src.asset.backtest.days) {
      if (day.date > src.asset.orders.max_date || day.pending())
        break;
      dates.push_back(day.date);
    }
    return dates;
  }

  const data::asset::Asset &asset;
  const data::fundamental::PoolAxis &axis;
  std::span<const base::Ymd> dates;
  // 帧目录切成 日期 × 池轴 (行 = dates 下标, 列 = 池轴下标), 持有到全部 worker 退出,
  // 不碰 Asset 上随重扫描换代的那一份; orders.at(date_idx, sub) 直接定址.
  const data::orders::Catalog orders;

  static size_t cell_bytes(size_t) { return 0; } // 软源无源格

  explicit TierFeed(const PipelineArgs &args)
      : asset(args.src.asset), axis(args.libs[TierId::Lob].axis), dates(args.dates),
        orders(args.src.asset.catalog()->slice(args.dates, axis.ids)) {}

  void bind(const store::Ring &) {}

  // 逐笔条数 (扫描时随日文件目录读好, 不碰文件系统)
  size_t weight(size_t sub, size_t d) const { return orders.at(d, sub).head.count; }

  // reader 按偏移升序交给内核预读 (空格子跳过), 字节不进用户态 (decode 在 TS worker 内联)
  size_t prefetch(size_t d) const {
    const std::span<const data::orders::FrameRef> refs = orders.row(d);
    if (std::none_of(refs.begin(), refs.end(), [](const data::orders::FrameRef &ref) { return !ref.empty(); }))
      return 0;
    return data::orders::DayReader(dates[d]).prefetch(refs);
  }

  // 源格 = 日文件里本资产当日的帧引用 (空 = 缺帧)
  const data::orders::FrameRef &cell(size_t sub, size_t d) const { return orders.at(d, sub); }

  // 每 TS worker 一份工作区
  class Runner {
  public:
    Runner(TierFeed &f, int) : feed_(f) {}

    // 源格的逐笔经订单簿进 core, 返回订单数; 缺源 = 不绑订单簿 (零事件日)
    size_t feed(std::span<lob::Core *const> cores, std::span<const size_t> subs, size_t d) {
      assert(cores.size() == 1 && subs.size() == 1);
      lob::Core &core = *cores[0];
      const size_t sub = subs[0];
      const data::orders::FrameRef &ref = feed_.cell(sub, d);
      if (ref.empty())
        return 0;
      const base::Ymd date = feed_.dates[d];

      lob::book::LimitOrderBook &lob = rp_.lob;
      lob.bind(&core, sub, feed_.asset.items[feed_.axis.global(sub)].exch); // 工作区换绑本资产 (簿此刻是干净的)

      // 帧的位置/条数/价位基准都在扫描灌好的帧目录里, 不读任何头; 同一天的
      // 资产共用 reader 里那一个 fd.
      data::orders::FrameView view;
      {
        TRACE_N("DecodeOrders");
        if (!reader_ || reader_->date() != date)
          reader_.emplace(date);
        view = rp_.frame(*reader_, ref);
      }
      const size_t order_num = view.head.count;

      // Batch processing: zero-overhead inlined loop (process_impl inlined into run_frame)
      size_t order_invalid_cnt = 0;
      {
        TRACE_N("ProcessLobs");
        TRACE_VALUE(order_num);
        order_invalid_cnt = lob.run_frame(view);
      }

      // 编码期准入校验 (data::orders::kLobUnusable) 已拦下订单簿抵扣不动的记录, 走到这里即校验漏判
      assert(order_invalid_cnt <= 100 && "Lob TS: 订单簿无效条数超阈值 (准入校验漏判?)");

      diag_.order_invalid += order_invalid_cnt;
      diag_.tob_invalid += lob.get_tob_invalid_count();
      diag_.tob_refresh += lob.get_tob_refresh_count();
      diag_.depth_crossed += lob.get_depth_crossed_count();
      diag_.depth_seen += lob.get_depth_seen_count();
      return order_num;
    }

    // core 收盘之后归还干净工作区 (下一个资产的 bind 断言未绑定; 收盘结算还读簿, 见 LimitOrderBook::bind)
    void release() {
      if (rp_.lob.bound())
        rp_.lob.unbind();
    }

    // 订单簿诊断累计 (交叉簿率 = crossed / seen: 定位报单乱序 / TOB 失效的量级)
    std::string day_log() {
      const Diag g = std::exchange(diag_, {});
      return " | order_invalid=" + std::to_string(g.order_invalid) + " tob_invalid=" + std::to_string(g.tob_invalid) +
             " tob_refresh=" + std::to_string(g.tob_refresh) + " depth_crossed=" + std::to_string(g.depth_crossed) + "/" + std::to_string(g.depth_seen);
    }

  private:
    struct Diag {
      size_t order_invalid = 0, tob_invalid = 0, tob_refresh = 0, depth_crossed = 0, depth_seen = 0;
    };

    TierFeed &feed_;
    Diag diag_; // 自上次 day_log 以来
    // 重放工作区 (订单簿 + 解码器): 每 worker 一个 (非每资产). 簿状态全部日内瞬态 (每个 asset-day bind…unbind),
    // worker 内资产串行, 复用同一套页面 —— 跨资产 cache/TLB 常驻, 稳态零扩容;
    // per-asset 常驻簿的 ~3MB/资产地板 (价位数组 + 池块粒度 + 桶表) 由此消失.
    // 容量按最忙资产奢侈预留 (见 data::orders::kLobOrderCapacity 注释). 解码结果在下一次 frame 前已被
    // run_frame 消费完, 零拷贝契约天然满足; 缓冲自动长到本 worker 最忙资产的单日条数后稳定 (零分配稳态).
    lob::book::Replay rp_;
    // 当天日文件的 fd, 换天才重建 (领养回填会切到旧日, 回来再切回)
    std::optional<data::orders::DayReader> reader_;
  };
};

const TierOps lob_ops = tier_ops_of<lob::Tier>();

} // namespace features::compute
