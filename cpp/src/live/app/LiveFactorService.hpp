// 实盘因子服务 (Live → Board 各因子缓冲本的来源): Board 的各策略 (组合) × 新浪当日 → 各组合此刻的打分 (alpha/portfolios/LiveFactor.hpp)
//   流程就绪 (lib/state/TaskState.hpp Flow) 后才有请求: 与写库不同代, 读库盘不加锁
//   worker 独占, 一张池表: 池 → 日内特征库 intraday::Bar (features/intraday/Bar.hpp; 实盘面板按网格切片起点一份, 首个用到即后台起建, 与各库读盘重叠;
//     子池先建上游 all.bar 的, 其临时整日供子池选股) + 实盘因子 LivePool (本池所选组合的条目全部登记, 去重的条目集变了即重建);
//     一个线程池; 换行情日即全部重建 (池 / 组合两表同清: 组合不可实时的原因只随条目与池变);
//     数据代变了 (同步换进新数据, 不一定续算重启) 即不可实时的池与组合重判, 可实时的不动 (库没变, 临时整日已在内存)
//   一拍 (GUI 每帧把新浪当日的新一份交来; 新请求覆盖旧的) 三段: 组合 → 所用的池 / 各池推进一次 + 池根秩 eval / 各组合 score → 有一份换了才发布
//   源 = 新浪当日分钟根 (StockRoute) → Bar1mDay, 与 bar1m 分片同一写法 put(a, stamp_row(时间戳), bar): 槽 s 的时间戳 = 槽标号;
//     9:25 撮合 (Day::auction) 单出一根, 从首根里扣掉 (没盯住即仍并在首根); 缺口 (未补到) 当无成交, 补到 (或分钟 K 补精确) 即 intraday::Bar 逐只重放;
//     池内有缺口的只数随池根秩发布 (LiveRanks::holes, Board 标出: 此刻的分不准); 池成分由 LiveHub 交新浪补分钟 K 插队
//   调度 = intraday::Bar::rows_at(Today::low) (各批快照都已走过的 L_1min 行: 其前的根只剩分钟 K 补改); 末行 (收盘集合竞价) 盘中不收
//   一池不可实时 (intraday::Bar::why) / 一组合不可实时 (live_why): 整组带原因发布, 不建
#pragma once

#include "alpha/portfolios/LiveFactor.hpp"
#include "features/bar/minute/Bar1mDay.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/base/thread/Service.hpp"
#include "lib/base/time/Date.hpp"

#include <atomic>
#include <future>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace features {
struct Feature;
}
namespace features::store {
struct Lib;
}
namespace features::intraday {
class Bar;
}
namespace features::fund {
class Panel;
}
namespace market::quote {
struct Today;
}

namespace live::app {

struct LiveFactorRequest {
  uint64_t gen = 0;
  std::vector<std::string> names;                   // Board 的策略 (组合, 摊平序)
  std::shared_ptr<const market::quote::Today> live; // 新浪当日 (行情日 + 个股的当日根)
  const features::Feature *feature = nullptr;       // SharedData::feature (常驻)
  uint64_t data = 0;                                // 数据代 (Asset::generation)
  bool operator==(const LiveFactorRequest &o) const { return names == o.names && live == o.live && feature == o.feature && data == o.data; }
};

// 一份发布: [names] 各组合的打分 (不可实时的只带原因)
struct LiveFactorResult {
  std::vector<std::shared_ptr<const alpha::portfolios::LiveScore>> scores;
};

// 券商代码 (6 位) ⇄ 打分 s 的下标 (资产轴查法同账户一侧): 不在 → s.A()
size_t index_of(const alpha::portfolios::LiveScore &s, const std::string &code);
std::string code_of(const alpha::portfolios::LiveScore &s, size_t a);

class LiveFactorService : public base::Service<LiveFactorService, LiveFactorRequest>, public base::Latest<LiveFactorResult> {
  friend base::Service<LiveFactorService, LiveFactorRequest>;

public:
  static constexpr const char *kName = "LiveFactors";
  LiveFactorService();
  ~LiveFactorService();
  bool building() const { return build_.load(std::memory_order_relaxed); } // 本拍在建 (日内特征库 / 实盘因子); 否则 = 例行的一拍 (推进 + 打分)

private:
  static constexpr base::Phase kStart = base::Phase::Running;
  Progress &board() { return *this; }
  bool run(LiveFactorRequest &req);

  struct Pool {
    std::string why;                                      // 池不可实时 (intraday::Bar::why); 空 = 可
    std::unique_ptr<features::intraday::Bar> bar;         // 日内特征库
    std::unique_ptr<alpha::portfolios::LivePool> factors; // 实盘因子 (登记的条目集 = factors->items())
    bool checked = false;                                 // 已盘后对拍
  };
  struct Port {
    std::vector<alpha::portfolios::PortfolioEntry> es;   // 条目 (变了即重解析)
    std::vector<alpha::portfolios::PortfolioItem> items; // 条目解析 (resolve_portfolio; 不可实时 = 空)
    std::shared_ptr<const alpha::portfolios::LiveScore> s;
  };
  Pool &pool(const std::string &name, const market::quote::Today &live); // 首次用到即建日内特征库 (可否见 intraday::Bar::why; 子池先建上游 all.bar 的)
  size_t feed(Pool &p, const market::quote::Today &live);                // 新浪当日 → 推进到各批齐处 + 盘后对拍; → 池内有缺口的只
  // 库 lib 的实盘面板 (fund::Panel::build_live(库日期轴 + 临时整日)): 面板只随网格切片起点 (fund::Panel::origin) 变, 同起点的库共用一份; 首个用到即后台起建
  std::shared_future<std::shared_ptr<const features::fund::Panel>> fund_of(const features::store::Lib &lib);

  base::exec::ForkJoin ex_{base::exec::hw()};
  std::atomic<bool> build_{false};
  base::Ymd date_ = 0;
  uint64_t data_ = 0;
  std::string checks_;                                                                          // 本行情日各池的对拍报告 (output/run/live/check/<日>.md, 整份重写)
  std::map<base::Ymd, std::shared_future<std::shared_ptr<const features::fund::Panel>>> funds_; // 网格切片起点 → 实盘面板
  std::map<std::string, Pool> pools_;                                                           // 池名 → 日内特征库 + 实盘因子
  std::map<std::string, Port> ports_;                                                           // 组合名 → 末份打分 (条目与所据池根秩都没变即沿用)
  features::bar::Bar1mDay src_;                                                                 // 一池一拍的源 (与日内特征库的上一拍交换, 缓冲复用)
  std::vector<std::shared_ptr<const alpha::portfolios::LiveScore>> last_;                       // 上次发布的
};

} // namespace live::app
