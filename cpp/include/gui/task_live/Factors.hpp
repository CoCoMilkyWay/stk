// 实盘因子服务 (Live → Board 的因子列 / 因子名单的来源): 选中的若干组合 × 新浪当日 → 各组合此刻的打分 (gui/engine/LiveFactor.hpp)
//   worker 独占: 每池一份实盘特征 LiveBar (worker/live/LiveBar.hpp; 基本面面板按库首日共用) + 每组合一份 LivePortfolio + 一个线程池; 换行情日即全部重建
//   一拍 (GUI 每帧把新浪当日的新一份交来; 新请求覆盖旧的) 三段: 组合 → 所用的池 / 各池推进一次 / 各组合重评 → 有一份换了才发布
//   源 = 新浪当日分钟根 (StockService) → Bar1mDay, 与 bar1m 分片同一写法 put(a, stamp_row(时间戳), bar): 槽 s 的时间戳 = 槽标号;
//     9:25 撮合 (Day::auction) 单出一根, 从首根里扣掉 (没盯住即仍并在首根); 缺口 (未补到) 当无成交, 补到即 LiveBar 从续算点重放
//   调度 = L_1min 行 m 已走完 ⇔ 行情时刻 ≥ 该分钟末 (墙钟); 末行 (收盘集合竞价) 盘中不收
//   一池不可实时 (LiveBar::why) / 一组合不可实时 (live_why): 整组带原因发布, 不建
#pragma once

#include "features/Bar1mDay.hpp"
#include "gui/engine/LiveFactor.hpp"
#include "gui/util/Service.hpp"
#include "misc/date.hpp"
#include "misc/exec.hpp"

#include <map>
#include <memory>
#include <string>
#include <vector>

struct Feature;
class LiveBar;
namespace fund {
class Panel;
}
namespace GUI::Quote {
struct Live;
}

namespace GUI::Live {

struct FactorsReq {
  uint64_t gen = 0;
  std::vector<std::string> names;          // 选中的组合 (Board 列序)
  std::shared_ptr<const Quote::Live> live; // 新浪当日 (行情日 + 个股的当日根)
  const Feature *feature = nullptr;        // SharedData::feature (常驻)
  bool operator==(const FactorsReq &o) const { return names == o.names && live == o.live && feature == o.feature; }
};

// 一份发布: [names] 各组合的打分 (不可实时的只带原因)
struct FactorsOut {
  std::vector<std::shared_ptr<const Engine::LiveScore>> scores;
};

// 券商代码 (6 位) ⇄ 打分 s 的下标 (资产轴查法同账户一侧): 不在 → s.ids.size()
size_t index_of(const Engine::LiveScore &s, const std::string &code);
std::string code_of(const Engine::LiveScore &s, size_t a);

class FactorsService : public Service<FactorsService, FactorsReq>, public Latest<FactorsOut> {
  friend Service<FactorsService, FactorsReq>;

public:
  static constexpr const char *kName = "LiveFactors";
  FactorsService();
  ~FactorsService();

private:
  static constexpr Phase kStart = Phase::Running;
  Progress &board() { return *this; }
  bool run(FactorsReq &req);

  struct Pool {
    std::string why;
    std::unique_ptr<LiveBar> bar;
    bool checked = false; // 已盘后对拍
  };
  Pool &pool(const std::string &name, const Quote::Live &live); // 首次用到即建 (可否见 LiveBar::why)
  void feed(Pool &p, const Quote::Live &live);                  // 新浪当日 → 推进到此刻 + 盘后对拍

  misc::exec::ForkJoin ex_{misc::exec::hw()};
  misc::Ymd date_ = 0;
  std::string checks_; // 本行情日各池的对拍报告 (output/run/live/check/<日>.md, 整份重写)
  std::map<misc::Ymd, std::shared_ptr<const fund::Panel>> fund_;        // 库首日 → 基本面面板
  std::map<std::string, Pool> pools_;                                   // 池名 → 实盘特征
  std::map<std::string, std::unique_ptr<Engine::LivePortfolio>> ports_; // 组合名 + 条目 → 评估
  std::map<std::string, std::shared_ptr<const Engine::LiveScore>> fails_; // 组合名 + 条目 + 原因 → 不可实时的一份 (同指针)
  Bar1mDay src_;                                                        // 一池一拍的源 (缓冲复用)
  std::vector<std::shared_ptr<const Engine::LiveScore>> last_;          // 上次发布的
};

} // namespace GUI::Live
