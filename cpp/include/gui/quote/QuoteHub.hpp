// 行情: 新浪当日 + 历史价格库, Market 任务各页 (ASSET 个股 / NAV · VAL · FLOW · CTA 指数 / 行业) 与 Live 持仓页共用一份;
//   Database 的 Sync 页只读新浪状态. CreateAllTasks 建, 各任务各持一个 shared_ptr.
//   首次用到才起 (之前不碰网络); 价格库的交接交给新浪 ⇒ 依赖者后建先拆 (成员序即析构序)
//   一帧一份 (frame 取, 各处只读): 新浪状态 / 当日 (Live) / 历史 (PriceView); 读行情只经 joint / of (接续判据只此一处)
//   账户一侧由 AccountHub 给 (AccountFeed, frame 时取): 当日并进 Live::days[kAccount] / 券商现价进价格库请求
//   外盘一侧由 ForeignService 给 (同起同拆): 原始根进价格库请求 (只在今天之前的根变了才换, ForeignView::past) / 当日 = 原始根投影到此刻 (foreign_today),
//     并进 Live::days[kForeign], 原始根本身进 Live::foreign (24h 叠加图); 新浪的那份 / 账户当日 / 外盘当日有一变才另拼一份
//   起了之后每帧都推进 (Market 任务的 Update, 不论哪页在画); 要的全史各处每帧登记 (want), 下帧首并成一个价格库请求
//     (连同基本面段末日 / 行情日 / 账本代 / 券商现价 / 外盘原始根; 账本代 / 券商现价同为账户回放的输入), 变了才发; 一帧无页登记 = 照旧要;
//     价格库发布的是它留着的全部 (不只本帧要的), 切页不闪
//   交易日历一份 (AssetInfo 的交易日), 新浪与价格库共用
#pragma once

#include "gui/quote/PriceLib.hpp"
#include "gui/quote/services/ForeignService.hpp"
#include "gui/quote/services/QuoteService.hpp"

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

struct SharedData;

namespace GUI::Quote {

struct QuoteHub {
  // 账户一侧 (AccountHub 给, frame 时取): today = (本帧历史, 新浪的当日; 皆可空) → 账户的当日 Day (空 = 无); spot = 回放用的券商现价
  struct AccountFeed {
    std::function<std::shared_ptr<const Day>(const std::shared_ptr<const PriceView> &, const std::shared_ptr<const Live> &, const Fee &)> today;
    std::function<const account::Spot &()> spot;
  };
  explicit QuoteHub(AccountFeed acct) : acct_(std::move(acct)) {}

  // 本帧 (GUI 线程, frame 取)
  QuoteStatus status;
  std::shared_ptr<const Live> live;      // 空 = 新浪未到
  std::shared_ptr<const PriceView> view; // 空 = 价格库未发布
  // 每帧用前调 (AssetInfo 已建, task_state.database.asset_info_ready; 一帧多调只首次生效): 首次起全部服务 (全市场 = 在市股);
  //   上帧登记的要求 + 基本面段末日 + 行情日 → 价格库请求; 基本面段末日 → 新浪; 取本帧三份
  void frame(const SharedData &data);
  void want(Ref r, bool minute); // 本帧要 r 的全史 (minute = 连分钟)

  Joint joint(Side s) const { return {s, view, live}; }
  Source of(Ref r) const { return joint(r.side).of(r.key); }
  const Tape *tape(Side s) const { return joint(s).tape(); } // 价格库用不了 / 未发布 → nullptr

  // 服务 (任意时刻; 以下除 started 须已起)
  bool started() const { return quote_ != nullptr; }
  QuoteStatus sina() const { return quote_->status(); }                                  // 新浪此刻的状态 (不等 frame)
  const Progress &progress() const { return *price_; }                                   // 价格库的进度
  PriceLib::Step doing() const { return price_->doing.load(std::memory_order_relaxed); } // 价格库此刻在做
  const Calendar &calendar() const { return *cal_; }                                     // 交易日历
  bool listed(uint32_t id) const { return quote_->listed(id); }                          // 在新浪全市场
  void select(uint32_t id) { quote_->select(id); }                                       // 选中标的 (~0u = 无): 新浪先补它的分钟 K
  void watch(std::vector<std::string> syms) { quote_->watch(std::move(syms)); }          // 订阅码 (新浪码): 快照进 Live::watch

private:
  const AccountFeed acct_;
  std::shared_ptr<const Live> sina_;                                   // 新浪的当日 (live 由它 + 账户当日 + 外盘当日拼成)
  std::shared_ptr<const Day> account_;                                 // 账户的当日
  std::shared_ptr<const ForeignView> fview_;                           // 外盘当日所依的原始根
  std::tuple<misc::Ymd, misc::Ymd, std::shared_ptr<const Tape>> fkey_; // 外盘当日所依的 (行情日, 前一交易日, 外盘历史)
  std::shared_ptr<const Days> fday_;                                   // 外盘的当日
  std::shared_ptr<const ForeignView> fsent_;                           // 价格库请求里的原始根
  std::shared_ptr<const Calendar> cal_;
  std::unique_ptr<ForeignService> foreign_;
  std::unique_ptr<QuoteService> quote_;
  std::unique_ptr<PriceLib> price_;
  int frame_ = -1;
  PriceRequest want_;
  std::optional<PriceRequest> sent_;
  misc::Ymd mark_ = 0; // 交给新浪的基本面段末日
};

} // namespace GUI::Quote
