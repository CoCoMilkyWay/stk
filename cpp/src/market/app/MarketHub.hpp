// 行情: 新浪当日两路 + 历史价格库, Market 任务各页 (ASSET 个股 / NAV · VAL · FLOW · CTA 指数 / 行业) 与 Live 持仓页共用一份;
//   Database 的 Sync 页只读当日两路的状态. create_all_tasks 建, 各任务各持一个 shared_ptr.
//   asset::Info 就绪即起 (Market / Live 任务的 Update, 不等点开页面: 重开程序后停机断档即刻开补, 价格库即刻开工); 价格库的两份交接交给两路 ⇒ 依赖者后建先拆 (成员序即析构序)
//   读 ⇄ 登记两分: 读 = 一帧一份 Frame (任务级 Update 里 frame 换上, 各页 Draw 只 now 取; 各处只读, 读行情只经 Frame::of, 接续判据只此一处; 价格库用不了的发布不进帧, 只转述 lack);
//     登记 = want (要的全史) / select (选中) / watch (订阅码)
//   状态三路同形进帧: 历史 Frame::lib (价格库在做 + 进度) + 当日两路 Frame::route [A 股 ⇄ 外盘] (RouteStatus); 各图状态行 / Sync 页 / 任务状态同读帧
//   当日三处各出本类 (同形 Today): A 股一路 StockRoute ⇄ 外盘一路 ForeignRoute (本对象持有, 同起同拆; 各在发布线程合成本类) / 账户 AccountFeed (外面给);
//     派生两类同一问法 (成对放进 Derives): 每帧各取一次输入 (账户 = AccountFeed::in ⇄ 外盘 = foreign_in(外盘一路的原始根)) 进价格库请求 PriceRequest::in;
//     三份有一份换了才另拼一份 Today (外盘 / 账户不等新浪)
//   每帧都推进 (Market 任务的 Update, 不论哪页在画); 要的全史各处每帧登记 (want, 当场答本帧是否已有结论), 下帧首并成一个价格库请求
//     (连同基本面段末日 / 行情日 / 两类输入), 变了才发; 一帧无页登记 = 照旧要;
//     价格库发布的是它留着的全部 (不只本帧要的), 切页不闪
//   交易日历一份 (asset::Info 的交易日), 新浪与价格库共用
#pragma once

#include "market/quote/lib/PriceLib.hpp"
#include "market/quote/route/ForeignRoute.hpp"
#include "market/quote/route/StockRoute.hpp"

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace state {
struct SharedData;
}

namespace market::app {

struct MarketHub {
  explicit MarketHub(std::shared_ptr<quote::AccountFeed> account) : account_(std::move(account)) {}

  // 任务级 Update 每帧调 (Market / Live 各调, 同一帧号只首次生效): asset::Info 未建过 (task_state.database.asset_info_ready) 即不起; 首次起全部服务 (全市场 = 在市股), 起了之后每帧照推进;
  //   上帧登记的要求 + 基本面段末日 + 行情日 + 两类输入 → 价格库请求 (读 all.bar: 流程就绪才发, 写库段新浪 / 外盘照走); 基本面段末日 → 新浪; 换上本帧
  void frame(const state::SharedData &data, int frame_no);
  const quote::Frame &now() const { return now_; } // 本帧 (GUI 线程)
  // 本帧要 r 的全史 (minute = 连分钟; 账户 / 外盘 / 篮子日根恒随发布, 不进请求); 返回本帧已有其结论 (Frame::covers)
  bool want(quote::Ref r, bool minute);
  // 状态行 (各图同一写法): refs 各条的行情未就绪 → 一行 (价格库未发布 + 在做 / 用不了 / 新浪首轮快照未到 / 分钟全史未到 n 条 + 在做),
  //   就绪 → 空 (就绪之前各图恒显它, 不留空白); 在做 = 续算 n / N 天 / 核对 / 等 all.bar 落新日 / 重建 / 回放账户 / 合外盘 / 读全史 n / N / 空闲
  std::string wait(std::span<const quote::Ref> refs) const;

  // 服务 (任意时刻; 以下除 started 须已起)
  bool started() const { return stock_ != nullptr; }
  const base::Progress &progress() const { return *price_; }                    // 价格库的进度
  const quote::Calendar &calendar() const { return *cal_; }                     // 交易日历
  bool listed(uint32_t id) const { return stock_->listed(id); }                 // 在新浪全市场
  void select(uint32_t id) { stock_->select(id); }                              // 选中标的 (~0u = 无): 新浪先补它的分钟 K
  void watch(std::vector<std::string> syms) { stock_->watch(std::move(syms)); } // 订阅码 (新浪码): 快照进 Today::watch
  void prefer(std::vector<uint32_t> ids) { stock_->prefer(std::move(ids)); }    // 补分钟 K 插队的全局 id (实盘因子的池成分)
  void kick() { stock_->kick(), foreign_->kick(); }                             // 两路快照即刻再取 (状态行的刷新)

private:
  quote::LibStatus lib() const; // 价格库此刻在做 (进 Frame::lib)

  const std::shared_ptr<quote::AccountFeed> account_;
  quote::Frame now_;
  std::array<std::shared_ptr<const quote::Today>, 3> parts_; // 拼进 now_.live 的三份: A 股一路 / 外盘一路 / 账户
  std::shared_ptr<const quote::Calendar> cal_;
  std::unique_ptr<quote::StockRoute> stock_;
  std::unique_ptr<quote::ForeignRoute> foreign_;
  std::unique_ptr<quote::PriceLib> price_;
  int frame_ = -1;
  quote::PriceRequest want_;
  std::optional<quote::PriceRequest> sent_;
  base::Ymd mark_ = 0; // 交给新浪的基本面段末日
};

} // namespace market::app
