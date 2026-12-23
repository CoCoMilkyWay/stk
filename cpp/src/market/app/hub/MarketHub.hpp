// 行情: 新浪当日两路 + 历史价格库, Market 任务各页 (ASSET 个股 / NAV · VAL · FLOW · CTA 指数 / 行业) 与 Live 持仓页共用一份;
//   Data 的 Sync 页只读当日两路的状态. create_all_tasks 建, 各任务各持一个 shared_ptr.
//   asset::Info 就绪即起 (Market / Live 任务的 Update, 不等点开页面: 重开程序后停机断档即刻开补, 价格库即刻开工); 价格库的两份交接交给两路 ⇒ 依赖者后建先拆 (成员序即析构序)
//   读 ⇄ 登记两分: 读 = 一帧一份 Frame (任务级 Update 里 frame 换上, 各页 Draw 只 now 取; 各处只读, 读行情只经 Frame::of, 接续判据只此一处; 价格库用不了的发布不进帧, 只转述 lack);
//     登记 = want (要的全史) / select (选中) / watch (订阅码)
//   状态三路同形进帧: 历史 Frame::lib (价格库在做 + 进度) + 当日两路 Frame::route [A 股 ⇄ 外盘] (RouteStatus); 各图状态行 / Sync 页 / 任务状态同读帧
//   当日三处各自发布: A 股 StockRoute ⇄ 外盘 ForeignRoute (本对象持有, 同起同拆) / 账户 AccountFeed (外面给); 进帧摊成 [类][键] 的当日表 Frame::live (A 股一路另整份进 Frame::stock).
//     派生两类的输入 (账户 = AccountFeed::in ⇄ 外盘 = 原始根 + 各轴末日) 进价格库请求 PriceRequest::in.
//   每帧都推进 (Market 任务的 Update, 不论哪页在画); 要的全史各处每帧登记 (want, 当场答本帧是否已有结论), 下帧首并成一个价格库请求
//     (连同基本面段末日 / 行情日 / 两类输入), 变了才发; 无页登记时只维护常驻历史和派生两类;
//     价格库发布的是它留着的全部 (不只本帧要的), 切页不闪
//   交易日历一份 (asset::Info 的交易日), 新浪与价格库共用
#pragma once

#include "lib/base/thread/Progress.hpp"
#include "market/engine/quote/base/Quote.hpp"

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}
namespace market::quote {
struct AccountFeed;
}

namespace market::app {

struct MarketHub {
  explicit MarketHub(std::shared_ptr<quote::AccountFeed> account);
  ~MarketHub();

  // 任务级 Update 每帧调 (Market / Live 各调, 同一帧号只首次生效): asset::Info 未建过 (task_state.data.asset_info_ready) 即不起; 首次起全部服务 (全市场 = 在市股), 起了之后每帧照推进;
  //   上帧登记的要求 + 基本面段末日 + 行情日 + 两类输入 → 价格库请求 (读 all.bar: 流程就绪才发, 写库段新浪 / 外盘照走); 基本面段末日 → 新浪; 换上本帧
  void frame(const state::SharedData &data, int frame_no);
  const quote::Frame &now() const { return now_; } // 本帧 (GUI 线程)
  // 登记分钟全史; 返回本帧已有其结论 (Frame::covers)
  bool want(quote::Ref r);
  // 状态行 (各图同一写法): refs 各条的行情未就绪 → 一行 (价格库未发布 + 在做 / 用不了 / 新浪首轮快照未到 / 分钟全史未到 n 条 + 在做),
  //   就绪 → 空 (就绪之前各图恒显它, 不留空白); 在做 = 续算 n / N 天 / 核对 / 等 all.bar 落新日 / 重建 / 回放账户 / 合外盘 / 读全史 n / N / 空闲
  std::string wait(std::span<const quote::Ref> refs, quote::Depth depth) const;

  // 服务 (任意时刻; 以下除 started 须已起)
  bool started() const { return feeds_ != nullptr; }
  const base::Progress &progress() const;
  const quote::Calendar &calendar() const { return *cal_; }
  bool listed(uint32_t id) const;
  void select(uint32_t id);                  // 选中标的 (~0u = 无): 新浪先补它的分钟 K
  void watch(std::vector<std::string> syms); // 订阅码 (新浪码): 快照进 StockLive::watch
  void prefer(std::vector<uint32_t> ids);    // 补分钟 K 插队的全局 id
  void kick();

private:
  quote::LibStatus lib() const; // 价格库此刻在做 (进 Frame::lib)

  const std::shared_ptr<quote::AccountFeed> account_;
  quote::Frame now_;
  std::shared_ptr<const quote::Calendar> cal_;
  struct Feeds;
  std::unique_ptr<Feeds> feeds_;
  std::vector<quote::Ref> wants_;
  int frame_ = -1;
};

} // namespace market::app
