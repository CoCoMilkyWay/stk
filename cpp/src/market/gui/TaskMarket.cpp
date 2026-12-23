// TaskMarket — 行情面: 个股 (ASSET) 与篮子 / 组合的曲线、估值、两融、资金流、单标的回测 (NAV · VAL · MARGIN · FLOW · CTA).
//   ASSET: 资产表 + 右栏 Quotes / Statistics (见 TabAsset.hpp), asset::Info 建好且扫描过才可进.
//   NAV / VAL / MARGIN / FLOW: 篮子账 (all 标签库建好即算) + 因子 / 策略两组 (Alpha → Factors 页编辑的组合, 无组合时只少这两组),
//     走 AlphaHub 的 PortfolioService (见 alpha/app/hub/AlphaHub.hpp); 日内栏 / 近况列 / 分钟线取 app::MarketHub 行情 (新浪当日 + 价格库);
//     新浪在 asset::Info 建好即起, 组合账 / 价格库在流程就绪 (TaskState::ready) 即起 (任务级 update, 不等点开), 重开程序后切来即备好.
//   CTA 单标的回测 = CtaService (读 app::MarketHub 的价格库; 行情起了, 首次画行情页建).
//   个股名前的风控标志 (ASSET 资产表 / 行情页右表) 读 beta::app::RiskHub (与 Beta / Live 共用, 任务级每帧推进).
//   自选首行 = 账户 (行情的账户一侧: 价格库回放 + live/app 拼的当日; 持仓 / 成交点 / 悬停随行情的帧 market::quote::Today::extra.account).
//   样式 (各页同一套, lib/kit/widget/Widget.hpp): 左右两栏 = 面板 (中), 栏里的小块 = 面板 (浅); 表格 kSheetFlags (淡横线, 表头次要色, 名次底色只铺两头);
//     选中行 = 选中底 + 左缘竖条; 开关 / 档位 = toggle_btn; 筛选 = 胶囊 (AssetFilter.hpp); 标签页 = 分段按钮的样子 (主题)
#include "market/gui/TaskMarket.hpp"
#include "alpha/app/hub/AlphaHub.hpp"
#include "beta/app/hub/RiskHub.hpp"
#include "lib/kit/task/Task.hpp"
#include "lib/state/PoolOrder.hpp"
#include "lib/state/SharedData.hpp" // config, asset, asset_info, task_state.data
#include "market/app/service/CtaService.hpp"
#include "market/app/hub/MarketHub.hpp"
#include "market/gui/TabAsset.hpp"
#include "market/gui/TabLines.hpp"

#include "imgui.h"

#include <cassert>
#include <memory>
#include <optional>
#include <utility>

namespace market::gui {

// 左栏子行: ASSET + 行情页 (idx = kTabLines + LinesPage)
enum TabIdx {
  kTabAsset = 0,
  kTabLines,
  kTabCount = kTabLines + market::gui::kPages
};

struct TaskMarketState {
  std::shared_ptr<app::MarketHub> quote;        // 与 Data / Live 任务共用 (asset::Info 就绪即起)
  std::shared_ptr<alpha::app::AlphaHub> engine; // 与 Alpha 任务共用
  std::shared_ptr<beta::app::RiskHub> risk;     // 风控标志 (与 Beta / Live 任务共用)
  std::unique_ptr<app::CtaService> cta_service; // 读 quote 的价格库 (先于它析构)
  market::gui::TabAssetState asset_state;
  market::gui::TabLinesState lines_state; // 缓存键含 portfolio_service 的结果代 / portfolio 的解析代
};

kit::TaskHandle create_market_task(std::shared_ptr<app::MarketHub> quote, std::shared_ptr<alpha::app::AlphaHub> engine, std::shared_ptr<beta::app::RiskHub> risk) {
  auto state = std::make_shared<TaskMarketState>();
  state->quote = std::move(quote);
  state->engine = std::move(engine);
  state->risk = std::move(risk);

  kit::TaskHandle handle;
  handle.name = "Market";
  handle.storage = state;
  handle.tabs = {"ASSET"};
  for (int p = 0; p < market::gui::kPages; ++p)
    handle.tabs.emplace_back(market::gui::lines_page_name(p));

  // 每帧 (无论选中): asset::Info 就绪即起并推进 app::MarketHub (价格库请求 / 基本面段末日 / 账户当日; 各页 draw 只读本帧), 流程就绪另起组合账请求, 没点开也后台备好, 切来即最新
  handle.update = [state](state::SharedData &data) {
    state->quote->frame(data, ImGui::GetFrameCount());
    state->risk->frame(data);
    if (!data.task_state.ready())
      return;
    alpha::app::ensure_portfolio(*state->engine);
    alpha::app::sync_portfolio(data, *state->engine, false);
  };

  // ASSET = 新浪行情 + 资产表 (价格库那一侧等就绪); 行情页 = 篮子 / 组合账 + 价格库, 读特征库 → 流程就绪
  handle.enabled = [](const state::SharedData &data, int idx) {
    if (idx != kTabAsset)
      return data.task_state.ready();
    return data.task_state.data.asset_info_ready && data.task_state.data.scanned;
  };

  handle.status = [state](const state::SharedData & /*data*/, int idx) -> state::TaskStatus {
    assert(idx >= 0 && idx < kTabCount);
    if (idx == kTabAsset) // 新浪行情起了即常驻 (背景常态, 灰色)
      return state->quote->started() ? state::TaskStatus{state::TaskStatus::Kind::Muted, "live"} : state::TaskStatus{};
    const auto of = [&](market::gui::PageWork w) -> const base::Progress * {
      switch (w) {
      case market::gui::kWorkPortfolio:
        return state->engine->portfolio_service.get();
      case market::gui::kWorkPrice:
        return state->quote->started() ? &state->quote->progress() : nullptr;
      case market::gui::kWorkCta:
        return state->cta_service.get();
      }
      assert(false && "未知 worker");
      return nullptr;
    };
    const int page = idx - kTabLines;
    const base::Progress *w = of(market::gui::lines_page_work(page));
    const base::Progress *s = w && w->busy() ? w : of(market::gui::lines_page_rest(page));
    if (!s)
      return state::TaskStatus{};
    state::TaskStatus st = state::progress_status(*s);
    st.quiet = s == of(market::gui::kWorkPrice) && state->quote->now().lib.quiet; // 价格库只在读选中标的的全史 (随 ASSET / 右表的选中而起): 不弹气泡; 续算 / 重建 / 合外盘照弹
    return st;
  };

  handle.draw = [state](state::SharedData &data, int idx) {
    assert(idx >= 0 && idx < kTabCount);
    ImGui::BeginChild("MarketTab", ImVec2(0, 0), false);
    ImGui::Spacing();
    if (idx == kTabAsset) {
      market::gui::render_tab_asset(data.asset, data.asset_info, state->asset_state, *state->quote, *state->risk);
      ImGui::EndChild();
      return;
    }
    alpha::app::AlphaHub &e = *state->engine;
    market::gui::TabLinesState &ui = state->lines_state;
    alpha::app::ensure_portfolio(e);
    if (!state->cta_service)
      state->cta_service = std::make_unique<app::CtaService>();
    const int action = market::gui::render_tab_lines(idx - kTabLines, *e.portfolio_service, *state->cta_service, e.portfolio, ui, data.cfg.fee, *state->quote,
                                                     data.asset_info.stocks, *state->risk);
    if (action == -1)
      e.portfolio_service->request_cancel();
    alpha::app::sync_portfolio(data, e, action == 1);
    if (const std::optional<base::Move> m = std::exchange(ui.pool_move, std::nullopt))
      state::move_pool(data, *m);
    ImGui::EndChild();
  };

  handle.destroy = [state]() {
    state->cta_service.reset(); // 析构 stop() join worker
    state->lines_state = market::gui::TabLinesState{};
  };

  return handle;
}

} // namespace market::gui
