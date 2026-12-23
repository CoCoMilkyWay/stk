// TaskAlpha — 因子挖掘: 子池张量 → 算子 → 因子 → 单因子展示. 与 Market 共用的字段表 / 后端 / 组合见 alpha/app/hub/AlphaHub.hpp.
//   Compute: 库表的 Alpha 段 (all.lob + 子池各档, 因子的张量库), 与 Beta → Compute 同一个计算服务 (见 FeaturesHub.hpp).
//   Operators: OpTable 全部算子对拍 + 计时. 不依赖特征库 / 数据库扫描 (合成张量), 故任何时候可进.
//     快照 operators.json 归服务 (构造即载入, 没有有效的才起算一轮; 每轮结束落盘覆盖).
//   Cost / Factors / Inspect 读特征库: 流程就绪 (TaskState::ready) 才可进.
//   Cost: 成本模型 (alpha/cost/Model.hpp) 的手动训练 (本地逐笔日抽样 → 拟合, 落盘 output/alpha/cost.json) + 模型输出随各输入的变化.
//     进页即载入盘上模型; 与池 / 层无关.
//   Factors: 因子基 output/alpha/factors/<层>/ × 本池权重 output/alpha/weights/<池>/<层>/ 的整体面板 (池 + 层 = 页顶条, Factors / Inspect 共用; 换层 = 服务整体重建,
//     字段表按层建一次全页共享). 进页只扫描解析; Run 才读特征库评估 (要资产轴就绪), 结果回写各因子文件.
//     层条的汇总 (没搜全的层标警示色) 由 app::LevelsService 后台读全部层
//     1. 区右侧两小框编辑因子组合 (output/alpha/portfolios/<name>.json), Market → NAV 画它的曲线.
//   Inspect: Factors 页点行高光的单因子展示 (分层累计 / 期限结构 / IC 分布 / 资产 K 线). 行信息来自 app::FactorsService; 一级 Row 由自己的
//     app::InspectService 对该因子单独读库算出 (高光因子变了自动起算, Recompute = 弃缓存重读); 选中资产的分钟 K 线由 KlineService 逐日流式读.
//   作用域 (池 + 因子层 + 评估年数): 页顶条 (ScopeBar.hpp) 选想要的, 所有服务空闲时生效 (lv / pool / years); 换层 = 层服务 (Factors / Inspect / Kline) 整体重建,
//   同层换池只换目录, 换年数只换此后请求的评估期.
#include "alpha/gui/TaskAlpha.hpp"
#include "alpha/app/hub/AlphaHub.hpp"
#include "alpha/app/service/CostService.hpp"
#include "alpha/app/service/FactorsService.hpp"
#include "alpha/app/service/InspectService.hpp"
#include "alpha/app/service/KlineService.hpp"
#include "alpha/app/service/OperatorsService.hpp"
#include "alpha/gui/ScopeBar.hpp"
#include "alpha/gui/TabCost.hpp"
#include "alpha/gui/TabFactors.hpp"
#include "alpha/gui/TabInspect.hpp"
#include "alpha/gui/TabOperators.hpp"
#include "features/gui/TabCompute.hpp"
#include "features/store/Lib.hpp" // pool_def (已生效的池名)
#include "lib/disk/Json.hpp"      // AlphaUiFile (页顶评估年数)
#include "lib/kit/task/Task.hpp"
#include "lib/state/SharedData.hpp" // 池 / 日期区间, feature.metadata, asset.items

#include "imgui.h"
#include "lib/kit/theme/Theme.hpp"
#include "nlohmann/json.hpp"

#include <algorithm>
#include <cassert>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace alpha::gui {
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(FactorFilter, field, ge, v)
} // namespace alpha::gui

namespace alpha::gui {

// 页顶评估年数 + 因子表过滤条件 ⇄ output/config/alpha/ui.json (lib/disk/Json.hpp; 改了即写); 无文件 = alpha::factors::kEvalYears + 无过滤
struct AlphaUi {
  int years = factors::kEvalYears;
  std::vector<alpha::gui::FactorFilter> filters;
  bool operator==(const AlphaUi &) const = default;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(AlphaUi, years, filters)
namespace {

bool ui_ok(const AlphaUi &u) {
  return u.years >= 1 && std::ranges::all_of(u.filters, [](const alpha::gui::FactorFilter &f) { return alpha::gui::filter_field_ok(f.field); });
}

struct TaskAlphaState {
  std::shared_ptr<app::AlphaHub> engine; // 与 Market 共用

  std::unique_ptr<app::OperatorsService> operators_service; // 首次进 Operators / Factors / Inspect 页建 (构造即载入快照)
  alpha::gui::TabOperatorsState operators_state;

  std::unique_ptr<app::CostService> cost_service; // 首次进 Cost 页建 (构造即载入盘上模型)
  alpha::gui::TabCostState cost_state;

  alpha::gui::ScopeBarState want; // 页顶条的选择
  // 已生效的 (池, 因子层, 年数): 所有服务空闲时才追上选择; lv 空 = 未进过 Factors / Inspect (无服务)
  std::optional<factors::FactorLevelId> lv;
  std::string pool;
  int years = 0;
  std::optional<AlphaUi> ui_saved; // ui.json 盘上那份 (disk::save_json)
  std::unique_ptr<app::FactorsService> factors_service;
  base::Phase prev_factors_phase = base::Phase::Idle; // update 每帧: 进 Done → AlphaHub::files_gen +1
  alpha::gui::FactorView factors_view;                // Factors / Inspect 共看 (行快照 / 选中 / Hold / 显示序; 换作用域自己作废)
  alpha::gui::TabFactorsState factors_state;
  std::string factors_scanned_dir; // 上次扫描的目录 (池切换 → 自动重扫)

  std::unique_ptr<app::InspectService> inspect_service; // 首次进 Factors / Inspect 页建 (构造即起 worker); 缓存 (标签 + 特征平面) 随它活到任务 destroy
  std::unique_ptr<app::KlineService> kline_service;     // Inspect 右上选中资产的分钟 K 线流 (与 inspect_service 同生灭)
  alpha::gui::TabInspectState inspect_state;
};
void save_ui(TaskAlphaState &s) { disk::save_json(disk::AlphaUiFile, AlphaUi{s.want.years, s.factors_state.filters}, s.ui_saved); }

enum TabIdx {
  kTabCompute = 0,
  kTabOperators,
  kTabCost,
  kTabFactors,
  kTabInspect,
  kTabCount
};

// 本页已生效层的字段表
std::shared_ptr<const factors::FeatureTable> level_table(const state::SharedData &data, TaskAlphaState &s) {
  assert(s.lv);
  return factors::table_of(data.feature, *s.lv);
}

// 换层: 层服务整体重建 (析构 stop() join worker; 下次 draw 按新层建)
void reset_level_services(TaskAlphaState &s) {
  s.factors_service.reset();
  s.prev_factors_phase = base::Phase::Idle;
  s.factors_scanned_dir.clear();
  s.kline_service.reset();
  s.inspect_service.reset();
  s.inspect_state = alpha::gui::TabInspectState{};
}

// Factors 子页的作用域 (每帧从 config 取; 池 / 层 / 年数取本页已生效的)
alpha::gui::FactorsUIContext factors_ctx(const state::SharedData &data, std::shared_ptr<const factors::FeatureTable> ft, const std::string &pool, int years) {
  alpha::gui::FactorsUIContext c;
  c.lv = ft->lv;
  c.pool = pool;
  c.years = years;
  c.dir = factors::factor_dir_of(pool, c.lv);
  c.ft = std::move(ft);
  c.fee = data.cfg.fee;
  c.amount = data.cfg.cost.amount;
  c.axis_ready = !data.asset.items.empty();
  c.assets = &data.asset.items;
  return c;
}

} // namespace

kit::TaskHandle create_alpha_task(std::shared_ptr<features::app::FeaturesHub> compute, std::shared_ptr<app::AlphaHub> engine) {
  auto state = std::make_shared<TaskAlphaState>();
  state->engine = std::move(engine);
  {
    AlphaUi u;
    if (disk::load_json(disk::AlphaUiFile, u, ui_ok))
      state->ui_saved = u;
    state->want.years = u.years;
    state->factors_state.filters = std::move(u.filters);
  }

  kit::TaskHandle handle;
  handle.name = "Alpha";
  handle.storage = state;
  handle.tabs = {"Compute", "Operators", "Cost", "Factors", "Inspect"};

  handle.enabled = [compute](const state::SharedData &data, int idx) {
    return idx == kTabCompute ? compute->service != nullptr : idx == kTabOperators || data.task_state.ready();
  };

  // 不设 on_collapse: 切走任务 worker 继续跑完 (左栏状态标签照常更新, 切回直接看表)

  // 每帧 (无论是否选中): 因子表一轮收尾 (扫描 / Run / Search / Add / 删除后的 Rescan) → 因子文件可能改了, 因子文件代 +1 (组合重解析 / 层条重数)
  handle.update = [state](state::SharedData &) {
    if (!state->factors_service)
      return;
    const base::Phase fst = state->factors_service->phase.load(std::memory_order_acquire);
    if (fst == base::Phase::Done && state->prev_factors_phase != base::Phase::Done)
      ++state->engine->files_gen;
    state->prev_factors_phase = fst;
  };

  handle.status = [state, compute](const state::SharedData &, int idx) -> state::TaskStatus {
    assert(idx >= 0 && idx < kTabCount);
    if (idx == kTabCompute)
      return features::app::compute_status(*compute, features::app::LibSide::Alpha);
    if (idx == kTabFactors) {
      if (!state->factors_service)
        return {};
      const auto &fs = *state->factors_service;
      if (fs.phase.load(std::memory_order_acquire) == base::Phase::Done && fs.broken() > 0)
        return {state::TaskStatus::Kind::Warn, std::to_string(fs.broken()) + " broken"};
      return state::progress_status(fs);
    }
    if (idx == kTabInspect)
      return state->inspect_service ? state::progress_status(*state->inspect_service) : state::TaskStatus{};
    if (idx == kTabCost)
      return state->cost_service ? state::progress_status(*state->cost_service) : state::TaskStatus{};
    // Operators
    if (!state->operators_service)
      return {};
    const auto &service = *state->operators_service;
    if (service.phase.load(std::memory_order_acquire) == base::Phase::Done && service.failed() > 0)
      return {state::TaskStatus::Kind::Error, std::to_string(service.failed()) + " failed"};
    return state::progress_status(service);
  };

  handle.draw = [state, compute](state::SharedData &data, int idx) {
    assert(idx >= 0 && idx < kTabCount);
    if (idx == kTabCompute) {
      ImGui::BeginChild("AlphaTab", ImVec2(0, 0), false, ImGuiWindowFlags_HorizontalScrollbar);
      ImGui::Spacing();
      features::gui::render_tab_compute(*compute, data, features::app::LibSide::Alpha);
      ImGui::EndChild();
      return;
    }
    if (idx == kTabCost) {
      if (!state->cost_service)
        state->cost_service = std::make_unique<app::CostService>();
      ImGui::BeginChild("AlphaTab", ImVec2(0, 0), false);
      ImGui::Spacing();
      alpha::gui::render_tab_cost(*state->cost_service, state->cost_state);
      ImGui::EndChild();
      return;
    }
    if (!state->operators_service) {
      state->operators_service = std::make_unique<app::OperatorsService>();
      std::lock_guard<std::mutex> lock(state->operators_service->mutex);
      state->operators_state.req = state->operators_service->cur; // 页面参数跟上载入的快照 (Run 默认按同一形状重跑)
    }

    if (idx != kTabOperators)
      app::ensure_portfolio(*state->engine);

    ImGui::BeginChild("AlphaTab", ImVec2(0, 0), false);
    ImGui::Spacing();
    switch (idx) {
    case kTabOperators:
      alpha::gui::render_tab_operators(*state->operators_service, state->operators_state);
      break;
    case kTabFactors:
    case kTabInspect: {
      // 页顶条选想要的作用域; 已生效的 (pool, lv, years) 在所有服务空闲时追上: 换层 = 层服务整体重建
      // (目录 / Inspect 缓存都随层, 字段表按层常驻); 同层换池只换目录 (下方自动重扫); 有服务在跑 = 取消旧作用域, 停下再切
      if (alpha::gui::scope_bar(state->want, data, state->engine->files_gen))
        save_ui(*state);
      {
        const bool busy = (state->factors_service && state->factors_service->busy()) || (state->inspect_service && state->inspect_service->busy());
        const factors::FactorLevelId want_lv = state->want.lv;
        const std::string want_pool = features::store::pool_def(state->want.pool).name;
        const int want_years = state->want.years;
        if (!busy) { // 换作用域 (池 / 层 = 目录变): 选中作废, 新表扫出后重定默认 Hold 与锚点 (sync_factors)
          if (want_lv != state->lv) {
            reset_level_services(*state);
            state->lv = want_lv;
          }
          if (want_pool != state->pool)
            state->pool = want_pool;
          state->years = want_years;
        } else if (want_lv != state->lv || want_pool != state->pool || want_years != state->years) { // 换作用域 = 取消旧作用域在跑的, 停下那帧再切
          if (state->factors_service)
            state->factors_service->request_cancel();
          if (state->inspect_service)
            state->inspect_service->request_cancel();
          ImGui::SameLine();
          ImGui::TextColored(kit::theme::kWarn, "(取消中, 停下后切到 %s / %s / %d 年)", want_pool.c_str(), factors::factor_level(want_lv).name,
                             want_years);
        }
      }
      assert(state->lv); // 有服务在跑 ⇒ 之前已生效过
      // 首次进页 / 换层: 只扫描不算 (字段表视图按层建一次, 编译期字段表, 不随运行变); 池切换 → 目录变 → 自动重扫
      const std::shared_ptr<const factors::FeatureTable> ft = level_table(data, *state);
      if (!state->factors_service)
        state->factors_service = std::make_unique<app::FactorsService>();
      auto &fs = *state->factors_service;
      const alpha::gui::FactorsUIContext ctx = factors_ctx(data, ft, state->pool, state->years);
      // 发作业表 (jobs 空 = 只扫描, 资产轴 / 标签库未就绪也发)
      const auto send = [&](app::FactorsSpec spec) {
        app::FactorsRequest req;
        if (app::make_factors_req(data, ft, state->pool, state->years, state->engine->gpu(), std::move(spec), req))
          fs.request(std::move(req));
      };
      if (state->factors_scanned_dir != ctx.dir.dir()) {
        state->factors_scanned_dir = ctx.dir.dir();
        send({});
      }
      if (!state->inspect_service) {
        state->inspect_service = std::make_unique<app::InspectService>();
        state->kline_service = std::make_unique<app::KlineService>();
      }
      auto &is = *state->inspect_service;
      alpha::gui::FactorView &view = state->factors_view;
      alpha::gui::sync_factors(fs, view, state->factors_state, ctx);
      std::optional<app::InspectAsk> ask; // Inspect 起算 (手动 Recompute, 否则自动)
      if (idx == kTabInspect)
        ask = alpha::gui::render_tab_inspect(is, *state->kline_service, view, state->inspect_state, ctx);
      else if (std::optional<app::FactorsSpec> spec = alpha::gui::render_tab_factors(fs, view, state->factors_state, state->engine->backend, state->engine->portfolio, ctx))
        send(std::move(*spec));
      if (state->factors_state.filters_dirty) {
        state->factors_state.filters_dirty = false;
        save_ui(*state);
      }
      // 自动起算两页都看: Factors 页点行高光即起算, 不等切到 Inspect (左栏 Inspect 状态同步走)
      if (!ask)
        ask = alpha::gui::auto_inspect(is, view, state->inspect_state, ctx);
      if (app::InspectRequest req; ask && app::make_inspect_req(data, ft, state->pool, state->years, *ask, state->engine->gpu(), req))
        is.request(req);
      break;
    }
    default:
      break;
    }
    if (idx != kTabOperators)
      app::sync_portfolio(data, *state->engine, false);
    ImGui::EndChild();
  };

  handle.destroy = [state]() {
    state->operators_service.reset(); // 析构 stop() join worker
    state->cost_service.reset();      // 析构 stop() join worker
    state->factors_service.reset();   // 析构 stop() join worker
    state->prev_factors_phase = base::Phase::Idle;
    state->factors_scanned_dir.clear();
    state->factors_view = alpha::gui::FactorView{}; // 快照随服务作废 (新服务 epoch 从头计)
    state->kline_service.reset();                   // 析构 stop() join worker
    state->inspect_service.reset();                 // 析构 stop() join worker
    state->inspect_state = alpha::gui::TabInspectState{};
    state->want.counted_key.clear();
    state->want.levels_service.reset(); // 析构 stop() join worker
    state->want.levels_sent = {};
    state->engine->reset();
  };

  return handle;
}

} // namespace alpha::gui
