// TaskAlpha — 因子挖掘: 子池张量 → 算子 → 因子 → 单因子展示. 与 Market 共用的字段表 / 后端 / 组合见 alpha/app/AlphaHub.hpp.
//   Compute: 库表的 Alpha 段 (all.lob + 子池各档, 因子的张量库), 与 Beta → Compute 同一个计算服务 (见 FeaturesHub.hpp).
//   Operators: OpTable 全部算子对拍 + 计时. 不依赖特征库 / 数据库扫描 (合成张量), 故任何时候可进.
//     首次进页默认不算: 先载入本地 operators.json 显示 (校验不过则删文件); 只有手动 Run —— 或本地无有效
//     快照时的那一次自动补算 —— 才真跑 worker, 一轮结束落盘覆盖.
//   Cost / Factors / Inspect 读特征库: 流程就绪 (TaskState::ready) 才可进.
//   Cost: 成本模型 (alpha/cost/Model.hpp) 的手动训练 (本地逐笔日抽样 → 拟合, 落盘 output/alpha/cost.json) + 模型输出随各输入的变化.
//     进页即载入盘上模型; 与池 / 层无关.
//   Factors: 因子基 output/alpha/factors/<层>/ × 本池权重 output/alpha/weights/<池>/<层>/ 的整体面板 (池 + 层 = 页顶条, Factors / Inspect 共用; 换层 = 服务整体重建,
//     字段表按层建一次全页共享). 进页只扫描解析; Run 才读特征库评估 (要资产轴就绪), 结果回写各因子文件.
//     live 档 (层条首位, 另色): 搜全的层里在当前 Hold 下过线的权重 (File.hpp scan_levels), 各按其层提频到 1 分钟网格逐分钟评 (Table.hpp【提频】);
//     进页 / 重扫现建, Run 只在内存 (不落盘). 层条的汇总 (没搜全的层标警示色 / live 计数) 由 app::LevelsService 后台读全部层
//     1. 区右侧两小框编辑因子组合 (output/alpha/portfolios/<name>.json), Market → NAV 画它的曲线.
//   Inspect: Factors 页点行高光的单因子展示 (分层累计 / 期限结构 / IC 分布 / 资产 K 线). 行信息来自 app::FactorsService; 一级 Row 由自己的
//     app::InspectService 对该因子单独读库算出 (高光因子变了自动起算, Recompute = 弃缓存重读); 选中资产的分钟 K 线由 KlineService 逐日流式读.
//   作用域 (池 + 因子层 + 评估年数) 由页顶条自持: 所有服务空闲时生效 (lv / pool / years); 换层 = 层服务 (Factors / Inspect / Kline) 整体重建,
//   同层换池只换目录, 换年数只换此后请求的评估期.
#include "alpha/gui/TaskAlpha.hpp"
#include "alpha/app/AlphaHub.hpp"
#include "alpha/app/CostService.hpp"
#include "alpha/app/FactorsService.hpp"
#include "alpha/app/InspectService.hpp"
#include "alpha/app/KlineService.hpp"
#include "alpha/app/LevelsService.hpp"
#include "alpha/app/OperatorsService.hpp"
#include "alpha/gui/TabCost.hpp"
#include "alpha/gui/TabFactors.hpp"
#include "alpha/gui/TabInspect.hpp"
#include "alpha/gui/TabOperators.hpp"
#include "features/gui/TabCompute.hpp"
#include "features/store/Lib.hpp" // feature_pools (页顶池选择)
#include "lib/disk/Json.hpp"      // AlphaUiFile (页顶评估年数)
#include "lib/kit/task/Task.hpp"
#include "lib/kit/widget/Widget.hpp"
#include "lib/kit/widget/Reorder.hpp"
#include "lib/state/PoolOrder.hpp"
#include "lib/state/SharedData.hpp" // 池 / 日期区间, feature.metadata, asset.items

#include "features/gui/PoolTip.hpp"
#include "imgui.h"
#include "lib/kit/widget/Tip.hpp"
#include "nlohmann/json.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <optional>
#include <ranges>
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

  std::unique_ptr<app::OperatorsService> operators_service;
  alpha::gui::TabOperatorsState operators_state;
  bool operators_started = false; // 首次 draw 载入本地 json, 没有才 request 一次
  // 一轮结束检测 (Running → Done / Cancelled 那一帧把算子表落地 operators.json)
  base::Phase prev_operators_phase = base::Phase::Idle;

  std::unique_ptr<app::CostService> cost_service; // 首次进 Cost 页建 (构造即载入盘上模型)
  alpha::gui::TabCostState cost_state;

  // 页顶条的选择
  features::PoolId want_pool = features::kAllPool;
  factors::FactorLevelId want_lv = factors::factor_level_of(features::L_1min);
  int want_years = factors::kEvalYears; // 评估期只留最近几年 (ui.json)
  // 已生效的 (池, 因子层, 年数): 所有服务空闲时才追上选择; lv 空 = 未进过 Factors / Inspect (无服务)
  std::optional<factors::FactorLevelId> lv;
  std::string pool;
  int years = 0;
  // 页顶层按钮后的因子基数 (各因子层, 全局共享): 池变 / 因子文件代变 (AlphaHub::files_gen) 时重数
  std::string counted_key;                                    // 所选池; 空 = 没数过. 变 (进页 / 换池) → 按该池权重数重定默认层
  uint64_t counted_gen = ~0ull;                               // 数时的 files_gen
  factors::PerFactorLevel<size_t> level_files, level_weights; // 各层的因子基数 / 所选池的权重文件数 (live 档不数, 取 levels_service)
  std::unique_ptr<app::LevelsService> levels_service;         // 层条汇总 (没搜全的层 / live 计数): 首次进 Factors / Inspect 页建
  base::Sent<app::LevelsRequest> levels_sent;
  std::vector<size_t> pool_files;  // [PoolId] 页顶池下拉里各池权重文件数 (该池各因子层之和): 首次进页 / 每次打开下拉重数
  std::vector<uint8_t> pool_bar;   // [PoolId] 该池 Bar 库已建 (标签库在, 可评估; 池名绿): 同上
  bool pool_defaulted = false;     // 首次进页已把所选池定成因子最多的池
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
void save_ui(TaskAlphaState &s) { disk::save_json(disk::AlphaUiFile, AlphaUi{s.want_years, s.factors_state.filters}, s.ui_saved); }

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
    state->want_years = u.years;
    state->factors_state.filters = std::move(u.filters);
  }

  kit::TaskHandle handle;
  handle.name = "Alpha";
  handle.storage = state;
  handle.tabs = {"Compute", "Operators", "Cost", "Factors", "Inspect"};

  handle.enabled = [compute](const state::SharedData &data, int idx) {
    return idx == kTabCompute ? compute->service != nullptr : idx == kTabOperators || data.task_state.ready();
  };

  // 不设 on_collapse: 切走任务 worker 继续跑完 (单线程 + ~90 行小结构, 左栏状态标签照常更新, 切回直接看表)

  // 每帧 (无论是否选中): 一轮跑完 / 取消那一帧把算子表落地 output/run/alpha/operators.json
  // (与池无关, 全局一份; 取消也落, 已跑完的行不白算). 切走任务 worker 仍在跑, 故放 update 不放 draw
  handle.update = [state](state::SharedData &) {
    if (state->factors_service) { // 一轮收尾 (扫描 / Run / Search / Add / 删除后的 Rescan): 因子文件可能改了 → 组合重解析
      const base::Phase fst = state->factors_service->phase.load(std::memory_order_acquire);
      if (fst == base::Phase::Done && state->prev_factors_phase != base::Phase::Done)
        ++state->engine->files_gen;
      state->prev_factors_phase = fst;
    }
    if (!state->operators_service)
      return;
    auto &service = *state->operators_service;
    const base::Phase st = service.phase.load(std::memory_order_acquire);
    const bool finished = st == base::Phase::Done || st == base::Phase::Cancelled;
    if (finished && state->prev_operators_phase == base::Phase::Running)
      alpha::gui::save_operator_table_json(service);
    state->prev_operators_phase = st;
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
    if (!state->operators_service)
      state->operators_service = std::make_unique<app::OperatorsService>();
    auto &service = *state->operators_service;

    // 默认不自动跑: 先吃本地 operators.json (校验不过它自己会删掉文件), 没有有效快照才起算一轮.
    // 载入的一轮状态直接是 Done 且不经 Running, update 的落盘判据 (prev == Running) 因此不会触发
    if (!state->operators_started) {
      state->operators_started = true;
      if (!alpha::gui::load_operator_table_json(service, state->operators_state))
        service.request(state->operators_state.req);
    }

    if (idx != kTabOperators)
      app::ensure_portfolio(*state->engine);

    ImGui::BeginChild("AlphaTab", ImVec2(0, 0), false);
    ImGui::Spacing();
    switch (idx) {
    case kTabOperators: {
      const int action = alpha::gui::render_tab_operators(service, state->operators_state);
      if (action == 1)
        service.request(state->operators_state.req);
      else if (action == -1)
        service.request_cancel();
      break;
    }
    case kTabFactors:
    case kTabInspect: {
      // 页顶条选 (want_pool, want_lv); 已生效的 (pool, lv) 在所有服务空闲时追上: 换层 = 层服务整体重建
      // (目录 / Inspect 缓存都随层, 字段表按层常驻); 同层换池只换目录 (下方自动重扫); 有服务在跑 = 取消旧作用域, 停下再切
      {
        const auto recount = [&] {
          state->pool_files.clear(), state->pool_bar.clear();
          for (const features::store::PoolDef &d : features::store::feature_pools()) {
            state->pool_files.push_back(disk::list(disk::WeightFile, {.pool = d.name}).size()); // 层段未定 → 逐层展开
            state->pool_bar.push_back(features::store::load_lib(features::lib_id(features::store::pool_id(d.name), features::TierId::Bar)).ready());
          }
        };
        if (!state->pool_defaulted) { // 首次进页: 默认池 = 因子最多的池 (并列取池表序在前的; 都没有 → 不动)
          state->pool_defaulted = true;
          recount();
          size_t best = 0;
          for (const features::PoolId p : state::pool_order())
            if (state->pool_files[p] > best)
              best = state->pool_files[p], state->want_pool = p;
        }
        ImGui::BeginGroup();
        ImGui::TextDisabled("池");
        ImGui::SameLine();
        ImGui::SetNextItemWidth(kit::em(9.0f));
        if (ImGui::BeginCombo("##factor_pool", features::store::pool_def(state->want_pool).name_cn.c_str())) {
          if (ImGui::IsWindowAppearing())
            recount();
          assert(state->pool_files.size() == features::store::feature_pools().size());
          float cn_x = 0.0f; // 因子数列起点 (对齐最长池名)
          for (const features::store::PoolDef &d : features::store::feature_pools())
            cn_x = std::max(cn_x, ImGui::CalcTextSize(d.name_cn.c_str()).x);
          cn_x += ImGui::GetCursorPosX() + 2.0f * ImGui::GetStyle().ItemSpacing.x;
          kit::Reorder rd("##factor_pool_order");
          const std::vector<features::PoolId> &po = state::pool_order();
          for (int i = 0; i < static_cast<int>(po.size()); ++i) {
            const features::PoolId p = po[i];
            const features::store::PoolDef &d = features::store::pool_def(p);
            const bool selected = state->want_pool == p;
            if (state->pool_bar[p]) // 绿 = Bar 库已建 (可评估)
              ImGui::PushStyleColor(ImGuiCol_Text, kit::status_color(state::TaskStatus::Kind::Ready));
            if (ImGui::Selectable((d.name_cn + "###" + d.name).c_str(), selected))
              state->want_pool = p;
            if (state->pool_bar[p])
              ImGui::PopStyleColor();
            rd.item(i, p >= features::store::kPinnedPools);
            if (ImGui::IsItemHovered())
              features::gui::pool_tip(p);
            ImGui::SameLine(cn_x);
            if (state->pool_files[p] > 0)
              ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Ready), "(%zu)", state->pool_files[p]);
            else
              ImGui::TextDisabled("(0)");
            if (selected)
              ImGui::SetItemDefaultFocus();
          }
          if (const std::optional<base::Move> m = rd.end())
            state::move_pool(data, *m);
          ImGui::EndCombo();
        }
        ImGui::SameLine(0, kit::em(1.0f));
        ImGui::TextDisabled("层");
        std::shared_ptr<const app::Levels> lvs; // 层条汇总 (所选池的; 别的池的 / 未出 = 空: 不标色, live 计数 …)
        {
          const std::string key = features::store::pool_def(state->want_pool).name;
          if (!state->levels_service)
            state->levels_service = std::make_unique<app::LevelsService>();
          state->levels_sent.send(*state->levels_service, {.feature = &data.feature, .pool = key, .fee = data.cfg.fee, .amount = data.cfg.cost.amount, .files = state->engine->files_gen});
          if (lvs = base::latest(*state->levels_service); lvs && lvs->req.pool != key)
            lvs.reset();
          const bool repool = key != state->counted_key;
          if (repool || state->counted_gen != state->engine->files_gen) {
            state->counted_key = key;
            state->counted_gen = state->engine->files_gen;
            for (const factors::FactorLevel &l : factors::kFactorLevels) {
              if (l.live)
                continue;
              const factors::FactorDir d = factors::factor_dir_of(key, l.id);
              state->level_files[l.id] = d.files().size();
              state->level_weights[l.id] = disk::list(d.weight, d.key).size();
            }
          }
          if (repool) { // 进页 / 换池: 切到该池最低频的有权重的层, 都没有则最低频的有因子基的层 (都没有 → 不动; live 档不算)
            const auto pick = [&](const factors::PerFactorLevel<size_t> &n) {
              for (const factors::FactorLevel &l : factors::kFactorLevels | std::views::reverse)
                if (!l.live && n[l.id] > 0) {
                  state->want_lv = l.id;
                  return true;
                }
              return false;
            };
            if (!pick(state->level_weights))
              pick(state->level_files);
          }
        }
        // 层 = 档位按钮条 (单选; 项带 权重数 / 因子基数): live 档 (逐分钟, 最高频) 居首另色, 其后各层细 → 粗; 没搜全的层字标警示色
        const auto lv_btn = [&](const factors::FactorLevel &l, float gap) {
          char label[64];
          if (l.live && !lvs)
            std::snprintf(label, sizeof(label), "%s (…)###flvl%d", l.name, l.id);
          else
            std::snprintf(label, sizeof(label), "%s (%zu/%zu)###flvl%d", l.name, l.live ? lvs->live_weights : state->level_weights[l.id], l.live ? lvs->live_files : state->level_files[l.id], l.id);
          ImGui::SameLine(0, gap);
          const ImVec4 *tint = l.live ? &kit::theme::kAcc : lvs && lvs->unsearched[l.id] > 0 ? &kit::theme::kWarn
                                                                                             : nullptr;
          if (kit::toggle_btn(label, l.id == state->want_lv, false, tint))
            state->want_lv = l.id;
        };
        lv_btn(factors::factor_level(factors::kLiveLevel), -1.0f);
        for (const factors::FactorLevel &l : factors::kFactorLevels)
          if (!l.live)
            lv_btn(l, &l == &factors::kFactorLevels.front() ? kit::em(0.5f) : 2.0f);
        ImGui::SameLine(0, kit::em(1.0f));
        ImGui::TextDisabled("评估期");
        ImGui::SameLine();
        ImGui::SetNextItemWidth(kit::em(5.5f));
        // 年数封顶于 alpha::factors::year_cap (Inspect 整期装不下时记下): 刚碰到上限 → 降到上限; 往上加到顶 → 不动 + warning
        const std::string &cap_pool = features::store::pool_def(state->want_pool).name;
        const int cap = factors::year_cap(cap_pool, state->want_lv);
        if (cap > 0 && state->want_years > cap) {
          std::fprintf(stderr, "[alpha] %s / %s: 评估年数 %d → %d 年 (整期装不下内存 / 显存预算)\n", cap_pool.c_str(), factors::factor_level(state->want_lv).name,
                       state->want_years, cap);
          state->want_years = cap;
          save_ui(*state);
        }
        if (int y = state->want_years; ImGui::InputInt("年##eval_years", &y)) {
          if (cap > 0 && y > cap)
            std::fprintf(stderr, "[alpha] %s / %s: 评估年数已到上限 %d 年 (整期装不下内存 / 显存预算), 不能再加\n", cap_pool.c_str(),
                         factors::factor_level(state->want_lv).name, cap);
          y = std::max(y, 1);
          if (cap > 0)
            y = std::min(y, cap);
          if (y != state->want_years) {
            state->want_years = y;
            save_ui(*state);
          }
        }
        if (cap > 0) {
          ImGui::SameLine();
          ImGui::TextDisabled("(上限 %d 年)", cap);
        }
        ImGui::EndGroup();
        // 因子层 = 所用特征的最细层 (叶写全名 档.层.列); 门控 / 标签在因子池的 Bar 库 (截面 = 该库 cs_valid);
        // 用了 lob.* 叶 (只 min 层有) 评估期缩到同池 Lob 库落盘日; 因子基 output/alpha/factors/<层>/ (全局) × 权重 output/alpha/weights/<池>/<层>/
        if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
          kit::tip("池 + 因子层 (括号里是 本池权重数 / 因子基数; 因子基各池共享, 权重按池) + 评估期\n"
                   "• 窗长 d 等参数按本层行数计\n"
                   "• 层名黄 = 本池该层有因子没搜全 (有持有期没 Search 结局, 评估期不论; BROKEN / 缺库的同算)\n"
                   "• live (居首) = 搜全的层里, 在搜出它的持有期下原层统计过线 (mono > %g, buf~ > %g%%) 的权重\n"
                   "  (括号里是 各持有期合计的权重数 / 基数; live 页只列当前 Hold 的), 各按其层提频到 1 分钟网格逐分钟评:\n"
                   "  因子行末与原层同值, 其间以该分钟为行末滑动; 现建现算, 不落盘\n"
                   "• 评估期 = 所用特征库落盘日交集的最近 N 年 (Run / Search / Inspect 同一段; Market 组合恒用全期),\n"
                   "  其前另装 10%% 预热日只给回看, 不计统计;\n"
                   "  表里按别的年数算的统计照常可用, 只在 period 列标红, 重跑才换成本段的;\n"
                   "  Inspect 整期一次装进内存, 装不下时年数封顶于装得下的最多年数 (本次运行内, 按池 + 层)\n"
                   "• 有计算在跑时, 先取消, 停下后切过去",
                   factors::kLiveMono, 100.0 * factors::kLiveBuf);
      }
      {
        const bool busy = (state->factors_service && state->factors_service->busy()) || (state->inspect_service && state->inspect_service->busy());
        const factors::FactorLevelId want_lv = state->want_lv;
        const std::string want_pool = features::store::pool_def(state->want_pool).name;
        const int want_years = state->want_years;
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
      // live 档的行在其层的提频表上评 (Table.hpp【提频】)
      if (app::InspectRequest req; ask && app::make_inspect_req(data, ctx.live() ? factors::lift_of(data.feature, ask->row.lv) : ft, state->pool, state->years, *ask, state->engine->gpu(), req))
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
    state->operators_started = false;
    state->cost_service.reset();    // 析构 stop() join worker
    state->factors_service.reset(); // 析构 stop() join worker
    state->prev_factors_phase = base::Phase::Idle;
    state->factors_scanned_dir.clear();
    state->factors_view = alpha::gui::FactorView{}; // 快照随服务作废 (新服务 epoch 从头计)
    state->kline_service.reset();                   // 析构 stop() join worker
    state->inspect_service.reset();                 // 析构 stop() join worker
    state->inspect_state = alpha::gui::TabInspectState{};
    state->counted_key.clear();
    state->levels_service.reset(); // 析构 stop() join worker
    state->levels_sent = {};
    state->engine->reset();
  };

  return handle;
}

} // namespace alpha::gui
