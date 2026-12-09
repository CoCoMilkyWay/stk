// Task Alpha - 因子挖掘: 子池张量 → 算子 → 因子 → 单因子展示. 与 Market 共用的字段表 / 后端 / 组合见 gui/engine/EngineHub.hpp.
//   Compute: 库表的 Alpha 段 (all.lob + 子池各档, 因子的张量库), 与 Beta → Compute 同一个计算服务 (见 ComputeHub.hpp).
//   Operators: OpTable 全部算子对拍 + 计时. 不依赖特征库 / 数据库扫描 (合成张量), 故任何时候可进.
//     首次进页默认不算: 先载入本地 operators.json 显示 (校验不过则删文件); 只有手动 Run —— 或本地无有效
//     快照时的那一次自动补算 —— 才真跑 worker, 一轮结束落盘覆盖.
//   Cost: 成本模型 (cost/Model.hpp) 的手动训练 (本地逐笔日抽样 → 拟合, 落盘 output/alpha/cost.json) + 模型输出随各输入的变化.
//     进页即载入盘上模型; 与池 / 层无关.
//   Factors: 因子基 output/alpha/factors/<层>/ × 本池权重 output/alpha/weights/<池>/<层>/ 的整体面板 (池 + 层 = 页顶条, Factors / Inspect 共用; 换层 = 服务整体重建,
//     字段表按层建一次全页共享). 进页只扫描解析 (任何时候可进); Run 才读特征库评估 (要资产轴就绪), 结果回写各因子文件.
//     1. 区右侧两小框编辑因子组合 (output/market/portfolios/<name>.json), Market → NAV 画它的曲线.
//   Inspect: Factors 页点行高光的单因子展示 (分层累计 / 期限结构 / IC 分布 / 资产 K 线). 行信息来自 FactorsService; 一级 Row 由自己的
//     InspectService 对该因子单独读库算出 (高光因子变了自动起算, Recompute = 弃缓存重读); 选中资产的分钟 K 线由 KlineService 逐日流式读.
//   作用域 (池 + 因子层 + 评估年数) 由页顶条自持: 所有服务空闲时生效 (lv / pool / years); 换层 = 层服务 (Factors / Inspect / Kline) 整体重建,
//   同层换池只换目录, 换年数只换此后请求的评估期.
#include "gui/task_alpha/TaskAlpha.hpp"
#include "disk/Disk.hpp"                   // AlphaUiFile (页顶评估年数)
#include "features/Storage/FeatureLib.hpp" // feature_pools (页顶池选择)
#include "gui/Tasks.hpp"
#include "gui/compute/ui/TabCompute.hpp"
#include "gui/engine/EngineHub.hpp"
#include "gui/engine/services/FactorsService.hpp"
#include "gui/engine/services/InspectService.hpp"
#include "gui/task_alpha/services/CostService.hpp"
#include "gui/task_alpha/services/KlineService.hpp"
#include "gui/task_alpha/services/OperatorsService.hpp"
#include "gui/task_alpha/ui/TabCost.hpp"
#include "gui/task_alpha/ui/TabFactors.hpp"
#include "gui/task_alpha/ui/TabInspect.hpp"
#include "gui/task_alpha/ui/TabOperators.hpp"
#include "shared/SharedData.hpp" // 池 / 日期区间, feature.metadata, asset.items

#include "gui/util/PoolTip.hpp"
#include "gui/util/Tip.hpp"
#include "imgui.h"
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

namespace GUI::Tasks {

// 页顶评估年数 + 因子表过滤条件 ⇄ output/config/alpha/ui.json {"years": N (≥ 1), "filters": [{"field", "op": ">=" | "<=", "v"}…]} (改了即写);
// 无文件 = Engine::kEvalYears + 无过滤
struct AlphaUi {
  int years = Engine::kEvalYears;
  std::vector<Alpha::FactorFilter> filters;
};
static AlphaUi load_ui() {
  AlphaUi u;
  disk::load_config(disk::AlphaUiFile, [&](const std::string &text) {
    const nlohmann::json j = nlohmann::json::parse(text);
    AlphaUi t;
    const nlohmann::json &y = j.at("years");
    if (!y.is_number_integer() || y.get<int>() < 1)
      return false;
    t.years = y.get<int>();
    for (const nlohmann::json &f : j.at("filters")) {
      const std::string field = f.at("field").get<std::string>(), op = f.at("op").get<std::string>();
      if (!Alpha::FilterFieldOk(field) || (op != ">=" && op != "<="))
        return false;
      t.filters.push_back({field, op == ">=", f.at("v").get<double>()});
    }
    u = std::move(t);
    return true;
  });
  return u;
}
static void save_ui(int years, const std::vector<Alpha::FactorFilter> &filters) {
  nlohmann::json fs = nlohmann::json::array();
  for (const Alpha::FactorFilter &f : filters)
    fs.push_back(nlohmann::json{{"field", f.field}, {"op", f.ge ? ">=" : "<="}, {"v", f.v}});
  disk::write(disk::AlphaUiFile, {}, nlohmann::json{{"years", years}, {"filters", std::move(fs)}}.dump(2) + "\n");
}

struct TaskAlphaState {
  std::shared_ptr<Engine::EngineHub> engine; // 与 Market 共用

  std::unique_ptr<Alpha::OperatorsService> operators_service;
  Alpha::OperatorsUIState operators_ui;
  bool operators_started = false; // 首次 Draw 载入本地 json, 没有才 Request 一次
  // 一轮结束检测 (Running → Done / Cancelled 那一帧把算子表落地 operators.json)
  Phase prev_operators_phase = Phase::Idle;

  std::unique_ptr<Alpha::CostService> cost_service; // 首次进 Cost 页建 (构造即载入盘上模型)
  Alpha::CostUIState cost_ui;

  // 页顶条的选择
  PoolId want_pool = kAllPool;
  Engine::FactorLevelId want_lv = Engine::factor_level_of(L_1min);
  int want_years = Engine::kEvalYears; // 评估期只留最近几年 (ui.json)
  // 已生效的 (池, 因子层, 年数): 所有服务空闲时才追上选择; lv 空 = 未进过 Factors / Inspect (无服务)
  std::optional<Engine::FactorLevelId> lv;
  std::string pool;
  int years = 0;
  // 页顶层按钮后的因子基数 (各因子层, 全局共享): 池变 / 因子文件代变 (EngineHub::files_gen) 时重数
  std::string counted_key;                                   // 所选池; 空 = 没数过. 变 (进页 / 换池) → 按该池权重数重定默认层
  uint64_t counted_gen = ~0ull;                              // 数时的 files_gen
  Engine::PerFactorLevel<size_t> level_files, level_weights; // 各层的因子基数 / 所选池的权重文件数
  std::vector<size_t> pool_files;                            // [PoolId] 页顶池下拉里各池权重文件数 (该池各因子层之和): 首次进页 / 每次打开下拉重数
  std::vector<uint8_t> pool_bar;                             // [PoolId] 该池 Bar 库已建 (标签库在, 可评估; 池名绿): 同上
  bool pool_defaulted = false;                               // 首次进页已把所选池定成因子最多的池
  std::unique_ptr<Engine::FactorsService> factors_service;
  Phase prev_factors_phase = Phase::Idle;                        // Update 每帧: 进 Done → EngineHub::files_gen +1
  Alpha::FactorView factors_view;                                // Factors / Inspect 共看 (行快照 / 选中 / Hold / 显示序; 换作用域自己作废)
  Engine::SearchTargets targets = Engine::SearchTargets::load(); // 各池搜索目标 (因子表改了即写)
  Alpha::FactorsUIState factors_ui;
  std::string factors_scanned_dir; // 上次扫描的目录 (池切换 → 自动重扫)

  std::unique_ptr<Engine::InspectService> inspect_service; // 首次进 Factors / Inspect 页建 (构造即起 worker); 缓存 (标签 + 特征平面) 随它活到任务 Destroy
  std::unique_ptr<Alpha::KlineService> kline_service;      // Inspect 右上选中资产的分钟 K 线流 (与 inspect_service 同生灭)
  Alpha::InspectUIState inspect_ui;
};

enum TabIdx {
  TAB_COMPUTE = 0,
  TAB_OPERATORS,
  TAB_COST,
  TAB_FACTORS,
  TAB_INSPECT,
  TAB_COUNT
};

// 本页已生效层的字段表
static std::shared_ptr<const Engine::FeatureTable> level_table(const SharedData &data, TaskAlphaState &s) {
  assert(s.lv);
  return Engine::table_of(data.feature, *s.lv);
}

// 换层: 层服务整体重建 (析构 Stop() join worker; 下次 Draw 按新层建)
static void reset_level_services(TaskAlphaState &s) {
  s.factors_service.reset();
  s.prev_factors_phase = Phase::Idle;
  s.factors_scanned_dir.clear();
  s.kline_service.reset();
  s.inspect_service.reset();
  s.inspect_ui = Alpha::InspectUIState{};
}

// Factors 子页的作用域 (每帧从 config 取; 池 / 层 / 年数取本页已生效的)
static Alpha::FactorsUIContext factors_context(const SharedData &data, std::shared_ptr<const Engine::FeatureTable> ft, const std::string &pool, int years,
                                               Engine::SearchTargets &targets) {
  Alpha::FactorsUIContext c;
  c.lv = ft->lv;
  c.pool = pool;
  c.years = years;
  c.dir = Engine::factor_dir_of(pool, c.lv);
  c.targets = &targets;
  c.goal = targets.of(pool, *ft);
  c.ft = std::move(ft);
  c.fee = data.config.fee;
  c.amt = data.config.cost.amt;
  c.axis_ready = !data.asset.items.empty();
  c.assets = &data.asset.items;
  return c;
}

TaskHandle CreateAlphaTask(std::shared_ptr<Compute::ComputeHub> compute, std::shared_ptr<Engine::EngineHub> engine) {
  auto state = std::make_shared<TaskAlphaState>();
  state->engine = std::move(engine);
  {
    AlphaUi u = load_ui();
    state->want_years = u.years;
    state->factors_ui.filters = std::move(u.filters);
  }

  TaskHandle handle;
  handle.name = "Alpha";
  handle.storage = state;
  handle.tabs = {"Compute", "Operators", "Cost", "Factors", "Inspect"};

  handle.Enabled = [compute](const SharedData & /*data*/, int idx) { return idx != TAB_COMPUTE || compute->service != nullptr; };

  // 不设 OnCollapse: 切走任务 worker 继续跑完 (单线程 + ~90 行小结构, 左栏状态标签照常更新, 切回直接看表)

  // 每帧 (无论是否选中): 一轮跑完 / 取消那一帧把算子表落地 output/run/alpha/operators.json
  // (与池无关, 全局一份; 取消也落, 已跑完的行不白算). 切走任务 worker 仍在跑, 故放 Update 不放 Draw
  handle.Update = [state](SharedData &data) {
    if (state->factors_service) { // 一轮收尾 (扫描 / Run / Search / Add / 删除后的 Rescan): 因子文件可能改了 → 组合重解析
      const Phase fst = state->factors_service->phase.load(std::memory_order_acquire);
      if (fst == Phase::Done && state->prev_factors_phase != Phase::Done)
        ++state->engine->files_gen;
      state->prev_factors_phase = fst;
    }
    if (!state->operators_service)
      return;
    auto &svc = *state->operators_service;
    const Phase st = svc.phase.load(std::memory_order_acquire);
    const bool finished = st == Phase::Done || st == Phase::Cancelled;
    if (finished && state->prev_operators_phase == Phase::Running)
      Alpha::SaveOperatorTableJson(svc);
    state->prev_operators_phase = st;
  };

  handle.Status = [state, compute](const SharedData &data, int idx) -> TaskStatus {
    assert(idx >= 0 && idx < TAB_COUNT);
    if (idx == TAB_COMPUTE)
      return Compute::ComputeStatus(*compute, data, Compute::LibSide::Alpha);
    if (idx == TAB_FACTORS) {
      if (!state->factors_service)
        return {};
      const auto &fs = *state->factors_service;
      if (fs.phase.load(std::memory_order_acquire) == Phase::Done && fs.broken() > 0)
        return {TaskStatus::Kind::Warn, std::to_string(fs.broken()) + " broken"};
      return ProgressStatus(fs);
    }
    if (idx == TAB_INSPECT)
      return state->inspect_service ? ProgressStatus(*state->inspect_service) : TaskStatus{};
    if (idx == TAB_COST)
      return state->cost_service ? ProgressStatus(*state->cost_service) : TaskStatus{};
    // Operators
    if (!state->operators_service)
      return {};
    const auto &svc = *state->operators_service;
    if (svc.phase.load(std::memory_order_acquire) == Phase::Done && svc.failed() > 0)
      return {TaskStatus::Kind::Error, std::to_string(svc.failed()) + " failed"};
    return ProgressStatus(svc);
  };

  handle.Draw = [state, compute](SharedData &data, int idx) {
    assert(idx >= 0 && idx < TAB_COUNT);
    if (idx == TAB_COMPUTE) {
      ImGui::BeginChild("AlphaTab", ImVec2(0, 0), false, ImGuiWindowFlags_HorizontalScrollbar);
      ImGui::Spacing();
      Compute::RenderTabCompute(*compute, data, Compute::LibSide::Alpha);
      ImGui::EndChild();
      return;
    }
    if (idx == TAB_COST) {
      if (!state->cost_service)
        state->cost_service = std::make_unique<Alpha::CostService>();
      ImGui::BeginChild("AlphaTab", ImVec2(0, 0), false);
      ImGui::Spacing();
      Alpha::RenderTabCost(*state->cost_service, state->cost_ui);
      ImGui::EndChild();
      return;
    }
    if (!state->operators_service)
      state->operators_service = std::make_unique<Alpha::OperatorsService>();
    auto &svc = *state->operators_service;

    // 默认不自动跑: 先吃本地 operators.json (校验不过它自己会删掉文件), 没有有效快照才起算一轮.
    // 载入的一轮状态直接是 Done 且不经 Running, Update 的落盘判据 (prev == Running) 因此不会触发
    if (!state->operators_started) {
      state->operators_started = true;
      if (!Alpha::LoadOperatorTableJson(svc, state->operators_ui))
        svc.Request(state->operators_ui.req);
    }

    if (idx != TAB_OPERATORS)
      Engine::EnsurePortfolio(*state->engine);

    ImGui::BeginChild("AlphaTab", ImVec2(0, 0), false);
    ImGui::Spacing();
    switch (idx) {
    case TAB_OPERATORS: {
      const int action = Alpha::RenderTabOperators(svc, state->operators_ui);
      if (action == 1)
        svc.Request(state->operators_ui.req);
      else if (action == -1)
        svc.RequestCancel();
      break;
    }
    case TAB_FACTORS:
    case TAB_INSPECT: {
      // 页顶条选 (want_pool, want_lv); 已生效的 (pool, lv) 在所有服务空闲时追上: 换层 = 层服务整体重建
      // (目录 / Inspect 缓存都随层, 字段表按层常驻); 同层换池只换目录 (下方自动重扫); 有服务在跑 = 取消旧作用域, 停下再切
      {
        const auto recount = [&] {
          state->pool_files.clear(), state->pool_bar.clear();
          for (const PoolDef &d : feature_pools()) {
            state->pool_files.push_back(disk::list(disk::WeightFile, {.pool = d.name}).size()); // 层段未定 → 逐层展开
            state->pool_bar.push_back(load_lib(lib_id(pool_id(d.name), TierId::Bar)).ready());
          }
        };
        if (!state->pool_defaulted) { // 首次进页: 默认池 = 因子最多的池 (并列取池表序在前的; 都没有 → 不动)
          state->pool_defaulted = true;
          recount();
          size_t best = 0;
          for (const PoolId p : pool_order())
            if (state->pool_files[p] > best)
              best = state->pool_files[p], state->want_pool = p;
        }
        ImGui::BeginGroup();
        ImGui::TextUnformatted("Pool:");
        ImGui::SameLine();
        ImGui::SetNextItemWidth(140);
        if (ImGui::BeginCombo("##factor_pool", pool_def(state->want_pool).name_cn.c_str())) {
          if (ImGui::IsWindowAppearing())
            recount();
          assert(state->pool_files.size() == feature_pools().size());
          float cn_x = 0.0f; // 因子数列起点 (对齐最长池名)
          for (const PoolDef &d : feature_pools())
            cn_x = std::max(cn_x, ImGui::CalcTextSize(d.name_cn.c_str()).x);
          cn_x += ImGui::GetCursorPosX() + 2.0f * ImGui::GetStyle().ItemSpacing.x;
          Reorder rd("##factor_pool_order");
          const std::vector<PoolId> &po = pool_order();
          for (int i = 0; i < static_cast<int>(po.size()); ++i) {
            const PoolId p = po[i];
            const PoolDef &d = pool_def(p);
            const bool selected = state->want_pool == p;
            if (state->pool_bar[p]) // 绿 = Bar 库已建 (可评估)
              ImGui::PushStyleColor(ImGuiCol_Text, StatusColor(TaskStatus::Kind::Ready));
            if (ImGui::Selectable((d.name_cn + "###" + d.name).c_str(), selected))
              state->want_pool = p;
            if (state->pool_bar[p])
              ImGui::PopStyleColor();
            rd.item(i, p >= kPinnedPools);
            if (ImGui::IsItemHovered())
              pool_tip(p);
            ImGui::SameLine(cn_x);
            if (state->pool_files[p] > 0)
              ImGui::TextColored(StatusColor(TaskStatus::Kind::Ready), "(%zu)", state->pool_files[p]);
            else
              ImGui::TextDisabled("(0)");
            if (selected)
              ImGui::SetItemDefaultFocus();
          }
          if (const std::optional<Move> m = rd.end())
            move_pool(data, *m);
          ImGui::EndCombo();
        }
        ImGui::SameLine();
        ImGui::TextUnformatted("Level:");
        {
          const std::string key = pool_def(state->want_pool).name;
          const bool repool = key != state->counted_key;
          if (repool || state->counted_gen != state->engine->files_gen) {
            state->counted_key = key;
            state->counted_gen = state->engine->files_gen;
            for (const Engine::FactorLevel &l : Engine::kFactorLevels) {
              const Engine::FactorDir d = Engine::factor_dir_of(key, l.id);
              state->level_files[l.id] = d.files().size();
              state->level_weights[l.id] = disk::list(d.weight, d.key).size();
            }
          }
          if (repool) { // 进页 / 换池: 切到该池最低频的有权重的层, 都没有则最低频的有因子基的层 (都没有 → 不动)
            const auto pick = [&](const Engine::PerFactorLevel<size_t> &n) {
              for (const Engine::FactorLevel &l : Engine::kFactorLevels | std::views::reverse)
                if (n[l.id] > 0) {
                  state->want_lv = l.id;
                  return true;
                }
              return false;
            };
            if (!pick(state->level_weights))
              pick(state->level_files);
          }
        }
        for (const Engine::FactorLevel &l : Engine::kFactorLevels) {
          char label[64];
          std::snprintf(label, sizeof(label), "%s (%zu/%zu)###flvl%d", l.name, state->level_weights[l.id], state->level_files[l.id], l.id);
          ImGui::SameLine();
          if (ImGui::RadioButton(label, l.id == state->want_lv))
            state->want_lv = l.id;
        }
        ImGui::SameLine();
        ImGui::TextUnformatted("Period:");
        ImGui::SameLine();
        ImGui::SetNextItemWidth(90);
        // 年数封顶于 Engine::year_cap (Inspect 整期装不下时记下): 刚碰到上限 → 降到上限; 往上加到顶 → 不动 + warning
        const std::string &cap_pool = pool_def(state->want_pool).name;
        const int cap = Engine::year_cap(cap_pool, state->want_lv);
        if (cap > 0 && state->want_years > cap) {
          std::fprintf(stderr, "[alpha] %s / %s: 评估年数 %d → %d 年 (整期装不下内存 / 显存预算)\n", cap_pool.c_str(), Engine::factor_level(state->want_lv).name,
                       state->want_years, cap);
          state->want_years = cap;
          save_ui(cap, state->factors_ui.filters);
        }
        if (int y = state->want_years; ImGui::InputInt("年##eval_years", &y)) {
          if (cap > 0 && y > cap)
            std::fprintf(stderr, "[alpha] %s / %s: 评估年数已到上限 %d 年 (整期装不下内存 / 显存预算), 不能再加\n", cap_pool.c_str(),
                         Engine::factor_level(state->want_lv).name, cap);
          y = std::max(y, 1);
          if (cap > 0)
            y = std::min(y, cap);
          if (y != state->want_years) {
            state->want_years = y;
            save_ui(y, state->factors_ui.filters);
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
          tip("池 + 因子层 (括号里是 本池权重数 / 因子基数; 因子基各池共享, 权重按池) + 评估期\n"
              "• 窗长 d 等参数按本层行数计\n"
              "• 评估期 = 所用特征库落盘日交集的最近 N 年 (Run / Search / Inspect 同一段; Market 组合恒用全期),\n"
              "  其前另装 10%% 预热日只给回看, 不计统计;\n"
              "  表里按别的年数算的统计标灰, 重跑才换成本段的;\n"
              "  Inspect 整期一次装进内存, 装不下时年数封顶于装得下的最多年数 (本次运行内, 按池 + 层)\n"
              "• 有计算在跑时, 先取消, 停下后切过去");
      }
      {
        const bool busy = (state->factors_service && state->factors_service->busy()) || (state->inspect_service && state->inspect_service->busy());
        const Engine::FactorLevelId want_lv = state->want_lv;
        const std::string want_pool = pool_def(state->want_pool).name;
        const int want_years = state->want_years;
        if (!busy) { // 换作用域 (池 / 层 = 目录变): 选中作废, 新表扫出后重定默认 Hold 与锚点 (SyncFactors)
          if (want_lv != state->lv) {
            reset_level_services(*state);
            state->lv = want_lv;
          }
          if (want_pool != state->pool)
            state->pool = want_pool;
          state->years = want_years;
        } else if (want_lv != state->lv || want_pool != state->pool || want_years != state->years) { // 换作用域 = 取消旧作用域在跑的, 停下那帧再切
          if (state->factors_service)
            state->factors_service->RequestCancel();
          if (state->inspect_service)
            state->inspect_service->RequestCancel();
          ImGui::SameLine();
          ImGui::TextColored(ImVec4(1.0f, 0.8f, 0.3f, 1.0f), "(取消中, 停下后切到 %s / %s / %d 年)", want_pool.c_str(), Engine::factor_level(want_lv).name,
                             want_years);
        }
      }
      assert(state->lv); // 有服务在跑 ⇒ 之前已生效过
      // 首次进页 / 换层: 只扫描不算 (字段表视图按层建一次, 编译期字段表, 不随运行变); 池切换 → 目录变 → 自动重扫
      const std::shared_ptr<const Engine::FeatureTable> ft = level_table(data, *state);
      if (!state->factors_service)
        state->factors_service = std::make_unique<Engine::FactorsService>();
      auto &fs = *state->factors_service;
      const Alpha::FactorsUIContext ctx = factors_context(data, ft, state->pool, state->years, state->targets);
      // 发作业表 (jobs 空 = 只扫描, 资产轴 / 标签库未就绪也发)
      const auto send = [&](Engine::FactorsSpec spec) {
        Engine::FactorsRequest req;
        if (Engine::MakeFactorsRequest(data, ft, state->pool, state->years, state->engine->gpu(), std::move(spec), req))
          fs.Request(std::move(req));
      };
      if (state->factors_scanned_dir != ctx.dir.dir()) {
        state->factors_scanned_dir = ctx.dir.dir();
        send({});
      }
      if (!state->inspect_service) {
        state->inspect_service = std::make_unique<Engine::InspectService>();
        state->kline_service = std::make_unique<Alpha::KlineService>();
      }
      auto &is = *state->inspect_service;
      Alpha::FactorView &view = state->factors_view;
      Alpha::SyncFactors(fs, view, state->factors_ui, ctx);
      std::optional<Engine::InspectAsk> ask; // Inspect 起算 (手动 Recompute / 导出, 否则自动)
      if (idx == TAB_INSPECT)
        ask = Alpha::RenderTabInspect(is, *state->kline_service, view, state->inspect_ui, ctx);
      else if (std::optional<Engine::FactorsSpec> spec = Alpha::RenderTabFactors(fs, view, state->factors_ui, state->engine->backend, state->engine->portfolio_ui, ctx))
        send(std::move(*spec));
      if (state->factors_ui.filters_dirty) {
        state->factors_ui.filters_dirty = false;
        save_ui(state->want_years, state->factors_ui.filters);
      }
      // 自动起算两页都看: Factors 页点行高光即起算, 不等切到 Inspect (左栏 Inspect 状态同步走)
      if (!ask)
        ask = Alpha::AutoInspect(is, view, state->inspect_ui, ctx);
      if (Engine::InspectRequest req; ask && Engine::MakeInspectRequest(data, ft, state->pool, state->years, *ask, state->engine->gpu(), req))
        is.Request(req);
      break;
    }
    default:
      break;
    }
    if (idx != TAB_OPERATORS)
      Engine::SyncPortfolio(data, *state->engine, false);
    ImGui::EndChild();
  };

  handle.Destroy = [state]() {
    state->operators_service.reset(); // 析构 Stop() join worker
    state->operators_started = false;
    state->cost_service.reset();    // 析构 Stop() join worker
    state->factors_service.reset(); // 析构 Stop() join worker
    state->prev_factors_phase = Phase::Idle;
    state->factors_scanned_dir.clear();
    state->factors_view = Alpha::FactorView{}; // 快照随服务作废 (新服务 epoch 从头计)
    state->kline_service.reset();              // 析构 Stop() join worker
    state->inspect_service.reset();            // 析构 Stop() join worker
    state->inspect_ui = Alpha::InspectUIState{};
    state->counted_key.clear();
    state->engine->reset();
  };

  return handle;
}

} // namespace GUI::Tasks
