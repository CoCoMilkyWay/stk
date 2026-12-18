// Tab Compute Implementation
#include "gui/compute/TabCompute.hpp"
#include "app/compute/ComputeService.hpp"
#include "app/state/PoolOrder.hpp"
#include "app/state/SharedData.hpp"
#include "base/Affinity.hpp"
#include "base/Format.hpp"
#include "data/fundamental/Spec.hpp"
#include "disk/Disk.hpp"               // 因子列: output/alpha/weights/<池>/ 下的权重文件
#include "features/compute/Layout.hpp" // compute::Layout
#include "features/compute/Stages.hpp" // kRingMemMargin
#include "features/store/Lib.hpp"
#include "features/store/Reader.hpp"
#include "gui/compute/BoardView.hpp"
#include "gui/kit/Columns.hpp"
#include "gui/kit/LiveLine.hpp"
#include "gui/kit/PoolTip.hpp"
#include "gui/kit/Reorder.hpp"
#include "gui/kit/Task.hpp"

#include "gui/kit/Kit.hpp"
#include "imgui.h"
#include "imgui_internal.h" // TableGetHoveredRow

#include <algorithm>
#include <cassert>
#include <cstdarg>
#include <cstdio>
#include <cstring>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace compute::gui {

// 档组 (库表行内各组列 / 核布局各栏按档的依赖序 TIER_ORDER): 组头字色 / 格底色 (同色相, [TIER_ORDER 下标])
constexpr ImVec4 kTierText[] = {{1.0f, 0.75f, 0.3f, 1.0f}, {0.35f, 0.7f, 1.0f, 1.0f}};
constexpr ImVec4 kTierTint[] = {{1.0f, 0.75f, 0.3f, 0.06f}, {0.35f, 0.7f, 1.0f, 0.06f}};
static_assert(std::size(kTierText) == features::TIER_COUNT && std::size(kTierTint) == features::TIER_COUNT, "档组配色每档一色");
constexpr ImVec4 kBusyTint{0.7f, 0.4f, 1.0f, 0.18f};
constexpr ImVec4 kHoverRow = kit::theme::kHover; // 库表悬停行的行底 (格底色叠其上)
// 每档同构子列: 状态 | 规划日期轴 (数据初始 / 数据末日 / 天数) | 落盘 (已落盘 / 未落盘) | 临时库 (日内特征库) | 资产轴 (资产 / 轴外) | 操作
constexpr const char *kLibCols[] = {"状态", "数据初始", "数据末日", "天数", "已落盘", "未落盘", "临时", "资产", "轴外", "操作"};
constexpr int kLibColN = static_cast<int>(std::size(kLibCols));

// 上一个控件的悬浮说明 (禁用的也给)
__attribute__((format(printf, 1, 2))) static void hover_tip(const char *fmt, ...) {
  if (!ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    return;
  va_list ap;
  va_start(ap, fmt);
  const std::string s = base::vstrf(fmt, ap);
  va_end(ap);
  kit::tip("%s", s.c_str());
}

// 规划日期轴为空的原因 (库表按钮 / 规划日期轴格同一份)
static std::string empty_plan_reason(const app::LibPlan &s) {
  return s.blocked ? "上游库 " + features::store::lib_name(*s.blocked) + " 未落盘齐: 先把它算完" : "源日历在上游库日期轴上无可算日 (子池另须晚于 all.bar 首日)";
}

// 库行操作按钮悬浮: 禁用 (灰) 时给原因, 可用时给将要算的日期段
static void action_tooltip(const app::LibPlan &s, const char *busy, bool resume) {
  if (!ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    return;
  const std::vector<base::Ymd> &dates = s.lib.dates;
  const bool prefix = s.plan.size() >= dates.size() && std::equal(dates.begin(), dates.end(), s.plan.begin());
  if (busy)
    kit::tip("%s", busy);
  else if (s.plan.empty())
    kit::tip("%s", empty_plan_reason(s).c_str());
  else if (!resume)
    kit::tip("全量: %s ~ %s (%zu 日), 按规划重建资产轴从头算",
             base::dash(s.plan.front()).c_str(), base::dash(s.plan.back()).c_str(), s.plan.size());
  else if (!s.lib.ready())
    kit::tip("库未建: 先 Rebuild");
  else if (!s.complete())
    kit::tip("库未落盘齐 (%zu / %zu): 只能 Rebuild", s.done, dates.size());
  else if (!s.resumable)
    kit::tip("末日续算点与库清单对不上 (lob 另须资产轴在同池 bar 轴内): 只能 Rebuild");
  else if (!prefix)
    kit::tip("库日期轴不是当前规划的前缀 (源日历 / 上游库日期轴变了): 只能 Rebuild");
  else if (s.plan.size() == dates.size())
    kit::tip("无新日: 库已到数据末日 %s", base::dash(dates.back()).c_str());
  else
    kit::tip("续算: %s ~ %s (%zu 新日), 沿用库资产轴 (%zu 资产), 轴外 %zu 个不纳入",
             base::dash(s.plan[dates.size()]).c_str(), base::dash(s.plan.back()).c_str(),
             s.plan.size() - dates.size(), s.lib.axis.size(), s.lib.outside.size());
}

// 状态列: 文字 / 色 / 悬浮说明同一条判定链
static void state_cell(const app::LibPlan &s, bool computing, bool stale, bool resume) {
  const auto put = [](state::TaskStatus::Kind k, const char *text) { ImGui::TextColored(kit::StatusColor(k), "%s", text); };
  if (computing) {
    put(state::TaskStatus::Kind::Busy, "computing");
    hover_tip("正在%s", resume ? "续算 (Append)" : "全量重建 (Rebuild)");
  } else if (stale) {
    put(state::TaskStatus::Kind::Warn, "stale");
    hover_tip("读端发现库头与当前字段表 / 池轴不符, 已删库: Rebuild 重建");
  } else if (!s.lib.ready()) {
    put(state::TaskStatus::Kind::Muted, "missing");
    hover_tip("无库清单: Rebuild 建库");
  } else if (!s.complete()) {
    put(state::TaskStatus::Kind::Warn, "partial");
    hover_tip("已落盘 %zu / %zu 日 (上一轮中断): 只能 Rebuild", s.done, s.lib.dates.size());
  } else if (!s.plan.empty() && s.plan.back() > s.lib.dates.back()) {
    put(state::TaskStatus::Kind::Warn, "behind");
    hover_tip("库末日 %s, 数据末日 %s: %s", base::dash(s.lib.dates.back()).c_str(), base::dash(s.plan.back()).c_str(),
              s.appendable() ? "可 Append 续算 (数据换进后自动续)" : "不可续算 (原因见 Append 悬浮)");
  } else {
    put(state::TaskStatus::Kind::Ready, "done");
    hover_tip("已到数据末日 %s", base::dash(s.lib.dates.back()).c_str());
  }
}

// 临时列: 本库的日内特征库此刻 (live::board 一句话, 悬停 = 链日逐日的源与进度); lob / 未起 = "-"
static void temp_cell(features::LibId l, const features::live::board::Board &board) {
  if (features::lib_tier(l) != features::TierId::Bar) {
    ImGui::TextDisabled("%s", base::kNa);
    hover_tip("实盘无逐笔: lob 不建临时库");
    return;
  }
  const auto it = board.find(l);
  if (it == board.end()) {
    ImGui::TextDisabled("%s", base::kNa);
    hover_tip("未起: 日内特征库随 Live → Board 选中的组合所用的池起建 (子池另带上游 all.bar)");
    return;
  }
  kit::live_line(l, it->second, {}, true);
}

// 一库的同构子列 (kLibCols 序), 格底色 tint
static void lib_cells(app::ComputeState &state, state::SharedData &data, const app::LibPlan &s, bool computing, bool stale, const char *busy, ImU32 tint, const features::live::board::Board &board) {
  const auto cell = [tint] {
    ImGui::TableNextColumn();
    ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, tint);
  };
  const auto none = [] { ImGui::TextDisabled("%s", base::kNa); };
  const auto count = [](size_t n) { n > 0 ? ImGui::Text("%zu", n) : ImGui::TextDisabled("0"); };
  const features::store::Lib &lib = s.lib;
  const bool ready = lib.ready();

  cell();
  state_cell(s, computing, stale, state.config.resume);
  const auto plan_date = [&](base::Ymd d) {
    if (!s.plan.empty())
      ImGui::Text("%s", base::dash(d).c_str());
    else {
      none();
      hover_tip("%s", empty_plan_reason(s).c_str());
    }
  };
  // ---- 规划日期轴 ----
  cell();
  plan_date(s.plan.empty() ? 0 : s.plan.front());
  cell();
  plan_date(s.plan.empty() ? 0 : s.plan.back());
  cell();
  !s.plan.empty() ? ImGui::Text("%zu", s.plan.size()) : none();
  // ---- 落盘 ----
  cell();
  if (ready && s.done < lib.dates.size()) {
    ImGui::TextColored(kit::StatusColor(state::TaskStatus::Kind::Warn), "%zu", s.done);
    hover_tip("已落盘 %zu / %zu 日 (上一轮中断): 只能 Rebuild", s.done, lib.dates.size());
  } else
    count(s.done);
  cell();
  if (s.plan.empty())
    none();
  else {
    count(s.pending);
    if (ready)
      hover_tip("库 %s ~ %s", base::dash(lib.dates.front()).c_str(), base::dash(lib.dates.back()).c_str());
  }
  // ---- 临时库 ----
  cell();
  temp_cell(lib.id, board);
  // ---- 资产轴 ----
  cell();
  ready ? ImGui::Text("%zu", lib.axis.size()) : none();
  cell();
  if (!ready)
    none();
  else if (!lib.outside.empty()) {
    ImGui::TextColored(kit::StatusColor(state::TaskStatus::Kind::Warn), "%zu", lib.outside.size());
    hover_tip("沿用的资产轴之外新上市 / 新进池的资产 %zu 个: 要纳入就 Rebuild", lib.outside.size());
  } else
    ImGui::TextDisabled("0");
  // ---- 操作 ----
  cell();
  const std::string id = features::store::lib_name(lib.id);
  const bool blocked = busy || s.plan.empty();
  ImGui::BeginDisabled(blocked);
  if (ImGui::SmallButton(("Rebuild##" + id).c_str()))
    state.confirm = lib.id;
  ImGui::EndDisabled();
  action_tooltip(s, busy, false);
  ImGui::SameLine();
  ImGui::BeginDisabled(blocked || !s.appendable());
  if (ImGui::SmallButton(("Append##" + id).c_str()))
    app::request_write(data, {lib.id, state::LibWrite::Op::Append});
  ImGui::EndDisabled();
  action_tooltip(s, busy, true);
  ImGui::SameLine();
  ImGui::BeginDisabled(busy || !lib.ready());
  if (ImGui::SmallButton(("Remove##" + id).c_str()))
    state.confirm_remove = lib.id;
  ImGui::EndDisabled();
  if (busy)
    hover_tip("%s", busy);
  else if (!lib.ready())
    hover_tip("库未建: 无可删");
  else
    hover_tip("删库: %s ~ %s (%zu 天, %zu 资产) 的全部特征结果连同续算点; 先弹窗确认", base::dash(lib.dates.front()).c_str(),
              base::dash(lib.dates.back()).c_str(), lib.dates.size(), lib.axis.size());
}

// 不可发写库请求的原因 (库表按钮 / 全量确认 / 删库确认同一份; nullptr = 可发): 只在就绪且数据层不在飞时发 (发即进程内重启, 会打断在飞的同步 / 扫描 / 编码)
static const char *busy_reason(const state::SharedData &data) {
  const state::TaskState &ts = data.task_state;
  return ts.flow == state::TaskState::Flow::Write                 ? "写库段进行中: 续算链跑完再操作"
         : ts.flow == state::TaskState::Flow::Data                ? "数据层未落定: 构建 / 同步 / 扫描收尾后再操作"
         : ts.database.encode_inflight                            ? "编码进行中: 编码会 rename 换掉日文件, 收尾后再算"
         : ts.database.sync_inflight || ts.database.scan_inflight ? "同步 / 扫描进行中: 收尾后再操作"
                                                                  : nullptr;
}

// 状态行: 在算 = 进度条 (当前步 / 落盘日) + Cancel, 否则阶段名; 后接流程段
static void render_status(compute::app::ComputeService &service, const compute::app::ComputeState &state, const state::SharedData &data, bool is_running) {
  if (is_running)
    RenderComputeLine(service, state);
  else
    kit::TextPhase(service.phase.load(std::memory_order_acquire));
  ImGui::SameLine();
  if (data.task_state.flow == state::TaskState::Flow::Write)
    ImGui::TextColored(kit::StatusColor(state::TaskStatus::Kind::Busy), "写库段: 续算中");
  else
    ImGui::TextDisabled("自动续算: 待数据换进");
  hover_tip("写库段 (开程序 / 进程内重启后数据层落定即进): 先执行带来的库表操作, 再按规划序 (上游在前: all 先于子池, 每池 bar 先于 lob) 依次 Append 可续算且未判废的库;\n"
            "一轮收尾即重扫库表接着找, 不重启 (基本面面板 / 选股表沿用); 无可续算 / 取消即就绪, 读库的各页 (Market / Live 实盘因子 / Style / Features / Alpha / Agent) 此时才起.\n"
            "就绪后点 Rebuild / Append / Remove, 或同步 / 编码换进数据后有可续算 = 带着它进程内重启, 新一代写库段执行");
}

// 档在 TIER_ORDER 中的位次 (档组配色下标)
static size_t order_of(features::TierId t) { return static_cast<size_t>(std::ranges::find(features::TIER_ORDER, t) - features::TIER_ORDER.begin()); }

// 本页的档组 (TIER_ORDER 序) / 池行: 含本页库的才列
static std::vector<features::TierId> side_tiers(compute::app::LibSide side) {
  std::vector<features::TierId> v;
  for (const features::TierId t : features::TIER_ORDER)
    if (std::ranges::any_of(features::pool_ids(), [&](features::PoolId p) { return compute::app::on_side(side, features::lib_id(p, t)); }))
      v.push_back(t);
  return v;
}
static bool side_pool(compute::app::LibSide side, features::PoolId p) {
  return std::ranges::any_of(features::TIER_IDS, [&](features::TierId t) { return compute::app::on_side(side, features::lib_id(p, t)); });
}

// 库表: 一行一池, 本页各档一组同构子列 (他页的库格留空)
static void render_libraries(compute::app::ComputeState &state, state::SharedData &data, bool is_running, compute::app::LibSide side) {
  const state::Config &config = data.config;
  const char *const busy = busy_reason(data);
  const std::vector<features::TierId> tiers = side_tiers(side);
  const std::shared_ptr<const features::live::board::Board> board = features::live::board::get();

  if (side == compute::app::LibSide::Alpha) {
    ImGui::SetNextItemWidth(200);
    ImGui::InputTextWithHint("##pool_filter", "过滤池名 / 中文名", state.pool_filter, sizeof(state.pool_filter));
    ImGui::SameLine();
  }
  if (ImGui::SmallButton("Refresh"))
    state.libs_dirty = true;
  hover_tip("重扫库清单与落盘日 (进页 / 一轮算完 / 数据换进时自动重扫)");
  ImGui::SameLine();
  ImGui::TextDisabled("(?)");
  hover_tip("库 = 池 × 档, 每池两档各一库:\n"
            "• bar = bar1m + 基本面, %s 起至分钟线与基本面都齐的末日 (基本面: 行 D 所需的 D 盘后 / D+1 盘前表已入盘)\n"
            "• lob = 订单簿还原, %s 起的已编码日, 止于首个待编码日之前 (取同池 bar 日期轴上的日)\n"
            "• 资产轴: all.bar = 全部标的; 其余 = 本库日期段内进过池的标的 (lob 只看自己的回测段, ⊆ 同池 bar 轴)\n"
            "• 成员: all = 当日活跃 (全市场); 子池 bar = all.bar D−1 收盘 pool_* 列; lob = 同池 bar 当日 cs_valid\n"
            "• 上游: lob ← 同池 bar (成员 + 截面旁读); 子池 bar ← all.bar. 上游库未落盘齐则本库不可算\n"
            "\n"
            "• 数据初始 / 数据末日 / 天数 = 规划日期轴 (现有数据能算到的全段, 不必先算)\n"
            "• 已落盘 = 库已落盘日数; 未落盘 = 规划日期轴上尚未落盘的日数\n"
            "• 临时 = 日内特征库 (实盘, 内存不入库; bar 才有): 库末日之后的临时整日 (bar1m + 基本面, 次日盘前格承接前一日) + 今天 (新浪当日分钟根);\n"
            "  行 D 要 D+1 盘前表, 盘中库末日至多到前第二个交易日, 中间由临时整日补. 随 Live → Board 选中的组合所用的池起建;\n"
            "  格内 = ✗ 不可实时 / 面板 (建实盘面板) / 补 (补临时整日) / 覆盖天数 (临时整日 + 今天已推进占比; 黄 = 有缺口或滞后超 10s); 悬停看详情\n"
            "• 资产 = 库资产轴 (建库即冻结); 轴外 = 冻结轴之外新上市 / 新进池的资产, 要纳入就 Rebuild\n"
            "\n"
            "• Rebuild = 全量重建 (清库, 按规划重建资产轴从头算; 先弹窗确认)\n"
            "• Append = 从库末日续算新日 (沿用库资产轴, 与同轴全量逐位一致)\n"
            "• Remove = 删库 (清单 / 日文件 / 续算点; 先弹窗确认); 下游库保留, 本库重新落盘齐前不可算\n"
            "• 池列左键 / 中键拖动 = 调池表序 (all 钉首; 写 pools.json 即进程内重启, 各页按新序)\n"
            "\n"
            "• Beta 页 = all.bar (全市场根库: Style 调优与 Market 的源); Alpha 页 = all.lob + 子池各档 (因子的张量库)",
            base::dash(data::fundamental::kSyncStart).c_str(), base::dash(config.start_date).c_str());

  const auto shown = [&](features::PoolId p) {
    const features::store::PoolDef &d = features::store::pool_def(p);
    return side_pool(side, p) && (!state.pool_filter[0] || side == compute::app::LibSide::Beta || std::strstr(d.name.c_str(), state.pool_filter) || std::strstr(d.name_cn.c_str(), state.pool_filter));
  };
  size_t n_shown = 0, n_side = 0;
  for (const features::PoolId p : features::pool_ids()) {
    n_shown += shown(p);
    n_side += side_pool(side, p);
  }
  if (side == compute::app::LibSide::Alpha) {
    ImGui::SameLine();
    ImGui::TextDisabled("%zu / %zu 池", n_shown, n_side);
  }

  constexpr double kFactorRecount = 2.0; // 因子列重数间隔 (秒; 逐池逐层列目录, 不每帧做)
  if (const double now = ImGui::GetTime(); now - state.factor_files_at >= kFactorRecount) {
    state.factor_files_at = now;
    state.factor_files.clear();
    for (const features::store::PoolDef &d : features::store::feature_pools())
      state.factor_files.push_back(disk::list(disk::WeightFile, {.pool = d.name}).size()); // 层段未定 → 逐层展开
  }
  constexpr int kPoolColN = 2;
  const int n_cols = kPoolColN + kLibColN * static_cast<int>(tiers.size());
  // 不套滚动子窗: 表随行列全长展开, 宽出页面由页的横向滚动条接
  if (!ImGui::BeginTable("Libraries", n_cols,
                         ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_NoHostExtendX |
                             ImGuiTableFlags_NoSavedSettings))
    return;
  ImGui::TableSetupColumn("池");
  ImGui::TableSetupColumn("因子");
  for (const features::TierId t : tiers)
    for (const char *c : kLibCols)
      ImGui::TableSetupColumn((std::string(c) + "##" + features::tier_name(t)).c_str());
  // 组头行: 每档组首列标档名
  ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
  for (int c = 0; c < n_cols; ++c) {
    ImGui::TableSetColumnIndex(c);
    ImGui::PushID(c);
    if (c >= kPoolColN && (c - kPoolColN) % kLibColN == 0) {
      const features::TierId t = tiers[static_cast<size_t>((c - kPoolColN) / kLibColN)];
      ImGui::PushStyleColor(ImGuiCol_Text, kTierText[order_of(t)]);
      ImGui::TableHeader(features::tier_name(t));
      ImGui::PopStyleColor();
    } else
      ImGui::TableHeader("");
    ImGui::PopID();
  }
  kit::head_row();

  kit::Reorder rd("##lib_pool_order");
  const std::vector<features::PoolId> &po = state::pool_order();
  const int hovered_row = ImGui::TableGetHoveredRow(); // 上帧的表行号 (0 / 1 = 两行表头)
  for (int i = 0; i < static_cast<int>(po.size()); ++i) {
    const features::PoolId p = po[i];
    if (!shown(p))
      continue;
    const features::store::PoolDef &pd = features::store::pool_def(p);
    ImGui::TableNextRow();
    if (ImGui::TableGetRowIndex() == hovered_row)
      ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, ImGui::GetColorU32(kHoverRow));
    ImGui::TableNextColumn();
    ImGui::Selectable((pd.name_cn + "##" + pd.name).c_str());
    rd.item(i, p >= features::store::kPinnedPools);
    if (ImGui::IsItemHovered())
      kit::pool_tip(p);
    ImGui::TableNextColumn();
    if (const size_t nf = state.factor_files[p]; nf > 0)
      ImGui::TextColored(kit::StatusColor(state::TaskStatus::Kind::Ready), "%zu", nf);
    else
      ImGui::TextDisabled("0");
    hover_tip("output/alpha/weights/%s/ 下各因子层的权重文件数 (本池有权重的因子基)", pd.name.c_str());
    for (const features::TierId t : tiers) {
      const features::LibId l = features::lib_id(p, t);
      const bool computing = is_running && state.config.lib == l;
      const ImU32 tint = ImGui::GetColorU32(computing ? kBusyTint : kTierTint[order_of(t)]);
      if (state.libs && compute::app::on_side(side, l)) {
        lib_cells(state, data, (*state.libs)[l], computing, features::store::Reader::lib_stale(l), busy, tint, *board);
        continue;
      }
      for (int c = 0; c < kLibColN; ++c) { // 他页的库 / 库表未扫 (重扫在下一帧)
        ImGui::TableNextColumn();
        ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, tint);
        if (c == 0 && !compute::app::on_side(side, l)) {
          ImGui::TextDisabled("%s", base::kNa);
          hover_tip("%s 在 %s → Compute", features::store::lib_name(l).c_str(), side == compute::app::LibSide::Alpha ? "Beta" : "Alpha");
        }
      }
    }
  }
  ImGui::EndTable();
  if (const std::optional<base::Move> m = rd.end())
    state::move_pool(data, *m);
}

// 一档的核布局: 物理核拓扑 + 按档预取 / 截面 / 落盘核数推导, TS worker 数不可配 (见 compute::Layout)
static void stage_column(compute::app::ComputeState &state, features::TierId tier, const features::compute::Layout::Topology &topo, int phys) {
  const features::compute::Layout layout = features::compute::Layout::make(topo, state.config.pf_cores[tier], state.config.cs_cores[tier], state.config.io_cores[tier]);
  ImGui::Text("%d 物理核 / %u 逻辑 CPU, 日环自动", layout.total_phys(), base::Affinity::core_count());
  hover_tip("日环深 = 内存预算 (一格 = 一天张量 + 源格) ∧ 日期轴天数, 至多用到 %.0f%% 内存 (不到死锁下限时按下限开), 启动时一次定死;\n"
            "时序核持续快慢由领跑核在日环边干等时领养最慢者的资产修正 (落后 ≥ 2 天才转移, 永久不归还)",
            (1.0 - features::compute::kRingMemMargin) * 100.0);
  if (ImGui::BeginTable("StageLayout", 5, ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_NoSavedSettings)) {
    ImGui::TableSetupColumn("Stage");
    ImGui::TableSetupColumn("线程");
    ImGui::TableSetupColumn("专核");
    ImGui::TableSetupColumn("物理核号");
    ImGui::TableSetupColumn("说明", ImGuiTableColumnFlags_WidthStretch);
    kit::head_row();
    for (const features::compute::Layout::Stage &stage : layout.stages()) {
      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      ImGui::Text("%s", stage.name);
      ImGui::TableNextColumn();
      ImGui::Text("%d", stage.threads);
      ImGui::TableNextColumn();
      ImGui::Text("%d", stage.cores);
      ImGui::TableNextColumn();
      ImGui::Text("%s", features::compute::Layout::core_text(stage).c_str());
      ImGui::TableNextColumn();
      ImGui::TextWrapped("%s", stage.desc);
    }
    ImGui::EndTable();
  }
  // 预取 / 截面 / 落盘: 三者之和至多 物理核 − 1 (至少留 1 个 TS 物理核)
  int *const stage_cores[] = {&state.config.pf_cores[tier], &state.config.cs_cores[tier], &state.config.io_cores[tier]};
  const char *const stage_labels[] = {"PF", "CS", "IO"};
  for (size_t k = 0; k < 3; ++k) {
    if (k > 0)
      ImGui::SameLine();
    const int others = *stage_cores[(k + 1) % 3] + *stage_cores[(k + 2) % 3];
    ImGui::Text("%s", stage_labels[k]);
    ImGui::SameLine();
    ImGui::SetNextItemWidth(100);
    if (ImGui::InputInt((std::string("##") + stage_labels[k]).c_str(), stage_cores[k], 1, 1))
      *stage_cores[k] = std::clamp(*stage_cores[k], 1, phys - 1 - others);
  }
}

// 核布局: 本页各档一栏 (对称)
static void render_stages(compute::app::ComputeState &state, compute::app::LibSide side) {
  const features::compute::Layout::Topology &topo = base::Affinity::physical_cores();
  const int phys = static_cast<int>(topo.size());
  const std::vector<features::TierId> tiers = side_tiers(side);
  if (ImGui::BeginTable("Stages", static_cast<int>(tiers.size()),
                        ImGuiTableFlags_SizingStretchSame | ImGuiTableFlags_NoSavedSettings)) {
    for (const features::TierId t : tiers)
      ImGui::TableSetupColumn(features::tier_name(t));
    ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
    for (size_t g = 0; g < tiers.size(); ++g) {
      ImGui::TableSetColumnIndex(static_cast<int>(g));
      ImGui::PushStyleColor(ImGuiCol_Text, kTierText[order_of(tiers[g])]);
      ImGui::TableHeader(features::tier_name(tiers[g]));
      ImGui::PopStyleColor();
    }
    ImGui::TableNextRow();
    for (size_t g = 0; g < tiers.size(); ++g) {
      ImGui::TableSetColumnIndex(static_cast<int>(g));
      ImGui::PushID(static_cast<int>(g));
      stage_column(state, tiers[g], topo, phys);
      ImGui::PopID();
    }
    ImGui::EndTable();
  }
  ImGui::TextDisabled("PF / CS / IO = 预取 / 截面 / 落盘核数: 按日轮转, 每核独占一个物理核, 从时序让出; 看计算弹窗的四段核表哪段忙满就给哪段加核");
}

void RenderTabCompute(compute::app::ComputeHub &hub, state::SharedData &data, compute::app::LibSide side) {
  assert(hub.service && "输入就绪才可进 Compute 页");
  compute::app::ComputeService *const service = hub.service.get();
  compute::app::ComputeState &state = hub.state;
  const bool is_running = service->busy();
  const features::compute::Layout::Topology &topo = base::Affinity::physical_cores();

  render_status(*service, state, data, is_running);
  ImGui::Spacing();
  // 本会话已收尾的各轮 (跨进程内重启): 哪一步慢一眼可见
  if (const std::vector<compute::app::ComputeRound> rounds = compute::app::compute_rounds(); !rounds.empty())
    if (kit::fold(("Rounds (" + std::to_string(rounds.size()) + ")###Rounds").c_str(), ImGuiTreeNodeFlags_DefaultOpen))
      RenderComputeRounds(rounds);

  // 先配核布局 (按机器定) 再算库
  if (kit::fold("Stages", ImGuiTreeNodeFlags_DefaultOpen))
    render_stages(state, side);
  if (kit::fold("Libraries", ImGuiTreeNodeFlags_DefaultOpen))
    render_libraries(state, data, is_running, side);

  // ========================================================================
  // Architecture (说明, 默认折叠)
  // ========================================================================
  if (kit::fold("Architecture")) {
    ImGui::PushStyleColor(ImGuiCol_Text, ImVec4(0.6f, 0.6f, 0.6f, 1.0f)); // 灰字
    ImGui::PushFont(ImGui::GetIO().Fonts->Fonts[0]);                      // 小字号 (有则用)

    ImGui::TextWrapped("按照日期, 切分多频率Tensor: {[T, F, A]_L_sec(tick), [T, F, A]_L_1min(minute)}_dayN");
    ImGui::Text("T (Time):    max = 100,000  (100K time indices per day (ms/s))");
    ImGui::Text("A (Asset):   max = 1,000    (1K assets per pool)");
    ImGui::Text("F (Feature): max = 1,000    (all feature types combined)");
    ImGui::Text("特征子类型示例: F_TS: (600 时序特征) F_CS (250 截面特征) F_LB (50 标签) F_SH (50 共享中间值) F_META (50 元数据)");
    ImGui::Text("访问模式分析 (优化目标: 最小化总内存访问时间)");

    // 访问模式表
    if (ImGui::BeginTable("AccessPattern", 7,
                          ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_SizingFixedFit |
                              ImGuiTableFlags_Resizable | ImGuiTableFlags_NoSavedSettings)) {
      ImGui::TableSetupColumn("操作");
      ImGui::TableSetupColumn("循环结构");
      ImGui::TableSetupColumn("单次vector访问");
      ImGui::TableSetupColumn("总内存访问量");
      ImGui::TableSetupColumn("权重");
      ImGui::TableSetupColumn("并行度");
      ImGui::TableSetupColumn("描述", ImGuiTableColumnFlags_WidthStretch);
      kit::head_row();

      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      ImGui::Text("TS_write_TS");
      ImGui::TableNextColumn();
      ImGui::Text("for a: for t: write[F_TS]");
      ImGui::TableNextColumn();
      ImGui::Text("连续写600个");
      ImGui::TableNextColumn();
      ImGui::Text("TxAxF_TS = 240GB");
      ImGui::TableNextColumn();
      ImGui::Text("39%%");
      ImGui::TableNextColumn();
      ImGui::Text("10 cores");
      ImGui::TableNextColumn();
      ImGui::TextWrapped("每个core处理~100个assets, 对每个asset遍历时间, 在(a,t)处连续写F_TS个features");

      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      ImGui::Text("CS_read_TS");
      ImGui::TableNextColumn();
      ImGui::Text("for t: for f: read[A]");
      ImGui::TableNextColumn();
      ImGui::Text("连续读1000个");
      ImGui::TableNextColumn();
      ImGui::Text("Tx(F_TS+F_OT)xA = 280GB");
      ImGui::TableNextColumn();
      ImGui::Text("45%%");
      ImGui::TableNextColumn();
      ImGui::Text("1 core");
      ImGui::TableNextColumn();
      ImGui::TextWrapped("在每个时刻t, 对每个feature f, 连续读取所有A个assets的值(截面计算)");

      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      ImGui::Text("CS_write_CS");
      ImGui::TableNextColumn();
      ImGui::Text("for t: for f: write[A]");
      ImGui::TableNextColumn();
      ImGui::Text("连续写1000个");
      ImGui::TableNextColumn();
      ImGui::Text("TxF_CSxA = 100GB");
      ImGui::TableNextColumn();
      ImGui::Text("16%%");
      ImGui::TableNextColumn();
      ImGui::Text("1 core");
      ImGui::TableNextColumn();
      ImGui::TextWrapped("在每个时刻t, 对每个feature f, 连续写入所有A个assets的值(截面结果)");

      ImGui::EndTable();
    }

    // 内存布局表
    if (ImGui::BeginTable("MemoryLayout", 6,
                          ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_SizingFixedFit |
                              ImGuiTableFlags_Resizable | ImGuiTableFlags_NoSavedSettings)) {
      ImGui::TableSetupColumn("布局");
      ImGui::TableSetupColumn("地址公式");
      ImGui::TableSetupColumn("TS_write(39%%)");
      ImGui::TableSetupColumn("CS_read(45%%)");
      ImGui::TableSetupColumn("CS_write(16%%)");
      ImGui::TableSetupColumn("推荐度");
      kit::head_row();

      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      ImGui::Text("[T][A][F]");
      ImGui::TableNextColumn();
      ImGui::Text("(t*A+a)*F+f");
      ImGui::TableNextColumn();
      ImGui::Text("连续");
      ImGui::TableNextColumn();
      ImGui::Text("跳4KB");
      ImGui::TableNextColumn();
      ImGui::Text("跳4KB");
      ImGui::TableNextColumn();
      ImGui::Text("良好");

      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      ImGui::Text("[T][F][A]");
      ImGui::TableNextColumn();
      ImGui::Text("(t*F+f)*A+a");
      ImGui::TableNextColumn();
      ImGui::Text("跳4KB");
      ImGui::TableNextColumn();
      ImGui::Text("连续");
      ImGui::TableNextColumn();
      ImGui::Text("连续");
      ImGui::TableNextColumn();
      ImGui::Text("最优 √√√");

      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      ImGui::Text("[A][T][F]");
      ImGui::TableNextColumn();
      ImGui::Text("(a*T+t)*F+f");
      ImGui::TableNextColumn();
      ImGui::Text("连续");
      ImGui::TableNextColumn();
      ImGui::Text("跳400MB");
      ImGui::TableNextColumn();
      ImGui::Text("跳400MB");
      ImGui::TableNextColumn();
      ImGui::Text("较差");

      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      ImGui::Text("[A][F][T]");
      ImGui::TableNextColumn();
      ImGui::Text("(a*F+f)*T+t");
      ImGui::TableNextColumn();
      ImGui::Text("跳400KB");
      ImGui::TableNextColumn();
      ImGui::Text("跳400MB");
      ImGui::TableNextColumn();
      ImGui::Text("跳400MB");
      ImGui::TableNextColumn();
      ImGui::Text("极差");

      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      ImGui::Text("[F][T][A]");
      ImGui::TableNextColumn();
      ImGui::Text("(f*T+t)*A+a");
      ImGui::TableNextColumn();
      ImGui::Text("跳400MB");
      ImGui::TableNextColumn();
      ImGui::Text("连续");
      ImGui::TableNextColumn();
      ImGui::Text("连续");
      ImGui::TableNextColumn();
      ImGui::Text("不推荐");

      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      ImGui::Text("[F][A][T]");
      ImGui::TableNextColumn();
      ImGui::Text("(f*A+a)*T+t");
      ImGui::TableNextColumn();
      ImGui::Text("跳400MB");
      ImGui::TableNextColumn();
      ImGui::Text("跳400KB");
      ImGui::TableNextColumn();
      ImGui::Text("跳400KB");
      ImGui::TableNextColumn();
      ImGui::Text("极差");

      ImGui::EndTable();
    }

    ImGui::PopFont();
    ImGui::PopStyleColor();
  }

  // 全量确认: 弹窗期间库表可能重扫 / 编码开跑, 确认时按当前行重判
  const char *const busy = busy_reason(data);
  if (state.confirm)
    ImGui::OpenPopup("确认全量重建##Compute");
  if (ImGui::BeginPopupModal("确认全量重建##Compute", nullptr, ImGuiWindowFlags_AlwaysAutoResize)) {
    const compute::app::LibPlan *const s = state.confirm && state.libs ? &(*state.libs)[*state.confirm] : nullptr;
    const bool ok = s && !busy && !s->plan.empty();
    if (s) {
      const features::store::Lib &lib = s->lib;
      ImGui::Text("库 %s (%s): 全量 Rebuild", features::store::lib_name(lib.id).c_str(), features::store::pool_def(features::lib_pool(lib.id)).name_cn.c_str());
      if (!s->plan.empty())
        ImGui::BulletText("区间 %s ~ %s (%zu 天), 按规划重建资产轴从头算", base::dash(s->plan.front()).c_str(),
                          base::dash(s->plan.back()).c_str(), s->plan.size());
      if (lib.ready())
        ImGui::BulletText("现有库 %s ~ %s (%zu 天, %zu 资产, 已落盘 %zu) 开跑即清空", base::dash(lib.dates.front()).c_str(),
                          base::dash(lib.dates.back()).c_str(), lib.dates.size(), lib.axis.size(), s->done);
      if (s->appendable())
        ImGui::TextColored(kit::StatusColor(state::TaskStatus::Kind::Warn), "可 Append 续算 %zu 个新日, 不必全量", s->plan.size() - lib.dates.size());
    }
    if (!ok)
      ImGui::TextColored(kit::StatusColor(state::TaskStatus::Kind::Warn), "%s", busy ? busy : "当前不可算");
    ImGui::Spacing();
    ImGui::BeginDisabled(!ok);
    if (kit::primary("Rebuild", ImVec2(120, 0))) {
      compute::app::request_write(data, {s->lib.id, state::LibWrite::Op::Rebuild});
      state.confirm.reset();
      ImGui::CloseCurrentPopup();
    }
    ImGui::EndDisabled();
    ImGui::SameLine();
    if (ImGui::Button("Cancel", ImVec2(120, 0))) {
      state.confirm.reset();
      ImGui::CloseCurrentPopup();
    }
    ImGui::EndPopup();
  }

  // 删库确认: 同上, 确认时按当前行重判
  if (state.confirm_remove)
    ImGui::OpenPopup("确认删库##Compute");
  if (ImGui::BeginPopupModal("确认删库##Compute", nullptr, ImGuiWindowFlags_AlwaysAutoResize)) {
    const compute::app::LibPlan *const s = state.confirm_remove && state.libs ? &(*state.libs)[*state.confirm_remove] : nullptr;
    const bool ok = s && !busy && s->lib.ready();
    if (s) {
      const features::store::Lib &lib = s->lib;
      ImGui::Text("库 %s (%s): 删除全部特征结果", features::store::lib_name(lib.id).c_str(), features::store::pool_def(features::lib_pool(lib.id)).name_cn.c_str());
      ImGui::BulletText("目录 %s", lib.dir.c_str());
      if (lib.ready())
        ImGui::BulletText("%s ~ %s (%zu 天, %zu 资产, 已落盘 %zu) 连同续算点, 删后只能 Rebuild 重建", base::dash(lib.dates.front()).c_str(),
                          base::dash(lib.dates.back()).c_str(), lib.dates.size(), lib.axis.size(), s->done);
      const auto below = [&](features::LibId l) { // l 在本库之下 (沿 lib_parent 上溯经过本库)
        for (auto up = features::store::lib_parent(l); up; up = features::store::lib_parent(up->lib))
          if (up->lib == lib.id)
            return true;
        return false;
      };
      const auto n_below = std::ranges::count_if(features::lib_ids(), [&](features::LibId l) { return below(l) && (*state.libs)[l].lib.ready(); });
      if (n_below > 0)
        ImGui::TextColored(kit::StatusColor(state::TaskStatus::Kind::Warn), "下游已建库 %d 个保留, 本库重新落盘齐前它们不可算 / 续算", static_cast<int>(n_below));
    }
    if (!ok)
      ImGui::TextColored(kit::StatusColor(state::TaskStatus::Kind::Warn), "%s", busy ? busy : "库未建: 无可删");
    ImGui::Spacing();
    ImGui::BeginDisabled(!ok);
    if (ImGui::Button("Remove", ImVec2(120, 0))) {
      compute::app::request_write(data, {s->lib.id, state::LibWrite::Op::Remove});
      state.confirm_remove.reset();
      ImGui::CloseCurrentPopup();
    }
    ImGui::EndDisabled();
    ImGui::SameLine();
    if (ImGui::Button("Cancel", ImVec2(120, 0))) {
      state.confirm_remove.reset();
      ImGui::CloseCurrentPopup();
    }
    ImGui::EndPopup();
  }

  // ========================================================================
  // Popup Display (based on state machine)
  // ========================================================================
  const bool should_show_popup = (state.ui_state == compute::app::ComputeUIState::ShowingPopup ||
                                  state.ui_state == compute::app::ComputeUIState::WaitingStart ||
                                  state.ui_state == compute::app::ComputeUIState::Computing);

  if (should_show_popup) {
    // 首帧把弹窗放中间
    ImVec2 center = ImGui::GetMainViewport()->GetCenter();
    ImGui::SetNextWindowPos(center, ImGuiCond_Appearing, ImVec2(0.5f, 0.5f));
    ImGui::OpenPopup("特征计算##Compute");
  }

  // 计算弹窗 (写库段内开跑到一轮收尾; 计算期 GUI 低刷新): 本轮实况
  if (ImGui::BeginPopupModal("特征计算##Compute", nullptr, ImGuiWindowFlags_AlwaysAutoResize | ImGuiWindowFlags_NoResize)) {
    if (state.ui_state == compute::app::ComputeUIState::Idle) {
      ImGui::CloseCurrentPopup();
      ImGui::EndPopup();
      return;
    }
    const features::TierId run_tier = features::lib_tier(state.config.lib);
    RenderComputeLive(*service, state, features::compute::Layout::make(topo, state.config.pf_cores[run_tier], state.config.cs_cores[run_tier], state.config.io_cores[run_tier]));
    ImGui::EndPopup();
  }
}

} // namespace compute::gui