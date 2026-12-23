// Alpha → Factors 页: 1. 区 (作用域 / 后端 / Hold + 停止 · 重扫 + 状态 + 三组批量; 右侧组合两小框)
#include "alpha/engine/factors/model/Table.hpp"
#include "alpha/gui/tab/factors/Common.hpp"

#include "alpha/engine/portfolios/model/Portfolio.hpp"
#include "alpha/gui/widget/PortfolioBoxes.hpp"
#include "lib/factor/eval/GpuRun.hpp"
#include "shared/gui/widget/Widget.hpp"

namespace alpha::gui::detail {

namespace {

void oos_controls(app::FactorsService &service, const FactorView &v, TabFactorsState &ui, const FactorViewContext &ctx, const Batch &b, std::optional<app::FactorsSpec> &act) {
  ImGui::SameLine();
  if (!ui.oos) {
    const auto eligible = [&](const Shown &s) {
      const FactorRow &r = v.rows[static_cast<size_t>(s.idx)];
      const HS *h = hold_of(r, b.hold);
      return !s.out && inspectable(r) && scope_matches(r, ctx) && h && h->n >= 3;
    };
    ImGui::BeginDisabled(!b.can_eval || v.dir != ctx.dir || !std::ranges::any_of(v.order, eligible));
    if (ImGui::SmallButton("样本外 BUF")) {
      auto batch = std::make_shared<app::OosBatch>();
      batch->epoch = v.epoch;
      batch->hold = b.hold;
      std::vector<bool> seen(v.rows.size());
      for (const Shown &s : v.order) {
        const size_t idx = static_cast<size_t>(s.idx);
        if (!seen[idx] && eligible(s)) {
          batch->order.push_back({idx, nullptr});
          seen[idx] = true;
        }
      }
      act = app::FactorsSpec{.oos = std::move(batch)};
    }
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("按当前表序临时查看样本外 BUF, 只跑通过过滤且有内buf~ 的显示行 (父子去重)\n"
               "• 固定当前 Hold、权重和调仓时刻, 只取 Search 与 Run 都未覆盖的更早交易日\n"
               "• 悬停放大查看数值和最优本, 不落盘。可暂停、继续或清除; 换 Hold、范围或重扫即清除");
    return;
  }
  const size_t done = ui.oos->done.load(std::memory_order_acquire), total = ui.oos->order.size();
  if (b.busy) {
    if (ImGui::SmallButton("暂停样本外"))
      service.request_cancel();
    ImGui::SameLine();
  } else if (done < total) {
    ImGui::BeginDisabled(!b.can_eval);
    if (ImGui::SmallButton("继续样本外"))
      act = app::FactorsSpec{.oos = ui.oos};
    ImGui::EndDisabled();
    ImGui::SameLine();
  }
  ImGui::TextColored(kit::theme::kWarn, "样本外 BUF %zu/%zu", done, total);
  ImGui::SameLine();
  ImGui::BeginDisabled(b.busy);
  if (ImGui::SmallButton("清除##oos"))
    ui.oos.reset();
  ImGui::EndDisabled();
}

} // namespace

void head(app::FactorsService &service, FactorView &v, TabFactorsState &ui, int &backend, app::PortfolioState &pui, const FactorViewContext &ctx, const Batch &b,
          std::optional<app::FactorsSpec> &act) {
  const FeatureTable &ft = *ctx.ft;
  const std::vector<FactorRow> &rows = v.rows;
  const bool gpu_ok = factor::eval::gpu::available();
  if (!gpu_ok)
    backend = 0;
  else if (backend < 0)
    backend = 1; // 有 GPU 默认 GPU
  // ==========================================================================
  // 1. 作用域 + 后端 / Hold + 停止 / 重扫 + 状态 / 开清仓规则 / 三组批量 (Run / Search / 删除); 右侧 组合两小框 (TabLines)
  // ==========================================================================
  ImGui::BeginGroup();
  ImGui::TextColored(kit::theme::kAcc, "1. 范围");
  ImGui::SameLine();
  ImGui::Text("%s  级别 %s", ctx.pool.c_str(), factor_level(ctx.lv).name);
  // 作用域 = 池 × 因子层 (所用特征的最细层; 叶写全名 档.层.列); 评估期按因子定 = 所用特征库落盘日交集; 门控 / 标签在因子池的 Bar 库 (截面 = 该库 cs_valid)
  if (ImGui::IsItemHovered())
    kit::tip("因子目录 %s", ctx.dir.dir().c_str());
  ImGui::SameLine();
  ImGui::TextDisabled("|");
  ImGui::SameLine();
  ImGui::TextDisabled("Backend");
  ImGui::SameLine(0.f, 4.f);
  ImGui::SetNextItemWidth(kit::em(4.5f));
  {
    const char *items[] = {"CPU", "GPU"};
    if (ImGui::BeginCombo("##backend", items[backend])) {
      if (ImGui::Selectable("CPU", backend == 0))
        backend = 0;
      ImGui::BeginDisabled(!gpu_ok);
      if (ImGui::Selectable("GPU", backend == 1))
        backend = 1;
      ImGui::EndDisabled();
      ImGui::EndCombo();
    }
  }
  // 两端同走一张共享 DAG (跨因子公共子式只算一次). CPU: 每节点切满所有核 (CS / Point / Expand 按 t, Roll / Ema 按资产列块), 与单线程逐位一致;
  // GPU: 输入上传一次, 中间量常驻显存, Stat 走常驻会话
  if (ImGui::IsItemHovered()) {
    const char *g = factor::eval::gpu::device_name();
    kit::tip("评估后端 (结果一致, 只差速度)\n"
             "• GPU: %s",
             g ? g : "不可用 (无 CUDA 设备或未用 -DGPU_BACKEND=CUDA 编译)");
  }
  hold_help(ft, b.hold);
  ImGui::SameLine(0.f, 4.f);
  hold_cycler(v.hold_idx, ft); // Hold .. Status 单独一行, 开 / 清仓写在其下一行
  ImGui::SameLine();

  std::string msg, step_file;
  std::optional<factors::Core> step;
  size_t step_i = 0, step_n = 0;
  {
    std::lock_guard<std::mutex> lock(service.mutex);
    msg = service.msg;
    step = service.step, step_file = service.step_file, step_i = service.step_i, step_n = service.step_n;
  }

  ImGui::BeginDisabled(!b.busy);
  if (kit::tone("停止", kit::theme::kBad, kit::btn_size()))
    service.request_cancel();
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("%s", ui.oos ? "暂停样本外 BUF, 已完成的图保留" : "取消整个请求 (已写回的文件保留)");
  ImGui::SameLine();
  ImGui::BeginDisabled(b.busy);
  if (ImGui::Button("重扫", kit::btn_size()))
    act = app::FactorsSpec{};
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered())
    kit::tip("重新读取目录 (不评估)");

  // 状态 (接在重扫后) = 一排定宽格 (字截到格宽补 …, 余下补空; 悬停看全文): 整排恒宽, 右侧组合框不被顶动.
  // 不常变的在前 (BROKEN 数 / 有消息的 !), 常变的在后 (阶段或在做的一步 / 哪个因子), 进度最末 (第 i / 共 n 个 + 本单位块进度 %)
  {
    const auto slot = [](float em, const ImVec4 &c, const std::string &text) {
      ImGui::SameLine();
      const float w = ImGui::GetFontSize() * em, x0 = ImGui::GetCursorPosX();
      clipped_text(text, w, c);
      const bool hover = ImGui::IsItemHovered();
      ImGui::SameLine(0.f, 0.f);
      ImGui::Dummy(ImVec2(std::max(0.f, x0 + w - ImGui::GetCursorPosX()), 0.f));
      return hover;
    };
    const base::Phase ph = service.phase.load(std::memory_order_acquire);
    const bool doing = service.busy() && step;
    // 进度 (紧凑, 层名在悬停): 文件 i/n · [组] · 定参 | 趟 · 块 · [读盘 / 森林] · 装 / 评 %; 没有的层不出, 组 / 读盘 / 森林只一个时不出 (每个 % 转完前恒有一层进位)
    struct ProgressLine { // 悬停一行: 层名 · 值 · 含义
      const char *name;
      std::string val;
      const char *desc;
    };
    std::string progress;
    std::vector<ProgressLine> progress_tip;
    if (doing && step_n) {
      const auto level = [&](const char *name, size_t i, size_t n, const char *desc) {
        progress += (progress.empty() ? "" : " ") + std::to_string(i) + "/" + std::to_string(n);
        progress_tip.push_back({name, std::to_string(i) + " / " + std::to_string(n), desc});
      };
      level("文件", step_i, step_n, "第几个文件作业");
      struct Lv {
        base::ProgressLevel l;
        const char *name, *desc;
        uint32_t min; // 计数 > min 才出 (组 / 读盘 / 森林只一个时不出)
      };
      for (const Lv &x : {Lv{base::ProgressLevel::Group, "组", "落持有期后模板相同的一组持有期", 1}, Lv{base::ProgressLevel::Prep, "定参", "首块上定自由参数区间 (有效数 + 各阈值槽分位表)", 0},
                          Lv{base::ProgressLevel::Pass, "趟", "一批候选走完评估期", 0}, Lv{base::ProgressLevel::Chunk, "块", "评估期分块, 每趟从头走一遍", 0},
                          Lv{base::ProgressLevel::Read, "读盘", "块内标签侧 / 特征侧各读一趟", 1}, Lv{base::ProgressLevel::Forest, "森林", "块内逐张评估的候选批", 1}})
        if (const auto [i, n] = service.at(x.l); n > x.min)
          level(x.name, i, n, x.desc);
      if (const size_t total = service.total.load(std::memory_order_relaxed); total > 0) {
        const bool load = ph == base::Phase::Loading;
        const size_t pct = 100 * service.done.load(std::memory_order_relaxed) / total;
        progress += std::string(" ") + (load ? "装" : "评") + std::to_string(pct) + "%";
        progress_tip.push_back({load ? "装载" : "评估", std::to_string(pct) + "%", load ? "块内本趟读盘的进度" : "块内本张森林的进度"});
      }
    }
    slot(4.5f, kit::status_color(b.broken ? state::TaskStatus::Kind::Warn : state::TaskStatus::Kind::Ready), std::to_string(b.broken) + " BROKEN");
    if (slot(0.5f, kit::status_color(state::TaskStatus::Kind::Warn), msg.empty() ? std::string() : "!") && !msg.empty())
      kit::tip("%s", msg.c_str());
    slot(5.f, kit::status_color(state::phase_kind(ph)), doing ? factors::core_name(*step) : phase_name(ph));
    if (slot(8.f, kit::status_color(state::TaskStatus::Kind::Busy), step_file) && step)
      kit::tip("%s %s", factors::core_name(*step), step_file.c_str());
    if (slot(10.f, ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled), progress) && !progress_tip.empty()) { // 一层一行, 三列对齐: • 层名 | 值 | 含义
      ImGui::BeginTooltip();
      if (ImGui::BeginTable("##prog_tip", 3, ImGuiTableFlags_SizingFixedFit)) {
        for (const ProgressLine &x : progress_tip) {
          ImGui::TableNextRow();
          ImGui::TableNextColumn();
          ImGui::Text("• %s", x.name);
          ImGui::TableNextColumn();
          ImGui::TextUnformatted(x.val.c_str());
          ImGui::TableNextColumn();
          ImGui::TextDisabled("%s", x.desc);
        }
        ImGui::EndTable();
      }
      ImGui::EndTooltip();
    }
  }
  if (ft.y.holds.n > 0) {
    hold_pts_line(hold_pts(b.hold, ft.lv));
    oos_controls(service, v, ui, ctx, b, act);
  }

  // ---- 三组批量, 一组一对, 都是因子级 (整个文件的全部档, 与当前 Hold 无关): <动作>选中 = 选中行所在文件 ⇄ <动作>全部 = 过了过滤的全部文件 (暗灰段不算);
  //      一对只差对象; 都按表的显示序; 六钮同宽 ----
  //   Run    读特征库 → 共享 DAG eval → Stat, 结果回写各权重文件 holds[档].stat
  //   Search 逐个搜模板的全部参数 × 本层全部标签档 (stat/model/Roll.hpp: 目标 = 中位窗 mono, 不看成本 / 多空, 方向随它的号;
  //          现权重 + n_init(P, 力度) 个低差异点一趟评完, 各档最高的一个写成该档权重, 同分留现权重); 力度 = 拖动条; 每个文件搜完即只 Run 它
  //   删除   删因子基 (连同各池权重), 弹窗确认; 红钮
  {
    const float bw = ImGui::CalcTextSize("Search 全部").x + 2.f * ImGui::GetStyle().FramePadding.x;
    const auto btn = [&](const char *label, bool enabled, bool danger = false) {
      ImGui::BeginDisabled(!enabled);
      const bool hit = danger ? kit::tone(label, kit::theme::kBad, ImVec2(bw, 0)) : ImGui::Button(label, ImVec2(bw, 0));
      ImGui::EndDisabled();
      return hit;
    };
    const auto hovered = [] { return ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled); };
    // 选中的提示: 不可用的原因, 否则 head + 对象 + tail
    const auto pick_tip = [&](const std::vector<std::string> &ok, const char *none, const char *head, const char *tail) {
      if (!ctx.axis_ready)
        kit::tip("资产轴未就绪: 先在 Data 页扫描");
      else if (b.pick_files.empty())
        kit::tip("先在表格里点一行 (Ctrl 多选 / Shift 片选)");
      else if (ok.empty())
        kit::tip("%s %s", picked_text(b.pick_files).c_str(), none);
      else
        kit::tip("%s%s%s", head, picked_text(ok).c_str(), tail);
    };
    if (btn("Run 选中", b.can_eval && !b.run_pick.empty()))
      act = jobs_of(b.run_pick, false, ui.search_pts);
    if (hovered())
      pick_tip(b.run_pick, "无可评权重 (BROKEN / 未搜索)", "评估 ", " (全部持有期), 结果写回文件");
    ImGui::SameLine(0.f, 2.f);
    if (btn("Run 全部", b.can_eval && !b.run_all.empty()))
      act = jobs_of(b.run_all, false, ui.search_pts);
    if (hovered())
      kit::tip("评估过了过滤的全部因子 (%d 个, 按表序; 未搜索的跳过), 结果写回文件", static_cast<int>(b.run_all.size()));

    ImGui::SameLine();
    ImGui::SetNextItemWidth(bw);
    ImGui::SliderInt("##search_pts", &ui.search_pts, factor::search::kInitMin, factor::search::kInitMax, "力度 %d", ImGuiSliderFlags_Logarithmic | ImGuiSliderFlags_AlwaysClamp);
    if (ImGui::IsItemHovered())
      kit::tip("Search 力度 = 每个自由参数的采样点数 (缺省 %d; 对数刻度, Ctrl+点击可键入)\n"
               "• 一个模板评 力度 × (1 + log2 参数数) 个点, 外加各档现权重; 用时大致与点数成正比\n"
               "• 同一模板力度大的点集包含力度小的; 同分留现权重, 重搜不退: 先低力度扫全表, 再对好的勾选后调高力度细搜",
               factor::search::kInit);
    ImGui::SameLine(0.f, 2.f);
    if (btn("Search 选中", b.can_eval && !b.search_pick.empty()))
      act = jobs_of(b.search_pick, true, ui.search_pts);
    if (hovered())
      pick_tip(b.search_pick, "BROKEN, 不能搜", "逐个搜 ", (" × 本层全部持有期 (" + b.holds_desc + ") 的全部参数 (力度 " + std::to_string(ui.search_pts) + "); 每个搜完立刻只 Run 它").c_str());
    ImGui::SameLine(0.f, 2.f);
    if (btn("Search 全部", b.can_eval && !b.search_all.empty()))
      act = jobs_of(b.search_all, true, ui.search_pts);
    if (hovered())
      kit::tip("逐个搜过了过滤的全部模板 (%d 个, 按表序) × 本层全部持有期 (%s, 各档同一组候选一趟评完), 力度 %d; 每个搜完立刻只 Run 它\n"
               "• 目标 = 中位 %s: 滚动窗 (评估期 / %d) %s 的中位, 不看成本; 方向随它的号 (负 = 权重前导 -)",
               static_cast<int>(b.search_all.size()), b.holds_desc.c_str(), ui.search_pts, factor::stat::kTargetName, factor::stat::kRollParts, factor::stat::kTargetName);

    ImGui::SameLine();
    if (btn("删除选中", !b.busy && !b.pick_files.empty(), true)) {
      ui.del_files = b.pick_files;
      ui.popup = Popup::Delete;
    }
    if (hovered()) {
      if (b.pick_files.empty())
        kit::tip("先在表格里点一行 (Ctrl 多选 / Shift 片选)");
      else
        kit::tip("删除 %s (连同各池权重), 弹窗确认", picked_text(b.pick_files).c_str());
    }
    ImGui::SameLine(0.f, 2.f);
    if (btn("删除全部", !b.busy && !b.all_files.empty(), true)) {
      ui.del_files = b.all_files;
      ui.popup = Popup::Delete;
    }
    if (hovered())
      kit::tip("删除过了过滤的全部因子 (%d 个; 连同各池权重), 弹窗确认", static_cast<int>(b.all_files.size()));
  }
  ImGui::EndGroup();
  {
    ImGui::SameLine();
    const float pad = ImGui::GetContentRegionAvail().x - alpha::gui::portfolio_box_w(0) - alpha::gui::portfolio_box_w(1) - ImGui::GetStyle().ItemSpacing.x;
    if (pad > 0.0f)
      ImGui::SetCursorPosX(ImGui::GetCursorPosX() + pad);
    // 加入组合连同该权重在 Hold 下缓冲热力图的最优格 (实盘调仓的进 / 出线; 同 buf~ 列)
    const FactorRow *row = v.find(v.anchor);
    BufAt best;
    if (const HS *h = row ? hold_of(*row, b.hold) : nullptr; h && h->n >= 3)
      best = h->grid(ctx.amount, ctx.fee).best();
    // 点了组合条目 → 表里只选该权重 (本池本层才有) 并滚到它
    if (const int pick = alpha::gui::render_portfolio_boxes(pui, row, ctx.pool, ctx.lv, b.hold, best, ctx.fee, ctx.amount); pick >= 0) {
      const portfolios::PortfolioEntry &e = pui.entries[static_cast<size_t>(pick)];
      const auto r = std::ranges::find_if(rows, [&](const FactorRow &x) { return e.pool == ctx.pool && e.lv == ctx.lv && x.file == e.file && x.expr == e.expr; });
      if (r != rows.end()) {
        v.anchor = r->key;
        v.picked = {r->key};
        ui.scroll_anchor = true;
      }
    }
  }
}

} // namespace alpha::gui::detail
