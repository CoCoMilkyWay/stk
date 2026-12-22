// TabFactors — 内部件见 factors/Common.hpp
#include "alpha/gui/TabFactors.hpp"

#include "alpha/gui/PortfolioBoxes.hpp"
#include "alpha/gui/factors/Common.hpp"
#include "alpha/portfolios/Portfolio.hpp"
#include "lib/factor/eval/GpuRun.hpp"
#include "lib/kit/chart/TodAxis.hpp"
#include "lib/kit/widget/Widget.hpp"

#include <cmath>

namespace alpha::gui {

using namespace detail;

bool filter_field_ok(std::string_view field) { return filter_field(field) != nullptr; }

namespace {

// 采样手动叠的行 = 择时口径且 Run 过的有效权重 (sample_spec 只交它们)
bool sampled(const FactorRow &r, int seg) { return inspectable(r) && r.has_stat && timed(r.frame, seg); }

// 行 o 的各持有期换成采样统计 s 里的 (s 空 / 无该持有期 = 空统计, 调仓时刻照钉 row); tod / alpha 分布留 Run 的 (与调仓时刻无关)
void overlay(FactorRow &o, const EvalStat *s, int row) {
  for (int j = 0; j < o.n_hold; ++j) {
    const HS *h = s ? s->find_hold(o.hold[j].hold) : nullptr;
    if (!h) {
      o.hold[j] = HS{.seg = o.hold[j].seg, .hold = o.hold[j].hold, .row = row};
      o.turn[j] = {}, o.buf[j] = {}, o.ic_pdf[j] = {}, o.years[j].clear(), o.roll[j] = {};
      continue;
    }
    const size_t k = static_cast<size_t>(h - s->hold);
    o.hold[j] = *h, o.turn[j] = s->turn[k], o.buf[j] = s->buf[k], o.ic_pdf[j] = s->ic_pdf[k], o.years[j] = s->years[k], o.roll[j] = s->roll[k];
  }
  if (s)
    o.scope = s->scope, o.eval_ms = s->eval_ms, o.valid_pct = s->valid_pct, o.rank_pct = s->rank_pct;
}

constexpr float kSampleEm = 28.f; // 采样条宽 (字号倍数)

// 采样: 日内最优 ⇄ 手动 (两项 cycler = 定宽按钮切换); 手动 = 一排等高柱 (一行一柱, 横轴 = 日内轴 kTodMin, 柱同 tod~: 右缘 = 行末, 宽封顶 1 / kTodBars) +
//   吸附到行的光标 (点 / 拖定 v.sample; 当前 Hold 在该行不开仓的柱暗) + 选中行的时刻 + 采样进度
void sample_bar(const app::SampleService &sampler, FactorView &v, const FeatureTable &ft, rule::HoldId cur) {
  static const char *const kModes[2] = {"日内最优", "手动"};
  const int S = ft.seg;
  if (int mode = v.sample >= 0; cycler("采样", mode, kModes, 2)) { // 进手动: 起点 = 锚点在当前 Hold 下的调仓时刻 (无 → 末行)
    const FactorRow *a = mode ? v.find(v.anchor) : nullptr;
    const HS *h = a ? hold_of(*a, cur) : nullptr;
    v.sample = !mode ? -1 : h && h->row >= 0 ? h->row
                                             : S - 1;
  }
  if (ImGui::IsItemHovered())
    kit::tip("CS 因子在日内层按哪个时刻调仓 (每日一批; 本表 Stat 列 / 小图与 Inspect 同看)\n"
             "• 日内最优: 各持有期取日内 rIC 均值最高的一行 (Run 落盘的 peak)\n"
             "• 手动: 全表统一在选定的一行调仓; 点 / 拖右边的条, 光标吸附到行\n"
             "  后台逐因子现算 (不落盘, 最近 %zu 个时刻留在内存), 没算出的格为 -; 该行不开仓的持有期 (尾部行的分钟型 / 收盘型) 为 -\n"
             "• tod~ 小图不变 (全部开仓行), 黄点随调仓时刻走\n"
             "• TS 因子 / 日层照每行一批",
             app::kSampleKeep);
  if (v.sample < 0)
    return;
  ImGui::SameLine();
  const ImVec2 size(kit::em(kSampleEm), ImGui::GetFrameHeight()), p0 = ImGui::GetCursorScreenPos();
  ImGui::InvisibleButton("##sample_strip", size);
  const bool hot = ImGui::IsItemHovered(), active = ImGui::IsItemActive();
  const factor::Geo g = factor::geo_of(S);
  const double hi = kit::kTodMin.hi();
  const auto px = [&](double x) { return p0.x + static_cast<float>(x / hi) * size.x; };
  std::vector<float> x0(static_cast<size_t>(S)), x1(static_cast<size_t>(S));
  for (size_t s = 0; s < x0.size(); ++s) {
    const kit::TodSpan sp = kit::kTodMin.span(g, static_cast<int>(s), static_cast<int>(s));
    x1[s] = px(sp.b), x0[s] = std::min(px(sp.b - std::min(sp.b - sp.a, hi / kTodBars)), x1[s] - 1.f);
  }
  int near = -1; // 柱中离光标最近的行
  if (hot || active) {
    const float mx = ImGui::GetIO().MousePos.x;
    const auto dist = [&](size_t s) { return std::abs(0.5f * (x0[s] + x1[s]) - mx); };
    size_t b = 0;
    for (size_t s = 1; s < x0.size(); ++s)
      if (dist(s) < dist(b))
        b = s;
    near = static_cast<int>(b);
  }
  if (active && near >= 0)
    v.sample = near;
  const rule::Hold hc = rule::hold_on(cur, g);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  dl->AddRectFilled(p0, ImVec2(p0.x + size.x, p0.y + size.y), ImGui::GetColorU32(ImGuiCol_FrameBg));
  const ImVec4 dim = ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled);
  const ImU32 c_on = ImGui::GetColorU32(ImVec4(dim.x, dim.y, dim.z, 0.7f)), c_off = ImGui::GetColorU32(ImVec4(dim.x, dim.y, dim.z, 0.25f));
  const float y0 = p0.y + 3.f, y1 = p0.y + size.y - 3.f;
  const ImU32 c_pick = ImGui::GetColorU32(kTodBest), c_hot = ImGui::GetColorU32(kit::theme::kHi);
  for (size_t s = 0; s < x0.size(); ++s) {
    const int r = static_cast<int>(s);
    dl->AddRectFilled(ImVec2(x0[s], y0), ImVec2(x1[s], y1), r == v.sample ? c_pick : r == near ? c_hot
                                                                                 : hc.opens(r) ? c_on
                                                                                               : c_off);
  }
  if (near >= 0) // 光标: 吸附到行末
    dl->AddLine(ImVec2(x1[static_cast<size_t>(near)], p0.y), ImVec2(x1[static_cast<size_t>(near)], p0.y + size.y), c_hot, 1.5f);
  const std::vector<std::string> clk = row_clocks(ft.lv);
  if (hot && near >= 0)
    kit::tip("%s%s\n点 / 拖 = 全表在该行调仓", clk[static_cast<size_t>(near)].c_str(), hc.opens(near) ? "" : "  (当前 Hold 在该行不开仓)");
  ImGui::SameLine();
  ImGui::AlignTextToFramePadding();
  ImGui::TextColored(kTodBest, "%s", clk[static_cast<size_t>(v.sample)].c_str());
  if (!hc.opens(v.sample)) {
    ImGui::SameLine();
    ImGui::TextColored(kit::theme::kWarn, "当前 Hold 不开仓");
  }
  if (sampler.busy()) {
    size_t i = 0, n = 0;
    {
      std::lock_guard<std::mutex> lock(sampler.mutex);
      i = sampler.step_i, n = sampler.step_n;
    }
    ImGui::SameLine();
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Busy), "采样中 %zu/%zu", i, n);
  }
}

} // namespace

void sync_factors(app::FactorsService &service, const app::SampleService &sampler, FactorView &v, const TabFactorsState &ui, const FactorsUIContext &ctx) {
  const rule::Holds &hl = ctx.ft->y.holds;
  const int S = ctx.ft->seg;
  const bool busy = service.busy();
  if (!(v.scope == ctx.dir)) {
    v.scope = ctx.dir;
    v.epoch = ~0ull;
    v.defaulted = false;
    v.anchor.clear();
    v.picked.clear();
    v.hold_idx = hl.n ? hl.at(rule::kHoldT1) : 0;
    assert(v.hold_idx >= 0 && "T+1 各层皆落");
  }
  bool fresh = false;
  if (const uint64_t ep = service.epoch.load(std::memory_order_acquire); ep != v.epoch) {
    std::lock_guard<std::mutex> lock(service.mutex);
    v.epoch = ep;
    v.base = service.rows;
    v.dir = service.cur.scope.dir;
    fresh = true;
  }
  if (S <= 1 || v.sample >= S) // 换层: 回日内最优
    v.sample = -1;
  if (const uint64_t sg = sampler.gen.load(std::memory_order_acquire); fresh || v.sample != v.sampled || (v.sample >= 0 && sg != v.sample_gen)) {
    v.rows = v.base;
    v.sampled = v.sample, v.sample_gen = sg;
    if (v.sample >= 0) {
      const std::string of = app::sample_of(ctx.lv, ctx.pool, ctx.years);
      std::lock_guard<std::mutex> lock(sampler.mutex);
      const auto at = sampler.of == of ? sampler.cache.find(v.sample) : sampler.cache.end();
      for (FactorRow &r : v.rows) {
        if (!sampled(r, S))
          continue;
        const EvalStat *s = nullptr;
        if (at != sampler.cache.end())
          if (const auto it = at->second.find(app::sample_key(factor_ref(r))); it != at->second.end())
            s = it->second.get();
        overlay(r, s, v.sample);
      }
    }
  }
  v.hold_idx = std::clamp(v.hold_idx, 0, std::max(0, hl.n - 1));
  if (!v.defaulted && !busy && v.dir == ctx.dir) {
    const rule::HoldId hold = v.hold(*ctx.ft);
    const FactorRow *first = nullptr, *top = nullptr;
    for (const FactorRow &r : v.rows) {
      if (!inspectable(r))
        continue;
      first = first ? first : &r;
      if (const HS *h = hold_of(r, hold); h && h->n >= 3 && (!top || h->ric.mean > hold_of(*top, hold)->ric.mean))
        top = &r;
    }
    if (const FactorRow *p = top ? top : first; p && v.anchor.empty())
      v.anchor = p->key;
    v.defaulted = true;
  }
  if (!busy) {
    const auto gone = [&](const std::string &k) { return !v.find(k); };
    std::erase_if(v.picked, gone);
    if (!v.anchor.empty() && gone(v.anchor))
      v.anchor = v.picked.empty() ? std::string{} : v.picked.back();
  }
  if (v.anchor.empty())
    v.picked.clear();
  else if (!contains(v.picked, v.anchor))
    v.picked = {v.anchor};
  build_order(v, ui, ctx);
}

std::optional<app::SampleSpec> sample_spec(const FactorView &v, const FactorsUIContext &ctx) {
  const int S = ctx.ft->seg;
  if (v.sample < 0 || S <= 1 || !(v.dir == ctx.dir))
    return std::nullopt;
  app::SampleSpec s{.of = app::sample_of(ctx.lv, ctx.pool, ctx.years), .row = v.sample};
  const size_t n = v.base.size();
  std::vector<uint8_t> seen(n); // 文件首行 (一个文件的行连续)
  for (const Shown &x : v.order) {
    const std::string &f = v.base[static_cast<size_t>(x.idx)].file;
    size_t b = static_cast<size_t>(x.idx), e = b + 1;
    while (b > 0 && v.base[b - 1].file == f)
      --b;
    while (e < n && v.base[e].file == f)
      ++e;
    if (seen[b])
      continue;
    seen[b] = 1;
    std::vector<FactorRef> g;
    for (size_t i = b; i < e; ++i)
      if (sampled(v.base[i], S))
        g.push_back(factor_ref(v.base[i]));
    if (!g.empty())
      s.refs.push_back(std::move(g));
  }
  return s;
}

std::optional<app::FactorsSpec> render_tab_factors(app::FactorsService &service, const app::SampleService &sampler, FactorView &v, TabFactorsState &ui, int &backend,
                                                   app::PortfolioState &pui, const FactorsUIContext &ctx) {
  std::optional<app::FactorsSpec> act;
  const bool busy = service.busy(); // 有请求在跑: 它要写因子文件, 改文件 / 发新请求都让路
  const FeatureTable &ft = *ctx.ft;
  const std::vector<FactorRow> &rows = v.rows;
  const bool gpu_ok = factor::eval::gpu::available();
  if (!gpu_ok)
    backend = 0;
  else if (backend < 0)
    backend = 1; // 有 GPU 默认 GPU
  const rule::HoldId cur_hold = v.hold(ft);

  // ==========================================================================
  // 1. 作用域 + 后端 / Hold + 停止 / 重扫 + 状态 / 开清仓规则 + 采样 / 三组批量 (Run / Search / 删除); 右侧 组合两小框 (TabLines)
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
  hold_help(ft, cur_hold);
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
  const int broken = static_cast<int>(std::count_if(rows.begin(), rows.end(), [](const FactorRow &r) { return !r.error.empty(); }));
  // 批量对象 (按文件去重, 恒按表的显示序): 选中行所在文件 (两段都算) / 过了过滤的全部文件 → 可 Run (有有效权重) / 可 Search (模板解析过) 的
  std::vector<std::string> picked_files, pick_files, all_files;
  for (const std::string &k : v.picked)
    if (const FactorRow *r = v.find(k))
      picked_files.push_back(r->file);
  for (const Shown &s : v.order) { // 多权重因子可两段各一份: 按首次出现
    const std::string &f = rows[static_cast<size_t>(s.idx)].file;
    if (contains(picked_files, f) && !contains(pick_files, f))
      pick_files.push_back(f);
    if (!s.out && !contains(all_files, f))
      all_files.push_back(f);
  }
  int n_files = 0; // 全部因子数 (rows 同文件连续); all_files = 过了过滤的
  for (size_t i = 0; i < rows.size(); ++i)
    n_files += i == 0 || rows[i].file != rows[i - 1].file;
  const auto files_with = [&](const std::vector<std::string> &fs, bool (*pred)(const FactorRow &)) {
    std::vector<std::string> out;
    for (const std::string &f : fs)
      if (std::any_of(rows.begin(), rows.end(), [&](const FactorRow &r) { return r.file == f && pred(r); }))
        out.push_back(f);
    return out;
  };
  const std::vector<std::string> run_pick = files_with(pick_files, inspectable), run_all = files_with(all_files, inspectable);
  const std::vector<std::string> search_pick = files_with(pick_files, searchable), search_all = files_with(all_files, searchable);
  // Search 所搜的档 = 本层全部标签档 (标签组序; 同 Hold (?) 卡片矩阵的本层行)
  std::string holds_desc;
  for (int li = 0; li < ft.y.holds.n; ++li)
    holds_desc += (holds_desc.empty() ? "" : " ") + hold_name(ft.y.holds.k[li]);
  // 文件 → 作业表 (search = 按拖动条的力度 Search 本层全部档后 Run ⇄ 只 Run)
  const auto jobs = [&](const std::vector<std::string> &fs, bool search) {
    app::FactorsSpec s;
    for (const std::string &f : fs)
      s.jobs.push_back({.file = f, .pts = search ? ui.search_pts : 0});
    return s;
  };
  // 批量对象的说法: 一个 → 文件名, 多个 → 个数
  const auto picked_text = [](const std::vector<std::string> &fs) { return fs.size() == 1 ? fs.front() : "选中的 " + std::to_string(fs.size()) + " 个因子"; };
  const bool can_eval = !busy && ctx.axis_ready && ft.y.holds.n > 0; // 可发评估作业

  ImGui::BeginDisabled(!busy);
  if (kit::tone("停止", kit::theme::kBad, kit::btn_size()))
    service.request_cancel();
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("取消整个请求 (已写回的文件保留)");
  ImGui::SameLine();
  ImGui::BeginDisabled(busy);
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
    slot(4.5f, kit::status_color(broken ? state::TaskStatus::Kind::Warn : state::TaskStatus::Kind::Ready), std::to_string(broken) + " BROKEN");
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
  if (ft.y.holds.n > 0)
    hold_pts_line(hold_pts(cur_hold, ft.lv));
  if (ft.seg > 1) {
    ImGui::SameLine(0.f, kit::em(1.f));
    sample_bar(sampler, v, ft, cur_hold);
  }

  // ---- 三组批量, 一组一对, 都是因子级 (整个文件的全部档, 与当前 Hold 无关): <动作>选中 = 选中行所在文件 ⇄ <动作>全部 = 过了过滤的全部文件 (暗灰段不算);
  //      一对只差对象; 都按表的显示序; 六钮同宽 ----
  //   Run    读特征库 → 共享 DAG eval → Stat, 结果回写各权重文件 holds[档].stat
  //   Search 逐个搜模板的全部参数 × 本层全部标签档 (stat/Roll.hpp: 目标 = 中位窗 mono, 不看成本 / 多空, 方向随它的号;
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
      else if (pick_files.empty())
        kit::tip("先在表格里点一行 (Ctrl 多选 / Shift 片选)");
      else if (ok.empty())
        kit::tip("%s %s", picked_text(pick_files).c_str(), none);
      else
        kit::tip("%s%s%s", head, picked_text(ok).c_str(), tail);
    };
    if (btn("Run 选中", can_eval && !run_pick.empty()))
      act = jobs(run_pick, false);
    if (hovered())
      pick_tip(run_pick, "无可评权重 (BROKEN / 未搜索)", "评估 ", " (全部持有期), 结果写回文件");
    ImGui::SameLine(0.f, 2.f);
    if (btn("Run 全部", can_eval && !run_all.empty()))
      act = jobs(run_all, false);
    if (hovered())
      kit::tip("评估过了过滤的全部因子 (%d 个, 按表序; 未搜索的跳过), 结果写回文件", static_cast<int>(run_all.size()));

    ImGui::SameLine();
    ImGui::SetNextItemWidth(bw);
    ImGui::SliderInt("##search_pts", &ui.search_pts, factor::search::kInitMin, factor::search::kInitMax, "力度 %d", ImGuiSliderFlags_Logarithmic | ImGuiSliderFlags_AlwaysClamp);
    if (ImGui::IsItemHovered())
      kit::tip("Search 力度 = 每个自由参数的采样点数 (缺省 %d; 对数刻度, Ctrl+点击可键入)\n"
               "• 一个模板评 力度 × (1 + log2 参数数) 个点, 外加各档现权重; 用时大致与点数成正比\n"
               "• 同一模板力度大的点集包含力度小的; 同分留现权重, 重搜不退: 先低力度扫全表, 再对好的勾选后调高力度细搜",
               factor::search::kInit);
    ImGui::SameLine(0.f, 2.f);
    if (btn("Search 选中", can_eval && !search_pick.empty()))
      act = jobs(search_pick, true);
    if (hovered())
      pick_tip(search_pick, "BROKEN, 不能搜", "逐个搜 ", (" × 本层全部持有期 (" + holds_desc + ") 的全部参数 (力度 " + std::to_string(ui.search_pts) + "); 每个搜完立刻只 Run 它").c_str());
    ImGui::SameLine(0.f, 2.f);
    if (btn("Search 全部", can_eval && !search_all.empty()))
      act = jobs(search_all, true);
    if (hovered())
      kit::tip("逐个搜过了过滤的全部模板 (%d 个, 按表序) × 本层全部持有期 (%s, 各档同一组候选一趟评完), 力度 %d; 每个搜完立刻只 Run 它\n"
               "• 目标 = 中位 %s: 滚动窗 (评估期 / %d) %s 的中位, 不看成本; 方向随它的号 (负 = 权重前导 -)",
               static_cast<int>(search_all.size()), holds_desc.c_str(), ui.search_pts, factor::stat::kTargetName, factor::stat::kRollParts, factor::stat::kTargetName);

    ImGui::SameLine();
    if (btn("删除选中", !busy && !pick_files.empty(), true)) {
      ui.del_files = pick_files;
      ui.popup = Popup::Delete;
    }
    if (hovered()) {
      if (pick_files.empty())
        kit::tip("先在表格里点一行 (Ctrl 多选 / Shift 片选)");
      else
        kit::tip("删除 %s (连同各池权重), 弹窗确认", picked_text(pick_files).c_str());
    }
    ImGui::SameLine(0.f, 2.f);
    if (btn("删除全部", !busy && !all_files.empty(), true)) {
      ui.del_files = all_files;
      ui.popup = Popup::Delete;
    }
    if (hovered())
      kit::tip("删除过了过滤的全部因子 (%d 个; 连同各池权重), 弹窗确认", static_cast<int>(all_files.size()));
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
    if (BufGrid g; row) {
      if (const HS *h = hold_of(*row, cur_hold); h && buf_grid(*row, *h, ctx.fee, ctx.amount, g))
        best = buf_best(g);
    }
    // 点了组合条目 → 表里只选该权重 (本池本层才有) 并滚到它
    if (const int pick = alpha::gui::render_portfolio_boxes(pui, row, ctx.pool, ctx.lv, cur_hold, best.r, best.n, ctx.fee, ctx.amount); pick >= 0) {
      const portfolios::PortfolioEntry &e = pui.entries[static_cast<size_t>(pick)];
      const auto r = std::ranges::find_if(rows, [&](const FactorRow &x) { return e.pool == ctx.pool && e.lv == ctx.lv && x.file == e.file && x.expr == e.expr; });
      if (r != rows.end()) {
        v.anchor = r->key;
        v.picked = {r->key};
        ui.scroll_anchor = true;
      }
    }
  }

  ImGui::Separator();

  // ==========================================================================
  // 2. 因子编辑器 (浮动窗口; 表头行的 编辑器 开关, 关了即清空): 源串手写 → 每帧解析 (规范串 / 口径 / 是否模板) → 着色树卡片
  //    添加模式: Add 新文件 (名 / 规范串查重, 重了弹窗不加); 编辑模式 (双击行 / 右键 编辑): Save 覆盖 (弹窗确认) / 删除 (弹窗确认)
  // ==========================================================================
  // 编辑中文件的首行 (模板 / 名字 / note 文件级, 任一行都一样); 重扫完没了 (外部删了) → 自动回添加模式 (忙时 rows 可能还是旧的, 不判)
  const auto file_it = std::find_if(rows.begin(), rows.end(), [&](const FactorRow &r) { return !ui.edit_file.empty() && r.file == ui.edit_file; });
  const FactorRow *edit_row = file_it == rows.end() ? nullptr : &*file_it;
  if (!edit_row && !busy)
    ui.edit_file.clear();
  // 载入一个因子基 (edit = 进编辑模式, 否则 = 复制为新因子): 模板解析过 → 多行缩进, 否则文件原串
  const auto load = [&](const FactorRow &r, bool edit) {
    const std::string e = !r.tmpl.empty() ? expr_pretty(r.tmpl) : r.expr_raw;
    assert(e.size() < sizeof(ui.expr_buf) && "表达式源串超出编辑框容量");
    std::snprintf(ui.expr_buf, sizeof(ui.expr_buf), "%s", e.c_str());
    std::snprintf(ui.name_buf, sizeof(ui.name_buf), "%s%s", r.name_en.c_str(), edit ? "" : "_copy");
    std::snprintf(ui.name_cn_buf, sizeof(ui.name_cn_buf), "%s", r.name_cn.c_str());
    std::snprintf(ui.note_buf, sizeof(ui.note_buf), "%s", r.note.c_str());
    ui.edit_file = edit ? r.file : std::string();
    ui.sel_a = ui.sel_b = static_cast<int>(e.size());
    ui.editor_open = true;
    ui.add_msg.clear();
  };
  const auto clear_inputs = [&] {
    ui.expr_buf[0] = ui.name_buf[0] = ui.name_cn_buf[0] = ui.note_buf[0] = '\0';
    ui.sel_a = ui.sel_b = 0;
  };
  std::string err, canon;
  factor::stat::Frame frame = factor::stat::Frame::Cs;
  bool is_tmpl = false; // 有自由参数 (Add / Save 后是"未搜索", 要 Search)
  const std::string_view src(ui.expr_buf);
  const bool blank = std::all_of(src.begin(), src.end(), fx::detail::is_ws);
  if (fx::Expr e; !blank && fx::parse(src, ft.lookup(), ft.seg, e, err) && fx::tmpl_ok(e, err) && ft.check_grid(e, err) && fx::root_frame(e, ft.seg, frame, err)) {
    canon = e.canon;
    is_tmpl = e.is_template();
  }

  if (ui.editor_open) {
    const float em = ImGui::GetFontSize();
    ImGui::SetNextWindowSize(ImVec2(em * 52, em * 36), ImGuiCond_FirstUseEver);
    if (ImGui::Begin("因子编辑###factor_editor", &ui.editor_open)) {
      // 两个名字: 非空且不合法 → 红字 (InputText 会改 buf, push/pop 必须用同一个判断结果)
      const auto name_input = [](const char *id, const char *hint, char *buf, size_t size, bool (*valid)(std::string_view), float width, ImGuiInputTextFlags flags) {
        const bool red = buf[0] != '\0' && !valid(buf);
        if (red)
          ImGui::PushStyleColor(ImGuiCol_Text, kit::status_color(state::TaskStatus::Kind::Error));
        ImGui::SetNextItemWidth(width);
        ImGui::InputTextWithHint(id, hint, buf, size, flags);
        if (red)
          ImGui::PopStyleColor();
      };
      name_input("##name", "name_en (必填, 文件名)", ui.name_buf, sizeof(ui.name_buf), valid_factor_name, em * 12, ImGuiInputTextFlags_CharsNoBlank);
      if (ImGui::IsItemHovered())
        kit::tip("文件名: 仅 [A-Za-z0-9_], ≤63 字符");
      ImGui::SameLine();
      name_input("##name_cn", "name_cn (必填)", ui.name_cn_buf, sizeof(ui.name_cn_buf), valid_factor_name_cn, em * 9, ImGuiInputTextFlags_None);
      if (ImGui::IsItemHovered())
        kit::tip("中文名: 汉字 / ASCII 字母数字 / #, 1..10 字");
      ImGui::SameLine();
      ImGui::SetNextItemWidth(-FLT_MIN);
      ImGui::InputTextWithHint("##note", "note (可选: 一句话说明, 落文件 note 键)", ui.note_buf, sizeof(ui.note_buf));

      ImGui::AlignTextToFramePadding();
      ImGui::TextDisabled("表达式");
      if (ImGui::IsItemHovered())
        kit::tip("前缀函数式, 空白随意 (可换行缩进, Tab 输入缩进)\n"
                 "• 根须是归一算子: CsRank / CsNormRank / CsZ (截面) 或 TsRankRoll (时序)\n"
                 "• 特征写全名 档.层.列; 参数在序列元之后: d=30, k=0.1, h=t1, w=[1, -0.5]\n"
                 "• 参数一律写裸键 d / k / k2 / w, 全部交给 Search (例外: TS 根的 d / h / TsConst 的 k 写数字); d:名 = 同名各处同一个搜索维\n"
                 "• 同一写法出现多处须复用: $名 = 子式; … ; 根式 (先定义后引用, 名引用 ≥ 2 处; 各处的裸键各自搜, 要同值写 键:名)\n"
                 "• 算子至多 %d 个 (复用的只计一次)\n"
                 "• 改已有因子基的模板会丢掉它在各池的权重",
                 factor::kMaxOps);
      ImGui::SameLine();
      if (ImGui::Button("插入 ▾"))
        ImGui::OpenPopup("##insert");
      if (ImGui::IsItemHovered())
        kit::tip("选算子 / 特征插到光标处; 有选区时算子包住选区 (选区成为第一元)\n算子带齐元位与参数 (裸键 = 自由参数)");
      ImGui::SetNextWindowSizeConstraints(ImVec2(em * 20, 0.f), ImVec2(std::numeric_limits<float>::max(), em * 24));
      if (ImGui::BeginPopup("##insert")) {
        insert_picker(ui, ft);
        ImGui::EndPopup();
      }
      ImGui::SameLine();
      ImGui::BeginDisabled(canon.empty());
      if (ImGui::Button("整理")) {
        const std::string pretty = expr_pretty(canon);
        assert(pretty.size() < sizeof(ui.expr_buf) && "表达式源串超出编辑框容量");
        std::snprintf(ui.expr_buf, sizeof(ui.expr_buf), "%s", pretty.c_str());
        ui.sel_a = ui.sel_b = static_cast<int>(pretty.size());
      }
      ImGui::EndDisabled();
      if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
        kit::tip("按结构换行缩进 (解析通过才可用; 载入已有因子时同样排好)");
      ImGui::SameLine();
      if (ImGui::Button("新因子")) {
        clear_inputs();
        ui.edit_file.clear();
        ui.add_msg.clear();
      }
      if (ImGui::IsItemHovered())
        kit::tip("清空, 写一个新因子基 (编辑已有的: 双击表格行 / 右键)");
      if (ui.set_cursor >= 0) // 插入后回到文本框, 光标落在插入处 (expr_input_cb)
        ImGui::SetKeyboardFocusHere();
      ImGui::InputTextMultiline("##expr", ui.expr_buf, sizeof(ui.expr_buf), ImVec2(-FLT_MIN, ImGui::GetTextLineHeight() * 10),
                                ImGuiInputTextFlags_AllowTabInput | ImGuiInputTextFlags_WordWrap | ImGuiInputTextFlags_CallbackAlways, expr_input_cb, &ui);
      if (blank) {
        ImGui::TextDisabled("(空) 例: CsRank(TsMeanRoll(bar.1d.amount_day, d))");
      } else if (!err.empty()) {
        ImGui::PushTextWrapPos(0.f);
        ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "%s", err.c_str());
        ImGui::PopTextWrapPos();
      } else {
        ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Ready), "ok");
        ImGui::SameLine();
        ImGui::TextDisabled("[%s%s]", factor::stat::frame_name(frame), is_tmpl ? ", 模板" : "");
        if (ImGui::IsItemHovered())
          kit::tip("%s%s", frame == factor::stat::Frame::Cs ? "截面口径: 每期截面排序分 20 组" : "时序口径: 按自身时序分位分 20 组",
                   is_tmpl ? "\n模板含自由参数: 写入后先 Search" : "");
      }
      kit::begin_panel("##card", kit::Tone::Mid, ImVec2(0.f, -ImGui::GetFrameHeightWithSpacing()), ImGuiWindowFlags_HorizontalScrollbar);
      if (!canon.empty())
        expr_card(canon, true);
      else
        ImGui::TextDisabled("解析通过后这里显示着色树 (悬停算子 / 参数 / 编号看说明)");
      kit::end_panel();

      const std::string new_file = std::string(ui.name_buf) + ".json";
      // 查重: 同名文件 / 同模板规范串的另一文件 (编辑模式下排除自己); 冲突 → Refuse 弹窗, 返回 true
      const auto refused = [&] {
        for (const FactorRow &r : rows) {
          if (edit_row && r.file == edit_row->file)
            continue;
          if (r.file == new_file || (!r.tmpl.empty() && r.tmpl == canon)) {
            ui.popup = Popup::Refuse;
            ui.popup_msg = r.file == new_file ? "已存在同名文件 " + r.file : "与 " + r.file + " 同一模板规范串:\n" + canon;
            return true;
          }
        }
        return false;
      };
      ImGui::BeginDisabled(busy || canon.empty() || !valid_factor_name(ui.name_buf) || !valid_factor_name_cn(ui.name_cn_buf));
      if (edit_row) {
        if (kit::primary("保存", kit::btn_size()) && !refused()) {
          // 确认弹窗正文: 列出改动
          std::string &msg = ui.popup_msg;
          msg.clear();
          if (edit_row->tmpl.empty() || edit_row->tmpl != canon)
            msg += "expr: " + (!edit_row->tmpl.empty() ? edit_row->tmpl : edit_row->expr_raw) + "\n   → " + canon + "\n   (各池的权重 / stat 会被丢掉)" + "\n";
          if (edit_row->file != new_file)
            msg += "name_en: " + edit_row->name_en + " → " + ui.name_buf + "\n";
          if (edit_row->name_cn != ui.name_cn_buf)
            msg += "name_cn: " + edit_row->name_cn + " → " + ui.name_cn_buf + "\n";
          if (edit_row->note != ui.note_buf)
            msg += "note: " + edit_row->note + "\n   → " + ui.note_buf + "\n";
          if (msg.empty())
            ui.add_msg = "没有改动";
          else
            ui.popup = Popup::Save;
        }
      } else if (kit::primary("添加", kit::btn_size()) && !refused()) {
        std::string add_err;
        const std::string file = add_factor_file(ctx.dir, ft, ui.name_buf, ui.name_cn_buf, canon, ui.note_buf, add_err);
        if (file.empty()) { // 查重已过仍失败 = 目录被外部改了 (agent 加文件), 重扫即可
          ui.popup = Popup::Refuse;
          ui.popup_msg = add_err + " (目录有外部改动, 已重扫)";
        } else {
          ui.add_msg = "已加 " + file;
          clear_inputs();
        }
        act = app::FactorsSpec{};
      }
      ImGui::EndDisabled();
      if (edit_row) {
        ImGui::SameLine();
        ImGui::BeginDisabled(busy);
        if (kit::tone("删除", kit::theme::kBad, kit::btn_size())) {
          ui.del_files = {ui.edit_file};
          ui.popup = Popup::Delete;
        }
        ImGui::EndDisabled();
      }
      if (!ui.add_msg.empty()) {
        ImGui::SameLine();
        ImGui::TextDisabled("%s", ui.add_msg.c_str());
      }
    }
    ImGui::End();
  }
  if (!ui.editor_open) { // 编辑器不留内容: 关了即清空
    clear_inputs();
    ui.edit_file.clear();
    ui.add_msg.clear();
  }

  // ==========================================================================
  // 3. 表 (显示序 = v.order, sync_factors 已按上帧的排序 / 展开排好; 本帧点了排序当帧重排)
  // ==========================================================================
  const int n_weights = static_cast<int>(std::count_if(rows.begin(), rows.end(), [](const FactorRow &r) { return r.hold_src >= 0; }));
  ImGui::AlignTextToFramePadding(); // 同行有过滤的下拉 / 输入框
  ImGui::TextColored(kit::theme::kAcc, "3. 因子");
  ImGui::SameLine();
  ImGui::Text("%d 因子 / %d 权重 (%d BROKEN)", n_files, n_weights, broken);
  if (ImGui::IsItemHovered())
    kit::tip("一行一权重; 多权重因子折成一行 (= 在自身 *h 下最好的权重), ▸ 展开\n"
             "• 点行选中 → 选中批量 / Inspect 的对象; Ctrl 点 = 多选, Shift 点 = 片选\n"
             "• 双击行 = 编辑该因子基; 右键 = 编辑 / 复制为新因子 / 删除\n"
             "• 悬停名字 = 表达式卡片; 名字紫 = 在当前组合里 (父行 = 有权重在)\n"
             "• cover%% 后的 … 按钮看全部持有期; Stat 列字色 = 本页截面最差红 → 最好绿");
  ImGui::SameLine();
  if (ImGui::SmallButton(ui.editor_open ? "关编辑器" : "编辑器"))
    ui.editor_open = !ui.editor_open;
  if (ImGui::IsItemHovered())
    kit::tip("因子编辑器 (浮动窗口; 关了即清空): 写新因子基; 编辑已有的 = 双击表格行 / 右键");

  // ---- 过滤 (同一行): [字段 ▾] [≥ / ≤] [值] [+] 气泡… (点气泡 = 删; 改了当帧重排, 任务落盘) ----
  {
    FactorFilter &d = ui.filter_draft;
    bool changed = false;
    ImGui::SameLine();
    ImGui::TextDisabled("| 过滤");
    if (ImGui::IsItemHovered())
      kit::tip("全部条件都过的权重行在前, 其余暗灰排在后面 (值取当前 Hold, 无值的行不过; 两段各自按排序); 一条一个气泡, 点气泡删掉\n"
               "• 多权重因子: 过的权重和过滤掉的权重各在一段折一行, 展开只列本段的\n"
               "• Run / Search / 删除 全部 只对过了的; 选中 照选中, 不看过滤; 都按表的显示序做");
    ImGui::SameLine();
    ImGui::SetNextItemWidth(kit::em(5.0f));
    if (ImGui::BeginCombo("##filter_field", d.field.c_str())) {
      for (const FilterField &f : kFilterFields) {
        if (ImGui::Selectable(f.name, d.field == f.name))
          d.field = f.name;
        if (ImGui::IsItemHovered())
          kit::tip("%s", filter_desc(f));
      }
      ImGui::EndCombo();
    }
    ImGui::SameLine(0.f, 2.f);
    if (ImGui::Button(d.ge ? "≥##filter_op" : "≤##filter_op", ImVec2(ImGui::GetFrameHeight(), 0)))
      d.ge = !d.ge;
    ImGui::SameLine(0.f, 2.f);
    ImGui::SetNextItemWidth(kit::em(4.5f));
    ImGui::InputDouble("##filter_v", &d.v, 0.0, 0.0, "%g"); // InputScalar 不收 EnterReturnsTrue: 回车 = 本帧因回车失活
    const bool enter = ImGui::IsItemDeactivated() && (ImGui::IsKeyPressed(ImGuiKey_Enter) || ImGui::IsKeyPressed(ImGuiKey_KeypadEnter));
    ImGui::SameLine(0.f, 2.f);
    if (ImGui::Button("+##filter_add") || enter) {
      ui.filters.push_back(d);
      changed = true;
    }
    if (ImGui::IsItemHovered())
      kit::tip("加这一条 (值框里回车同)");
    ImGui::PushStyleVar(ImGuiStyleVar_FrameRounding, ImGui::GetFrameHeight() * 0.5f);
    ImGui::PushStyleColor(ImGuiCol_Button, kit::theme::fade(kit::theme::kGrab, 0.35f));
    for (size_t i = 0; i < ui.filters.size(); ++i) {
      const FactorFilter &x = ui.filters[i];
      char label[64];
      std::snprintf(label, sizeof(label), "%s %s %g  ×##chip%zu", x.field.c_str(), x.ge ? "≥" : "≤", x.v, i);
      ImGui::SameLine();
      if (ImGui::SmallButton(label)) {
        ui.filters.erase(ui.filters.begin() + static_cast<std::ptrdiff_t>(i));
        changed = true;
        break;
      }
      if (ImGui::IsItemHovered())
        kit::tip("点击删掉这一条");
    }
    ImGui::PopStyleColor();
    ImGui::PopStyleVar();
    if (!ui.filters.empty()) {
      ImGui::SameLine();
      ImGui::TextDisabled("过 %zu / %d 因子", all_files.size(), n_files);
    }
    if (changed) {
      ui.filters_dirty = true;
      build_order(v, ui, ctx);
    }
  }

  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(4.0f, 2.0f));
  if (ImGui::BeginTable("FactorTable", kColN,
                        ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_ScrollY | ImGuiTableFlags_ScrollX |
                            ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate | ImGuiTableFlags_NoSavedSettings,
                        ImVec2(0, 0))) {
    for (const ColInfo &c : kCols) // 列宽不可调, 每帧贴合内容; 默认排序 = mono 降序 (= TabFactorsState 初值)
      ImGui::TableSetupColumn(c.name, ImGuiTableColumnFlags_WidthFixed | (c.sortable ? 0 : ImGuiTableColumnFlags_NoSort) |
                                          (c.id == kColMono ? ImGuiTableColumnFlags_DefaultSort | ImGuiTableColumnFlags_PreferSortDescending : 0));
    ImGui::TableSetupScrollFreeze(0, 1);
    kit::head_row(static_cast<int>(std::size(kCols)), [](int i) {
      const ColInfo &c = kCols[i];
      return kit::Head{c.name, col_tip(c.id).c_str(), c.stat() ? group_bg(metric(c.metric).group) : 0, c.fmt != nullptr};
    });
    if (const kit::SheetSort so = kit::sheet_sort(); so != ui.sort) {
      ui.sort = so;
      build_order(v, ui, ctx);
    }
    const auto is_picked = [&](const std::string &key) { return contains(v.picked, key); };
    // 当前组合里本池本层的权重: 父行看文件, 其余看 (文件, 具体串)
    const auto in_folio = [&](const FactorRow &r, RowKind kind) {
      return std::ranges::any_of(pui.entries, [&](const portfolios::PortfolioEntry &e) {
        return e.pool == ctx.pool && e.lv == ctx.lv && e.file == r.file && (kind == RowKind::Parent || e.expr == r.expr);
      });
    };
    // Stat 列的本页截面值域: 过了过滤的行在当前 Hold 下的值 (过滤掉的 / ≠scope 的灰行不计); 数值列本帧最宽: 全部显示行 + 表头
    std::array<Spread, kColN> spread;
    std::array<float, kColN> cw{};
    for (const ColInfo &c : kCols)
      if (c.fmt)
        cw[c.id] = ImGui::CalcTextSize(c.name).x;
    for (const Shown &s : v.order) {
      const FactorRow &r = rows[static_cast<size_t>(s.idx)];
      const HS *h = hold_of(r, cur_hold);
      for (const ColInfo &c : kCols)
        if (c.fmt)
          cw[c.id] = std::max(cw[c.id], ImGui::CalcTextSize(num_text(c.id, r, h).s).x);
      if (s.out || !h || !scope_matches(r, ctx))
        continue;
      for (const ColInfo &c : kCols)
        if (c.stat() && has_value(*h, metric(c.metric)))
          spread[c.id].add(metric(c.metric).get(*h, r));
    }

    const int scroll_at = ui.scroll_anchor ? v.at(v.anchor) : -1; // 藏在折叠父行里 → 滚到父行
    ui.scroll_anchor = false;
    for (size_t oi = 0; oi < v.order.size(); ++oi) {
      const auto [idx, kind, out] = v.order[oi];
      const FactorRow &r = rows[static_cast<size_t>(idx)];
      const HS *h = hold_of(r, cur_hold);
      const bool editing = kind != RowKind::Child && ui.edit_file == r.file;
      const bool folio = in_folio(r, kind);
      const bool anchored = v.anchor == r.key;
      // 折叠的父行: 选中的权重藏在里面 → 父行也亮 (点它 = 换成选中代表权重)
      const bool lit = kind == RowKind::Parent ? contains(picked_files, r.file) : is_picked(r.key);
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(0);
      if (static_cast<int>(oi) == scroll_at)
        ImGui::SetScrollHereY(0.5f);
      ImGui::PushID(static_cast<int>(oi));
      // 整行可点 (先提交, AllowOverlap 让格内按钮盖在上面): 单击 = 只选本行 (成为锚点 → Inspect 页的对象, Hold 随之切到它搜出来的持有期),
      // 再点唯一选中的行 → 取消; Ctrl = 本行进出 (进 = 成为锚点; 出的是锚点 → 锚点退到最后选的); Shift = 锚点到本行片选, 锚点不动 (同按 Ctrl = 并进已选);
      // 双击 = 编辑该因子基 (选中留在首击的结果); 右键 = 编辑 / 复制为新因子 / 删除
      const ImVec2 cell_pos = ImGui::GetCursorPos();
      if (ImGui::Selectable("##row", lit, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap | ImGuiSelectableFlags_AllowDoubleClick)) {
        const ImGuiIO &io = ImGui::GetIO();
        if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left)) {
          load(r, true);
        } else if (const int from = io.KeyShift ? v.at(v.anchor) : -1; from >= 0) {
          if (!io.KeyCtrl)
            v.picked = {v.anchor};
          for (size_t i = std::min(static_cast<size_t>(from), oi); i <= std::max(static_cast<size_t>(from), oi); ++i)
            if (const std::string &k = rows[static_cast<size_t>(v.order[i].idx)].key; !is_picked(k))
              v.picked.push_back(k);
        } else if (io.KeyCtrl) {
          if (const auto it = std::find(v.picked.begin(), v.picked.end(), r.key); it == v.picked.end()) {
            v.picked.push_back(r.key);
            v.anchor = r.key;
          } else {
            v.picked.erase(it);
            if (anchored)
              v.anchor = v.picked.empty() ? std::string{} : v.picked.back();
          }
        } else {
          const bool only = anchored && v.picked.size() == 1;
          v.anchor = only ? std::string{} : r.key;
          v.picked = only ? std::vector<std::string>{} : std::vector<std::string>{r.key};
        }
      }
      if (ImGui::BeginPopupContextItem("##row_menu")) {
        ImGui::TextDisabled("%s", r.file.c_str());
        ImGui::Separator();
        if (ImGui::MenuItem("编辑"))
          load(r, true);
        if (ImGui::MenuItem("复制为新因子"))
          load(r, false);
        if (ImGui::MenuItem("删除", nullptr, false, !busy)) {
          ui.del_files = {r.file};
          ui.popup = Popup::Delete;
        }
        ImGui::EndPopup();
      }
      ImGui::SetCursorPos(cell_pos);
      // 整行标灰: 过滤掉的 / 统计不是当前池算的
      const bool stale = out || (r.has_stat && !scope_matches(r, ctx));
      if (stale)
        ImGui::PushStyleVar(ImGuiStyleVar_Alpha, ImGui::GetStyle().Alpha * 0.4f);
      for (int c = 0; c < kColN; ++c) {
        ImGui::TableSetColumnIndex(c);
        if (const ColInfo &ci = kCols[c]; ci.fmt) {
          std::optional<ImVec4> color;
          if (ci.stat()) {
            const Metric &m = metric(ci.metric);
            ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, group_bg(m.group));
            color = spread[c].color(m, h, r);
          }
          num_cell(num_text(ci.id, r, h), cw[c], color);
          continue;
        }
        if (c == kColNameEn && kind == RowKind::Parent) { // 展开 / 折叠箭头 (多权重文件)
          const auto it = std::find(ui.expanded.begin(), ui.expanded.end(), r.file);
          ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0.0f, 0.0f));
          if (ImGui::ArrowButton("##exp", it != ui.expanded.end() ? ImGuiDir_Down : ImGuiDir_Right)) {
            if (it != ui.expanded.end())
              ui.expanded.erase(it);
            else
              ui.expanded.push_back(r.file);
          }
          ImGui::PopStyleVar();
          ImGui::SameLine(0, 2);
        }
        if (c == kColType && kind != RowKind::Child && !r.tmpl.empty()) { // 收益口径按钮: 点 → 确认弹窗 (EndTable 后开)
          ImGui::BeginDisabled(busy);
          ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(2.0f, 0.0f));
          if (ImGui::SmallButton(factor::stat::ret_name(r.ret))) {
            ui.popup = Popup::Ret;
            ui.ret_file = r.file;
            ui.ret_from = r.ret;
          }
          ImGui::PopStyleVar();
          ImGui::EndDisabled();
          continue;
        }
        fixed_cell(static_cast<Col>(c), r, ctx, editing, folio, kind, cur_hold);
      }
      if (stale)
        ImGui::PopStyleVar();
      ImGui::PopID();
    }
    ImGui::EndTable();
  }
  ImGui::PopStyleVar();

  // ==========================================================================
  // 弹窗: 保存确认 / 删除确认 / 不能加 / 换收益口径确认. 成功 → 重扫
  // ==========================================================================
  if (ui.popup != Popup::None)
    ImGui::OpenPopup(kPopupTitles[static_cast<size_t>(ui.popup)]);
  ui.popup = Popup::None;
  // 弹窗一个: 正文 + [确认] [取消] (不能添加 = 只有 [知道了])
  const auto modal = [](Popup p, auto &&body, const char *ok, bool ok_enabled, auto &&on_ok) {
    if (!ImGui::BeginPopupModal(kPopupTitles[static_cast<size_t>(p)], nullptr, ImGuiWindowFlags_AlwaysAutoResize))
      return;
    body();
    ImGui::BeginDisabled(!ok_enabled);
    if (kit::primary(ok, kit::btn_size())) {
      on_ok();
      ImGui::CloseCurrentPopup();
    }
    ImGui::EndDisabled();
    if (p != Popup::Refuse) {
      ImGui::SameLine();
      if (ImGui::Button("取消", kit::btn_size()))
        ImGui::CloseCurrentPopup();
    }
    ImGui::EndPopup();
  };

  const factor::stat::Ret ret_to = ui.ret_from == factor::stat::Ret::Excess ? factor::stat::Ret::Abs : factor::stat::Ret::Excess;
  modal(
      Popup::Ret,
      [&] {
        ImGui::Text("%s: %s → %s ?", ui.ret_file.c_str(), factor::stat::ret_name(ui.ret_from), factor::stat::ret_name(ret_to));
        ImGui::TextDisabled("清掉各池全部权重 / 搜索结局 / 统计, 本池按%s口径重新 Search (%s) + Run", factor::stat::ret_name(ret_to),
                            ft.y.holds.n == 0 ? "本层无标签, 只换口径" : holds_desc.c_str());
      },
      "切换", !busy,
      [&] {
        set_factor_type(ctx.dir, ui.ret_file, ret_to);
        act = ft.y.holds.n == 0 || !ctx.axis_ready ? app::FactorsSpec{} : jobs({ui.ret_file}, true);
      });
  modal(
      Popup::Save,
      [&] {
        ImGui::Text("覆盖 %s:", ctx.dir.path(ui.edit_file).c_str());
        ImGui::TextUnformatted(ui.popup_msg.c_str());
      },
      "保存", true,
      [&] {
        std::string save_err;
        const std::string file = update_factor_file(ctx.dir, ft, ui.edit_file, ui.name_buf, ui.name_cn_buf, canon, ui.note_buf, save_err);
        if (file.empty()) { // 查重已过仍失败 = 目录被外部改了, 重扫即可
          ui.add_msg = "失败: " + save_err;
        } else {
          ui.add_msg = "已保存 " + file;
          ui.edit_file = file; // 改名后继续编辑新文件
        }
        act = app::FactorsSpec{};
      });
  modal(
      Popup::Delete,
      [&] {
        const std::vector<std::string> &fs = ui.del_files;
        ImGui::Text("删除 %s 下 %zu 个因子 ?", ctx.dir.dir().c_str(), fs.size());
        constexpr size_t kList = 12; // 只列前几个
        for (size_t i = 0; i < std::min(fs.size(), kList); ++i)
          ImGui::BulletText("%s", fs[i].c_str());
        if (fs.size() > kList)
          ImGui::TextDisabled("… 另 %zu 个", fs.size() - kList);
        ImGui::TextDisabled("因子基 (各池共享) 连同各池权重直接删, 不可恢复");
      },
      "删除", !busy,
      [&] {
        for (const std::string &f : ui.del_files)
          delete_factor_file(ctx.dir, f);
        ui.add_msg = "已删 " + std::to_string(ui.del_files.size()) + " 个因子";
        if (contains(ui.del_files, ui.edit_file))
          ui.edit_file.clear();
        act = app::FactorsSpec{};
      });
  modal(
      Popup::Refuse, [&] { ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "%s", ui.popup_msg.c_str()); }, "知道了", true, [] {});
  return act;
}

} // namespace alpha::gui
