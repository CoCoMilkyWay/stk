#include "gui/compute/ui/BoardView.hpp"
#include "features/Storage/FeatureLib.hpp" // lib_name
#include "gui/Tasks.hpp"                   // StatusColor
#include "misc/date.hpp"

#include "imgui.h"
#include "imgui_internal.h" // ImLerp

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace GUI::Compute {

namespace {

constexpr int kSteps = static_cast<int>(kComputeSteps);
constexpr int kWait = -1; // 段号: 开跑前的等待
constexpr const char *kStageNames[] = {"预取", "时序", "截面", "落盘"};
constexpr ComputeStage kStageKinds[] = {ComputeStage::Prefetch, ComputeStage::TS, ComputeStage::CS, ComputeStage::IO};
constexpr float kIdleBusy = 0.05f;                  // 忙碌低于它 = 基本全在干等
constexpr ImVec4 kLibColor{0.4f, 0.8f, 1.0f, 1.0f}; // 库名
constexpr ImU32 kInk = IM_COL32(20, 20, 24, 255);   // 色块上的字

float em(float n) { return ImGui::GetFontSize() * n; }

// 用时: 10s 内一位小数, 其后整秒 / 分秒 / 时分
std::string dur(double s) {
  char b[32];
  const int n = static_cast<int>(s);
  if (s < 10.0)
    std::snprintf(b, sizeof(b), "%.1fs", s);
  else if (s < 60.0)
    std::snprintf(b, sizeof(b), "%ds", n);
  else if (s < 3600.0)
    std::snprintf(b, sizeof(b), "%dm%02ds", n / 60, n % 60);
  else
    std::snprintf(b, sizeof(b), "%dh%02dm", n / 3600, n % 3600 / 60);
  return b;
}

// 量级: 950 / 1.23k / 45.6M / 7.89G
std::string si(double v) {
  const char *u = "";
  for (const char *s : {"k", "M", "G", "T"})
    if (v >= 1000.0) {
      v /= 1000.0;
      u = s;
    }
  char b[32];
  std::snprintf(b, sizeof(b), "%.3g%s", v, u);
  return b;
}

// 段 g 的工作量写法: 预取 / 落盘 = 字节, 时序 = 源条数 (unit), 截面 = 拍格
std::string amount(size_t g, double v, const char *unit) {
  const ComputeStage k = kStageKinds[g];
  return si(v) + (k == ComputeStage::Prefetch || k == ComputeStage::IO ? "B" : k == ComputeStage::TS ? std::string(" ") + unit
                                                                                                     : " 格");
}

// 段色: 一步一色 (黄金角取色相), 等待灰
ImVec4 step_rgb(int s) {
  if (s == kWait)
    return {0.50f, 0.52f, 0.58f, 1.0f};
  float r, g, b;
  ImGui::ColorConvertHSVtoRGB(std::fmod(0.55f + 0.61803398875f * static_cast<float>(s), 1.0f), 0.50f, 0.92f, r, g, b);
  return {r, g, b, 1.0f};
}
ImU32 step_col(int s, float alpha) {
  ImVec4 c = step_rgb(s);
  c.w = alpha;
  return ImGui::GetColorU32(c);
}

// 忙碌占比 → 色: 闲 青 → 半 琥珀 → 满 红
ImVec4 busy_rgb(float t) {
  t = std::clamp(t, 0.0f, 1.0f);
  constexpr ImVec4 lo{0.30f, 0.72f, 0.88f, 1.0f}, mid{1.0f, 0.72f, 0.25f, 1.0f}, hi{1.0f, 0.32f, 0.28f, 1.0f};
  return t < 0.5f ? ImLerp(lo, mid, t * 2.0f) : ImLerp(mid, hi, t * 2.0f - 1.0f);
}
constexpr ImVec4 kDoneRgb{0.25f, 0.86f, 0.38f, 1.0f};

const char *seg_name(int s, bool boot) { return s == kWait ? (boot ? "启动前置" : "重启重载") : kComputeStepDefs[s].name; }
const char *seg_desc(int s, bool boot) {
  if (s != kWait)
    return kComputeStepDefs[s].desc;
  return boot ? "进程启动 → 本轮开跑: 资产 / 扫描 / 同步 / 编码等前置 + 库表规划 (自动续算等它们齐了才起)"
              : "上一轮收尾 → 本轮开跑: 进程内重启 + 各页按新库重载 + 库表重扫";
}

void wrapped_tip(const char *head, ImVec4 head_col, const std::string &line, const char *desc) {
  ImGui::BeginTooltip();
  ImGui::PushTextWrapPos(em(32));
  ImGui::TextColored(head_col, "%s", head);
  ImGui::SameLine();
  ImGui::TextUnformatted(line.c_str());
  ImGui::TextDisabled("%s", desc);
  ImGui::PopTextWrapPos();
  ImGui::EndTooltip();
}

// ---------------------------------------------------------------- 用时分布条 ----

struct Seg {
  int step;   // kWait / ComputeStep
  float secs; // 用时 (秒)
  bool live;  // 进行中
};

// 段宽 = 用时 / scale (scale ≤ 0 = 段和); 放得下写 "名 用时", 再不下只写名; 进行中描白框; 悬停段 → 浮窗
void seg_bar(const char *id, std::span<const Seg> segs, double scale, ImVec2 size, bool boot) {
  double sum = 0.0;
  for (const Seg &s : segs)
    sum += s.secs;
  if (scale <= 0.0)
    scale = sum;
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::InvisibleButton(id, size);
  const bool hovered = ImGui::IsItemHovered();
  const float mx = ImGui::GetIO().MousePos.x;
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const float y0 = p0.y, y1 = p0.y + size.y, th = ImGui::GetTextLineHeight();
  dl->AddRectFilled(p0, ImVec2(p0.x + size.x, y1), ImGui::GetColorU32(ImGuiCol_FrameBg), 2.0f);
  int hot = -1;
  float x = p0.x;
  for (size_t i = 0; i < segs.size(); ++i) {
    const Seg &s = segs[i];
    const float w = scale > 0.0 ? static_cast<float>(s.secs / scale) * size.x : 0.0f;
    const float x1 = std::min(p0.x + size.x, x + std::max(w, s.secs > 0.0f ? 1.0f : 0.0f));
    dl->AddRectFilled(ImVec2(x, y0), ImVec2(x1, y1), step_col(s.step, s.live ? 1.0f : 0.82f));
    if (s.live)
      dl->AddRect(ImVec2(x, y0), ImVec2(x1, y1), IM_COL32(255, 255, 255, 230), 0.0f, 0, 1.5f);
    const std::string full = std::string(seg_name(s.step, boot)) + " " + dur(s.secs);
    const char *text = ImGui::CalcTextSize(full.c_str()).x + 6.0f <= x1 - x             ? full.c_str()
                       : ImGui::CalcTextSize(seg_name(s.step, boot)).x + 6.0f <= x1 - x ? seg_name(s.step, boot)
                                                                                        : nullptr;
    if (text && size.y >= th)
      dl->AddText(ImVec2(x + 3.0f, y0 + 0.5f * (size.y - th)), kInk, text);
    if (hovered && mx >= x && mx < x1)
      hot = static_cast<int>(i);
    if (i + 1 < segs.size())
      dl->AddLine(ImVec2(x1, y0), ImVec2(x1, y1), ImGui::GetColorU32(ImGuiCol_WindowBg), 1.0f);
    x = x1;
  }
  if (hot >= 0) {
    const Seg &s = segs[static_cast<size_t>(hot)];
    char line[64];
    std::snprintf(line, sizeof(line), "%s%s · %.0f%%", dur(s.secs).c_str(), s.live ? " (进行中)" : "", sum > 0.0 ? 100.0 * s.secs / sum : 0.0);
    wrapped_tip(seg_name(s.step, boot), step_rgb(s.step), line, seg_desc(s.step, boot));
  }
}

std::vector<Seg> live_segs(const ComputeBoard &b) {
  std::vector<Seg> v;
  const int cur = b.step();
  if (cur == ComputeBoard::kNone)
    return v;
  v.push_back({kWait, b.wait(), false});
  for (int s = 0; s < kSteps; ++s)
    if (s == cur)
      v.push_back({s, b.running(), true});
    else if (b.secs(static_cast<size_t>(s)) >= 0.0f)
      v.push_back({s, b.secs(static_cast<size_t>(s)), false});
  return v;
}

std::vector<Seg> round_segs(const ComputeRound &r) {
  std::vector<Seg> v{{kWait, r.wait, false}};
  for (int s = 0; s < kSteps; ++s)
    if (r.secs[static_cast<size_t>(s)] >= 0.0f)
      v.push_back({s, r.secs[static_cast<size_t>(s)], false});
  return v;
}

// 图例 (兼作步骤清单, 与用时分布条逐段对应): 等待 + 各步, 色块 + 名 + 用时; 当前步亮色计时, 走过而没走的步 "—", 未到的步只写名 (灰); 超宽折行
void step_chips(const ComputeBoard &b, float width) {
  const int cur = b.step();
  if (cur == ComputeBoard::kNone)
    return;
  const float x_end = ImGui::GetCursorScreenPos().x + width, sq = ImGui::GetTextLineHeight() * 0.7f, gap = em(0.9f);
  const ImGuiStyle &st = ImGui::GetStyle();
  for (int s = kWait; s < kSteps; ++s) {
    const bool now = s == cur, passed = s == kWait || cur == ComputeBoard::kClosed || s < cur;
    const float t = s == kWait ? b.wait() : now ? b.running()
                                                : b.secs(static_cast<size_t>(s));
    const char *name = seg_name(s, b.boot());
    const std::string text = std::string(name) + (t >= 0.0f ? " " + dur(t) : passed ? " —"
                                                                                    : "");
    const float w = sq + st.ItemInnerSpacing.x + ImGui::CalcTextSize(text.c_str()).x;
    if (s > kWait && ImGui::GetItemRectMax().x + gap + w <= x_end)
      ImGui::SameLine(0.0f, gap);
    ImGui::BeginGroup();
    const ImVec2 p = ImGui::GetCursorScreenPos();
    const float y = p.y + 0.5f * (ImGui::GetTextLineHeight() - sq);
    ImGui::GetWindowDrawList()->AddRectFilled(ImVec2(p.x, y), ImVec2(p.x + sq, y + sq), step_col(s, t >= 0.0f ? 1.0f : 0.25f), 2.0f);
    ImGui::Dummy(ImVec2(sq, ImGui::GetTextLineHeight()));
    ImGui::SameLine(0.0f, st.ItemInnerSpacing.x);
    if (now)
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Busy), "%s", text.c_str());
    else if (t >= 0.0f)
      ImGui::TextUnformatted(text.c_str());
    else
      ImGui::TextDisabled("%s", text.c_str());
    ImGui::EndGroup();
    if (ImGui::IsItemHovered())
      wrapped_tip(name, step_rgb(s), now ? dur(t) + " (进行中)" : t >= 0.0f ? dur(t)
                                                              : passed      ? "本轮不走"
                                                                            : "未到",
                  seg_desc(s, b.boot()));
  }
}

// ---------------------------------------------------------------- 四段核表 ----

// 一段各核: 一核一格自底向上填忙碌占比; 已完成 = 淡绿满格, 基本全在干等 = 底线绿; 悬停一核 → 浮窗
void core_cells(size_t g, const PipeView::Stage *st, int threads, const PipeView *v) {
  const float h = ImGui::GetTextLineHeight(), w = std::max(4.0f, std::floor(h * 0.42f)), gap = 2.0f;
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::InvisibleButton("##cores", ImVec2(std::max(1.0f, static_cast<float>(threads) * (w + gap) - gap), h));
  const bool hovered = ImGui::IsItemHovered();
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const ImU32 bg = ImGui::GetColorU32(ImGuiCol_FrameBg);
  for (int i = 0; i < threads; ++i) {
    const float x = p0.x + static_cast<float>(i) * (w + gap);
    dl->AddRectFilled(ImVec2(x, p0.y), ImVec2(x + w, p0.y + h), bg, 1.0f);
    if (!st)
      continue;
    const PipeView::Core &c = st->cores[static_cast<size_t>(i)];
    if (c.done)
      dl->AddRectFilled(ImVec2(x, p0.y), ImVec2(x + w, p0.y + h), ImGui::GetColorU32(ImVec4(kDoneRgb.x, kDoneRgb.y, kDoneRgb.z, 0.35f)), 1.0f);
    else if (c.busy < kIdleBusy)
      dl->AddRectFilled(ImVec2(x, p0.y + h - 2.0f), ImVec2(x + w, p0.y + h), ImGui::GetColorU32(kDoneRgb));
    else
      dl->AddRectFilled(ImVec2(x, p0.y + h * (1.0f - c.busy)), ImVec2(x + w, p0.y + h), ImGui::GetColorU32(busy_rgb(c.busy)), 1.0f);
  }
  if (!hovered || !st)
    return;
  const int i = static_cast<int>((ImGui::GetIO().MousePos.x - p0.x) / (w + gap));
  if (i < 0 || i >= threads)
    return;
  const PipeView::Core &c = st->cores[static_cast<size_t>(i)];
  ImGui::BeginTooltip();
  ImGui::Text("%s #%d", kStageNames[g], i);
  ImGui::SameLine();
  if (c.done)
    ImGui::TextColored(kDoneRgb, "已完成");
  else
    ImGui::TextColored(busy_rgb(c.busy), "忙 %.0f%%", c.busy * 100.0f);
  ImGui::TextDisabled("速率 %s/s · 累计 %s", amount(g, c.rate, v->unit).c_str(), amount(g, static_cast<double>(c.work), v->unit).c_str());
  if (kStageKinds[g] == ComputeStage::TS)
    ImGui::TextDisabled("前沿 %zu / %zu 日", c.frontier, v->total);
  ImGui::EndTooltip();
}

void stage_table(const std::optional<PipeView> &v, const StageLayout &layout) {
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_RowBg | ImGuiTableFlags_BordersInnerV | ImGuiTableFlags_NoSavedSettings;
  if (!ImGui::BeginTable("##stages", 8, kFlags))
    return;
  for (const char *c : {"段", "各核忙碌", "忙 均 / 峰", "进度 (日)", "已到", "速率", "累计", ""})
    ImGui::TableSetupColumn(c);
  ImGui::TableHeadersRow();
  for (size_t g = 0; g < std::size(kStageKinds); ++g) {
    const StageLayout::Stage ls = layout.stage(kStageKinds[g]);
    const PipeView::Stage *st = v ? &v->stages[g] : nullptr;
    const bool all_done = st && std::ranges::all_of(st->cores, [](const PipeView::Core &c) { return c.done; });
    const bool busiest = v && v->busiest == static_cast<int>(g);
    ImGui::PushID(static_cast<int>(g));
    ImGui::TableNextRow();
    // 段 ×线程
    ImGui::TableNextColumn();
    if (busiest)
      ImGui::TextColored(busy_rgb(st->mean), "%s ×%d", kStageNames[g], ls.threads);
    else
      ImGui::Text("%s ×%d", kStageNames[g], ls.threads);
    if (ImGui::IsItemHovered())
      wrapped_tip(ls.name, kLibColor, "物理核 " + StageLayout::core_text(ls) + (busiest ? " · 最忙段 (瓶颈)" : ""), ls.desc);
    // 各核
    ImGui::TableNextColumn();
    core_cells(g, st, st ? static_cast<int>(st->cores.size()) : ls.threads, v ? &*v : nullptr);
    if (!st) {
      for (int c = 0; c < 6; ++c) {
        ImGui::TableNextColumn();
        ImGui::TextDisabled("-");
      }
      ImGui::PopID();
      continue;
    }
    // 忙
    ImGui::TableNextColumn();
    if (all_done)
      ImGui::TextColored(kDoneRgb, "完成");
    else if (st->cores.size() == 1)
      ImGui::TextColored(busy_rgb(st->mean), "%.0f%%", st->mean * 100.0f);
    else
      ImGui::TextColored(busy_rgb(st->mean), "%.0f%% / %.0f%%", st->mean * 100.0f, st->peak * 100.0f);
    // 进度
    ImGui::TableNextColumn();
    if (kStageKinds[g] == ComputeStage::TS) {
      ImGui::Text("%zu..%zu / %zu", st->days, v->lead, v->total);
      if (ImGui::IsItemHovered())
        ImGui::SetTooltip("时序前沿 最慢核..领跑核 / 日期轴: 差距拉开 = 某核落后 (领跑核在日环边领养它的资产)");
    } else
      ImGui::Text("%zu / %zu", st->days, v->total);
    // 已到
    ImGui::TableNextColumn();
    st->date ? ImGui::TextUnformatted(misc::dash(st->date).c_str()) : ImGui::TextDisabled("-");
    // 速率 / 累计
    ImGui::TableNextColumn();
    ImGui::TextUnformatted((amount(g, st->rate, v->unit) + "/s").c_str());
    ImGui::TableNextColumn();
    ImGui::TextDisabled("%s", amount(g, static_cast<double>(st->work), v->unit).c_str());
    // 环
    ImGui::TableNextColumn();
    if (kStageKinds[g] == ComputeStage::TS) {
      ImGui::TextDisabled("环 %zu / %zu", v->ring_used, v->ring_slots);
      if (ImGui::IsItemHovered())
        ImGui::SetTooltip("在用 = 领跑时序前沿 − 落盘前沿; 环深 = 启动时按内存预算一次定死 (满了时序就在日环边等)");
    }
    ImGui::PopID();
  }
  ImGui::EndTable();
}

// 一对 "名 值" (名灰), 后接间隔
void kv(const char *k, const std::string &v, const ImVec4 *col = nullptr) {
  ImGui::TextDisabled("%s", k);
  ImGui::SameLine(0.0f, em(0.3f));
  col ? ImGui::TextColored(*col, "%s", v.c_str()) : ImGui::TextUnformatted(v.c_str());
  ImGui::SameLine(0.0f, em(1.2f));
}

// 进度条 overlay: 计算步 = 落盘日; 其余 = 当前步 + 用时
std::string overlay(const ComputeService &service) {
  const ComputeBoard &b = service.round();
  const size_t done = service.done.load(std::memory_order_relaxed), total = service.total.load(std::memory_order_relaxed);
  const int s = b.step();
  char o[96];
  if (s == static_cast<int>(ComputeStep::Run) && total > 0)
    std::snprintf(o, sizeof(o), "落盘 %zu / %zu 日  %zu%%", done, total, 100 * done / total);
  else if (s >= 0 && s < ComputeBoard::kClosed)
    std::snprintf(o, sizeof(o), "%s… %s", kComputeStepDefs[s].name, dur(b.running()).c_str());
  else
    std::snprintf(o, sizeof(o), "开跑中…");
  return o;
}

void cancel_button(ComputeService &service) {
  const bool cancelling = service.cancelling();
  ImGui::BeginDisabled(cancelling || !service.busy());
  if (ImGui::Button(cancelling ? "Cancelling..." : "Cancel"))
    service.RequestCancel();
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    ImGui::SetTooltip("%s", cancelling ? "在日边界停下" : "在日边界停下; 已落盘日保留, 之后可续算");
}

float progress_frac(const ComputeService &service) {
  const size_t done = service.done.load(std::memory_order_relaxed), total = service.total.load(std::memory_order_relaxed);
  return total > 0 ? static_cast<float>(done) / static_cast<float>(total) : 0.0f;
}

} // namespace

void RenderComputeLive(ComputeService &service, const ComputeState &state, const StageLayout &layout) {
  const ComputeBoard &b = service.round();
  const std::vector<ComputeRound> rounds = compute_rounds();
  const std::optional<PipeView> v = b.pipe();
  const float W = em(54);
  ImGui::Dummy(ImVec2(W, 0.0f));

  // ---- 标题: 库 · 模式 · 日期段 | 自动续算第几轮 ----
  const ComputeConfig &cfg = state.config;
  ImGui::TextColored(kLibColor, "%s", lib_name(cfg.lib).c_str());
  ImGui::SameLine();
  const size_t days = b.days();
  if (cfg.resume && days > 0 && days <= cfg.dates.size()) {
    const misc::Ymd d0 = cfg.dates[cfg.dates.size() - days];
    ImGui::Text("续算 · %s%s%s · %zu 新日 + 尾窗 %zu", misc::dash(d0).c_str(), days > 1 ? " ~ " : "", days > 1 ? misc::dash(cfg.dates.back()).c_str() : "", days,
                b.tail());
  } else
    ImGui::Text("%s · %s ~ %s · %zu 日", cfg.resume ? "续算" : "全量", misc::dash(cfg.dates.front()).c_str(), misc::dash(cfg.dates.back()).c_str(), cfg.dates.size());
  if (state.auto_append) {
    char t[48];
    std::snprintf(t, sizeof(t), "自动续算 · 第 %zu 轮", rounds.size() + (b.step() == ComputeBoard::kClosed ? 0 : 1)); // 收尾即已进轮次表
    const float right = ImGui::GetCursorStartPos().x + W - ImGui::CalcTextSize(t).x;                                  // 贴右 (窗口内坐标)
    ImGui::SameLine(std::max(right, ImGui::GetItemRectMax().x - ImGui::GetWindowPos().x + em(1.0f)));
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Busy), "%s", t);
    if (ImGui::IsItemHovered())
      ImGui::SetTooltip("按规划序 (上游先) 依次续算可续的库, 一轮收尾即进程内重启再找下一个; 已收尾的各轮见下表");
  }

  // ---- 用时分布条 + 步骤图例 ----
  ImGui::Spacing();
  const std::vector<Seg> segs = live_segs(b);
  seg_bar("##live_bar", segs, 0.0, ImVec2(W, ImGui::GetFrameHeight() * 1.25f), b.boot());
  step_chips(b, W);

  // ---- 落盘进度 + Cancel ----
  ImGui::Spacing();
  ImGui::Separator();
  ImGui::Spacing();
  const float cancel_w = ImGui::CalcTextSize("Cancelling...").x + 2.0f * ImGui::GetStyle().FramePadding.x;
  ImGui::ProgressBar(progress_frac(service), ImVec2(W - cancel_w - ImGui::GetStyle().ItemSpacing.x, 0.0f), overlay(service).c_str());
  ImGui::SameLine();
  cancel_button(service);

  // ---- 计算步实况: 用时 · 每日 · ETA · 速率 · 接回 · 最忙段 ----
  if (v) {
    const PipeView::Stage &ts = v->stages[static_cast<size_t>(ComputeStage::TS)];
    kv("计算", dur(v->elapsed));
    kv("均", v->day_avg > 0.0 ? dur(v->day_avg) + "/日" : "-");
    kv("ETA", v->eta > 0.0 ? dur(v->eta) : "-");
    kv("Σ时序", si(ts.rate) + " " + v->unit + "/s");
    kv("接回", b.init() >= 0.0f ? dur(b.init()) : "…");
    if (ImGui::IsItemHovered())
      ImGui::SetTooltip("最慢时序核的核构造 + 续算点接回 (计算步内, 与预取重叠)");
    if (v->busiest >= 0) {
      const ImVec4 c = busy_rgb(v->stages[static_cast<size_t>(v->busiest)].mean);
      kv("最忙", std::string(kStageNames[v->busiest]) + " " + std::to_string(static_cast<int>(v->stages[static_cast<size_t>(v->busiest)].mean * 100.0f)) + "%", &c);
      if (ImGui::IsItemHovered())
        ImGui::SetTooltip("段均忙碌最高的段 ≈ 流水线瓶颈 (~100%% = 力竭, 上游随之变闲); 给它加核 (Stages 栏 PF / CS / IO)");
    }
    ImGui::NewLine();
  } else
    ImGui::TextDisabled("计算步未起: 四段核表按核布局预排, 起跑后实况每 100ms 一采");
  stage_table(v, layout);

  // ---- 本会话已收尾的各轮 ----
  if (!rounds.empty()) {
    ImGui::Spacing();
    ImGui::Separator();
    ImGui::TextDisabled("本会话已收尾 %zu 轮", rounds.size());
    RenderComputeRounds(rounds);
  }
}

void RenderComputeRounds(const std::vector<ComputeRound> &rounds) {
  double scale = 0.0;
  for (const ComputeRound &r : rounds)
    scale = std::max(scale, static_cast<double>(r.wait + r.total()));
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_RowBg | ImGuiTableFlags_BordersInnerV | ImGuiTableFlags_NoSavedSettings;
  if (!ImGui::BeginTable("##rounds", 8, kFlags))
    return;
  for (const char *c : {"#", "库", "模式", "日", "结果", "等待", "用时", "用时分布 (等待 + 各步, 各行同一时间尺度)"})
    ImGui::TableSetupColumn(c);
  ImGui::TableHeadersRow();
  for (size_t i = 0; i < rounds.size(); ++i) {
    const ComputeRound &r = rounds[i];
    ImGui::PushID(static_cast<int>(i));
    ImGui::TableNextRow();
    ImGui::TableNextColumn();
    ImGui::TextDisabled("%zu", i + 1);
    ImGui::TableNextColumn();
    constexpr size_t kLibChars = 30; // 子池库名很长: 中段省略, 悬停看全名
    const std::string shown = r.lib.size() <= kLibChars ? r.lib : r.lib.substr(0, kLibChars / 2 - 1) + "…" + r.lib.substr(r.lib.size() - kLibChars / 2);
    ImGui::TextColored(kLibColor, "%s", shown.c_str());
    if (shown.size() != r.lib.size() && ImGui::IsItemHovered())
      ImGui::SetTooltip("%s", r.lib.c_str());
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(r.resume ? "续算" : "全量");
    ImGui::TableNextColumn();
    r.resume ? ImGui::Text("%zu + 尾窗 %zu", r.days, r.tail) : ImGui::Text("%zu", r.days);
    ImGui::TableNextColumn();
    if (r.completed)
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Ready), "完成");
    else
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Muted), "取消");
    ImGui::TableNextColumn();
    ImGui::TextDisabled("%s", dur(r.wait).c_str());
    if (ImGui::IsItemHovered())
      ImGui::SetTooltip("%s", seg_desc(kWait, r.boot));
    ImGui::TableNextColumn();
    ImGui::Text("%s", dur(r.total()).c_str());
    if (ImGui::IsItemHovered())
      ImGui::SetTooltip("各步之和 (不含等待); 接回 %s 在计算步内", r.init >= 0.0f ? dur(r.init).c_str() : "-");
    ImGui::TableNextColumn();
    const std::vector<Seg> segs = round_segs(r);
    seg_bar("##round_bar", segs, scale, ImVec2(em(26), ImGui::GetTextLineHeight()), r.boot);
    ImGui::PopID();
  }
  ImGui::EndTable();
}

void RenderComputeLine(ComputeService &service, const ComputeState &state) {
  const std::string o = lib_name(state.config.lib) + "  " + overlay(service);
  ImGui::ProgressBar(progress_frac(service), ImVec2(em(30), 0.0f), o.c_str());
  ImGui::SameLine();
  cancel_button(service);
}

} // namespace GUI::Compute
