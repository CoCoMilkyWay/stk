#include "gui/task_live/ui/TabBoard.hpp"

#include "factor/Expr.hpp"                    // negated
#include "features/Storage/FeatureLevels.hpp" // level_closed
#include "features/TimeIndex.hpp"
#include "fundamental/AssetAxis.hpp"
#include "gui/util/Chart.hpp"
#include "gui/util/Tip.hpp"
#include "shared/SharedData.hpp"

#include "imgui.h"
#include "imgui_internal.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <set>
#include <span>
#include <unordered_map>
#include <vector>

namespace GUI::Live {

namespace {

using live::strf;

const ImVec4 kGreen = kDn, kRed = kUp, kHot = kStratCol, kAcc = kHead;
inline ImVec4 side_col(int s) { return s > 0 ? kRed : kGreen; } // 买红卖绿
inline ImVec4 grey() { return ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled); }

constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_RowBg | ImGuiTableFlags_BordersInnerV |
                                   ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_NoHostExtendX;
constexpr size_t kOrderLines = 2; // 下单组的状态行: 最近几单

std::string slip_txt(const std::optional<double> &v) { return v ? strf("%.1fp", *v) : "-"; }
std::optional<ImVec4> slip_col(const std::optional<double> &v) {
  if (!v)
    return std::nullopt;
  return *v < kSlipOk ? kGreen : *v < kSlipHi ? kHot
                                              : kRed;
}

std::string wan_pnl(double v) { return wan(v, true); }
std::string size_txt(double n) { return strf("%.0fW", n / 1e4); } // 下单额 (整万)

void text_col(const ImVec4 &c, const std::string &s) { ImGui::TextColored(c, "%s", s.c_str()); }
// 数字格右对齐 (可几段异色连写), 不出省略号; 列宽按文字本身量, 取整到上一像素 (表把列宽截成整像素, 不取整则最宽的格差零点几像素)
// 返回是否悬停在其中一段上
using Seg = std::pair<ImVec4, std::string>;
bool right_segs(std::span<const Seg> segs) {
  float w = 0;
  for (const Seg &s : segs)
    w += ImGui::CalcTextSize(s.second.c_str()).x;
  ImGuiWindow *win = ImGui::GetCurrentWindow();
  const float x0 = win->DC.CursorPos.x, max0 = win->DC.CursorMaxPos.x;
  ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.0f, ImGui::GetContentRegionAvail().x - w));
  bool hov = false;
  for (size_t i = 0; i < segs.size(); ++i) {
    if (i)
      ImGui::SameLine(0, 0);
    ImGui::TextColored(segs[i].first, "%s", segs[i].second.c_str());
    hov |= ImGui::IsItemHovered();
  }
  win->DC.CursorMaxPos.x = std::max(max0, x0 + std::ceil(w));
  return hov;
}
void right(const ImVec4 &c, const std::string &s) { right_segs(std::array{Seg{c, s}}); }
void right(const std::string &s) { right(ImGui::GetStyleColorVec4(ImGuiCol_Text), s); }
void text_opt(const std::optional<double> &v, const char *fmt) {
  if (v)
    right(strf(fmt, *v));
}
void pnl_opt(const std::optional<double> &v, const std::string &s) {
  if (v)
    right(tint(*v, 0), s);
}
void masked() { ImGui::TextDisabled("%s", kMask); } // 隐私下遮住的格: 不出悬停提示
void masked_num() { right(grey(), kMask); }
std::string sec_txt(const live::Sec &s, bool priv) { return priv ? kMask : s.code + " " + s.name; }
// 快照里的一只 (券商名) 换本地简称
std::string sec_txt(const LiveHub &hub, const live::Sec &s) { return hub.priv() ? kMask : s.code + " " + hub.name_of(s.code, s.name); }

// 仓位轻重的字色: 占比相对截面最重的一只, 越轻越灰淡
ImVec4 weight_col(const std::optional<double> &w, double top) {
  const float f = w && top > 0 ? static_cast<float>(std::clamp(*w / top, 0.0, 1.0)) : 0.f;
  ImVec4 lo = grey();
  lo.w *= 0.6f;
  return ImLerp(lo, ImGui::GetStyleColorVec4(ImGuiCol_Text), f);
}

// 占总市值的比例条; 悬停看金额与占比
void bar(const std::optional<double> &v, double mv, const ImVec4 &col) {
  if (!v || mv <= 0)
    return;
  const float f = static_cast<float>(std::clamp(*v / mv, 0.0, 1.0));
  ImGui::PushStyleColor(ImGuiCol_PlotHistogram, col);
  ImGui::ProgressBar(f, ImVec2(ImGui::GetFontSize() * 2.5f, ImGui::GetTextLineHeight()), "");
  ImGui::PopStyleColor();
  if (ImGui::IsItemHovered())
    tip("%s · %.0f%%", wan(*v).c_str(), f * 100);
}

// 一单的步骤条: 已过绿 / 当前橙 / 失败红 / 未到灰
void order_line(const OrderJob &j, const std::vector<std::string> &steps, bool priv) {
  ImGui::Text("%s", live::fmt_sec(j.sec).c_str());
  ImGui::SameLine();
  text_col(side_col(j.o.side), strf("%s%s", live::side_name(j.o.side), j.label.c_str()));
  ImGui::SameLine();
  ImGui::Text("%s %s ·", sec_txt(j.o, priv).c_str(), j.live.c_str());
  for (size_t i = 0; i < steps.size(); ++i) {
    const ImVec4 c = i < j.at || j.st == JobSt::Ok ? kGreen : i > j.at         ? grey()
                                                          : j.st == JobSt::Err ? kRed
                                                                               : kHot;
    ImGui::SameLine();
    text_col(c, steps[i] + (i + 1 < steps.size() ? " ›" : " ·"));
  }
  ImGui::SameLine();
  text_col(j.st == JobSt::Ok ? kGreen : j.st == JobSt::Err ? kRed
                                                           : kHot,
           strf("%s %s", job_name(j.st), j.msg.c_str()));
}

// 一路此刻在哪: 各段「名 已用时」外 › 内, 末附最近发给客户端的命令
std::string where(const live::trace::Spot &s) {
  const auto now = std::chrono::steady_clock::now();
  std::string out;
  for (const live::trace::Spot::Seg &g : s.segs)
    out += strf("%s%s %.1fs", out.empty() ? "" : " › ", g.name.c_str(), std::chrono::duration<double>(now - g.t0).count());
  return s.cmd.empty() ? out : out + " · " + s.cmd;
}

// 刷新进度两行: 快照读于几时 · 行情时刻 · 接入的客户端; 次行 = 时有时无的: 接入断、在做的各路 (刷新 = 段栈; 事务 = 「名.步」+ 段栈)、
// 上轮刷新失败, 都没有即「空闲」
void progress(LiveHub &hub) {
  const live::Refresh &g = hub.refresh();
  const auto &snap = hub.snapshot();
  ImGui::Text("%s · 读于 %s · 行情 %s · %s", hub.client().name, live::fmt_sec(snap ? snap->at : -1).c_str(),
              live::fmt_sec(hub.in().px.sec).c_str(), g.who.empty() ? "未接入" : g.who.c_str());
  bool any = false;
  const auto sep = [&] {
    if (any)
      ImGui::SameLine();
    any = true;
  };
  if (!g.down.empty()) {
    sep();
    text_col(kRed, "✗ 接入: " + g.down);
  }
  if (!g.at.segs.empty()) {
    sep();
    text_col(kHot, where(g.at) + "…");
  }
  if (const auto &t = hub.task(); t && t->st == JobSt::Run) {
    sep();
    const live::trace::Spot &a = hub.task_at();
    text_col(kHot, t->name + (t->step.empty() ? "" : "." + t->step) + (a.segs.empty() ? "" : " : " + where(a)) + "…");
    if (!t->live.empty() && ImGui::IsItemHovered())
      tip("%s", t->live.c_str());
  }
  if (!g.err.empty()) {
    sep();
    text_col(kRed, "✗ 上轮刷新失败");
    if (ImGui::IsItemHovered())
      tip("%s", g.err.c_str());
  }
  if (!any)
    ImGui::TextDisabled("空闲");
}

// 一样拉取 (两样同形, 口径见 PullSpec): 按钮 (有事务在跑即禁) + 拉于哪天 · more, 没拉过标红
void pull_ctl(LiveHub &hub, Pull p, const std::string &more) {
  const PullSpec &s = spec(p);
  ImGui::BeginDisabled(hub.busy());
  if (ImGui::SmallButton(s.name))
    hub.pull(p);
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("%s\n读到快照后还没拉过、拉过满 %d 天%s%s即后台自动拉 (每天至多一次)", s.hint, s.age, *s.also ? "、或" : "", s.also);
  ImGui::SameLine();
  if (const misc::Ymd d = hub.pulled(p))
    ImGui::Text("✓ %s%s", misc::dash(d).substr(5).c_str(), more.c_str());
  else
    text_col(kRed, "未拉过");
  if (ImGui::IsItemHovered())
    tip("%s", s.at);
}

void data_ctl(LiveHub &hub, BoardState &st) {
  if (ImGui::SmallButton("刷新"))
    hub.request();
  if (ImGui::IsItemHovered())
    tip("客户端依次重查当日成交、持仓、挂单、信用资产与融资负债, 一轮查完整份更新");
  ImGui::SameLine();
  ImGui::TextUnformatted("定时");
  ImGui::SameLine();
  int every = st.every.value_or(static_cast<int>(hub.refresh().every));
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 3);
  if (ImGui::InputInt("s##every", &every, 0, 0))
    st.every = every;
  if (ImGui::IsItemDeactivatedAfterEdit())
    hub.every(std::max(0, every));
  if (!ImGui::IsItemActive())
    st.every.reset();
  if (ImGui::IsItemHovered())
    tip("定时刷新周期 [s], 0 = 不定时; 回车或点别处生效. 本页可见时才刷");
  ImGui::SameLine(0, ImGui::GetFontSize());
  const Inputs::Terms &terms = hub.in().terms;
  pull_ctl(hub, Pull::Terms, terms.merged ? strf(" · %zu 只", terms.merged->size()) : "");
  ImGui::SameLine(0, ImGui::GetFontSize());
  pull_ctl(hub, Pull::Flows, "");
  ImGui::SameLine(0, ImGui::GetFontSize());
  bool priv = hub.priv();
  if (ImGui::Checkbox("隐私", &priv))
    hub.set_priv(priv);
  if (ImGui::IsItemHovered())
    tip("遮住代码、名称与账户金额 (连同其悬停提示与事务日志), 比例、只数、下单与卖出各列照显");
}

void order_ctl(LiveHub &hub, BoardState &st) {
  int px = static_cast<int>(hub.in().cfg.px);
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 7);
  if (ImGui::Combo("委托价", &px, live::kPxModeNames, IM_ARRAYSIZE(live::kPxModeNames)))
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.px = static_cast<live::PxMode>(px); });
  if (ImGui::IsItemHovered())
    tip("持仓行下单与调仓共用\n• 扫档: 对手盘累计恰好吃满该额那档\n• 对手价 / 对手价 ±1%%: 对手一档, 后者再朝成交方向偏 1%%\n• 本方价: 本方一档");
  ImGui::SameLine(0, ImGui::GetFontSize());
  ImGui::TextUnformatted("买入");
  ImGui::SameLine();
  if (ImGui::RadioButton("普通", !st.fin))
    st.fin = false;
  ImGui::SameLine();
  if (ImGui::RadioButton("融资", st.fin))
    st.fin = true;
  if (ImGui::IsItemHovered())
    tip("买入方式只管持仓行买入, 卖出一律担保品卖出");
}

// 带禁区的百分比滑杆 (宽 w, 整条 0–100%): 滑块拖不过 top, 上限处一道竖线; 禁区两段分色: [top, mid) 橙 (T+1 未解禁), [mid, 100] 灰 (没有仓位);
// 文字 txt 居中. 拖动时 v = 手下的值 (截到 top), 返回是否在拖.
//   自画而不用 SliderFloat: 后者在拖的那一帧按鼠标位置画滑块, 事后截值也挡不住它画过上限
bool cap_slider(const char *id, float &v, float top, float mid, float w, const std::string &txt, const ImVec4 &col) {
  assert(0 <= top && top <= mid && mid <= 100.5f);
  const ImGuiStyle &s = ImGui::GetStyle();
  const ImVec2 a = ImGui::GetCursorScreenPos();
  const float h = ImGui::GetFrameHeight(), g = s.GrabMinSize, pad = 2, span = w - g - 2 * pad;
  ImGui::InvisibleButton(id, ImVec2(w, h));
  const bool act = ImGui::IsItemActive();
  if (act)
    v = std::clamp((ImGui::GetIO().MousePos.x - a.x - pad - g / 2) / span * 100, 0.f, top);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const ImVec2 b(a.x + w, a.y + h);
  dl->AddRectFilled(a, b, ImGui::GetColorU32(act ? ImGuiCol_FrameBgActive : ImGui::IsItemHovered() ? ImGuiCol_FrameBgHovered
                                                                                                   : ImGuiCol_FrameBg),
                    s.FrameRounding);
  const auto at = [&](float p) { return a.x + pad + g / 2 + span * p / 100; };
  const auto zone = [&](float lo, float hi, ImU32 c) {
    if (hi - lo < 0.5f)
      return;
    const bool end = hi >= 100;
    dl->AddRectFilled(ImVec2(at(lo), a.y), ImVec2(end ? b.x : at(hi), b.y), c, end ? s.FrameRounding : 0, ImDrawFlags_RoundCornersRight);
  };
  zone(top, mid, ImGui::GetColorU32(ImVec4(kHot.x, kHot.y, kHot.z, kHot.w * 0.35f)));
  zone(mid, 100, ImGui::GetColorU32(ImGuiCol_TextDisabled, 0.35f));
  if (top < 100)
    dl->AddLine(ImVec2(at(top), a.y), ImVec2(at(top), b.y), ImGui::GetColorU32(kHot));
  const float gx = a.x + pad + span * v / 100;
  dl->AddRectFilled(ImVec2(gx, a.y + pad), ImVec2(gx + g, b.y - pad), ImGui::GetColorU32(act ? ImGuiCol_SliderGrabActive : ImGuiCol_SliderGrab), s.GrabRounding);
  const ImVec2 ts = ImGui::CalcTextSize(txt.c_str());
  dl->AddText(ImVec2(a.x + (w - ts.x) / 2, a.y + (h - ts.y) / 2), ImGui::GetColorU32(col), txt.c_str());
  return act;
}

// 卖出总 bar (按比例时可拖; 读 ⇄ 写即 live::rebal::gauge ⇄ spread): 自左 可拖 | 橙 T+1 未解禁 | 灰 所选部分没有仓位; 拖动即改各只的卖出设置
void bar_sell(LiveHub &hub) {
  const live::rebal::Cfg &cfg = hub.in().cfg;
  const bool on = cfg.how == live::rebal::How::Bar;
  const auto &p = hub.plan().plan;
  const live::rebal::Gauge g = p ? live::rebal::gauge(*p, cfg) : live::rebal::Gauge{};
  const auto of = [&](double x) { return g.all > 0 ? static_cast<float>(std::min(x / g.all, 1.0) * 100) : 0.f; };
  const float top = of(g.cap), mid = of(g.part);
  float pct = of(g.got);
  const bool locked = mid - top >= 0.5f;
  ImGui::BeginDisabled(!on || g.cap <= 0 || hub.busy());
  const bool drag = cap_slider("##bar_sell", pct, top, mid, ImGui::GetFontSize() * 9,
                               !on || g.all <= 0 ? std::string("—") : top < 99.5f ? strf("%.0f%% · 限 %.0f%%", pct, top)
                                                                                  : strf("%.0f%%", pct),
                               locked ? kHot : ImGui::GetStyleColorVec4(ImGuiCol_Text));
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("卖出比例 (按比例时): 拖动即按同一比例分到范围内各持仓所选部分的卖出滑杆 (按能成单的档向下取, 照守最小单元; 卖满不管; "
        "剩下不足一个最小单元且已过半的即卖满, 不留碎股), 可再逐只调\n"
        "全长 = 卖的范围内全部持仓市值; 显示 = Σ 卖出额 / 全长\n"
        "可拖 %.0f%% = 所选部分里今日卖得满的\n"
        "橙 %.0f%% = 所选部分里今日买入的 (T+1 未解禁, 今日卖不了)\n"
        "灰 %.0f%% = 范围内持仓里所选部分没有仓位的 (如只选融资部分, 而这些持仓没有负债)",
        top, mid - top, 100 - mid);
  ImGui::EndDisabled();
  ImGui::SameLine(0, ImGui::GetStyle().ItemInnerSpacing.x);
  ImGui::TextUnformatted("卖出");
  if (!drag)
    return;
  if (std::map<std::string, int64_t> to = live::rebal::spread(*p, cfg, pct); to != cfg.sells)
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.sells = std::move(to); });
}

// 一侧的 部分 (自有 / 融资两个开关) · 范围 (下拉) 两格, 卖买同形; parts_on / scope_on = 这一侧此刻认不认它们, keep = 部分至少留一个
void side_ctl(LiveHub &hub, const char *id, live::rebal::Side live::rebal::Cfg::*m, bool parts_on, bool scope_on, bool keep, const char *own_tip,
              const char *fin_tip, const char *scope_tip) {
  using live::rebal::Parts;
  const live::rebal::Side &sd = hub.in().cfg.*m;
  ImGui::TableNextColumn();
  const auto box = [&](const char *name, bool Parts::*part, bool other, const char *hint) {
    bool on = sd.parts.*part;
    ImGui::BeginDisabled(!parts_on || (keep && on && !other));
    if (ImGui::Checkbox(strf("%s##%s", name, id).c_str(), &on))
      hub.edit_cfg([m, part, on](live::rebal::Cfg &c) { (c.*m).parts.*part = on; });
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      tip("%s", hint);
  };
  box("自有", &Parts::own, sd.parts.fin, own_tip);
  ImGui::SameLine();
  box("融资", &Parts::fin, sd.parts.own, fin_tip);
  ImGui::TableNextColumn();
  int scope = static_cast<int>(sd.scope);
  ImGui::BeginDisabled(!scope_on);
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 6);
  if (ImGui::Combo(strf("##scope_%s", id).c_str(), &scope, live::rebal::kScopeNames, IM_ARRAYSIZE(live::rebal::kScopeNames)))
    hub.edit_cfg([m, scope](live::rebal::Cfg &c) { (c.*m).scope = static_cast<live::rebal::Scope>(scope); });
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("%s", scope_tip);
}

// 调仓配置两行对仗 (列对齐): 侧 | 方式 | 部分 | 范围 | 比例 | 其余
//   卖: 手拖 / 按比例 / 卖超配 | 自有 融资 | 范围 | 卖出总 bar | 最小单元
//   买: 等权补齐 (恒)          | 自有 融资 | 范围 | 行使比例   | 名单 · 执行
//   卖超配须有买入部分 (两头互锁): 买的两部分都关时它禁用, 选着它时买的最后一个部分关不掉
void rebal_ctl(LiveHub &hub, BoardState &st) {
  using live::rebal::How;
  const live::rebal::Cfg &cfg = hub.in().cfg;
  const live::rebal::HowSpec &how = live::rebal::spec(cfg.how);
  const live::rebal::Parts buy = cfg.buy.parts;
  if (!ImGui::BeginTable("##rebal", 6, ImGuiTableFlags_SizingFixedFit))
    return;
  // ---- 卖 ----
  ImGui::TableNextRow();
  ImGui::TableNextColumn();
  ImGui::TextUnformatted("卖");
  ImGui::TableNextColumn();
  for (size_t i = 0; i < std::size(live::rebal::kHows); ++i) {
    const How h = static_cast<How>(i);
    const live::rebal::HowSpec &x = live::rebal::kHows[i];
    if (i)
      ImGui::SameLine();
    ImGui::BeginDisabled(h == How::Over && !buy.any());
    if (ImGui::RadioButton(strf("%s##how", x.name).c_str(), cfg.how == h))
      hub.edit_cfg([h](live::rebal::Cfg &c) { c.how = h; });
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      tip("%s", x.hint);
  }
  side_ctl(hub, "sell", &live::rebal::Cfg::sell, how.parts, how.scope, false,
           "卖自有部分: 回款进现金 (与买成自有 = 现金买入镜像)\n只选自有 = 有自有部分的持仓整只卖: 混合持仓 (有负债也有自有部分) 回款先还其负债, 只卖自有部分做不到\n两部分都选 = 整只卖",
           "卖融资部分: 卖到盖住融资部分, 回款先还本只负债 (与买成融资 = 融资买入镜像)\n两部分都选 = 整只卖",
           "卖的范围: 只动这些持仓 (按两融条款); 按比例与卖超配认它, 手拖不看");
  ImGui::TableNextColumn();
  bar_sell(hub);
  ImGui::TableNextColumn();
  double unit = st.unit.value_or(cfg.unit);
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 5);
  if (ImGui::InputDouble("最小单元", &unit, 0, 0, "%.0f"))
    st.unit = unit;
  if (ImGui::IsItemDeactivatedAfterEdit())
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.unit = std::max(0.0, unit); });
  if (!ImGui::IsItemActive())
    st.unit.reset();
  if (ImGui::IsItemHovered())
    tip("元, 不足此额的单不做, 新开仓至少买这么多 (卖买同用); 回车或点别处生效");
  // ---- 买 ----
  ImGui::TableNextRow();
  ImGui::TableNextColumn();
  ImGui::TextUnformatted("买");
  ImGui::TableNextColumn();
  ImGui::TextDisabled("等权补齐");
  if (ImGui::IsItemHovered())
    tip("买恒为名单按排名入选、等权补到共同目标市值 V (与卖超配对偶: 卖超配 = 卖的一侧也按 V 自定)");
  side_ctl(hub, "buy", &live::rebal::Cfg::buy, true, true, cfg.how == How::Over,
           "买成自有 = 现金买入: 用卖后现金买 (融不到的部分也用它); 与卖自有部分 (回款进现金) 镜像",
           "买成融资 = 融资买入: 只买得到融资标的, 按保证金比例从低到高先融; 与卖融资部分 (回款还负债) 镜像\n只选融资 = 只买融资标的, 回款留作现金",
           "买的范围: 只补名单里这些 (按两融条款); 买成融资另只买得到融资标的");
  ImGui::TableNextColumn();
  const char *label = buy.own && buy.fin ? "行使" : buy.fin ? "融资买入"
                                                            : "现金买入";
  int pct = static_cast<int>(std::lround(cfg.pct));
  ImGui::BeginDisabled(!buy.any());
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 9);
  if (ImGui::SliderInt(label, &pct, 0, 100, "%d%%"))
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.pct = pct; });
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("%s", !buy.any()           ? "买的两部分都关: 不买"
              : buy.own && buy.fin ? "本次用掉卖后现金、可用保证金的比例"
              : buy.fin            ? "本次用掉卖后可用保证金的比例 (融资购买力, 不用现金); 名单里的融资标的尽量等权补齐"
                                   : "本次用掉卖后现金的比例 (不融资); 0 = 只卖");
  ImGui::TableNextColumn();
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 10);
  const Inputs::List &list = hub.in().list;
  if (ImGui::BeginCombo("名单", list.name.empty() ? "(无)" : list.name.c_str())) {
    if (ImGui::Selectable(kFactorList, list.name == kFactorList))
      hub.set_list(kFactorList);
    for (const std::string &n : hub.lists())
      if (ImGui::Selectable(n.c_str(), n == list.name))
        hub.set_list(n);
    ImGui::EndCombo();
  }
  if (ImGui::IsItemHovered())
    tip("「因子」= 上面「因子」一行各组合的打分定的名单: 留仓 (有分且未跌出出线) + 新进 (未持有且进了进线), 按分位降序; 卖超配时无分的持仓不动\n"
        "其余 = output/config/live/lists/<名>.csv, 名为字母数字下划线; 每行首列一个 6 位代码 (可有 code 表头), 行序即排名; 新在前\n选中即重读");
  ImGui::SameLine();
  ImGui::TextDisabled("%zu 只", list.codes.size());
  if (!list.err.empty()) {
    ImGui::SameLine();
    text_col(kRed, "✗ " + list.err);
  }
  ImGui::SameLine(0, ImGui::GetFontSize());
  const PlanView &v = hub.plan();
  ImGui::BeginDisabled(!v.plan || !v.wait.empty() || v.plan->orders.empty() || hub.busy());
  if (ImGui::SmallButton("执行调仓"))
    st.run = true;
  ImGui::EndDisabled();
  ImGui::EndTable();
}

// 表头: '|' 处可折行, wrap 即折成两行, 否则去掉
std::string head(const char *h, bool wrap) {
  std::string s = h;
  if (const size_t i = s.find('|'); i != std::string::npos)
    s.replace(i, 1, wrap ? "\n" : "");
  return s;
}
float head_w(const char *h, bool wrap) { return ImGui::CalcTextSize(head(h, wrap).c_str(), nullptr, true).x; }

// 自适应表: 放不下先收格内边距 (至多收到 1px), 仍放不下则表头折行; 按上帧量度 (Fit) 定, 表宽随之贴合. 配 end_fit
//   量的是各列内容宽, 不是表宽: 放不下时表已被挤窄 (格里出 ...), 量表宽收不动
bool begin_fit(const char *id, std::span<const char *const> heads, ImGuiTableFlags flags, Fit &f) {
  const int n = static_cast<int>(heads.size());
  const ImVec2 pad0 = ImGui::GetStyle().CellPadding;
  float pad = pad0.x;
  if (f.body.size() == heads.size()) {
    const float avail = ImGui::GetContentRegionAvail().x;
    const auto need = [&](bool wrap) {
      float w = n + 1.0f; // 竖线与外沿
      for (int c = 0; c < n; ++c)
        w += std::max(f.body[c], f.extra[c] + head_w(heads[c], wrap));
      return w;
    };
    f.wrap = avail - need(false) < 2 * n;
    pad = std::clamp((avail - need(f.wrap)) / (2 * n), 1.0f, pad0.x);
  }
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(pad, pad0.y));
  const bool began = ImGui::BeginTable(id, n, flags);
  ImGui::PopStyleVar();
  return began;
}
void end_fit(std::span<const char *const> heads, Fit &f) {
  ImGuiTable *t = ImGui::GetCurrentTable();
  ImGui::EndTable();
  f.body.resize(heads.size());
  f.extra.resize(heads.size());
  for (size_t c = 0; c < heads.size(); ++c) {
    const ImGuiTableColumn &col = t->Columns[static_cast<int>(c)];
    f.body[c] = std::max(col.ContentMaxXFrozen, col.ContentMaxXUnfrozen) - col.WorkMinX;
    f.extra[c] = std::max(0.0f, col.ContentMaxXHeadersIdeal - col.WorkMinX - head_w(heads[c], f.wrap));
  }
}
// 可排序表的表头格: 排序箭头的位只给正在排的列 (ImGui 给每个可排列都留, 且按留了箭头截列名)
//   TableHeader 只铺底、管点击与画箭头, 列名自画, 截断只让正在排的列的箭头
void sort_head(const char *label) {
  ImGuiTable *t = ImGui::GetCurrentTable();
  ImGuiTableColumn &col = t->Columns[t->CurrentColumn];
  const ImVec2 at = ImGui::GetCursorScreenPos();
  ImGui::TableHeader((std::string("##") + label).c_str());
  const float arrow = col.SortOrder == -1 ? 0 : col.ContentMaxXHeadersIdeal - at.x; // 箭头与序号
  const ImVec2 sz = ImGui::CalcTextSize(label);
  col.ContentMaxXHeadersIdeal = at.x + std::ceil(sz.x) + arrow;
  const float r = std::max(ImGui::TableGetCellBgRect(t, t->CurrentColumn).Max.x - arrow, at.x);
  ImGui::RenderTextEllipsis(ImGui::GetWindowDrawList(), at, ImVec2(r, at.y + sz.y), r, label, nullptr, &sz);
}
// 表头分组底色: 同组 = 同一等式的分项 (其和是紧邻的那列), 相邻组异色; 0 = 不着色
constexpr std::array<ImVec4, 3> kTints{ImVec4(0.30f, 0.55f, 1.00f, 0.30f), ImVec4(0.70f, 0.45f, 1.00f, 0.30f), ImVec4(0.95f, 0.80f, 0.25f, 0.30f)};
// 表头一行 (各列名按折行与否; grp 给了即按组铺底色, 下标 = 列, 值 = kTints 序号 + 1)
void fit_heads(std::span<const char *const> heads, const Fit &f, std::span<const int> grp = {}) {
  assert(grp.empty() || grp.size() == heads.size());
  for (const char *h : heads)
    ImGui::TableSetupColumn(head(h, f.wrap).c_str());
  ImGui::TableHeadersRow();
  for (size_t c = 0; c < grp.size(); ++c)
    if (grp[c])
      ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, ImGui::GetColorU32(kTints[grp[c] - 1]), static_cast<int>(c));
}

// 试算: 状态一行 (出错 / 试算时刻 · 等什么) + 购买力与行使一表; 未出即空格, 在等即上一份
void plan_sheet(LiveHub &hub, BoardState &st) {
  const PlanView &v = hub.plan();
  if (!v.err.empty())
    text_col(kRed, "✗ " + v.err);
  else if (!v.plan)
    ImGui::TextDisabled("%s", v.wait.empty() ? "(等试算)" : v.wait.c_str());
  else
    ImGui::TextDisabled("试算于 %s%s%s", live::fmt_sec(v.plan->sec).c_str(), v.wait.empty() ? "" : " · ", v.wait.c_str());
  // 列序随资金走: 卖 → 卖后 → 购买力 (= 卖后现金 + 融资腿, 融资腿 ≤ 卖后保证金) → 本次行使 (其中融资) → 分到各只
  constexpr int kN = 9;
  constexpr const char *kHeads[kN] = {"卖出|还款", "卖后|现金", "卖后|保证金", "购买力", "本次|行使", "其中|融资", "入选", "每只|目标", "成本"};
  constexpr int kGrp[kN] = {0, 1, 1, 0, 0, 2, 0, 0, 0};
  if (!begin_fit("##plan", kHeads, kFlags, st.plan_fit))
    return;
  fit_heads(kHeads, st.plan_fit, kGrp);
  ImGui::TableNextRow();
  if (v.plan) {
    const live::rebal::Plan &p = *v.plan;
    const auto w = [&](double x) { return hub.priv() ? std::string(kMask) : wan(x); };
    const std::array<std::string, kN> cells{w(p.fin[live::kSell]), w(p.C), w(p.X), w(p.power), w(p.use), w(p.fin[live::kBuy]), strf("%d/%d", p.picked, p.buyable), w(p.V), strf("%.0f", p.cost)};
    for (int c = 0; c < kN; ++c) {
      ImGui::TableSetColumnIndex(c);
      if (c == 0 && p.fin[live::kSell] > 0)
        right(kHot, cells[c]);
      else
        right(cells[c]);
      if (c == 8 && ImGui::IsItemHovered())
        tip("滑点 + 手续费 [元]");
      if (c == 6 && ImGui::IsItemHovered()) {
        const live::rebal::Side &b = hub.in().cfg.buy;
        tip("入选只数 / 名单里买得了的只数 (买的范围: %s%s)", live::rebal::kScopeNames[static_cast<int>(b.scope)],
            b.parts.own ? "" : b.parts.fin ? "; 只买融资部分: 只计融资标的"
                                           : "; 买的两部分都关: 不买");
      }
      if (c == 0 && ImGui::IsItemHovered())
        tip("卖出的票里有融资负债的, 担保品卖出回款先还本只负债 (券商自动, 每只至多还清): 这部分不进现金, 负债等额减\n"
            "卖后现金 / 保证金、购买力与账户「调仓后」都已按它算");
    }
  } else
    for (int c = 0; c < kN; ++c) {
      ImGui::TableSetColumnIndex(c);
      right(grey(), "—");
    }
  end_fit(kHeads, st.plan_fit);
}

// 事务一行: 时刻 名称 · 状态 · 实时进度 结果
void task_line(LiveHub &hub) {
  const auto &t = hub.task();
  if (!t)
    return ImGui::TextDisabled("无事务");
  text_col(t->st == JobSt::Err ? kRed : t->st == JobSt::Run ? kHot
                                                            : ImGui::GetStyleColorVec4(ImGuiCol_Text),
           strf("%s %s · %s%s%s %s", live::fmt_sec(t->sec).c_str(), t->name.c_str(), job_name(t->st), t->live.empty() ? "" : " · ", t->live.c_str(), t->msg.c_str()));
}

// 账户对照: 现 / 调仓后 / 变动%, 调仓后与现不同的格标色; 变动按该列好坏着色 (好红坏绿);
//   变动 = 相对现值, 现值近 0 (如现金几乎用光) 时比例无意义: 超 kChgClip 只写 >+1000% / <-1000%
constexpr double kChgClip = 1000; // [%]
void sheet(const live::rebal::Sheet *n, const live::rebal::Sheet *e, bool priv, Fit &fit) {
  // 列序如 T 型账: 净资产 + 负债 = 总资产 = 现金 + 持仓市值, 持仓市值 = 融资持仓 + 自有持仓; 其后保证金与比率
  constexpr int kN = 10;
  constexpr const char *kHeads[kN + 1] = {"", "净资产", "负债", "总资产", "现金", "持仓|市值", "融资|持仓", "自有|持仓", "可用|保证金", "杠杆", "维持|担保"};
  constexpr int kGrp[kN + 1] = {0, 1, 1, 0, 2, 2, 3, 3, 0, 0, 0};
  constexpr int kGood[kN] = {1, -1, 1, 1, 1, 1, 1, 1, -1, 1}; // 涨为好 1 / 跌为好 -1
  using Vals = std::array<std::optional<double>, kN>;
  const auto vals = [](const live::rebal::Sheet &s) { return Vals{s.net, s.debt, s.assets, s.cash, s.mv, s.fin, s.mv - s.fin, s.X, s.lev, s.maint}; };
  const auto txt = [](int c, double v) { return c == 8 ? strf("%.2f", v) : c == 9 ? strf("%.0f%%", v * 100)
                                                                                  : wan(v); };
  if (!begin_fit("##sheet", kHeads, kFlags, fit))
    return;
  fit_heads(kHeads, fit, kGrp);
  const Vals now = n ? vals(*n) : Vals{}, exp = e ? vals(*e) : Vals{};
  for (int r = 0; r < 2; ++r) {
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::TextUnformatted(r ? "调仓后" : "现");
    for (int c = 0; c < kN; ++c) {
      ImGui::TableSetColumnIndex(c + 1);
      const std::optional<double> &v = (r ? exp : now)[c];
      if (!v)
        right(grey(), "—");
      else if (priv)
        masked_num();
      else if (r && now[c] && txt(c, *v) != txt(c, *now[c]))
        right(kHot, txt(c, *v));
      else
        right(txt(c, *v));
    }
  }
  ImGui::TableNextRow();
  ImGui::TableSetColumnIndex(0);
  ImGui::TextUnformatted("变动");
  for (int c = 0; c < kN; ++c) {
    ImGui::TableSetColumnIndex(c + 1);
    if (!now[c] || !exp[c] || *now[c] == 0) {
      right(grey(), "—");
      continue;
    }
    const double d = (*exp[c] - *now[c]) / std::abs(*now[c]) * 100;
    const std::string s = std::abs(d) > kChgClip ? (d > 0 ? ">+1000%" : "<-1000%") : strf("%+.1f%%", d);
    if (s == "+0.0%" || s == "-0.0%")
      right(grey(), "0");
    else
      right(tint(d * kGood[c], 0), s);
  }
  end_fit(kHeads, fit);
}

// 已清仓仍负债 (快照的, 欠款升序; 可空) 与其合计
std::vector<const live::Debt *> orphans_of(const live::Snapshot *s, double &owe) {
  std::vector<const live::Debt *> os = s ? live::orphans(*s) : std::vector<const live::Debt *>{};
  owe = 0;
  for (const live::Debt *d : os)
    owe += d->amount;
  return os;
}
// 还款比例 (全长 = 已清仓仍负债合计): top = 现金够还到的 [%]; pct = 拖过的 (截到 top), 否则 top;
//   pct 到 100% = 全部还清 (cap = ∞: 各合约还到应还, 含其后计的利息, 不留尾巴), 否则 cap = pct × 合计 [元]
struct Pay {
  float top = 0, pct = 0;
  double cap = 0;
  bool full() const { return pct >= 100; }
  double amount(double owe) const { return full() ? owe : cap; } // 显示的额
};
Pay pay_of(const BoardState &st, const live::Snapshot *s, double owe) {
  Pay p;
  if (!s || owe <= 0)
    return p;
  p.top = static_cast<float>(std::min(s->acct.cash / owe, 1.0) * 100);
  p.pct = st.pay ? std::min(*st.pay, p.top) : p.top;
  p.cap = p.full() ? HUGE_VAL : p.pct / 100 * owe;
  return p;
}

// 现金还款一行: 已清仓仍负债 只数 · 合计 (悬停列各只) · 还款比例 bar · 现金还款 (点了先确认)
void repay_ctl(LiveHub &hub, BoardState &st) {
  const live::Snapshot *s = hub.snapshot().get();
  double owe = 0;
  const std::vector<const live::Debt *> os = orphans_of(s, owe);
  const bool priv = hub.priv();
  ImGui::TextUnformatted("已清仓仍负债");
  ImGui::SameLine();
  if (os.empty())
    ImGui::TextDisabled("无");
  else
    text_col(kHot, strf("%zu 只 %s", os.size(), priv ? kMask : wan(owe).c_str()));
  if (ImGui::IsItemHovered()) {
    std::string t = "持仓里已无、融资负债还在的 (卖出回款没还清的融资合约); 持仓着的负债不在此列, 归调仓管\n"
                    "现金还它们: 省利息, 可用保证金也随之增";
    for (const live::Debt *d : os)
      t += strf("\n  %s 负债 %s", sec_txt(hub, *d).c_str(), priv ? kMask : wan(d->amount).c_str());
    tip("%s", t.c_str());
  }
  ImGui::SameLine(0, ImGui::GetFontSize());
  const Pay pay = pay_of(st, s, owe);
  ImGui::BeginDisabled(os.empty() || hub.busy());
  float pct = pay.pct;
  const std::string txt = os.empty() ? std::string("—") : strf("%.0f%% · %s", pct, priv ? kMask : wan(pay.amount(owe)).c_str());
  if (cap_slider("##pay", pct, pay.top, pay.top, ImGui::GetFontSize() * 9, txt, ImGui::GetStyleColorVec4(ImGuiCol_Text)))
    st.pay = pct;
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("还款比例: 全长 = 已清仓仍负债合计, 默认 = 现金够还到的; 灰 = 现金不够还的\n"
        "欠款少的先还 (逐只还清再下一只, 只内按开仓日期), 少点几笔; 拖到 100%% = 全部还清 (各合约还到应还, 含利息, 不留尾巴)");
  ImGui::SameLine();
  ImGui::BeginDisabled(pay.amount(owe) < 0.01);
  if (ImGui::SmallButton("现金还款"))
    st.pay_ask = true;
  ImGui::EndDisabled();
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("客户端「融资业务 › 现金还款」页逐笔指定合约还 (已清仓仍负债的各只, 欠款少的先还), 做完刷新一轮; 点了先确认");
}

void confirm_repay(LiveHub &hub, BoardState &st) {
  if (st.pay_ask) {
    ImGui::OpenPopup("确认现金还款");
    st.pay_ask = false;
  }
  if (!ImGui::BeginPopupModal("确认现金还款", nullptr, ImGuiWindowFlags_AlwaysAutoResize))
    return;
  const live::Snapshot *s = hub.snapshot().get();
  double owe = 0;
  const std::vector<const live::Debt *> os = orphans_of(s, owe);
  const Pay pay = pay_of(st, s, owe);
  const bool priv = hub.priv();
  if (pay.full())
    ImGui::Text("用现金把已清仓仍负债的融资合约全部还清 (指定合约, 欠款少的先还; 各合约还到应还, 含利息), 约 %s?", priv ? kMask : wan(owe).c_str());
  else
    ImGui::Text("用现金还已清仓仍负债的融资合约 (指定合约, 欠款少的先还), 共至多 %s (%.0f%%)?", priv ? kMask : wan(pay.cap).c_str(), pay.pct);
  for (const live::Debt *d : os)
    ImGui::Text("  %s 负债 %s", sec_txt(hub, *d).c_str(), priv ? kMask : wan(d->amount).c_str());
  ImGui::TextDisabled("持仓着的负债不动; 额度另以现金封顶 (现金 %s)", priv || !s ? kMask : wan(s->acct.cash).c_str());
  ImGui::BeginDisabled(os.empty() || pay.amount(owe) < 0.01 || hub.busy());
  if (ImGui::Button("还款")) {
    hub.repay(pay.cap);
    st.pay.reset();
    ImGui::CloseCurrentPopup();
  }
  ImGui::EndDisabled();
  ImGui::SameLine();
  if (ImGui::Button("取消"))
    ImGui::CloseCurrentPopup();
  ImGui::EndPopup();
}

// 一个组合此刻的状态 (因子行 / 因子列表头同一写法): 不可实时 = 原因, 未到 = 等, 否则 = 特征推进到的时刻 + 有分只数 + 重放
std::string port_state(const Engine::LiveScore *s) {
  if (!s)
    return "等实盘打分";
  if (!s->why.empty())
    return "✗ " + s->why;
  const auto n = std::ranges::count_if(s->rank, [](uint16_t r) { return r != factor::stat::kRankNone; });
  const Engine::LiveRanks &x = *s->at;
  const ClockTime c = L_1min_to_Clock(x.rows);
  const std::string at = x.rows == 0 ? std::string("开盘前") : strf("截至 %02d:%02d", c.hour, c.minute);
  return strf("%s · %d 只有分 · 重放 %llu", at.c_str(), static_cast<int>(n), static_cast<unsigned long long>(x.replays));
}

// 因子: 选中的组合 (一个一列, 接在持仓表末) 各一行: 名 · 缓冲本 (持仓率 M × 缓冲率 N, 选即生效) · 满仓 / 入场线内只数 · 状态 · 移除; 末行加组合
void factor_ctl(LiveHub &hub) {
  namespace fs = factor::stat;
  std::vector<Inputs::Factor::Port> ports = hub.in().fac.ports;
  bool changed = false;
  for (size_t k = 0; k < ports.size(); ++k) {
    ImGui::PushID(static_cast<int>(k));
    Inputs::Factor::Port &p = ports[k];
    const Engine::LiveScore *s = hub.score(k);
    ImGui::AlignTextToFramePadding();
    ImGui::TextUnformatted(p.name.c_str());
    const auto pick = [&](const char *id, int &v, int count, auto &&name) {
      ImGui::SameLine();
      ImGui::SetNextItemWidth(ImGui::GetFontSize() * 5);
      if (ImGui::BeginCombo(id, name(v).c_str())) {
        for (int i = 0; i < count; ++i)
          if (ImGui::Selectable(name(i).c_str(), i == v) && i != v)
            v = i, changed = true;
        ImGui::EndCombo();
      }
      if (ImGui::IsItemHovered())
        tip("因子调仓 = 回测调仓缓冲的一本 (同 Alpha → Inspect 缓冲热力图的格; 秩 = 池内等权分的秩):\n"
            "满仓 K = 持仓率 M × 池内有分只数; 留仓优先 (持有的秩 ≥ (1 − M)(1 − N/2) 即留, 封板的必留), 空位按秩补入场线 (前 M) 内可买的");
    };
    pick("##m", p.m, fs::kBufRowN, [](int i) { return strf("前 %g%%", fs::kBufRatios[i] * 100); });
    pick("##n", p.n, fs::kBufs, [](int i) { return strf("N %g", fs::buf_n(i)); });
    if (s && s->why.empty()) {
      const auto fresh = std::ranges::count_if(s->rank, [&](uint16_t r) { return p.band(r) == Inputs::Factor::Port::In; });
      ImGui::SameLine();
      ImGui::TextDisabled("满仓 %d · 入场线内 %d 只", Engine::live_cap(*s, p.m), static_cast<int>(fresh));
    }
    ImGui::SameLine();
    const std::string st = port_state(s);
    if (s && !s->why.empty())
      text_col(kRed, st);
    else
      ImGui::TextDisabled("%s", st.c_str());
    if (s && s->why.empty() && ImGui::IsItemHovered()) {
      std::string t;
      for (const Engine::LiveLeg &l : s->legs) {
        const Engine::PortfolioItem &it = l.it;
        const int row = static_cast<int>(level_closed(Engine::factor_level(it.e.lv).lvl, s->at->rows)) - 1;
        const std::string at = !it.missing.empty() ? "不计: " + it.missing : row < 0 ? std::string("前一交易日末行")
                                                                                     : strf("今日第 %d 行", row);
        t += strf("%s%s [%s] %s · %s\n", factor::expr::negated(it.e.expr) ? "−" : "+", it.name_en.c_str(), Engine::factor_level(it.e.lv).name, std::string(hold_token(it.e.hold)).c_str(), at.c_str());
      }
      tip("%s", t.c_str());
    }
    if (s && s->why.empty() && s->holes > 0) {
      ImGui::SameLine();
      text_col(kHot, strf("缺口 %zu 只", s->holes));
      if (ImGui::IsItemHovered())
        tip("池内这几只当日有缺口 (快照没盯住、分钟 K 还没补到; 重开程序后停机那段即缺口): 缺的根当无成交算, 此刻的分不准;\n"
            "池成分补分钟 K 插队 (次于持仓 / 名单), 补到即重放");
    }
    ImGui::SameLine();
    if (ImGui::SmallButton("✕")) {
      ports.erase(ports.begin() + static_cast<std::ptrdiff_t>(k));
      changed = true;
      ImGui::PopID();
      break;
    }
    ImGui::PopID();
  }
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 12);
  if (ImGui::BeginCombo("##add_port", "+ 组合")) {
    for (const std::string &n : Engine::ListPortfolios())
      if (std::ranges::none_of(ports, [&](const Inputs::Factor::Port &p) { return p.name == n; }) && ImGui::Selectable(n.c_str())) {
        ports.push_back({n});
        changed = true;
      }
    ImGui::EndCombo();
  }
  if (ImGui::IsItemHovered())
    tip("组合 = output/portfolios/<名>.json (Alpha → Factors 编辑), 须同池; 池的 Bar 库须续算到前一交易日\n各权重盘中按新浪当日逐分钟重算 (日内特征库 + 因子, 与回测同一份), 定向分位等权平均成等权分\n调仓名单选「因子」即用各组合缓冲本的成员 (留仓 + 新进)");
  if (changed)
    hub.set_ports(std::move(ports));
}

// 控件分组: 一行一组, 左格组名, 右格控件行与定高的状态行
void groups(LiveHub &hub, BoardState &st) {
  if (!ImGui::BeginTable("##groups", 2, ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH))
    return;
  ImGui::TableSetupColumn("", ImGuiTableColumnFlags_WidthFixed);
  ImGui::TableSetupColumn("", ImGuiTableColumnFlags_WidthStretch);
  const auto row = [](const char *name) {
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::TextDisabled("%s", name);
    ImGui::TableSetColumnIndex(1);
  };
  row("数据");
  data_ctl(hub, st);
  progress(hub);
  row("下单");
  order_ctl(hub, st);
  for (size_t i = 0; i < kOrderLines; ++i)
    if (i < hub.orders().size())
      order_line(hub.orders()[i], hub.steps(), hub.priv());
    else if (i == 0)
      ImGui::TextDisabled("还没下过单");
    else
      ImGui::TextUnformatted("");
  row("因子");
  factor_ctl(hub);
  row("调仓");
  rebal_ctl(hub, st);
  plan_sheet(hub, st);
  task_line(hub);
  row("账户");
  const PlanView &v = hub.plan();
  sheet(v.now ? &*v.now : nullptr, v.plan ? &v.plan->exp : nullptr, hub.priv(), st.acct_fit);
  repay_ctl(hub, st);
  ImGui::EndTable();
}

// 持仓表上方的提示行 (定高): 帧没出的原因、无持仓、持仓表里没有的代码的挂单
void info_line(LiveHub &hub, const std::set<std::string> &held) {
  const BoardView &v = hub.board();
  if (!v.err.empty())
    return text_col(kRed, "✗ " + v.err);
  if (!v.wait.empty())
    return ImGui::TextDisabled("%s%s", v.wait.c_str(), v.frame ? " · 表为上一份" : "");
  if (v.frame->rows.empty())
    return ImGui::TextDisabled("无持仓");
  const auto &pends = v.snap->pends;
  std::string s;
  int n = 0;
  for (const live::Pending &o : pends.list)
    if (!held.count(o.code)) {
      ++n;
      s += strf("%s%s %s %lld股 @%.3f %s", s.empty() ? "" : "、", live::side_name(o.side), sec_txt(hub, o).c_str(),
                static_cast<long long>(o.qty - o.filled), o.price, o.status.c_str());
    }
  if (!n)
    return ImGui::TextUnformatted("");
  ImGui::Text("表外挂单 %d 笔: %s", n, s.c_str());
  if (ImGui::IsItemHovered())
    tip("%s", s.c_str());
}

// 状态列: 今日成交 ●、挂单 ○, 按方向着色
struct Flows {
  std::map<std::string, std::vector<const live::Fill *>> fills;
  std::map<std::string, std::vector<const live::Pending *>> pends;
};
Flows flows_of(const live::Snapshot &s) {
  Flows f;
  for (const live::Fill &x : s.fills.rows)
    f.fills[x.code].push_back(&x);
  for (const live::Pending &x : s.pends.list)
    f.pends[x.code].push_back(&x);
  return f;
}
void flow_cell(const Flows &f, const std::string &code, bool priv) {
  const auto fi = f.fills.find(code);
  const auto oi = f.pends.find(code);
  if (priv) {
    if (fi != f.fills.end() || oi != f.pends.end())
      masked();
    return;
  }
  std::string tips;
  bool any = false;
  const auto mark = [&](const char *m, auto &xs) {
    for (const int s : live::kSides)
      if (std::any_of(xs.begin(), xs.end(), [&](auto *x) { return x->side == s; })) {
        if (any)
          ImGui::SameLine(0, 0);
        text_col(side_col(s), m);
        any = true;
      }
  };
  if (fi != f.fills.end()) {
    mark("●", fi->second);
    tips += strf("成交 %zu 笔\n", fi->second.size());
    for (const live::Fill *x : fi->second)
      tips += strf("  %s %s %lld股 @%.3f\n", live::side_name(x->side), live::fmt_sec(x->sec).c_str(), static_cast<long long>(x->qty), x->price);
  }
  if (oi != f.pends.end()) {
    mark("○", oi->second);
    tips += strf("挂单 %zu 笔\n", oi->second.size());
    for (const live::Pending *x : oi->second)
      tips += strf("  %s %s %lld%s股 @%.3f %s\n", live::side_name(x->side), live::fmt_sec(x->sec).c_str(), static_cast<long long>(x->qty - x->filled),
                   x->filled ? strf("/%lld", static_cast<long long>(x->qty)).c_str() : "", x->price, x->status.c_str());
  }
  if (any && ImGui::IsItemHovered())
    tip("%s", tips.c_str());
}

// 下单按钮: 买卖镜像各几额一个 (买侧额由大到小 ⇄ 卖侧由小到大, 两侧额大的在外), 填充 = 该额的滑点色;
// 未持有的 (名单股) 卖不了; 点了直接下 (解锁与否由 can 管)
struct OrderBtn {
  int side;
  size_t idx;
};
constexpr std::array<OrderBtn, 6> kOrderBtns = {{{live::kBuy, 2}, {live::kBuy, 1}, {live::kBuy, 0}, {live::kSell, 0}, {live::kSell, 1}, {live::kSell, 2}}};

void order_cell(LiveHub &hub, BoardState &st, const live::board::Row &r, bool can) {
  if (r.closed)
    return ImGui::TextDisabled("今日清仓");
  assert(r.quote);
  // 悬停: 价格 (micro price) / 预期成交价 / 滑点 / 成本; 5 档吃不满的标 > (成交价买标 >、卖标 <, 实际更差)
  const auto btn_tip = [&](const live::Slip &x, int s) {
    if (!live::ref(*r.quote))
      return std::string("无行情");
    std::string t = strf("价格 %.3f (micro price)", r.quote->price);
    if (r.auction)
      return t + "\n竞价中";
    if (!x.px)
      return t + "\n对手盘空";
    const char *worse = x.full ? "" : ">";
    return t + strf("\n预期成交价 %s%.3f\n滑点 %s%.1fbp\n成本 %s%.1f 元", x.full ? "" : s > 0 ? ">"
                                                                                              : "<",
                    *x.px, worse, *x.pct, worse, *x.cost);
  };
  ImGui::BeginDisabled(!can);
  ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(ImGui::GetFontSize() * 0.12f, ImGui::GetStyle().FramePadding.y));
  for (size_t i = 0; i < kOrderBtns.size(); ++i) {
    const auto [s, k] = kOrderBtns[i];
    const double n = live::kNotionals[k];
    if (i)
      ImGui::SameLine(0, i == kOrderBtns.size() / 2 ? ImGui::GetFontSize() * 0.3f : 1);
    const live::Slip x = r.slips ? (*r.slips)[s][k] : live::Slip{};
    const std::optional<ImVec4> fill = slip_col(x.pct);
    ImGui::PushStyleColor(ImGuiCol_Text, side_col(s));
    if (fill)
      ImGui::PushStyleColor(ImGuiCol_Button, ImVec4(fill->x, fill->y, fill->z, 0.45f));
    ImGui::BeginDisabled(s < 0 && !r.market_value);
    const bool hit = ImGui::SmallButton(strf("%s##o%zu", size_txt(n).c_str(), i).c_str());
    ImGui::EndDisabled();
    ImGui::PopStyleColor(fill ? 2 : 1);
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      tip("%s", btn_tip(x, s).c_str());
    if (hit)
      hub.submit(r.code, s, n, s > 0 && st.fin ? live::Credit::Margin : live::Credit::Plain);
  }
  ImGui::PopStyleVar();
  ImGui::EndDisabled();
}

void confirm_run(LiveHub &hub, BoardState &st) {
  if (st.run) {
    ImGui::OpenPopup("确认调仓");
    st.run = false;
  }
  if (!ImGui::BeginPopupModal("确认调仓", nullptr, ImGuiWindowFlags_AlwaysAutoResize))
    return;
  const PlanView &v = hub.plan();
  const live::rebal::Plan *p = v.plan && v.wait.empty() ? &*v.plan : nullptr;
  if (!p) {
    ImGui::TextDisabled("试算已失效");
  } else {
    int sell = 0, margin = 0, plain = 0;
    for (const live::rebal::Order &o : p->orders)
      (o.side < 0 ? sell : o.credit == live::Credit::Margin ? margin
                                                            : plain)++;
    ImGui::Text("按当前试算执行调仓: 卖 %d 单、融资买 %d 单、现金买 %d 单, 行使 %s, 成本约 %.0f 元?", sell, margin, plain,
                hub.priv() ? kMask : wan(p->use).c_str(), p->cost);
  }
  ImGui::BeginDisabled(!p || hub.busy());
  if (ImGui::Button("执行")) {
    hub.run();
    ImGui::CloseCurrentPopup();
  }
  ImGui::EndDisabled();
  ImGui::SameLine();
  if (ImGui::Button("取消"))
    ImGui::CloseCurrentPopup();
  ImGui::EndPopup();
}

enum Column {
  C_CODE,
  C_POS_PCT,
  C_CAP,
  C_NAME,
  C_FLOW,
  C_FIN,
  C_ORDER,
  C_DAY_PCT,
  C_DAY,
  C_PNL_PCT,
  C_PNL,
  C_MV,
  C_MARGIN,
  C_SELLABLE,
  C_SELL,
  C_AMT,
  C_COST,
  C_COLLAT,
  C_RATIO,
  C_COUNT
};
constexpr const char *kHeads[C_COUNT] = {"代码", "仓位%", "总市值", "名称", "状态", "融", "买 / 卖", "当日%", "当日", "盈亏%",
                                         "盈亏", "市值", "融资", "可卖", "卖出", "金额", "成本", "折算", "保证"};

using Caps = std::unordered_map<std::string, double>;           // 代码 → 总市值 [亿元]
using Holds = std::map<std::string, const live::rebal::Hold *>; // 代码 → 试算的持仓行

// 因子列 (选中的组合各一列, 接在 kHeads 之后, 列下标 C_COUNT + k): 该组合的池内分位 (1 = 最好); 不在其池 / 无分 / 未到 = 空
struct FacCols {
  const Inputs::Factor *f = nullptr;
  std::vector<const Engine::LiveScore *> s; // [列] 空 = 未到 / 不可实时
  explicit FacCols(const LiveHub &hub) : f(&hub.in().fac) {
    for (size_t k = 0; k < f->ports.size(); ++k) {
      const Engine::LiveScore *x = hub.score(k);
      s.push_back(x && x->why.empty() ? x : nullptr);
    }
  }
  size_t size() const { return s.size(); }
  // 代码 code 在第 k 列组合里的下标 (有分的); 无 → nullopt
  std::optional<size_t> at(size_t k, const std::string &code) const {
    if (!s[k])
      return std::nullopt;
    const size_t a = index_of(*s[k], code);
    return a < s[k]->A() && s[k]->rank[a] != factor::stat::kRankNone ? std::optional<size_t>(a) : std::nullopt;
  }
  std::optional<double> rank(size_t k, const std::string &code) const {
    const std::optional<size_t> a = at(k, code);
    return a ? std::optional<double>(s[k]->pct(*a)) : std::nullopt;
  }
};

// 因子格: 池内分位 ×100 (入场线内 = 青, 跌出留仓线 = 灰, 缓冲带 = 常色); 悬停看各权重的定向分位与等权分
void fac_cell(const FacCols &fc, size_t k, const std::string &code) {
  const std::optional<size_t> a = fc.at(k, code);
  if (!a)
    return;
  const Engine::LiveScore &s = *fc.s[k];
  const Inputs::Factor::Port &p = fc.f->ports[k];
  const float r = s.pct(*a);
  using Band = Inputs::Factor::Port::Band;
  const Band b = p.band(s.rank[*a]);
  right(b == Band::In ? kAcc : b == Band::Out ? grey()
                                              : ImGui::GetStyleColorVec4(ImGuiCol_Text),
        strf("%.1f", r * 100));
  if (ImGui::IsItemHovered()) {
    std::string t = strf("%s: 池内分位 %.1f%% (等权分 %.3f)\n", s.name.c_str(), r * 100, s.score[*a]);
    for (size_t j = 0; j < s.legs.size(); ++j)
      if (const float v = s.part(j, *a); !std::isnan(v))
        t += strf("  %s%s %.3f\n", factor::expr::negated(s.legs[j].it.e.expr) ? "−" : "+", s.legs[j].it.name_en.c_str(), v);
    tip("%s", t.c_str());
  }
}

// 代码 → 全局 id (资产轴, 账户一侧同一查法); 资产库没就绪或本地库没有 → 无
std::optional<uint32_t> id_of(const SharedData &data, const std::string &code) {
  if (!data.task_state.database.asset_info_ready)
    return std::nullopt;
  const AssetAxis &ax = asset_axis();
  const size_t id = ax.find(live::asset_sym(live::market_of(code), code));
  return id < ax.size() ? std::optional<uint32_t>(static_cast<uint32_t>(id)) : std::nullopt;
}

// 本地库最新收盘的总市值; 没有即不记
void add_cap(Caps &caps, const SharedData &data, const std::string &code) {
  const std::optional<uint32_t> id = id_of(data, code);
  if (!id || *id >= data.asset_info.stocks.size())
    return;
  if (const StockInfo *s = data.asset_info.find(*id); s && std::isfinite(s->mcap))
    caps.emplace(code, s->mcap);
}

ImGuiTableColumnFlags col_flags(int c) {
  if (c >= C_COUNT) // 因子列
    return ImGuiTableColumnFlags_PreferSortDescending;
  switch (c) {
  case C_CODE:
  case C_NAME:
    return 0;
  case C_FLOW:
  case C_FIN:
  case C_ORDER:
  case C_SELL:
  case C_AMT:
  case C_COST:
    return ImGuiTableColumnFlags_NoSort;
  default:
    return ImGuiTableColumnFlags_PreferSortDescending;
  }
}

// 数值列的排序键; 融资 / 可卖按占总市值; 折算 / 保证取自试算的持仓行 h (试算未出即无)
std::optional<double> sort_key(const live::board::Row &r, int c, const Caps &caps, const live::rebal::Hold *h, const FacCols &fc) {
  const auto share = [&](const std::optional<double> &v) { return v && r.market_value.value_or(0) > 0 ? std::optional<double>(*v / *r.market_value) : std::nullopt; };
  if (c >= C_COUNT)
    return static_cast<size_t>(c - C_COUNT) < fc.size() ? fc.rank(static_cast<size_t>(c - C_COUNT), r.code) : std::nullopt;
  switch (c) {
  case C_POS_PCT:
    return r.position_pct;
  case C_CAP: {
    const auto i = caps.find(r.code);
    return i == caps.end() ? std::nullopt : std::optional<double>(i->second);
  }
  case C_DAY_PCT:
    return r.day_pnl_pct;
  case C_DAY:
    return r.day_pnl;
  case C_PNL_PCT:
    return r.pnl_pct;
  case C_PNL:
    return r.pnl;
  case C_MV:
    return r.market_value;
  case C_MARGIN:
    return share(r.margin_value);
  case C_SELLABLE:
    return share(r.sellable_value);
  case C_COLLAT:
    return h ? h->rate : std::nullopt;
  case C_RATIO:
    return h ? h->ratio : std::nullopt;
  default:
    assert(false);
    return std::nullopt;
  }
}

// 表头点选排序 (三态, 不排 = 帧序); 今日清仓恒在后, 空值恒在有值后.
// imgui.ini 存的排序列是列下标, 列表改过后可能落在不可排的列上: 当不排
std::vector<const live::board::Row *> sorted(const live::board::Frame &f, const Caps &caps, const Holds &holds, const FacCols &fc) {
  std::vector<const live::board::Row *> rows;
  for (const live::board::Row &r : f.rows)
    rows.push_back(&r);
  const ImGuiTableSortSpecs *ss = ImGui::TableGetSortSpecs();
  if (!ss || !ss->SpecsCount || col_flags(ss->Specs[0].ColumnIndex) & ImGuiTableColumnFlags_NoSort)
    return rows;
  const int c = ss->Specs[0].ColumnIndex;
  const bool desc = ss->Specs[0].SortDirection == ImGuiSortDirection_Descending;
  const auto hold = [&](const live::board::Row *r) { const auto i = holds.find(r->code); return i == holds.end() ? nullptr : i->second; };
  std::stable_sort(rows.begin(), rows.end(), [&](const live::board::Row *a, const live::board::Row *b) {
    if (a->closed != b->closed)
      return b->closed;
    if (c == C_CODE || c == C_NAME) {
      const std::string &x = c == C_CODE ? a->code : a->name, &y = c == C_CODE ? b->code : b->name;
      return desc ? y < x : x < y;
    }
    const std::optional<double> x = sort_key(*a, c, caps, hold(a), fc), y = sort_key(*b, c, caps, hold(b), fc);
    if (!x || !y)
      return x && !y;
    return desc ? *y < *x : *x < *y;
  });
  return rows;
}

void head_tip(int c, const live::board::Frame &f) {
  switch (c) {
  case C_NAME:
    return tip("名称: 青 = 在当前调仓名单里, 灰 = 今日清仓 / 名单里这次不入的\n名单里未持有的列在表末 (不随排序), 能出的列照持仓出 (可买的有行情: 买入按钮、当日涨跌); "
               "名单股悬停看排名与不补 / 不可买的原因");
  case C_CAP:
    return tip("总市值 [亿元]: 本地库最新收盘 (收盘价 × 总股本); 本地库没有即空");
  case C_FLOW:
    return tip("● 今日成交 · ○ 挂单, 买红卖绿; 悬停看逐笔");
  case C_FIN:
    return tip("R = 融资标的且融资状态正常 (两融条款缓存 ∧ 本地两融明细, 试算未出即空)");
  case C_ORDER: {
    std::string s;
    for (const auto [side, k] : kOrderBtns)
      s += strf("%s%s%s %s", s.empty() ? "" : " · ", live::side_name(side), size_txt(live::kNotionals[k]).c_str(), slip_txt(f.slips[side][k]).c_str());
    return tip("滑点 p = 万分之一, 正 = 成本; 按钮填充 绿 < %.0fp ≤ 黄 < %.0fp ≤ 红, 解锁后点了直接下单\n持仓按占比加权 %s", kSlipOk, kSlipHi, s.c_str());
  }
  case C_DAY:
  case C_DAY_PCT:
    return tip("当日盈亏: 按成交价自算 (毛, 不扣费); 与持仓的今买 / 今卖对不上即空; 名单股的当日%% = 现价 / 昨收 − 1\n"
               "合计行的当日%% = 当日盈亏 / 昨净资产 (现金 + 总市值 − 负债 − 当日盈亏, 信用账户未读即无)");
  case C_PNL:
  case C_PNL_PCT:
    return tip("持仓盈亏: 券商口径, 随现价平移");
  case C_POS_PCT:
  case C_MV:
    return tip("仓位占比 · 总市值; 字色按仓位相对最重的一只, 越轻越灰淡");
  case C_MARGIN:
    return tip("融资部分市值, 占总市值; 悬停看金额");
  case C_SELLABLE:
    return tip("可卖部分市值, 占总市值; 悬停看金额");
  case C_SELL:
    return tip("调仓先卖的拖卖出\n只停在能成单的档: 够起买股数、够最小单元, 整手或连同零股 (零股只能一次卖完), 末档全卖 (按比例卖的卖满不管最小单元)\n"
               "卖 = 按比例: 卖出总 bar 按同一比例分到范围内各只的所选部分, 可再逐只调, 总 bar 随之变\n"
               "卖 = 卖超配: 卖出由试算自定, 滑杆只显示\n"
               "橙 = 本只有融资负债: 担保品卖出的回款先还本只负债 (券商自动), 余下才进现金, 卖后剩下的转为非融资");
  case C_AMT:
    return tip("调仓金额: 现金买, 融资买 / 卖 [万], 买红卖绿, 0 占位; 卖 = 拖到的股数 × 现价\n"
               "名单先融资标的、后其余, 各按排名入选, 等权补齐; 悬停看原因与成本拆分");
  case C_COST:
    return tip("该行各单 (卖与两腿买) 的滑点 + 手续费 [元]; 有单不成或不可买标 ✗ (悬停看原因), 拖了卖出而试算还没回算即 …");
  case C_COLLAT:
    return tip("担保折算率: 非融资部分市值 (及融资部分浮盈) 计入可用保证金的比例; 不在担保品表 = 0 (两融条款, 试算未出即空)");
  case C_RATIO:
    return tip("融资保证金比例: 融资 1 元占用的可用保证金 [元]; 低的先融; 不在标的表即空 (两融条款, 试算未出即空)");
  default:
    return;
  }
}

// 卖出滑杆 (配置里的股数, 拖动即 snap 到能成单的); 本只有融资负债且在卖即标橙 (卖出回款先还它); 悬停看股数
void sell_slider(LiveHub &hub, const live::rebal::Hold &h, bool priv) {
  const live::rebal::Cfg &cfg = hub.in().cfg;
  int64_t n = live::rebal::selling(h, cfg);
  const bool owed = h.debt > 0 && n > 0;
  if (owed) {
    ImGui::PushStyleColor(ImGuiCol_SliderGrab, kHot);
    ImGui::PushStyleColor(ImGuiCol_SliderGrabActive, kHot);
  }
  const bool by_bar = cfg.how == live::rebal::How::Bar;
  ImGui::BeginDisabled(live::rebal::auto_sell(cfg, h.code) || live::rebal::snap(h, cfg.unit, static_cast<double>(h.avail), false, by_bar) == 0 || hub.busy());
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 4);
  const int64_t lo = 0, hi = h.avail;
  if (ImGui::SliderScalar("##sell", ImGuiDataType_S64, &n, &lo, &hi, ""))
    hub.edit_cfg([&, m = live::rebal::snap(h, cfg.unit, static_cast<double>(n), false, by_bar)](live::rebal::Cfg &c) {
      if (m > 0)
        c.sells[h.code] = m;
      else
        c.sells.erase(h.code);
    });
  ImGui::EndDisabled();
  if (owed)
    ImGui::PopStyleColor(2);
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("卖 %lld 股 / 可卖 %lld 股 / 持仓 %lld 股 · 其中非融资 %lld 股%s", static_cast<long long>(n), static_cast<long long>(h.avail),
        static_cast<long long>(h.bal), static_cast<long long>(h.own),
        h.debt > 0 ? strf("\n本只融资负债 %s: 担保品卖出的回款先还它 (券商自动, 负债股数按额同比减), 余下才进现金; 卖后剩下的转为非融资",
                          priv ? kMask : wan(h.debt).c_str())
                         .c_str()
                   : "");
}

// 一行的调仓: 金额 (买成自有 = 现金买 / 买成融资 = 融资买 / 卖)、成本、悬停说明; 持仓行带卖 (h, 拖到 n 股), 名单行带两腿买 (t)
struct Amt {
  double own = 0, fin = 0, sell = 0;
};
struct RowPlan {
  Amt amt;
  double slip = 0, fee = 0;
  bool pending = false, failed = false; // 拖了卖出而试算还没回算 / 有单不成或不可买
  bool owed = false;                    // 卖的这只有融资负债 (回款先还它; 卖额标橙)
  std::string tip;
};
RowPlan row_plan(const live::rebal::Hold *h, int64_t n, const live::rebal::Target *t, bool priv) {
  RowPlan p;
  const auto line = [&](const std::string &s) { p.tip += (p.tip.empty() ? "" : "\n") + s; };
  const auto take = [&](const live::rebal::Order &o) { p.slip += o.slip, p.fee += o.fee; };
  std::vector<std::string> fails;
  if (t) {
    line(strf("名单第 %d", t->rank));
    if (!t->why.empty())
      fails.push_back("不可买: " + t->why);
    else if (!t->skip.empty())
      line("不补: " + t->skip);
    for (const live::rebal::Leg &l : t->legs) {
      const bool fin = l.credit == live::Credit::Margin;
      if (l.order) {
        (fin ? p.amt.fin : p.amt.own) += l.order->amount;
        take(*l.order);
      } else if (!l.skip.empty())
        fails.push_back(strf("%s %s 不成单: %s", fin ? "融买" : "买", priv ? kMask : wan(l.want).c_str(), l.skip.c_str()));
    }
  }
  if (h && n) {
    p.amt.sell = static_cast<double>(n) * h->px;
    p.owed = h->debt > 0;
    if (n != std::min(h->sell, h->avail))
      p.pending = true;
    else if (const std::optional<live::rebal::Order> &o = h->leg.order) {
      take(*o);
      if (p.owed)
        line(strf("卖出回款先还本只融资负债 (券商自动): 预计还 %s / 负债 %s, 余下进现金", priv ? kMask : wan(o->fin).c_str(), priv ? kMask : wan(h->debt).c_str()));
    } else
      fails.push_back(strf("卖 %s 不成单: %s", priv ? kMask : wan(h->leg.want).c_str(), h->leg.skip.c_str()));
  }
  if (p.slip || p.fee)
    line(strf("成本: 滑点 %.0f 元 · 费 %.0f 元", p.slip, p.fee));
  for (const std::string &s : fails)
    line(s);
  p.failed = !fails.empty();
  return p;
}
// 金额格: 现金买,融资买/卖 W, 买红卖绿 (owed = 卖的这只有融资负债: 卖额橙), 0 占位不着色; 全 0 不出. 返回是否悬停
bool amt_cell(const Amt &a, bool priv, bool owed = false) {
  if (!a.own && !a.fin && !a.sell)
    return false;
  if (priv) {
    masked_num();
    return ImGui::IsItemHovered();
  }
  const auto num = [](double v, const ImVec4 &c) { return v ? Seg{c, strf("%.1f", v / 1e4)} : Seg{grey(), "0"}; };
  return right_segs(std::array{num(a.own, side_col(live::kBuy)), Seg{grey(), ","}, num(a.fin, side_col(live::kBuy)), Seg{grey(), "/"},
                               num(a.sell, owed ? kHot : side_col(live::kSell)), Seg{grey(), "W"}});
}
// 金额与成本两格, 悬停出说明; 计入合计
void plan_cells(const RowPlan &p, bool priv, Amt &amt, double &cost) {
  ImGui::TableSetColumnIndex(C_AMT);
  bool hov = amt_cell(p.amt, priv, p.owed);
  ImGui::TableSetColumnIndex(C_COST);
  if (p.pending)
    right(grey(), "…");
  else if (p.slip || p.fee)
    right(strf("%.0f", p.slip + p.fee));
  else if (p.failed)
    right(grey(), "✗");
  hov |= (p.pending || p.slip || p.fee || p.failed) && ImGui::IsItemHovered();
  if (hov && !p.tip.empty())
    tip("%s", p.tip.c_str());
  amt.own += p.amt.own, amt.fin += p.amt.fin, amt.sell += p.amt.sell;
  cost += p.slip + p.fee;
}

void table(const SharedData &data, LiveHub &hub, BoardState &st, const live::board::Frame &f, bool can) {
  const live::Snapshot &s = *hub.board().snap;
  const Flows flows = flows_of(s);
  const std::set<std::string> listed(hub.in().list.codes.begin(), hub.in().list.codes.end());
  const auto &plan = hub.plan().plan;
  Holds holds;
  std::map<std::string, const live::rebal::Target *> tgts;
  Caps caps;
  for (const live::board::Row &r : f.rows)
    add_cap(caps, data, r.code);
  if (plan) {
    for (const live::rebal::Hold &h : plan->holds)
      holds.emplace(h.code, &h);
    for (const live::rebal::Target &t : plan->targets) {
      tgts.emplace(t.code, &t);
      add_cap(caps, data, t.code);
    }
  }
  const auto lookup = [](const auto &m, const std::string &c) { const auto i = m.find(c); return i == m.end() ? nullptr : i->second; };
  const FacCols fc(hub);
  std::vector<const char *> heads(std::begin(kHeads), std::end(kHeads));
  for (const Inputs::Factor::Port &p : hub.in().fac.ports)
    heads.push_back(p.name.c_str());
  if (!begin_fit("##pos", heads, kFlags | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate, st.pos_fit))
    return;
  for (int c = 0; c < static_cast<int>(heads.size()); ++c)
    ImGui::TableSetupColumn(heads[static_cast<size_t>(c)], col_flags(c));
  ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
  for (int c = 0; c < static_cast<int>(heads.size()); ++c) {
    ImGui::TableSetColumnIndex(c);
    if (c >= C_COUNT) {
      sort_head(heads[static_cast<size_t>(c)]);
      if (ImGui::IsItemHovered())
        tip("因子列 %s: 池内分位 ×100 (等权分排, 100 = 最好); 青 = 入场线内, 灰 = 跌出留仓线; 不在其池 / 无分即空\n%s", heads[static_cast<size_t>(c)],
            port_state(hub.score(static_cast<size_t>(c - C_COUNT))).c_str());
      continue;
    }
    if (c != C_ORDER) {
      sort_head(kHeads[c]);
      if (ImGui::IsItemHovered())
        head_tip(c, f);
      continue;
    }
    // 表头只铺底与悬停, 列名与解锁框另画在上面 (TableHeader 之后不能 SameLine)
    const ImVec2 at = ImGui::GetCursorScreenPos();
    ImGui::TableHeader("##order");
    if (ImGui::IsItemHovered())
      head_tip(c, f);
    ImGui::SetCursorScreenPos(at);
    ImGui::TextUnformatted(kHeads[c]);
    ImGui::SameLine();
    ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0, 0));
    ImGui::Checkbox("解锁", &st.armed);
    ImGui::PopStyleVar();
    ImGuiTableColumn &col = ImGui::GetCurrentTable()->Columns[c];
    col.ContentMaxXHeadersIdeal = std::max(col.ContentMaxXHeadersIdeal, ImGui::GetItemRectMax().x);
    if (ImGui::IsItemHovered())
      tip("勾上才下得了单");
  }
  const bool priv = hub.priv();
  double top = 0;
  for (const live::board::Row &r : f.rows)
    top = std::max(top, r.position_pct.value_or(0));
  int held = 0, fin = 0;
  double pos_pct = 0, margin = 0, sellable = 0, cost = 0;
  Amt amt;
  const auto code_cell = [&](const std::string &code) {
    ImGui::TableSetColumnIndex(C_CODE);
    if (ImGui::Selectable(priv ? kMask : code.c_str(), st.sel == code, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap))
      st.sel = code;
  };
  const auto name_cell = [&](const ImVec4 &c, const std::string &name, const RowPlan &rp, bool is_tgt) {
    ImGui::TableSetColumnIndex(C_NAME);
    if (priv)
      masked();
    else
      text_col(c, name);
    if (is_tgt && ImGui::IsItemHovered())
      tip("%s", rp.tip.c_str());
  };
  const auto cap_cell = [&](const std::string &code) {
    ImGui::TableSetColumnIndex(C_CAP);
    const auto i = caps.find(code);
    if (i == caps.end())
      return;
    if (priv)
      masked_num();
    else
      right(strf("%.0f", i->second));
  };
  const auto pnl_cell = [&](int c, const std::optional<double> &v, const std::string &s) {
    ImGui::TableSetColumnIndex(c);
    if (priv && v)
      masked_num();
    else
      pnl_opt(v, s);
  };
  const auto pct_txt = [](const std::optional<double> &v) { return v ? strf("%+.2f", *v) : ""; };
  const auto terms_cells = [&](const std::optional<double> &rate, const std::optional<double> &ratio) {
    ImGui::TableSetColumnIndex(C_COLLAT);
    text_opt(rate, "%.2f");
    ImGui::TableSetColumnIndex(C_RATIO);
    text_opt(ratio, "%.2f");
  };
  const auto fac_cells = [&](const std::string &code) {
    for (size_t k = 0; k < fc.size(); ++k) {
      ImGui::TableSetColumnIndex(C_COUNT + static_cast<int>(k));
      fac_cell(fc, k, code);
    }
  };
  for (const live::board::Row *p : sorted(f, caps, holds, fc)) {
    const live::board::Row &r = *p;
    ImGui::TableNextRow();
    ImGui::PushID(r.code.c_str());
    held += !r.closed;
    pos_pct += r.position_pct.value_or(0);
    margin += r.margin_value.value_or(0);
    sellable += r.sellable_value.value_or(0);
    const double mv = r.market_value.value_or(0);
    const live::rebal::Hold *h = lookup(holds, r.code);
    const live::rebal::Target *t = lookup(tgts, r.code);
    const RowPlan rp = row_plan(h, h ? live::rebal::selling(*h, hub.in().cfg) : 0, t, priv);

    code_cell(r.code);
    const ImVec4 wc = weight_col(r.position_pct, top);
    ImGui::TableSetColumnIndex(C_POS_PCT);
    if (r.position_pct)
      right(wc, strf("%.2f", *r.position_pct));
    cap_cell(r.code);
    name_cell(r.closed ? grey() : listed.count(r.code) ? kAcc
                                                       : ImGui::GetStyleColorVec4(ImGuiCol_Text),
              r.name, rp, t != nullptr);
    ImGui::TableSetColumnIndex(C_FLOW);
    flow_cell(flows, r.code, priv);
    ImGui::TableSetColumnIndex(C_FIN);
    if (h && h->financeable) {
      text_col(kHot, "R");
      ++fin;
    }
    ImGui::TableSetColumnIndex(C_ORDER);
    order_cell(hub, st, r, can);
    pnl_cell(C_DAY_PCT, r.day_pnl_pct, pct_txt(r.day_pnl_pct));
    pnl_cell(C_DAY, r.day_pnl, r.day_pnl ? wan_pnl(*r.day_pnl) : "");
    pnl_cell(C_PNL_PCT, r.pnl_pct, pct_txt(r.pnl_pct));
    pnl_cell(C_PNL, r.pnl, r.pnl ? wan_pnl(*r.pnl) : "");
    ImGui::TableSetColumnIndex(C_MV);
    if (r.market_value && priv)
      masked_num();
    else if (r.market_value)
      right(wc, wan(mv));
    ImGui::TableSetColumnIndex(C_MARGIN);
    bar(r.margin_value, mv, kHot);
    ImGui::TableSetColumnIndex(C_SELLABLE);
    bar(r.sellable_value, mv, kAcc);
    if (h) {
      ImGui::TableSetColumnIndex(C_SELL);
      sell_slider(hub, *h, priv);
    }
    plan_cells(rp, priv, amt, cost);
    if (h)
      terms_cells(h->rate, h->ratio);
    fac_cells(r.code);
    ImGui::PopID();
  }
  // 名单里未持有的: 恒在表末, 按排名; 有行情的 (可买的) 照持仓出买入按钮与当日涨跌
  std::set<std::string> in_frame;
  for (const live::board::Row &r : f.rows)
    in_frame.insert(r.code);
  const std::shared_ptr<const live::Quotes> &quotes = hub.board().quotes;
  assert(quotes && "帧出了即有行情");
  if (plan)
    for (const live::rebal::Target &t : plan->targets) {
      if (in_frame.count(t.code))
        continue;
      ImGui::TableNextRow();
      ImGui::PushID(t.code.c_str());
      const RowPlan rp = row_plan(nullptr, 0, &t, priv);
      code_cell(t.code);
      cap_cell(t.code);
      name_cell(rp.amt.own || rp.amt.fin ? kAcc : grey(), t.name, rp, true);
      ImGui::TableSetColumnIndex(C_FLOW);
      flow_cell(flows, t.code, priv);
      ImGui::TableSetColumnIndex(C_FIN);
      if (t.financeable && t.why.empty())
        text_col(kHot, "R");
      if (const auto q = quotes->find(t.code); t.why.empty() && q != quotes->end()) {
        const live::board::Row r = live::board::quoted(t.code, t.name, q->second);
        ImGui::TableSetColumnIndex(C_ORDER);
        order_cell(hub, st, r, can);
        pnl_cell(C_DAY_PCT, r.day_pnl_pct, pct_txt(r.day_pnl_pct));
      }
      plan_cells(rp, priv, amt, cost);
      terms_cells(t.rate, t.ratio);
      fac_cells(t.code);
      ImGui::PopID();
    }
  ImGui::TableNextRow();
  ImGui::TableSetColumnIndex(C_CODE);
  ImGui::TextUnformatted("合计");
  ImGui::Text("%d 只", held);
  ImGui::TableSetColumnIndex(C_POS_PCT);
  right(strf("%.2f", pos_pct));
  ImGui::TableSetColumnIndex(C_FLOW);
  if (priv)
    masked();
  else {
    ImGui::Text("●%zu", s.fills.rows.size());
    ImGui::Text("○%zu", s.pends.list.size());
  }
  ImGui::TableSetColumnIndex(C_FIN);
  if (hub.plan().plan)
    text_col(kHot, std::to_string(fin));
  if (f.synced) {
    ImGui::TableSetColumnIndex(C_DAY_PCT);
    const double ret = f.day_pnl / (s.acct.cash + f.market_value - s.acct.debt - f.day_pnl) * 100;
    right(tint(ret, 0), strf("%+.2f", ret));
  }
  ImGui::TableSetColumnIndex(C_DAY);
  if (f.synced)
    right(tint(f.day_pnl, 0), priv ? std::string(kMask) : wan_pnl(f.day_pnl));
  else if (priv)
    masked_num();
  else {
    text_col(kRed, "不全");
    if (ImGui::IsItemHovered())
      tip("成交与持仓今买 / 今卖对不上, 当日盈亏不全 (点刷新)");
  }
  ImGui::TableSetColumnIndex(C_PNL);
  if (priv)
    masked_num();
  else
    right(tint(f.pnl, 0), wan_pnl(f.pnl));
  ImGui::TableSetColumnIndex(C_MV);
  if (priv)
    masked_num();
  else
    right(wan(f.market_value));
  ImGui::TableSetColumnIndex(C_MARGIN);
  bar(margin, f.market_value, kHot);
  ImGui::TableSetColumnIndex(C_SELLABLE);
  bar(sellable, f.market_value, kAcc);
  ImGui::TableSetColumnIndex(C_AMT);
  amt_cell(amt, priv);
  if (cost) {
    ImGui::TableSetColumnIndex(C_COST);
    right(strf("%.0f", cost));
  }
  end_fit(heads, st.pos_fit);
}

// 事务日志: 落盘文件 + 留给页面的尾巴, 跟到底
void journal(LiveHub &hub, bool priv) {
  const auto &t = hub.task();
  if (!t)
    return;
  if (!ImGui::CollapsingHeader("事务日志"))
    return;
  ImGui::TextDisabled("%s", t->file.c_str());
  ImGui::BeginChild("##log", ImVec2(0, ImGui::GetTextLineHeightWithSpacing() * 12), ImGuiChildFlags_Borders);
  for (const LogLine &l : t->log)
    if (priv)
      ImGui::TextDisabled("%8.2f %s %s", l.t, l.kind.c_str(), kMask);
    else
      ImGui::Text("%8.2f %s %s", l.t, l.kind.c_str(), l.text.c_str());
  if (ImGui::GetScrollY() >= ImGui::GetScrollMaxY())
    ImGui::SetScrollHereY(1.0f);
  ImGui::EndChild();
}

// 右栏: 选中行 (持仓或名单股) 的行情图
void chart(SharedData &data, Quote::QuoteHub &quote, BoardState &st, bool priv) {
  if (!data.task_state.database.asset_info_ready)
    return ImGui::TextDisabled("行情图要本地资产库就绪 (见 Database)");
  quote.frame(data);
  const std::vector<std::string> &codes = data.asset_info.codes;
  const std::optional<uint32_t> id = st.sel.empty() ? std::nullopt : id_of(data, st.sel);
  Market::Want(quote, st.stock, id ? *id : Quote::Ref::kNone);
  std::string title;
  if (const uint32_t k = st.stock.shown; k != Quote::Ref::kNone) {
    assert(k < codes.size());
    const StockInfo *info = k < data.asset_info.stocks.size() ? data.asset_info.find(k) : nullptr;
    title = priv ? kMask : (info && !info->name.empty() ? info->name : std::string("-")) + "  " + codes[k];
  }
  Market::RenderStockPanel(quote, st.stock, title);
}

} // namespace

void RenderTabBoard(SharedData &data, LiveHub &hub, Quote::QuoteHub &quote, BoardState &st) {
  assert(hub.connected());
  if (hub.in().cfg.fee != data.config.fee) // 调仓试算的费率 = 系统配置 (同一份费率表)
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.fee = data.config.fee; });
  const BoardView &v = hub.board();
  std::set<std::string> held;
  if (v.frame)
    for (const live::board::Row &r : v.frame->rows)
      held.insert(r.code);

  const float w = ImGui::GetContentRegionAvail().x;
  ImGui::BeginChild("##board_left", ImVec2(w * st.split, 0), ImGuiChildFlags_None, ImGuiWindowFlags_HorizontalScrollbar);
  ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kFontScale);
  const float em = ImGui::GetFontSize();
  ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(em * 0.4f, em * 0.15f));
  ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(em * 0.3f, em * 0.05f));
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(em * 0.3f, em * 0.08f));
  groups(hub, st);
  info_line(hub, held);
  if (v.frame)
    table(data, hub, st, *v.frame, st.armed && !hub.busy());
  journal(hub, hub.priv());
  ImGui::PopStyleVar(3);
  ImGui::PopFont();
  ImGui::EndChild();
  ImGui::SameLine();
  ImGui::BeginChild("##board_right", ImVec2(0, 0), ImGuiChildFlags_Borders);
  chart(data, quote, st, hub.priv());
  ImGui::EndChild();
  confirm_run(hub, st);
  confirm_repay(hub, st);
}

} // namespace GUI::Live
