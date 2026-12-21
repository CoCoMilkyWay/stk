#include "live/gui/TabBoard.hpp"

#include "data/fundamental/Axis.hpp"
#include "features/pool/Spec.hpp" // 池的显示名 (子池表的别名)
#include "kit/Kit.hpp"
#include "kit/Palette.hpp"
#include "kit/Sheet.hpp"   // sheet_sort / sheet_order: 持仓表的表头排序
#include "live/Attrib.hpp" // split: 归属的一帧
#include "state/SharedData.hpp"

#include "imgui.h"
#include "imgui_internal.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <set>
#include <span>
#include <unordered_map>
#include <vector>

namespace live::gui {

namespace {

using base::strf;
using Bal = live::rebal::Bal;
using K = app::Focus::Kind;
using U = app::Focus::Use;

const ImVec4 kGreen = kit::kDn, kRed = kit::kUp, kHot = kit::kStratCol, kAcc = kit::theme::kAcc;
inline ImVec4 side_col(int s) { return s > 0 ? kRed : kGreen; } // 买红卖绿
inline ImVec4 gray() { return ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled); }
inline ImVec4 text() { return ImGui::GetStyleColorVec4(ImGuiCol_Text); }
// 因子色 (摊平序循环) / 持仓条的两段与竖线
constexpr std::array<ImVec4, 8> kFactorCols{ImVec4(0.35f, 0.65f, 1.00f, 1.f), ImVec4(0.97f, 0.47f, 0.73f, 1.f), ImVec4(0.49f, 0.91f, 0.53f, 1.f),
                                            ImVec4(1.00f, 0.65f, 0.34f, 1.f), ImVec4(0.82f, 0.66f, 1.00f, 1.f), ImVec4(0.34f, 0.83f, 0.87f, 1.f),
                                            ImVec4(0.89f, 0.70f, 0.26f, 1.f), ImVec4(1.00f, 0.48f, 0.45f, 1.f)};
inline ImVec4 factor_col(size_t k) { return kFactorCols[k % kFactorCols.size()]; }
constexpr ImVec4 kZoneIn(0.49f, 0.52f, 0.58f, 1.f), kZoneKeep(0.29f, 0.32f, 0.38f, 1.f), kTick(0.60f, 0.63f, 0.68f, 1.f);

constexpr ImGuiTableFlags kFlags = kit::kSheetFlags | ImGuiTableFlags_NoHostExtendX;
constexpr size_t kOrderLines = 2; // 下单组的状态行: 最近几单
constexpr size_t kCardRows = 14;  // 悬停卡逐只列至多几只

std::string slip_text(const std::optional<double> &v) { return v ? strf("%.1fp", *v) : "-"; }
std::optional<ImVec4> slip_col(const std::optional<double> &v) {
  if (!v)
    return std::nullopt;
  return *v < kSlipOk ? kGreen : *v < kSlipHi ? kHot
                                              : kRed;
}

std::string size_text(double n) { return base::fin("%.0fW", n, 1e-4); } // 下单额 (整万)
std::string pc(double v) { return strf(std::abs(v) < 0.1 ? "%.1f%%" : "%.0f%%", v * 100); }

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
  bool hover = false;
  for (size_t i = 0; i < segs.size(); ++i) {
    if (i)
      ImGui::SameLine(0, 0);
    ImGui::TextColored(segs[i].first, "%s", segs[i].second.c_str());
    hover |= ImGui::IsItemHovered();
  }
  win->DC.CursorMaxPos.x = std::max(max0, x0 + std::ceil(w));
  return hover;
}
bool right(const ImVec4 &c, const std::string &s) { return right_segs(std::array{Seg{c, s}}); }
bool right(const std::string &s) { return right(text(), s); }
void masked() { ImGui::TextDisabled("%s", app::kMask); } // 隐私下遮住的格: 不出悬停提示
void masked_num() { right(gray(), app::kMask); }
std::string sec_text(const live::Sec &s, bool priv) { return priv ? app::kMask : s.code + " " + s.name; }
// 快照里的一只 (券商名) 换本地简称
std::string sec_text(const app::LiveHub &hub, const live::Sec &s) { return hub.priv() ? app::kMask : s.code + " " + hub.name_of(s.code, s.name); }
std::string name_text(const app::LiveHub &hub, const std::string &code) { return hub.priv() ? app::kMask : hub.name_of(code, code); }
std::string money(const app::LiveHub &hub, double v) { return hub.priv() ? app::kMask : live::app::wan(v); }

// 仓位轻重的字色: 占比相对截面最重的一只, 越轻越灰淡
ImVec4 weight_col(const std::optional<double> &w, double top) {
  const float f = w && top > 0 ? static_cast<float>(std::clamp(*w / top, 0.0, 1.0)) : 0.f;
  ImVec4 lo = gray();
  lo.w *= 0.6f;
  return ImLerp(lo, text(), f);
}

// ---------- 一帧的资金视图 ----------

// 归属的一帧 (live::attrib::split: 账户 · 持仓现价与融资占比 · 各池 / 池外的未分配 · 锁仓 · 池外现金; 没读到快照 = 空的一帧) + 页面的派生:
//   摊平的因子与各自的目标 (试算对得上即其目标, 否则理论) · 试算
struct View : live::attrib::Split {
  std::vector<app::FactorAt> fs;
  std::vector<const Bal *> tgt; // [因子]
  const live::rebal::Plan *plan = nullptr;
  // 持仓的取快照现价, 其余取行情
  double price(const std::string &c, const app::LiveHub &hub) const {
    if (const auto i = prices.find(c); i != prices.end())
      return i->second;
    const auto &q = hub.board().quotes;
    const auto j = q ? q->find(c) : live::Quotes::const_iterator{};
    return q && j != q->end() ? j->second.price : 0;
  }
  // 一份未分配 (池名, 空 = 池外) 的市值
  double free_mv(const std::string &home, const app::LiveHub &hub) const {
    double mv = 0;
    for (const auto &[c, n] : free_in(home))
      mv += static_cast<double>(n) * price(c, hub);
    return mv;
  }
  // c 的未分配: 各处之和 / 所在的那份 (先池后池外; 没有 = 空)
  int64_t free_at(const std::string &c) const {
    int64_t n = 0;
    for (const auto &[home, b] : free)
      if (const auto i = b.find(c); i != b.end())
        n += i->second;
    return n;
  }
  std::string home(const std::string &c) const {
    for (const auto &[h, b] : free)
      if (!h.empty() && b.contains(c))
        return h;
    return {};
  }
};
int64_t at(const Bal &b, const std::string &c) {
  const auto i = b.find(c);
  return i == b.end() ? 0 : i->second;
}
View view_of(const app::LiveHub &hub) {
  View v;
  v.fs = app::flat(hub.fund());
  const app::PlanView &pv = hub.plan();
  v.plan = pv.plan ? &*pv.plan : nullptr;
  const bool ok = v.plan && v.plan->tgt.size() == v.fs.size();
  for (size_t k = 0; k < v.fs.size(); ++k)
    v.tgt.push_back(ok ? &v.plan->tgt[k] : &v.fs[k].factor->theo);
  if (const live::Snapshot *s = hub.snapshot().get())
    static_cast<live::attrib::Split &>(v) = live::attrib::split(*s, app::books(hub.fund()), hub.in().cfg.lock);
  return v;
}

bool focused(const app::LiveHub &hub, K k, const std::string &id = {}) {
  const app::Focus &f = hub.in().focus;
  return f.kind == k && f.id == id;
}
void focus(app::LiveHub &hub, TabBoardState &st, K k, const std::string &id = {}) {
  if (k == K::Stock)
    st.sel = id;
  hub.set_focus({k, id});
}
// 池的显示名: 子池表的别名 (头一回用到即查表); 不在表里 = 池名, 空组合的池 = (空)
const std::string &pool_name(TabBoardState &st, const std::string &name) {
  if (!st.pools.contains(name)) {
    const std::vector<features::pool::Spec> ps = features::pool::load_pools();
    const std::vector<std::string> al = features::pool::aliases(ps);
    for (size_t i = 0; i < ps.size(); ++i)
      st.pools.emplace(features::pool::code(ps[i]), al[i]);
    st.pools.emplace(name, name.empty() ? std::string("(空)") : name);
  }
  return st.pools.at(name);
}
// 范围的名字 (执行旁注 / 确认框)
std::string focus_name(const app::LiveHub &hub, TabBoardState &st) {
  const app::Focus &f = hub.in().focus;
  switch (f.kind) {
  case K::Account:
    return "全账户";
  case K::Pool:
    return "池 " + pool_name(st, f.id);
  case K::Strat:
    return "策略 " + f.id;
  case K::Factor:
    if (const app::Fund::Factor *a = app::path_of(hub.fund(), f).factor)
      return "因子 " + hub.info(*a).name;
    return "因子";
  case K::Stock:
    return "本只 " + name_text(hub, f.id);
  case K::Free:
    return f.id.empty() ? "池外未分配" : pool_name(st, f.id) + " 未分配";
  case K::Lock:
    return "锁仓";
  }
  return {};
}

// ---------- 仓位总览 ----------

// 实心小圆点 (行内, 占一个字高)
void dot(const ImVec4 &c) {
  const float h = ImGui::GetTextLineHeight();
  const ImVec2 p = ImGui::GetCursorScreenPos();
  ImGui::Dummy(ImVec2(h * 0.6f, h));
  ImGui::GetWindowDrawList()->AddCircleFilled(ImVec2(p.x + h * 0.25f, p.y + h * 0.5f), h * 0.22f, ImGui::GetColorU32(c));
}
// 一块的头 (池 / 策略 / 未分配): 整行可点 (选中由块的白边表示; row = 块里的一行, 选中即自描白边), 名在左、占比段在右; 返回是否悬停
bool box_head(app::LiveHub &hub, TabBoardState &st, K kind, const std::string &id, const std::string &name, const ImVec4 &col, std::span<const Seg> segs, bool row = false) {
  const ImVec2 p = ImGui::GetCursorScreenPos();
  if (ImGui::Selectable(strf("##h%d|%s", static_cast<int>(kind), id.c_str()).c_str(), false, ImGuiSelectableFlags_AllowOverlap))
    focus(hub, st, kind, id);
  const bool hover = ImGui::IsItemHovered();
  if (row && focused(hub, kind, id))
    kit::outline();
  ImGui::SetCursorScreenPos(p);
  text_col(col, name);
  ImGui::SameLine();
  right_segs(segs);
  return hover;
}
// 选中一只时描青框 / 在本次范围内 (选中池 / 策略 / 因子) 的左缘青竖条
void mark(bool hl, bool on) {
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const ImVec2 a = ImGui::GetItemRectMin(), b = ImGui::GetItemRectMax();
  if (hl)
    dl->AddRect(a, b, ImGui::GetColorU32(kAcc));
  if (on)
    dl->AddRectFilled(a, ImVec2(a.x + 2, b.y), ImGui::GetColorU32(kAcc));
}

// 因子 k 的各只 (理论 ∪ 目标), 按池内排名降序; 无排名的在后
struct Pick {
  std::string code;
  std::optional<float> pct;
  int64_t theo = 0, tgt = 0;
};
std::vector<Pick> picks_of(const app::LiveHub &hub, const View &v, size_t k) {
  const app::FactorAt &a = v.fs[k];
  std::set<std::string> codes;
  for (const auto &[c, n] : a.factor->theo)
    codes.insert(c);
  for (const auto &[c, n] : *v.tgt[k])
    codes.insert(c);
  std::vector<Pick> out;
  for (const std::string &c : codes)
    out.push_back({c, hub.pct(a, c), at(a.factor->theo, c), at(*v.tgt[k], c)});
  std::ranges::sort(out, [](const Pick &x, const Pick &y) { return x.pct.value_or(-1) > y.pct.value_or(-1); });
  return out;
}
std::string rank_text(const std::optional<float> &p) { return p ? strf("前 %.0f%%", std::max(1.0f, (1 - *p) * 100)) : "无分"; }
const char *act_text(const Pick &p) { return !p.theo ? "新进" : !p.tgt       ? "卖出"
                                                            : p.tgt > p.theo ? "加"
                                                            : p.tgt < p.theo ? "减"
                                                                             : ""; }

// 持仓条 (见头注): 横 = 池内排名 (左端最前), 亮段进线内 · 暗段到出线 · 小竖线进 / 出线, 每只一个圈; exp = 按目标
void factor_bar(const View &v, const std::vector<Pick> &ps, const app::Fund::Factor &f, const ImVec4 &col, bool exp) {
  const float h = ImGui::GetTextLineHeight(), w = std::max(ImGui::GetContentRegionAvail().x, h * 4);
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::Dummy(ImVec2(w, h));
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const float cy = p0.y + h / 2, th = std::max(2.f, h * 0.22f), r = h * 0.2f;
  const auto X = [&](double top) { return p0.x + static_cast<float>(top) * w; }; // 池内前 top 处
  const auto seg = [&](double a, double b, const ImVec4 &c) { dl->AddRectFilled(ImVec2(X(a), cy - th / 2), ImVec2(X(b), cy + th / 2), ImGui::GetColorU32(c)); };
  seg(0, 1, ImGui::GetStyleColorVec4(ImGuiCol_FrameBg));
  seg(0, f.in(), kZoneIn);
  seg(f.in(), f.out(), kZoneKeep);
  for (const double t : {f.in(), f.out()})
    dl->AddLine(ImVec2(X(t), cy - h * 0.4f), ImVec2(X(t), cy + h * 0.4f), ImGui::GetColorU32(kTick));
  // 自左 (排名前) 往右排, 与上一个挨得近即上下错开
  float prev = -1e9f;
  int lane = 0;
  for (auto it = ps.begin(); it != ps.end() && it->pct; ++it) {
    const Pick &p = *it;
    const float x = X(1 - *p.pct);
    lane = x - prev < 2 * r ? (lane == 1 ? -1 : 1) : 0;
    prev = x;
    const ImVec2 c(x, cy + static_cast<float>(lane) * r * 1.1f);
    const bool held = (exp ? p.tgt : p.theo) > 0;
    ImVec4 fill = col;
    if (held && !exp && !p.tgt)
      fill.w = 0.35f;
    if (held) {
      dl->AddCircleFilled(c, r, ImGui::GetColorU32(fill));
      if (v.fin_of(p.code) > 0)
        dl->AddCircle(c, r, ImGui::GetColorU32(kHot), 0, 2.f);
    } else if (p.tgt > 0) {
      dl->AddCircle(c, r - 0.5f, ImGui::GetColorU32(col), 0, 1.5f);
    }
  }
}

// 因子 k 此刻的实际权重 = 理论持股 (exp = 试算的目标) 的市值占总资产; 目标权重 = 策略内等权 (FactorAt::share), 不可配
double actual(const app::LiveHub &hub, const View &v, size_t k, bool exp) {
  double mv = 0;
  for (const auto &[c, n] : exp ? *v.tgt[k] : v.fs[k].factor->theo)
    mv += static_cast<double>(n) * v.price(c, hub);
  return v.account.assets > 0 ? mv / v.account.assets : 0;
}

// 因子行: 名 · 实际权重 · 持仓条 · 持有 / 满仓 · 年换手; 整行可点, 各格悬停各一张卡
void factor_row(app::LiveHub &hub, TabBoardState &st, const View &v, size_t k) {
  const app::FactorAt &a = v.fs[k];
  const app::Fund::Factor &f = *a.factor;
  const app::LiveHub::FactorInfo info = hub.info(f);
  const app::Inputs::Book *book = hub.in().book(f.key);
  const int cap = book ? book->cap : 0;
  const double share = a.share(), money_f = share * v.account.assets, act = actual(hub, v, k, st.exp);
  const std::vector<Pick> ps = picks_of(hub, v, k);
  const auto held = std::ranges::count_if(ps, [&](const Pick &p) { return (st.exp ? p.tgt : p.theo) > 0; });
  const ImVec4 col = factor_col(k);
  const app::Focus &fo = hub.in().focus;

  ImGui::TableNextRow();
  ImGui::TableSetColumnIndex(0);
  const ImVec2 p = ImGui::GetCursorScreenPos();
  if (ImGui::Selectable(("##f" + f.key).c_str(), false, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap))
    focus(hub, st, K::Factor, f.key);
  if (focused(hub, K::Factor, f.key))
    kit::outline();
  mark(fo.kind == K::Stock && std::ranges::any_of(ps, [&](const Pick &x) { return x.code == fo.id; }), (fo.kind == K::Pool || fo.kind == K::Strat) && app::in_scope(fo, U::Rebal, a));
  ImGui::SetCursorScreenPos(p);
  dot(col);
  ImGui::SameLine(0, 0);
  ImGui::TextUnformatted(info.name.c_str());
  if (ImGui::IsItemHovered()) {
    kit::Card c{.title = info.name};
    c.note(strf("%s · %s · %s", std::filesystem::path(f.e.file).stem().string().c_str(), alpha::engine::factor_level(f.e.lv).name, std::string(hold_token(f.e.hold)).c_str()));
    if (!info.note.empty())
      c.note(info.note);
    c.show();
  }
  ImGui::TableSetColumnIndex(1);
  if (right(pc(act)))
    kit::Card{.title = "实际 " + pc(act) + " · 目标 " + pc(share)}
        .row("实际市值", money(hub, act * v.account.assets))
        .row("目标资金", money(hub, money_f))
        .row("每只", cap ? money(hub, money_f / cap) : "—")
        .note(strf("策略内等权 1/%zu (不可配); 实际 = 理论持股的市值", a.strat->facs.size()))
        .show();
  // 持仓条 / 持有数同一张卡: 进出线 + 逐只排名与本次动作
  const auto hold_card = [&] {
    kit::Card c{.title = strf("持有 %d / 满仓 %s", static_cast<int>(held), cap ? std::to_string(cap).c_str() : "—")};
    c.row("进线", "前 " + pc(f.in())).row("出线", "前 " + pc(f.out()));
    if (const std::set<std::string> *m = hub.in().pool(a.pool->name))
      c.row("池", strf("%zu 只", m->size()));
    for (size_t j = 0; j < std::min(ps.size(), kCardRows); ++j) {
      const Pick &x = ps[j];
      c.row(name_text(hub, x.code), rank_text(x.pct) + (*act_text(x) ? std::string(" · ") + act_text(x) : "") + (x.theo && v.fin_of(x.code) > 0 ? " · 融" : ""));
    }
    if (ps.size() > kCardRows)
      c.note(strf("另 %zu 只", ps.size() - kCardRows));
    c.show();
  };
  ImGui::TableSetColumnIndex(2);
  factor_bar(v, ps, f, col, st.exp);
  if (ImGui::IsItemHovered())
    hold_card();
  ImGui::TableSetColumnIndex(3);
  if (right_segs(std::array{Seg{text(), std::to_string(held)}, Seg{gray(), cap ? strf("/%d", cap) : std::string("/—")}}))
    hold_card();
  ImGui::TableSetColumnIndex(4);
  if (right_segs(std::array{Seg{text(), info.turn ? strf("%.0f", *info.turn) : std::string("—")}, Seg{gray(), "x"}})) {
    kit::Card c{.title = info.turn ? strf("预期年换手 %.0f 倍", *info.turn) : std::string("年换手读不到")};
    c.note(strf("回测缓冲本 (进前 %s · 出前 %s) 的单边换手", pc(f.in()).c_str(), pc(f.out()).c_str()));
    if (info.turn)
      c.row("年成本约", pc(*info.turn * 0.002)).note("按单边 20bp");
    c.show();
  }
}

// 策略的自有 / 融资 / 现金: 各因子理论持股按持仓的融资占比拆, 现金 = 资金高出持仓的
kit::Card money_card(const app::LiveHub &hub, const View &v, const std::string &title, const std::function<bool(const app::FactorAt &)> &in) {
  double own = 0, fin = 0, cash = 0, all = 0;
  for (const app::FactorAt &a : v.fs) {
    if (!in(a))
      continue;
    double mv = 0, f = 0;
    for (const auto &[c, n] : a.factor->theo) {
      const double x = static_cast<double>(n) * v.price(c, hub);
      mv += x, f += x * v.fin_of(c);
    }
    const double m = a.share() * v.account.assets;
    own += mv - f, fin += f, cash += std::max(0.0, m - mv), all += m;
  }
  return kit::Card{.title = title}.row("资金", money(hub, all)).row("自有", money(hub, own)).row("融资", money(hub, fin)).row("现金", money(hub, cash));
}

// 一份未分配 (池 home 的 / 空 = 池外的): 只数 · 持仓占比 + 池: 留的份额 (池资金里没分给策略的, 未分配超出标橙) ⇄ 池外: 池外现金, 悬停逐只; 选中即调仓范围
void free_row(app::LiveHub &hub, TabBoardState &st, const View &v, const std::string &home, double share) {
  const Bal &free = v.free_in(home);
  const double held = v.account.assets > 0 ? v.free_mv(home, hub) / v.account.assets : 0;
  const bool over = !home.empty() && held > share + 1e-9;
  const Seg segs[] = {{text(), pc(held)}, {over ? kHot : gray(), (home.empty() ? " 现金 " : " 份额 ") + pc(share)}};
  const std::string name = (home.empty() ? std::string("池外未分配") : std::string("未分配")) + strf(" %zu 只", free.size());
  if (box_head(hub, st, K::Free, home, name, gray(), segs, !home.empty())) {
    kit::Card c{.title = (home.empty() ? std::string("池外") : pool_name(st, home)) + " 未分配 · 调仓不动"};
    c.note(home.empty() ? "不在任何池 (进了池的成分即随对账归池)" : "池持有里没被本池因子认领的 (不在缓冲带内 / 槽已满); 仍算池资金");
    c.row("持仓", pc(held));
    if (home.empty())
      c.row("池外现金", money(hub, v.out_cash));
    else
      c.row(over ? "留的份额 (超出)" : "留的份额", pc(share));
    size_t j = 0;
    for (const auto &[x, n] : free)
      if (j++ < kCardRows)
        c.row(name_text(hub, x), money(hub, static_cast<double>(n) * v.price(x, hub)) + (v.fin_of(x) > 0 ? " · 融" : ""));
    if (free.size() > kCardRows)
      c.note(strf("另 %zu 只", free.size() - kCardRows));
    c.show();
  }
  const app::Focus &fo = hub.in().focus;
  mark(fo.kind == K::Stock && free.contains(fo.id), false);
}

void strat_box(app::LiveHub &hub, TabBoardState &st, const View &v, const live::app::Fund::Pool &p, const live::app::Fund::Strat &s) {
  ImGui::PushID(s.name.c_str());
  begin_box("##strat", kit::Tone::Light, focused(hub, K::Strat, s.name));
  const Seg head[] = {{text(), pc(p.e * s.e)}};
  if (box_head(hub, st, K::Strat, s.name, s.why.empty() ? s.name : s.name + " ✗", s.why.empty() ? text() : kRed, head)) {
    kit::Card c = money_card(hub, v, s.name, [&](const app::FactorAt &a) { return a.strat == &s; });
    if (!s.why.empty())
      c.note("不可实盘: " + s.why);
    c.show();
  }
  if (ImGui::BeginTable("##facs", 5, ImGuiTableFlags_SizingFixedFit)) {
    const float em = ImGui::GetFontSize();
    ImGui::TableSetupColumn("##name", ImGuiTableColumnFlags_WidthStretch, 1.0f);
    ImGui::TableSetupColumn("##pct", ImGuiTableColumnFlags_WidthFixed, em * 2.6f);
    ImGui::TableSetupColumn("##bar", ImGuiTableColumnFlags_WidthStretch, 1.6f);
    ImGui::TableSetupColumn("##n", ImGuiTableColumnFlags_WidthFixed, em * 2.2f);
    ImGui::TableSetupColumn("##turn", ImGuiTableColumnFlags_WidthFixed, em * 2.2f);
    // 列头: 标明持仓条的方向
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(1);
    right(gray(), "占比");
    ImGui::TableSetColumnIndex(2);
    ImGui::TextDisabled("多头 ←");
    ImGui::SameLine();
    right(gray(), "→ 空头");
    if (ImGui::IsItemHovered())
      kit::tip("池内排名: 左端排名最前 (多头), 右端最后");
    ImGui::TableSetColumnIndex(3);
    right(gray(), "持有");
    ImGui::TableSetColumnIndex(4);
    right(gray(), "换手");
    for (size_t k = 0; k < v.fs.size(); ++k)
      if (v.fs[k].strat == &s)
        factor_row(hub, st, v, k);
    ImGui::EndTable();
  }
  ImGui::EndChild();
  ImGui::PopID();
}

void pool_box(app::LiveHub &hub, TabBoardState &st, const View &v, const live::app::Fund::Pool &p) {
  begin_box("##pool", kit::Tone::Mid, focused(hub, K::Pool, p.name));
  const Seg head[] = {{text(), pc(p.e)}};
  if (box_head(hub, st, K::Pool, p.name, pool_name(st, p.name), kAcc, head)) {
    kit::Card c = money_card(hub, v, pool_name(st, p.name), [&](const app::FactorAt &a) { return a.pool == &p; });
    c.note(p.name + "\n池资金 = 持有 (黏性) + 池现金 (默认黏性)");
    c.row("池资金", money(hub, p.e * v.account.assets)).row("池现金", money(hub, p.cash));
    if (const std::set<std::string> *m = hub.in().pool(p.name))
      c.row("只数", strf("%zu", m->size()));
    c.show();
  }
  for (const live::app::Fund::Strat &s : p.strats)
    strat_box(hub, st, v, p, s);
  free_row(hub, st, v, p.name, p.e * std::max(0.0, p.idle()));
  ImGui::EndChild();
}

// 锁仓一块 (侧栏, 有锁仓才出): 只数 · 占总资产, 悬停逐只; 点 = 选中 (看各只、逐只解锁); 调仓不动
void lock_box(app::LiveHub &hub, TabBoardState &st, const View &v) {
  if (v.locks.empty())
    return;
  double mv = 0;
  for (const std::string &c : v.locks)
    mv += static_cast<double>(hub.snapshot()->positions.find(c)->balance) * v.price(c, hub);
  begin_box("##lock", kit::Tone::Mid, focused(hub, K::Lock));
  const Seg segs[] = {{text(), pc(v.account.assets > 0 ? mv / v.account.assets : 0)}};
  const bool hover = box_head(hub, st, K::Lock, "", strf("锁仓 %zu 只", v.locks.size()), kHot, segs);
  const app::Focus &fo = hub.in().focus;
  mark(fo.kind == K::Stock && std::ranges::find(v.locks, fo.id) != v.locks.end(), false);
  ImGui::EndChild();
  if (!hover)
    return;
  kit::Card c{.title = "锁仓 · 调仓不动"};
  c.note("退出了归属 (出了各池的持有, 池资金随之少了这份); 解锁回池外未分配, 在某池成分里即随对账进池");
  for (size_t j = 0; j < std::min(v.locks.size(), kCardRows); ++j)
    c.row(name_text(hub, v.locks[j]), money(hub, static_cast<double>(hub.snapshot()->positions.find(v.locks[j])->balance) * v.price(v.locks[j], hub)));
  if (v.locks.size() > kCardRows)
    c.note(strf("另 %zu 只", v.locks.size() - kCardRows));
  c.show();
}

// 账户构成条 (账户块头下): 整个账户按 各池 (已归属 + 本池未分配 + 池现金) · 锁仓 · 池外未分配 · 池外现金 分段, 宽 = 占总资产; 悬停各段看额
constexpr std::array<ImVec4, 3> kPoolCols{ImVec4(0.24f, 0.44f, 0.71f, 1.f), ImVec4(0.48f, 0.36f, 0.71f, 1.f), ImVec4(0.18f, 0.56f, 0.51f, 1.f)};
void account_bar(const app::LiveHub &hub, TabBoardState &st, const View &v) {
  struct Part {
    std::string name;
    double own = 0, free = 0, cash = 0; // 已归属 / 未分配 / 池现金 (锁仓、池外现金记在 own)
    ImVec4 col;
  };
  std::vector<Part> parts;
  const auto val = [&](const std::string &c, int64_t n) { return static_cast<double>(n) * v.price(c, hub); };
  for (size_t i = 0; i < hub.fund().pools.size(); ++i) {
    const live::app::Fund::Pool &p = hub.fund().pools[i];
    Part x{.name = pool_name(st, p.name), .free = v.free_mv(p.name, hub), .cash = p.cash, .col = kPoolCols[i % kPoolCols.size()]};
    for (const app::FactorAt &a : v.fs)
      if (a.pool == &p)
        for (const auto &[c, n] : a.factor->theo)
          x.own += val(c, n);
    parts.push_back(std::move(x));
  }
  Part lock{.name = "锁仓", .col = kHot};
  for (const std::string &c : v.locks)
    lock.own += val(c, hub.snapshot()->positions.find(c)->balance);
  parts.push_back(std::move(lock));
  parts.push_back({.name = "池外未分配", .free = v.free_mv("", hub), .col = gray()});
  parts.push_back({.name = "池外现金", .own = std::max(0.0, v.out_cash), .col = ImGui::GetStyleColorVec4(ImGuiCol_FrameBgHovered)});
  const float h = ImGui::GetTextLineHeight() * 0.5f, w = ImGui::GetContentRegionAvail().x;
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::Dummy(ImVec2(w, h));
  const bool hover = ImGui::IsItemHovered();
  const float mx = ImGui::GetIO().MousePos.x;
  ImDrawList *dl = ImGui::GetWindowDrawList();
  dl->AddRectFilled(p0, ImVec2(p0.x + w, p0.y + h), ImGui::GetColorU32(ImGuiCol_FrameBg));
  float x = p0.x;
  for (const Part &q : parts) {
    const double all = q.own + q.free + q.cash;
    const float dx = v.account.assets > 0 ? static_cast<float>(all / v.account.assets) * w : 0;
    if (dx <= 0)
      continue;
    ImVec4 lite = q.col;
    lite.w *= 0.45f;
    const float xo = x + static_cast<float>(v.account.assets > 0 ? q.own / v.account.assets : 0) * w; // 已归属 实 · 未分配与池现金 淡
    dl->AddRectFilled(ImVec2(x, p0.y), ImVec2(xo, p0.y + h), ImGui::GetColorU32(q.col));
    dl->AddRectFilled(ImVec2(xo, p0.y), ImVec2(x + dx, p0.y + h), ImGui::GetColorU32(lite));
    if (hover && mx >= x && mx < x + dx) {
      kit::Card c{.title = q.name + " " + money(hub, all)};
      c.row("占总资产", pc(all / v.account.assets));
      if ((q.own > 0) + (q.free > 0) + (q.cash > 0) > 1)
        c.row("已归属", money(hub, q.own)).row("未分配", money(hub, q.free)).row("池现金", money(hub, q.cash));
      c.show();
    }
    x += dx;
  }
}

// 顶行 (现 / 调仓后 · 读法) + 账户一大块: 头 (点 = 选中账户) = 总资产 · 持仓 · 杠杆, 账户构成条, 池并排 (宽按份额, 有保底) + 侧栏锁仓 / 池外未分配
void overview(app::LiveHub &hub, TabBoardState &st, const View &v) {
  const float em = ImGui::GetFontSize();
  ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(em * 0.4f, em * 0.3f)); // 块与块之间留缝
  constexpr const char *kViews[] = {"现", "调仓后"}, *kViewTips[] = {"各因子按理论持股", "各因子按试算的目标 (范围外的 = 理论)"};
  if (int view = st.exp ? 1 : 0; kit::btn_bar(kViews, view, kViewTips))
    st.exp = view == 1;
  ImGui::SameLine(0, em);
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered())
    kit::Card{.title = "读法"}
        .row("百分比", "占总资产")
        .row("账户条", "各池 · 锁仓 · 池外未分配 · 现金; 实 = 已归属, 淡 = 未分配")
        .row("持仓条", "横 = 池内排名, 左端多头 (排名最前)")
        .row("小竖线", "进线 / 出线")
        .row("实心圈", "持有")
        .row("橙圈", "含融资")
        .row("空心圈", "要新买")
        .row("淡圈", "要卖")
        .row("青竖条", "在本次调仓范围内")
        .show();
  begin_box("##account", kit::Tone::Deep, focused(hub, K::Account));
  const Seg head[] = {{gray(), "总资产 "}, {text(), money(hub, v.account.assets)}, {gray(), "  持仓 "}, {text(), pc(v.account.assets > 0 ? v.account.mv / v.account.assets : 0)}, {gray(), "  杠杆 "}, {text(), strf("%.2f", v.account.net > 0 ? v.account.mv / v.account.net : 0.0)}};
  if (box_head(hub, st, K::Account, "", "账户", kAcc, head))
    kit::Card{.title = "账户 (券商真值)"}
        .row("净资产", money(hub, v.account.net))
        .row("自有", money(hub, v.account.mv - v.account.fin))
        .row("融资", money(hub, v.account.fin))
        .row("现金", money(hub, v.account.cash))
        .row("维持担保", v.account.debt > 1 ? pc(v.account.assets / v.account.debt) : std::string("—"))
        .show();
  account_bar(hub, st, v);
  const std::vector<live::app::Fund::Pool> &pools = hub.fund().pools;
  if (pools.empty())
    ImGui::TextDisabled("还没有策略: 选中账户, 在「选中」一行加组合");
  if (ImGui::BeginTable("##ovw", static_cast<int>(pools.size()) + 1, ImGuiTableFlags_SizingStretchProp | ImGuiTableFlags_NoPadOuterX)) {
    for (size_t i = 0; i < pools.size(); ++i)
      ImGui::TableSetupColumn(strf("##p%zu", i).c_str(), ImGuiTableColumnFlags_WidthStretch, static_cast<float>(pools[i].e) + 0.25f);
    ImGui::TableSetupColumn("##side", ImGuiTableColumnFlags_WidthFixed, em * 8);
    ImGui::TableNextRow();
    for (size_t i = 0; i < pools.size(); ++i) {
      ImGui::TableSetColumnIndex(static_cast<int>(i));
      ImGui::PushID(static_cast<int>(i));
      pool_box(hub, st, v, pools[i]);
      ImGui::PopID();
    }
    ImGui::TableSetColumnIndex(static_cast<int>(pools.size()));
    lock_box(hub, st, v);
    begin_box("##out", kit::Tone::Mid, focused(hub, K::Free, ""));
    free_row(hub, st, v, "", v.account.assets > 0 ? v.out_cash / v.account.assets : 0);
    ImGui::EndChild();
    ImGui::EndTable();
  }
  ImGui::EndChild();
  ImGui::PopStyleVar();
}

// ---------- 选中: 所选对象的参数与归属 ----------

// 流式排: 下一项 (约 w 宽) 放得下即同一行, 否则换行
void flow(float w) {
  ImGui::SameLine(0, ImGui::GetFontSize() * 0.8f);
  if (ImGui::GetContentRegionAvail().x < w)
    ImGui::NewLine();
}
void link(app::LiveHub &hub, TabBoardState &st, K kind, const std::string &id, const std::string &label) {
  if (ImGui::TextLink(strf("%s##%d|%s", label.c_str(), static_cast<int>(kind), id.c_str()).c_str()))
    focus(hub, st, kind, id);
}
// 拖动中只改显示, 松手才交中枢 (落盘) 的两根滑杆, 同形: 策略占池的份额 (0–100%) ⇄ 池现金 (0 … 池现金 + 池外现金, 万元)
template <class Commit>
void drag_slider(TabBoardState &st, const std::string &id, double v, double top, const char *fmt, Commit &&commit) {
  float x = st.drag && st.drag->first == id ? st.drag->second : static_cast<float>(v);
  ImGui::SameLine();
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 5);
  if (ImGui::SliderFloat(("##s" + id).c_str(), &x, 0, static_cast<float>(top), fmt))
    st.drag = {id, x};
  if (ImGui::IsItemDeactivatedAfterEdit()) {
    commit(static_cast<double>(x));
    st.drag.reset();
  }
}
void share_slider(app::LiveHub &hub, TabBoardState &st, const std::string &strat, double v) {
  drag_slider(st, "share|" + strat, v * 100, 100, "%.0f%%", [&](double x) { hub.set_share(strat, x / 100); });
}
void cash_slider(app::LiveHub &hub, TabBoardState &st, const View &v, const live::app::Fund::Pool &p) {
  drag_slider(st, "cash|" + p.name, p.cash * 1e-4, (p.cash + std::max(0.0, v.out_cash)) * 1e-4, hub.priv() ? app::kMask : "%.1fW", [&](double x) { hub.set_cash(p.name, x * 1e4); });
  if (ImGui::IsItemHovered())
    kit::tip("池现金 (默认黏性: 卖出回款全归本池): 拖 = 与池外现金互划, 至多划到池外现金用尽");
}
// 没分给策略的份额 (池资金里不买的那份); 分超了标橙
void idle_text(double v) {
  ImGui::TextDisabled("不买");
  ImGui::SameLine();
  text_col(v < -1e-9 ? kHot : gray(), pc(v));
  if (ImGui::IsItemHovered())
    kit::tip("池资金里没分给策略的份额 (不买)%s", v < -1e-9 ? "\n分超了: 策略份额之和超过 100%" : "");
}
// 小锁 (持仓才有): 点 = 锁 / 解锁, 即时生效 (口径见 LiveHub.hpp 锁仓); 锁着 = 橙、锁梁扣下, 没锁 = 灰、锁梁抬起
void lock_btn(app::LiveHub &hub, const std::string &code) {
  const bool on = hub.in().cfg.lock.contains(code);
  const float h = ImGui::GetTextLineHeight();
  const ImVec2 p = ImGui::GetCursorScreenPos();
  ImGui::BeginDisabled(!hub.snapshot() || hub.busy());
  if (ImGui::InvisibleButton(("##lock" + code).c_str(), ImVec2(h * 0.8f, h)))
    hub.set_lock(code, !on);
  const bool hover = ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled);
  ImGui::EndDisabled();
  ImVec4 c = on ? kHot : hover ? text()
                               : gray();
  if (!on && !hover)
    c.w *= 0.6f;
  const ImU32 col = ImGui::GetColorU32(c);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const float x0 = p.x + h * 0.1f, x1 = p.x + h * 0.7f, lift = on ? 0 : h * 0.12f;
  dl->AddRectFilled(ImVec2(x0, p.y + h * 0.45f), ImVec2(x1, p.y + h * 0.9f), col, h * 0.06f);
  dl->PathArcTo(ImVec2((x0 + x1) / 2, p.y + h * 0.45f - lift), h * 0.2f, IM_PI, 2 * IM_PI);
  dl->PathStroke(col, 0, std::max(1.f, h * 0.09f));
  if (hover)
    kit::tip("%s", on ? "已锁仓: 退出归属、调仓不动\n点 = 解锁, 回池外未分配 (在某池成分里即随对账进池)"
                      : "点 = 锁仓: 整只退出归属、调仓不动; 出各池的持有与理论持股 (池资金随之少了这份市值)");
}

// 自动归属 / 解除归属 (范围 = 选中的对象, 即时生效不确认; 口径见 LiveHub.hpp): 对账没过或有事务在跑即灰;
//   自动归属另须范围内有认得了的因子 (份额 > 0 = 每只额 > 0, 且已打分 = 有缓冲本), 否则灰并写明缺哪样
void attr_btns(app::LiveHub &hub, const View &v) {
  const app::Focus &f = hub.in().focus;
  size_t held = 0, in = 0, paid = 0, able = 0;
  for (const app::FactorAt &a : v.fs)
    if (app::in_scope(f, U::Attrib, a)) {
      held += a.factor->theo.size();
      ++in;
      paid += a.share() > 0;
      able += a.share() > 0 && hub.in().book(a.factor->key);
    }
  const bool ok = hub.can_attribute();
  const std::string why = !hub.doubt().empty() ? "持仓不齐, 没对账" : !hub.wipe().empty() ? "有待确认的清掉"
                                                                  : hub.busy()            ? "有事务在跑"
                                                                  : !ok                   ? "还没对上账"
                                                                                          : "";
  const std::string lack = !in     ? "范围内没有因子"
                           : !paid ? "范围内因子的目标资金都为 0 (每只额 0): 池里还没钱 (持有 + 池现金) 或策略份额为 0"
                           : !able ? "份额不为 0 的因子还没打分 (等实盘因子)"
                                   : "";
  const std::string claim_why = !why.empty() ? why : lack;
  flow(ImGui::GetFontSize() * 10);
  ImGui::BeginDisabled(!claim_why.empty());
  if (ImGui::SmallButton("自动归属"))
    hub.attribute(f);
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("范围内的因子按优先级 (左池 › 上策略 › 上因子) 认领本池的未分配%s\n只认缓冲带内 (未跌出出线) 的, 排名靠前的先认; 每只至多一个槽位 (每只额), 满仓即止\n融资部分照常认; 锁仓的不认; 目标资金 (池资金 × 策略份额 / 因子数) 为 0 的认不到",
             claim_why.empty() ? "" : (" (" + claim_why + ")").c_str());
  ImGui::SameLine();
  ImGui::BeginDisabled(!ok || !held);
  if (ImGui::SmallButton("解除归属"))
    hub.release(f);
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("范围内各因子的理论持股全部转回未分配 (%zu 只次), 调仓不再动它们%s", held, why.empty() ? "" : (" (" + why + ")").c_str());
}

void sel_ctl(app::LiveHub &hub, TabBoardState &st, const View &v) {
  const app::Focus &f = hub.in().focus;
  const app::Path node = app::path_of(hub.fund(), f);
  const float em = ImGui::GetFontSize();
  // 路径 (可点回上层): 账户 › 池 › 策略, 到选中所在的那层为止 (不在树上 = 只账户)
  link(hub, st, K::Account, "", "账户");
  if (node.pool) {
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › ");
    ImGui::SameLine(0, 0);
    link(hub, st, K::Pool, node.pool->name, pool_name(st, node.pool->name));
  }
  if (node.strat) {
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › ");
    ImGui::SameLine(0, 0);
    link(hub, st, K::Strat, node.strat->name, node.strat->name);
  }
  switch (f.kind) {
  case K::Account: {
    for (const live::app::Fund::Pool &p : hub.fund().pools) {
      flow(em * 10);
      link(hub, st, K::Pool, p.name, pool_name(st, p.name));
      ImGui::SameLine();
      ImGui::TextDisabled("%s", pc(p.e).c_str());
      if (ImGui::IsItemHovered())
        kit::tip("池资金 = 持有 (黏性) + 池现金, 占总资产; 派生, 不可配");
    }
    flow(em * 10);
    ImGui::TextDisabled("池外 %s · 现金 %s", pc(hub.fund().idle()).c_str(), money(hub, v.out_cash).c_str());
    if (ImGui::IsItemHovered())
      kit::tip("池外 = 池外未分配 + 锁仓 + 池外现金 (占总资产)\n池外现金 = 账户现金 − Σ 池现金 (池现金超出账户现金即负: 融资垫的); 选中池可与之互划");
    flow(em * 14);
    ImGui::TextDisabled("单票上限");
    if (ImGui::IsItemHovered())
      kit::tip("一只票的账户目标至多占总资产多少; 超了按比例削范围内的因子");
    {
      const double cap = hub.in().cfg.cap;
      float x = st.drag && st.drag->first == "cap" ? st.drag->second : static_cast<float>(cap * 100);
      ImGui::SameLine();
      ImGui::SetNextItemWidth(em * 5);
      if (ImGui::SliderFloat("##cap", &x, 1, 30, "%.0f%%"))
        st.drag = {"cap", x};
      if (ImGui::IsItemDeactivatedAfterEdit()) {
        hub.edit_cfg([&](live::rebal::Cfg &c) { c.cap = x / 100.0; });
        st.drag.reset();
      }
      if (v.plan) {
        ImGui::SameLine();
        text_col(v.plan->capped.empty() ? gray() : kRed, strf("封顶 %zu 只", v.plan->capped.size()));
      }
    }
    flow(em * 8);
    ImGui::SetNextItemWidth(em * 8);
    if (ImGui::BeginCombo("##add_strat", "+ 策略")) {
      std::set<std::string> have;
      for (const live::app::Fund::Pool &p : hub.fund().pools)
        for (const live::app::Fund::Strat &s : p.strats)
          have.insert(s.name);
      for (const std::string &n : alpha::engine::list_portfolios())
        if (!have.contains(n) && ImGui::Selectable(n.c_str()))
          hub.add_strat(n);
      ImGui::EndCombo();
    }
    if (ImGui::IsItemHovered())
      kit::tip("策略 = 组合 (output/alpha/portfolios, Alpha → Factors 编辑; 须同池), 因子 = 其条目 (进 / 出线 = 加入时的缓冲本)\n新加的占池份额为 0, 分了份额才调; 池资金 = 进了池的持有 + 池现金 (派生)");
    attr_btns(hub, v);
    break;
  }
  case K::Pool: {
    const live::app::Fund::Pool *p = node.pool;
    if (!p)
      return;
    flow(em * 10);
    ImGui::TextDisabled("池资金 %s · 占总资产 %s", money(hub, p->e * v.account.assets).c_str(), pc(p->e).c_str());
    flow(em * 10);
    ImGui::TextDisabled("池现金");
    cash_slider(hub, st, v, *p);
    for (const live::app::Fund::Strat &s : p->strats) {
      flow(em * 10);
      link(hub, st, K::Strat, s.name, s.name);
      share_slider(hub, st, s.name, s.e);
    }
    flow(em * 6);
    idle_text(p->idle());
    attr_btns(hub, v);
    break;
  }
  case K::Strat: {
    const live::app::Fund::Strat *s = node.strat;
    if (!s)
      return;
    flow(em * 8);
    ImGui::TextDisabled("占池");
    share_slider(hub, st, s->name, s->e);
    // 各因子等权 (不可配), 只看实际权重
    for (size_t k = 0; k < v.fs.size(); ++k)
      if (v.fs[k].strat == s) {
        flow(em * 12);
        dot(factor_col(k));
        ImGui::SameLine(0, 0);
        link(hub, st, K::Factor, v.fs[k].factor->key, hub.info(*v.fs[k].factor).name);
        ImGui::SameLine();
        ImGui::TextDisabled("%s / %s", pc(actual(hub, v, k, false)).c_str(), pc(v.fs[k].share()).c_str());
        if (ImGui::IsItemHovered())
          kit::tip("实际 / 目标 (占总资产); 策略内等权, 不可配");
      }
    attr_btns(hub, v);
    ImGui::SameLine();
    if (ImGui::SmallButton("移除策略"))
      hub.drop_strat(s->name);
    if (ImGui::IsItemHovered())
      kit::tip("从 Board 移除 (组合文件不动); 其因子的理论持股转回未分配");
    if (!s->why.empty()) {
      flow(em * 12);
      text_col(kRed, "✗ " + s->why);
    }
    break;
  }
  case K::Factor: {
    if (!node.factor)
      return;
    const auto fa = std::ranges::find(v.fs, node.factor, &app::FactorAt::factor);
    assert(fa != v.fs.end());
    const app::Fund::Factor &x = *node.factor;
    const size_t k = static_cast<size_t>(fa - v.fs.begin());
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › ");
    ImGui::SameLine(0, 0);
    dot(factor_col(k));
    ImGui::SameLine(0, 0);
    ImGui::TextUnformatted(hub.info(x).name.c_str());
    flow(em * 16);
    ImGui::TextDisabled("实际 %s · 目标 %s (策略内等权 1/%zu)", pc(actual(hub, v, k, false)).c_str(), pc(fa->share()).c_str(), fa->strat->facs.size());
    attr_btns(hub, v);
    const app::Inputs::Book *book = hub.in().book(x.key);
    const int cap = book ? book->cap : 0;
    const app::LiveHub::FactorInfo info = hub.info(x);
    const double m = fa->share() * v.account.assets;
    flow(em * 30);
    ImGui::TextDisabled("进前 %s · 出前 %s · 满仓 %s 只 · 年换手 %s · 每只 %s · 上次调仓 %s", pc(x.in()).c_str(), pc(x.out()).c_str(), cap ? std::to_string(cap).c_str() : "—",
                        info.turn ? strf("%.0fx", *info.turn).c_str() : "—", cap ? money(hub, m / cap).c_str() : "—", x.last.empty() ? "—" : x.last.c_str());
    // 持有的各只 (排名降序)
    ImGui::TextDisabled("持有");
    for (const Pick &q : picks_of(hub, v, k)) {
      if (!q.theo)
        continue;
      flow(em * 12);
      link(hub, st, K::Stock, q.code, name_text(hub, q.code));
      ImGui::SameLine();
      ImGui::TextDisabled("%s · %s%s", money(hub, static_cast<double>(q.theo) * v.price(q.code, hub)).c_str(), rank_text(q.pct).c_str(), v.fin_of(q.code) > 0 ? " · 融" : "");
    }
    break;
  }
  case K::Stock: {
    const std::string &code = f.id;
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › ");
    ImGui::SameLine(0, 0);
    ImGui::TextUnformatted(sec_text(hub, {code, hub.name_of(code, code), rule::exch_of(code)}).c_str());
    if (hub.snapshot() && hub.snapshot()->positions.find(code)) {
      ImGui::SameLine();
      lock_btn(hub, code);
    }
    if (hub.in().cfg.lock.contains(code)) {
      flow(em * 10);
      text_col(kHot, "锁仓: 退出归属、调仓不动");
    }
    for (size_t k = 0; k < v.fs.size(); ++k) {
      const int64_t th = at(v.fs[k].factor->theo, code), tg = at(*v.tgt[k], code);
      if (!th && !tg)
        continue;
      flow(em * 14);
      dot(factor_col(k));
      ImGui::SameLine(0, 0);
      link(hub, st, K::Factor, v.fs[k].factor->key, hub.info(*v.fs[k].factor).name);
      ImGui::SameLine();
      right_segs(std::array{Seg{text(), std::to_string(th)}, Seg{gray(), "→"}, Seg{kit::tint(static_cast<double>(tg - th), 0), std::to_string(tg)}});
    }
    for (const auto &[home, b] : v.free)
      if (const int64_t fr = at(b, code); fr > 0) {
        flow(em * 16);
        link(hub, st, K::Free, home, home.empty() ? "池外未分配" : pool_name(st, home) + " 未分配");
        ImGui::SameLine();
        ImGui::Text("%s", money(hub, static_cast<double>(fr) * v.price(code, hub)).c_str());
        ImGui::SameLine();
        ImGui::TextDisabled("调仓不动");
      }
    if (const live::Snapshot *s = hub.snapshot().get())
      if (const live::Debt *d = s->debts.find(code); d && d->amount > 0) {
        flow(em * 10);
        text_col(kHot, "融资负债 " + money(hub, d->amount));
        if (ImGui::IsItemHovered())
          kit::tip("自动换手不卖它 (卖了回款先还负债, 被迫降杠杆); 手动卖掉后再进循环");
      }
    if (v.plan) {
      const live::Snapshot *s = hub.snapshot().get();
      const live::Position *h = s ? s->positions.find(code) : nullptr;
      const int64_t bal = h ? h->balance : 0;
      const auto w = v.plan->want.find(code);
      const int64_t want = w == v.plan->want.end() ? bal : w->second;
      const bool capped = v.plan->capped.contains(code);
      flow(em * 20);
      ImGui::TextDisabled("账户");
      ImGui::SameLine();
      ImGui::Text("%s → %s", money(hub, static_cast<double>(bal) * v.price(code, hub)).c_str(), money(hub, static_cast<double>(want) * v.price(code, hub)).c_str());
      ImGui::SameLine();
      text_col(capped ? kRed : gray(), "/ 上限 " + money(hub, hub.in().cfg.cap * v.account.assets) + (capped ? " 封顶" : ""));
    }
    break;
  }
  case K::Free: {
    const live::app::Fund::Pool *p = node.pool;
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › %s", p ? "未分配" : "池外未分配");
    const Bal &free = v.free_in(f.id);
    std::vector<std::string> codes;
    for (const auto &[c, n] : free)
      codes.push_back(c);
    const auto mv = [&](const std::string &c) { return static_cast<double>(at(free, c)) * v.price(c, hub); };
    std::ranges::sort(codes, [&](const std::string &a, const std::string &b) { return mv(a) > mv(b); });
    flow(em * 20);
    ImGui::TextDisabled("%s", p ? "调仓不动: 池持有里没被本池因子认领的 (仍算池资金)" : "调仓不动: 不在任何池 (进了池的成分即随对账归池)");
    if (p)
      attr_btns(hub, v);
    for (const std::string &c : codes) {
      flow(em * 14);
      link(hub, st, K::Stock, c, name_text(hub, c));
      ImGui::SameLine();
      ImGui::TextDisabled("%s%s", money(hub, mv(c)).c_str(), v.fin_of(c) > 0 ? " · 融" : "");
    }
    if (codes.empty()) {
      flow(em * 8);
      ImGui::TextDisabled("无未分配持仓");
    }
    break;
  }
  case K::Lock: {
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › 锁仓");
    flow(em * 20);
    ImGui::TextDisabled("退出归属、调仓不动; 点小锁 = 解锁, 回池外未分配");
    for (const std::string &c : v.locks) {
      flow(em * 12);
      lock_btn(hub, c);
      ImGui::SameLine();
      link(hub, st, K::Stock, c, name_text(hub, c));
      ImGui::SameLine();
      ImGui::TextDisabled("%s%s", money(hub, static_cast<double>(hub.snapshot()->positions.find(c)->balance) * v.price(c, hub)).c_str(), v.fin_of(c) > 0 ? " · 融" : "");
    }
    if (v.locks.empty()) {
      flow(em * 8);
      ImGui::TextDisabled("无锁仓");
    }
    break;
  }
  }
}

// ---------- 控件分组 ----------

// 一单的步骤条: 已过绿 / 当前橙 / 失败红 / 未到灰
void order_line(const app::OrderJob &j, const std::vector<std::string> &steps, bool priv) {
  ImGui::Text("%s", base::hms(j.sec).c_str());
  ImGui::SameLine();
  text_col(side_col(j.o.side), strf("%s%s", live::side_name(j.o.side), j.label.c_str()));
  ImGui::SameLine();
  ImGui::Text("%s %s ·", sec_text(j.o, priv).c_str(), j.live.c_str());
  for (size_t i = 0; i < steps.size(); ++i) {
    const ImVec4 c = i < j.at || j.st == app::JobSt::Ok ? kGreen : i > j.at              ? gray()
                                                               : j.st == app::JobSt::Err ? kRed
                                                                                         : kHot;
    ImGui::SameLine();
    text_col(c, steps[i] + (i + 1 < steps.size() ? " ›" : " ·"));
  }
  ImGui::SameLine();
  text_col(j.st == app::JobSt::Ok ? kGreen : j.st == app::JobSt::Err ? kRed
                                                                     : kHot,
           strf("%s %s", app::job_name(j.st), j.msg.c_str()));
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
void progress(app::LiveHub &hub) {
  const live::Refresh &g = hub.refresh();
  const auto &snap = hub.snapshot();
  ImGui::Text("%s · 读于 %s · 行情 %s · %s", hub.client().name, base::hms(snap ? snap->at : -1).c_str(),
              base::hms(hub.in().price.sec).c_str(), g.who.empty() ? "未接入" : g.who.c_str());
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
  if (const auto &t = hub.task(); t && t->st == app::JobSt::Run) {
    sep();
    const live::trace::Spot &a = hub.task_at();
    text_col(kHot, t->name + (t->step.empty() ? "" : "." + t->step) + (a.segs.empty() ? "" : " : " + where(a)) + "…");
    if (!t->live.empty() && ImGui::IsItemHovered())
      kit::tip("%s", t->live.c_str());
  }
  if (!g.err.empty()) {
    sep();
    text_col(kRed, "✗ 上轮刷新失败");
    if (ImGui::IsItemHovered())
      kit::tip("%s", g.err.c_str());
  }
  if (!any)
    ImGui::TextDisabled("空闲");
}

// 一样拉取 (两样同形, 口径见 PullSpec): 按钮 (有事务在跑即禁) + 拉于哪天 · more, 没拉过标红
void pull_ctl(app::LiveHub &hub, app::Pull p, const std::string &more) {
  const app::PullSpec &s = app::spec(p);
  ImGui::BeginDisabled(hub.busy());
  if (ImGui::SmallButton(s.name))
    hub.pull(p);
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("%s\n读到快照后还没拉过、拉过满 %d 天%s%s即后台自动拉 (每天至多一次)", s.hint, s.age, *s.also ? "、或" : "", s.also);
  ImGui::SameLine();
  if (const base::Ymd d = hub.pulled(p))
    ImGui::Text("✓ %s%s", base::dash(d).substr(5).c_str(), more.c_str());
  else
    text_col(kRed, "未拉过");
  if (ImGui::IsItemHovered())
    kit::tip("%s", s.at);
}

void data_ctl(app::LiveHub &hub, TabBoardState &st) {
  if (ImGui::SmallButton("刷新"))
    hub.req();
  if (ImGui::IsItemHovered())
    kit::tip("客户端依次重查当日成交、持仓、挂单、信用资产与融资负债, 一轮查完整份更新");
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
    kit::tip("定时刷新周期 [s], 0 = 不定时; 回车或点别处生效. 本页可见时才刷");
  ImGui::SameLine(0, ImGui::GetFontSize());
  const app::Inputs::Terms &terms = hub.in().terms;
  pull_ctl(hub, app::Pull::Terms, terms.merged ? strf(" · %zu 只", terms.merged->list.size()) : "");
  ImGui::SameLine(0, ImGui::GetFontSize());
  pull_ctl(hub, app::Pull::Flows, "");
  ImGui::SameLine(0, ImGui::GetFontSize());
  bool priv = hub.priv();
  if (ImGui::Checkbox("隐私", &priv))
    hub.set_priv(priv);
  if (ImGui::IsItemHovered())
    kit::tip("遮住代码、名称与金额 (连同其悬停提示与事务日志), 比例、只数、下单与卖出各列照显");
}

void order_ctl(app::LiveHub &hub, TabBoardState &st) {
  int px = static_cast<int>(hub.in().cfg.price);
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 7);
  if (ImGui::Combo("委托价", &px, live::kPriceModeNames, IM_ARRAYSIZE(live::kPriceModeNames)))
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.price = static_cast<live::PriceMode>(px); });
  if (ImGui::IsItemHovered())
    kit::tip("持仓行下单与调仓共用\n• 扫档: 对手盘累计恰好吃满该额那档\n• 对手价 / 对手价 ±1%%: 对手一档, 后者再朝成交方向偏 1%%\n• 本方价: 本方一档");
  ImGui::SameLine(0, ImGui::GetFontSize());
  ImGui::TextUnformatted("买入");
  ImGui::SameLine();
  if (int fin = st.fin ? 1 : 0; kit::btn_bar({"普通", "融资"}, fin))
    st.fin = fin == 1;
  if (ImGui::IsItemHovered())
    kit::tip("只管持仓行的手动买入 (融资买入 = 手动加杠杆; 调仓只用现金), 卖出一律担保品卖出; 手动买入的进未分配");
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
  const auto x_at = [&](float p) { return a.x + pad + g / 2 + span * p / 100; };
  const auto zone = [&](float lo, float hi, ImU32 c) {
    if (hi - lo < 0.5f)
      return;
    const bool end = hi >= 100;
    dl->AddRectFilled(ImVec2(x_at(lo), a.y), ImVec2(end ? b.x : x_at(hi), b.y), c, end ? s.FrameRounding : 0, ImDrawFlags_RoundCornersRight);
  };
  zone(top, mid, ImGui::GetColorU32(ImVec4(kHot.x, kHot.y, kHot.z, kHot.w * 0.35f)));
  zone(mid, 100, ImGui::GetColorU32(ImGuiCol_TextDisabled, 0.35f));
  if (top < 100)
    dl->AddLine(ImVec2(x_at(top), a.y), ImVec2(x_at(top), b.y), ImGui::GetColorU32(kHot));
  const float gx = a.x + pad + span * v / 100;
  dl->AddRectFilled(ImVec2(gx, a.y + pad), ImVec2(gx + g, b.y - pad), ImGui::GetColorU32(act ? ImGuiCol_SliderGrabActive : ImGuiCol_SliderGrab), s.GrabRounding);
  const ImVec2 ts = ImGui::CalcTextSize(txt.c_str());
  dl->AddText(ImVec2(a.x + (w - ts.x) / 2, a.y + (h - ts.y) / 2), ImGui::GetColorU32(col), txt.c_str());
  return act;
}

// 卖出总 bar (按比例时可拖; 读 ⇄ 写即 live::rebal::gauge ⇄ spread): 自左 可拖 | 橙 T+1 未解禁 | 灰 所选部分没有仓位; 拖动即改各只的卖出设置
void bar_sell(app::LiveHub &hub) {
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
                               locked ? kHot : text());
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("卖出比例 (按比例时): 拖动即按同一比例分到范围内各持仓所选部分的卖出滑杆 (按能成单的档向下取, 照守最小单元; 卖满不管; "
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

// 范围下拉 (卖买同形)
void scope_ctl(app::LiveHub &hub, const char *id, live::rebal::Scope live::rebal::Cfg::*m, bool on, const char *hint) {
  ImGui::TableNextColumn();
  int scope = static_cast<int>(hub.in().cfg.*m);
  ImGui::BeginDisabled(!on);
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 6);
  if (ImGui::Combo(id, &scope, live::rebal::kScopeNames, IM_ARRAYSIZE(live::rebal::kScopeNames)))
    hub.edit_cfg([m, scope](live::rebal::Cfg &c) { c.*m = static_cast<live::rebal::Scope>(scope); });
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("%s", hint);
}

// 调仓配置两行对仗 (列对齐): 侧 | 方式 | 部分 | 范围 | 比例 | 其余
//   卖: 按目标 / 手拖 / 按比例 | 自有 融资 | 范围 | 卖出总 bar   | 最小单元
//   买: 补到目标 (恒)          | 现金 (恒) | 范围 | 现金买入比例 | 执行 · 范围 · 动几只
void rebal_ctl(app::LiveHub &hub, TabBoardState &st, const View &v) {
  using live::rebal::How;
  using live::rebal::Parts;
  const live::rebal::Cfg &cfg = hub.in().cfg;
  const live::rebal::HowSpec &how = live::rebal::spec(cfg.how);
  if (!ImGui::BeginTable("##rebal", 6, ImGuiTableFlags_SizingFixedFit))
    return;
  // ---- 卖 ----
  ImGui::TableNextRow();
  ImGui::TableNextColumn();
  ImGui::TextUnformatted("卖");
  ImGui::TableNextColumn();
  for (size_t i = 0; i < std::size(live::rebal::kHows); ++i) {
    const How h = static_cast<How>(i);
    if (i)
      ImGui::SameLine(0, 2.0f);
    if (kit::toggle_btn(strf("%s##how", live::rebal::kHows[i].name).c_str(), cfg.how == h))
      hub.edit_cfg([h](live::rebal::Cfg &c) { c.how = h; });
    if (ImGui::IsItemHovered())
      kit::tip("%s", live::rebal::kHows[i].hint);
  }
  ImGui::TableNextColumn();
  const auto box = [&](const char *name, bool Parts::*part, const char *hint) {
    bool on = cfg.sell.parts.*part;
    ImGui::BeginDisabled(!how.parts);
    if (ImGui::Checkbox(strf("%s##sell", name).c_str(), &on))
      hub.edit_cfg([part, on](live::rebal::Cfg &c) { c.sell.parts.*part = on; });
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("%s", hint);
  };
  box("自有", &Parts::own, "卖自有部分: 回款进现金\n只选自有 = 有自有部分的持仓整只卖: 混合持仓 (有负债也有自有部分) 回款先还其负债, 只卖自有部分做不到\n两部分都选 = 整只卖");
  ImGui::SameLine();
  box("融资", &Parts::fin, "卖融资部分: 卖到盖住融资部分, 回款先还本只负债 (去杠杆)\n两部分都选 = 整只卖");
  ImGui::TableNextColumn();
  {
    int scope = static_cast<int>(cfg.sell.scope);
    ImGui::BeginDisabled(!how.scope);
    ImGui::SetNextItemWidth(ImGui::GetFontSize() * 6);
    if (ImGui::Combo("##scope_sell", &scope, live::rebal::kScopeNames, IM_ARRAYSIZE(live::rebal::kScopeNames)))
      hub.edit_cfg([scope](live::rebal::Cfg &c) { c.sell.scope = static_cast<live::rebal::Scope>(scope); });
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("卖的范围: 只动这些持仓 (按两融条款); 按目标与按比例认它, 手拖不看");
  }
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
    kit::tip("元, 不足此额的单不做, 新开仓至少买这么多 (卖买同用); 回车或点别处生效");
  // ---- 买 ----
  ImGui::TableNextRow();
  ImGui::TableNextColumn();
  ImGui::TextUnformatted("买");
  ImGui::TableNextColumn();
  ImGui::TextDisabled("补到目标");
  if (ImGui::IsItemHovered())
    kit::tip("动的各只补到账户目标 (各因子目标 + 未分配); 各池只花自己的钱 (池现金 + 归本池的卖出回款), 不够即本池那份同比缩 (补齐率)");
  ImGui::TableNextColumn();
  ImGui::TextDisabled("现金");
  if (ImGui::IsItemHovered())
    kit::tip("调仓只用现金买: 融资有成本, 杠杆手动融资买入加");
  scope_ctl(hub, "##scope_buy", &live::rebal::Cfg::buy, true, "买的范围: 只补这些 (按两融条款)");
  ImGui::TableNextColumn();
  int pct = static_cast<int>(std::lround(cfg.pct));
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 9);
  if (ImGui::SliderInt("现金买入", &pct, 0, 100, "%d%%"))
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.pct = pct; });
  if (ImGui::IsItemHovered())
    kit::tip("各池本次用掉自己的钱 (池现金 + 归本池的卖出回款) 的比例, 合计另不超卖后账户现金的这个比例; 0 = 只卖");
  ImGui::TableNextColumn();
  const app::PlanView &pv = hub.plan();
  ImGui::BeginDisabled(!pv.plan || !pv.wait.empty() || pv.plan->orders.empty() || hub.busy() || !hub.doubt().empty() || !hub.wipe().empty());
  if (ImGui::SmallButton("执行调仓"))
    st.run = true;
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled) && (!hub.doubt().empty() || !hub.wipe().empty()))
    kit::tip("对账没过 (见试算状态行): 持仓不齐或有待确认的清掉, 先处理");
  ImGui::SameLine();
  text_col(kAcc, focus_name(hub, st));
  if (ImGui::IsItemHovered())
    kit::tip("范围 = 选中的对象 (总览 / 持仓表里点); 范围外的因子不动");
  if (v.plan) {
    const live::Snapshot *s = hub.snapshot().get();
    int n = 0;
    for (const auto &[c, w] : v.plan->want)
      if (const live::Position *h = s ? s->positions.find(c) : nullptr; w != (h ? h->balance : 0))
        ++n;
    ImGui::SameLine();
    ImGui::TextDisabled("动 %d 只", n);
  }
  ImGui::EndTable();
}

// 表头分组底色: 同组 = 同一等式的分项 (其和是紧邻的那列), 相邻组异色; 0 = 不着色
constexpr std::array<ImVec4, 3> kTints{ImVec4(0.30f, 0.55f, 1.00f, 0.16f), ImVec4(0.70f, 0.45f, 1.00f, 0.16f), ImVec4(0.95f, 0.80f, 0.25f, 0.16f)};
// 自适应表的表头一行 (各列名按折行与否; group 给了即按组铺底色, 下标 = 列, 值 = kTints 序号 + 1)
void fit_heads(std::span<const char *const> heads, const kit::Fit &f, std::span<const int> group = {}) {
  assert(group.empty() || group.size() == heads.size());
  for (const char *h : heads)
    ImGui::TableSetupColumn(kit::fit_name(h, f.wrap).c_str());
  kit::head_row(static_cast<int>(heads.size()), [&](int c) { return kit::Head{ImGui::TableGetColumnName(c), "", group.empty() || !group[c] ? 0 : ImGui::GetColorU32(kTints[group[c] - 1])}; });
}

// 对账的闸 (先于试算状态, 占同一行): 待确认的清掉 = 各只 + 清掉 / 不清; 持仓不齐 = 原因. 都没有 → false
bool wipe_line(app::LiveHub &hub) {
  if (const std::vector<std::string> &w = hub.wipe(); !w.empty()) {
    std::string s;
    for (const std::string &c : w)
      s += (s.empty() ? "" : "、") + name_text(hub, c);
    text_col(kHot, strf("对账要清掉 %zu 只的全部归属 (疑为读漏, 确认前不调仓): %s", w.size(), s.c_str()));
    ImGui::SameLine();
    if (ImGui::SmallButton("清掉"))
      hub.settle_wipe(true);
    if (ImGui::IsItemHovered())
      kit::tip("确是卖光了: 清掉它们在各因子的归属");
    ImGui::SameLine();
    if (ImGui::SmallButton("不清"))
      hub.settle_wipe(false);
    if (ImGui::IsItemHovered())
      kit::tip("是读漏了: 归属留着, 下一份快照再对");
    return true;
  }
  if (const std::string &d = hub.doubt(); !d.empty()) {
    text_col(kHot, "没对账、不调仓: " + d);
    if (ImGui::IsItemHovered())
      kit::tip("读漏一行会把它的归属清掉 (清了回不来), 故快照齐了才对账; 让出 / 补成要先有价 (卖出回款 / 买入成本进池现金)\n持仓不齐: 点刷新再读一轮; 缺价: 行情到了即自动再对");
    return true;
  }
  return false;
}

// 试算: 状态一行 (对账的闸 / 出错 / 试算时刻 · 等什么) + 一表; 未出即空格, 在等即上一份
void plan_sheet(app::LiveHub &hub, TabBoardState &st) {
  const app::PlanView &v = hub.plan();
  if (wipe_line(hub)) {
  } else if (!v.err.empty())
    text_col(kRed, "✗ " + v.err);
  else if (!v.plan)
    ImGui::TextDisabled("%s", v.wait.empty() ? "(等试算)" : v.wait.c_str());
  else
    ImGui::TextDisabled("试算于 %s%s%s", base::hms(v.plan->sec).c_str(), v.wait.empty() ? "" : " · ", v.wait.c_str());
  // 列序随资金走: 卖 (还款) → 卖后 → 本次买入 (补齐率 · 入选) → 卖不了的 → 省下的 → 成本
  constexpr int kN = 9;
  constexpr const char *kHeads[kN] = {"卖出|还款", "卖后|现金", "卖后|保证金", "本次|买入", "补齐", "入选", "待手|动卖", "抵消", "成本"};
  constexpr int kGroup[kN] = {0, 1, 1, 0, 0, 0, 0, 0, 0};
  if (!kit::begin_fit("##plan", kHeads, kFlags, st.plan_fit))
    return;
  fit_heads(kHeads, st.plan_fit, kGroup);
  ImGui::TableNextRow();
  if (v.plan) {
    const live::rebal::Plan &p = *v.plan;
    const auto w = [&](double x) { return money(hub, x); };
    const std::array<std::string, kN> cells{w(p.R), w(p.C), w(p.X), w(p.use), pc(p.alpha), strf("%d/%d", p.picked, p.gaps), strf("%zu 只", p.frozen.size()), w(p.save), strf("%.0f", p.cost)};
    const std::array<ImVec4, kN> cols{p.R > 0 ? kHot : text(), text(), text(), text(), p.alpha < 0.999 ? kHot : text(), text(), p.frozen.empty() ? gray() : kHot, text(), text()};
    for (int c = 0; c < kN; ++c) {
      ImGui::TableSetColumnIndex(c);
      if (!right(cols[c], cells[c]))
        continue;
      switch (c) {
      case 0:
        kit::tip("手动卖的票里有融资负债的, 担保品卖出回款先还本只负债 (券商自动, 每只至多还清): 这部分不进现金, 负债等额减\n卖后现金 / 保证金与账户「调仓后」都已按它算");
        break;
      case 4:
        if (p.fill.size() == hub.fund().pools.size()) {
          kit::Card card{.title = "补齐 " + pc(p.alpha)};
          card.note("各池只花自己的钱 (池现金 + 归本池的卖出回款) × 现金买入比例, 不够即本池那份同比缩; 合计另不超卖后账户现金");
          for (size_t i = 0; i < p.fill.size(); ++i)
            card.row(pool_name(st, hub.fund().pools[i].name), pc(p.fill[i]) + " · 预算 " + money(hub, p.budget[i]));
          card.show();
        }
        break;
      case 5:
        kit::tip("下了买单的只数 / 补得了的缺口只数");
        break;
      case 6: {
        std::string t = "要减但有融资负债: 自动换手不卖 (卖了回款先还负债, 被迫降杠杆), 手动卖";
        for (const std::string &code : p.frozen)
          t += "\n  " + name_text(hub, code);
        kit::tip("%s", t.c_str());
        break;
      }
      case 7:
        kit::tip("同票一因子买、一因子卖, 内部划转不必成交的额");
        break;
      case 8:
        kit::tip("滑点 + 手续费 [元]");
        break;
      default:
        break;
      }
    }
  } else
    for (int c = 0; c < kN; ++c) {
      ImGui::TableSetColumnIndex(c);
      right(gray(), "—");
    }
  end_fit(kHeads, st.plan_fit);
}

// 事务一行: 时刻 名称 · 状态 · 实时进度 结果
void task_line(app::LiveHub &hub) {
  const auto &t = hub.task();
  if (!t)
    return ImGui::TextDisabled("无事务");
  text_col(t->st == live::app::JobSt::Err ? kRed : t->st == app::JobSt::Run ? kHot
                                                                            : text(),
           strf("%s %s · %s%s%s %s", base::hms(t->sec).c_str(), t->name.c_str(), app::job_name(t->st), t->live.empty() ? "" : " · ", t->live.c_str(), t->msg.c_str()));
}

// 账户对照: 现 / 调仓后 / 变动%, 调仓后与现不同的格标色; 变动按该列好坏着色 (好红坏绿);
//   变动 = 相对现值, 现值近 0 (如现金几乎用光) 时比例无意义: 超 kChgClip 只写 >+1000% / <-1000%
constexpr double kChgClip = 1000; // [%]
void sheet(const live::rebal::Sheet *n, const live::rebal::Sheet *e, bool priv, kit::Fit &fit) {
  // 列序如 T 型账: 净资产 + 负债 = 总资产 = 现金 + 持仓市值, 持仓市值 = 融资持仓 + 自有持仓; 其后保证金与比率
  constexpr int kN = 10;
  constexpr const char *kHeads[kN + 1] = {"", "净资产", "负债", "总资产", "现金", "持仓|市值", "融资|持仓", "自有|持仓", "可用|保证金", "杠杆", "维持|担保"};
  constexpr int kGroup[kN + 1] = {0, 1, 1, 0, 2, 2, 3, 3, 0, 0, 0};
  constexpr int kGood[kN] = {1, -1, 1, 1, 1, 1, 1, 1, -1, 1}; // 涨为好 1 / 跌为好 -1
  using Vals = std::array<std::optional<double>, kN>;
  const auto vals = [](const live::rebal::Sheet &s) { return Vals{s.net, s.debt, s.assets, s.cash, s.mv, s.fin, s.mv - s.fin, s.X, s.lev, s.maint}; };
  const auto txt = [](int c, double v) { return c == 8 ? strf("%.2f", v) : c == 9 ? strf("%.0f%%", v * 100)
                                                                                  : live::app::wan(v); };
  if (!kit::begin_fit("##sheet", kHeads, kFlags, fit))
    return;
  fit_heads(kHeads, fit, kGroup);
  const Vals now = n ? vals(*n) : Vals{}, exp = e ? vals(*e) : Vals{};
  for (int r = 0; r < 2; ++r) {
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::TextUnformatted(r ? "调仓后" : "现");
    for (int c = 0; c < kN; ++c) {
      ImGui::TableSetColumnIndex(c + 1);
      const std::optional<double> &v = (r ? exp : now)[c];
      if (!v)
        right(gray(), "—");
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
      right(gray(), "—");
      continue;
    }
    const double d = (*exp[c] - *now[c]) / std::abs(*now[c]) * 100;
    const std::string s = std::abs(d) > kChgClip ? (d > 0 ? ">+1000%" : "<-1000%") : strf("%+.1f%%", d);
    if (s == "+0.0%" || s == "-0.0%")
      right(gray(), "0");
    else
      right(kit::tint(d * kGood[c], 0), s);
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
Pay pay_of(const TabBoardState &st, const live::Snapshot *s, double owe) {
  Pay p;
  if (!s || owe <= 0)
    return p;
  p.top = static_cast<float>(std::min(s->account.cash / owe, 1.0) * 100);
  p.pct = st.pay ? std::min(*st.pay, p.top) : p.top;
  p.cap = p.full() ? HUGE_VAL : p.pct / 100 * owe;
  return p;
}

// 现金还款一行: 已清仓仍负债 只数 · 合计 (悬停列各只) · 还款比例 bar · 现金还款 (点了先确认)
void repay_ctl(app::LiveHub &hub, TabBoardState &st) {
  const live::Snapshot *s = hub.snapshot().get();
  double owe = 0;
  const std::vector<const live::Debt *> os = orphans_of(s, owe);
  const bool priv = hub.priv();
  ImGui::TextUnformatted("已清仓仍负债");
  ImGui::SameLine();
  if (os.empty())
    ImGui::TextDisabled("无");
  else
    text_col(kHot, strf("%zu 只 %s", os.size(), priv ? app::kMask : live::app::wan(owe).c_str()));
  if (ImGui::IsItemHovered()) {
    std::string t = "持仓里已无、融资负债还在的 (卖出回款没还清的融资合约); 持仓着的负债不在此列, 归调仓管\n"
                    "现金还它们: 省利息, 可用保证金也随之增";
    for (const live::Debt *d : os)
      t += strf("\n  %s 负债 %s", sec_text(hub, *d).c_str(), priv ? app::kMask : live::app::wan(d->amount).c_str());
    kit::tip("%s", t.c_str());
  }
  ImGui::SameLine(0, ImGui::GetFontSize());
  const Pay pay = pay_of(st, s, owe);
  ImGui::BeginDisabled(os.empty() || hub.busy());
  float pct = pay.pct;
  const std::string txt = os.empty() ? std::string("—") : strf("%.0f%% · %s", pct, priv ? app::kMask : live::app::wan(pay.amount(owe)).c_str());
  if (cap_slider("##pay", pct, pay.top, pay.top, ImGui::GetFontSize() * 9, txt, text()))
    st.pay = pct;
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("还款比例: 全长 = 已清仓仍负债合计, 默认 = 现金够还到的; 灰 = 现金不够还的\n"
             "欠款少的先还 (逐只还清再下一只, 只内按开仓日期), 少点几笔; 拖到 100%% = 全部还清 (各合约还到应还, 含利息, 不留尾巴)");
  ImGui::SameLine();
  ImGui::BeginDisabled(pay.amount(owe) < 0.01);
  if (ImGui::SmallButton("现金还款"))
    st.pay_ask = true;
  ImGui::EndDisabled();
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("客户端「融资业务 › 现金还款」页逐笔指定合约还 (已清仓仍负债的各只, 欠款少的先还), 做完刷新一轮; 点了先确认");
}

void confirm_repay(app::LiveHub &hub, TabBoardState &st) {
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
    ImGui::Text("用现金把已清仓仍负债的融资合约全部还清 (指定合约, 欠款少的先还; 各合约还到应还, 含利息), 约 %s?", priv ? app::kMask : live::app::wan(owe).c_str());
  else
    ImGui::Text("用现金还已清仓仍负债的融资合约 (指定合约, 欠款少的先还), 共至多 %s (%.0f%%)?", priv ? app::kMask : live::app::wan(pay.cap).c_str(), pay.pct);
  for (const live::Debt *d : os)
    ImGui::Text("  %s 负债 %s", sec_text(hub, *d).c_str(), priv ? app::kMask : live::app::wan(d->amount).c_str());
  ImGui::TextDisabled("持仓着的负债不动; 额度另以现金封顶 (现金 %s)", priv || !s ? app::kMask : live::app::wan(s->account.cash).c_str());
  ImGui::BeginDisabled(os.empty() || pay.amount(owe) < 0.01 || hub.busy());
  if (kit::primary("还款")) {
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

// 控件分组: 一行一组, 左格组名, 右格控件行与定高的状态行
void groups(app::LiveHub &hub, TabBoardState &st, const View &v) {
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
  row("选中");
  sel_ctl(hub, st, v);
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
  row("调仓");
  rebal_ctl(hub, st, v);
  plan_sheet(hub, st);
  task_line(hub);
  row("账户");
  const app::PlanView &pv = hub.plan();
  sheet(pv.now ? &*pv.now : nullptr, pv.plan ? &pv.plan->exp : nullptr, hub.priv(), st.account_fit);
  repay_ctl(hub, st);
  ImGui::EndTable();
}

// ---------- 持仓表 ----------

// 持仓表上方的提示行 (定高): 帧没出的原因、无持仓、持仓表里没有的代码的挂单
void info_line(app::LiveHub &hub, const std::set<std::string> &held) {
  const app::BoardView &v = hub.board();
  if (!v.err.empty())
    return text_col(kRed, "✗ " + v.err);
  if (!v.wait.empty())
    return ImGui::TextDisabled("%s%s", v.wait.c_str(), v.frame ? " · 表为上一份" : "");
  if (v.frame->rows.empty())
    return ImGui::TextDisabled("无持仓");
  const auto &pendings = v.snap->pendings;
  std::string s;
  int n = 0;
  for (const live::Pending &o : pendings.list)
    if (!held.count(o.code)) {
      ++n;
      s += strf("%s%s %s %lld股 @%.3f %s", s.empty() ? "" : "、", live::side_name(o.side), sec_text(hub, o).c_str(),
                static_cast<long long>(o.qty - o.filled), o.price, o.status.c_str());
    }
  if (!n)
    return ImGui::TextUnformatted("");
  ImGui::Text("表外挂单 %d 笔: %s", n, s.c_str());
  if (ImGui::IsItemHovered())
    kit::tip("%s", s.c_str());
}

// 状态列: 今日成交 ●、挂单 ○, 按方向着色
struct Flows {
  std::map<std::string, std::vector<const live::Fill *>> fills;
  std::map<std::string, std::vector<const live::Pending *>> pendings;
};
Flows flows_of(const live::Snapshot &s) {
  Flows f;
  for (const live::Fill &x : s.fills.rows)
    f.fills[x.code].push_back(&x);
  for (const live::Pending &x : s.pendings.list)
    f.pendings[x.code].push_back(&x);
  return f;
}
void flow_cell(const Flows &f, const std::string &code, bool priv) {
  const auto fi = f.fills.find(code);
  const auto oi = f.pendings.find(code);
  if (priv) {
    if (fi != f.fills.end() || oi != f.pendings.end())
      masked();
    return;
  }
  std::string tips;
  bool any = false;
  const auto mark_side = [&](const char *m, auto &xs) {
    for (const int s : live::kSides)
      if (std::any_of(xs.begin(), xs.end(), [&](auto *x) { return x->side == s; })) {
        if (any)
          ImGui::SameLine(0, 0);
        text_col(side_col(s), m);
        any = true;
      }
  };
  if (fi != f.fills.end()) {
    mark_side("●", fi->second);
    tips += strf("成交 %zu 笔\n", fi->second.size());
    for (const live::Fill *x : fi->second)
      tips += strf("  %s %s %lld股 @%.3f\n", live::side_name(x->side), base::hms(x->sec).c_str(), static_cast<long long>(x->qty), x->price);
  }
  if (oi != f.pendings.end()) {
    mark_side("○", oi->second);
    tips += strf("挂单 %zu 笔\n", oi->second.size());
    for (const live::Pending *x : oi->second)
      tips += strf("  %s %s %lld%s股 @%.3f %s\n", live::side_name(x->side), base::hms(x->sec).c_str(), static_cast<long long>(x->qty - x->filled),
                   x->filled ? strf("/%lld", static_cast<long long>(x->qty)).c_str() : "", x->price, x->status.c_str());
  }
  if (any && ImGui::IsItemHovered())
    kit::tip("%s", tips.c_str());
}

// 下单按钮: 买卖镜像各几额一个 (买侧额由大到小 ⇄ 卖侧由小到大, 两侧额大的在外), 填充 = 该额的滑点色;
// 未持有的卖不了; 点了直接下 (解锁与否由 can 管)
struct OrderBtn {
  int side;
  size_t idx;
};
constexpr std::array<OrderBtn, 6> kOrderBtns = {{{live::kBuy, 2}, {live::kBuy, 1}, {live::kBuy, 0}, {live::kSell, 0}, {live::kSell, 1}, {live::kSell, 2}}};

void order_cell(app::LiveHub &hub, TabBoardState &st, const live::board::Row &r, bool can) {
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
    if (!x.price)
      return t + "\n对手盘空";
    const char *worse = x.full ? "" : ">";
    return t + strf("\n预期成交价 %s%.3f\n滑点 %s%.1fbp\n成本 %s%.1f 元", x.full ? "" : s > 0 ? ">"
                                                                                              : "<",
                    *x.price, worse, *x.pct, worse, *x.cost);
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
    const bool hit = ImGui::SmallButton(strf("%s##o%zu", size_text(n).c_str(), i).c_str());
    ImGui::EndDisabled();
    ImGui::PopStyleColor(fill ? 2 : 1);
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("%s", btn_tip(x, s).c_str());
    if (hit)
      hub.submit(r.code, s, n, s > 0 && st.fin ? live::Credit::Margin : live::Credit::Plain);
  }
  ImGui::PopStyleVar();
  ImGui::EndDisabled();
}

void confirm_run(app::LiveHub &hub, TabBoardState &st) {
  if (st.run) {
    ImGui::OpenPopup("确认调仓");
    st.run = false;
  }
  if (!ImGui::BeginPopupModal("确认调仓", nullptr, ImGuiWindowFlags_AlwaysAutoResize))
    return;
  const app::PlanView &pv = hub.plan();
  const live::rebal::Plan *p = pv.plan && pv.wait.empty() ? &*pv.plan : nullptr;
  if (!p) {
    ImGui::TextDisabled("试算已失效");
  } else {
    int sell = 0, buy = 0;
    for (const live::rebal::Order &o : p->orders)
      (o.side < 0 ? sell : buy)++;
    ImGui::Text("范围 %s: 卖 %d 单、现金买 %d 单, 买入 %s, 成本约 %.0f 元?", focus_name(hub, st).c_str(), sell, buy, money(hub, p->use).c_str(), p->cost);
    ImGui::TextDisabled("先卖后买, 一单没下成只记下、接着下; 末了刷新一轮, 按持仓变动回写范围内的因子, 范围外的不动");
  }
  ImGui::BeginDisabled(!p || hub.busy() || !hub.doubt().empty() || !hub.wipe().empty());
  if (kit::primary("执行")) {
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
  kColLock,
  kColCode,
  kColName,
  kColPosPct,
  kColFlow,
  kColFin,
  kColOrder,
  kColDayPct,
  kColDay,
  kColPnlPct,
  kColMv,
  kColTgt,
  kColOwn,
  kColBars,
  kColSell,
  kColAmt,
  kColCount
};
constexpr const char *kHeads[kColCount] = {"锁", "代码", "名称", "仓位%", "状态", "融", "买 / 卖", "当日%", "当日", "盈亏%", "市值", "目标", "归属", "融资|可卖", "卖出", "金额"};

using Caps = std::unordered_map<std::string, double>;           // 代码 → 总市值 [亿元]
using Holds = std::map<std::string, const live::rebal::Hold *>; // 代码 → 试算的持仓行

// 代码 → 全局 id (资产轴, 账户一侧同一查法); 资产库没就绪或本地库没有 → 无
std::optional<uint32_t> id_of(const state::SharedData &data, const std::string &code) {
  if (!data.task_state.database.asset_info_ready)
    return std::nullopt;
  const data::fundamental::AssetAxis &ax = data::fundamental::asset_axis();
  const size_t id = ax.find(code_ex(code, rule::exch_of(code)));
  return id < ax.size() ? std::optional<uint32_t>(static_cast<uint32_t>(id)) : std::nullopt;
}

// 本地库最新收盘的总市值; 没有即不记
void add_cap(Caps &caps, const state::SharedData &data, const std::string &code) {
  const std::optional<uint32_t> id = id_of(data, code);
  if (!id || *id >= data.asset_info.stocks.size())
    return;
  if (const data::asset::StockInfo *s = data.asset_info.find(*id); s && std::isfinite(s->mcap))
    caps.emplace(code, s->mcap);
}

ImGuiTableColumnFlags col_flags(int c) {
  switch (c) {
  case kColCode:
  case kColName:
    return 0;
  case kColLock:
  case kColFlow:
  case kColFin:
  case kColOrder:
  case kColOwn:
  case kColSell:
  case kColAmt:
    return ImGuiTableColumnFlags_NoSort;
  default:
    return ImGuiTableColumnFlags_PreferSortDescending;
  }
}

// 账户目标股数 (动的 = 试算的, 否则 = 持仓)
int64_t want_of(const View &v, const std::string &code, int64_t bal) {
  if (!v.plan)
    return bal;
  const auto i = v.plan->want.find(code);
  return i == v.plan->want.end() ? bal : i->second;
}

// 排序键: 代码 / 名称按串, 其余按数值 (空值 = kNoKey); 融资·可卖按融资占市值; 目标按目标市值
kit::SheetKey sort_key(const live::board::Row &r, int c, const View &v, const app::LiveHub &hub, const live::Snapshot &s) {
  const auto num = [](const std::optional<double> &x) { return x.value_or(kit::kNoKey); };
  switch (c) {
  case kColCode:
    return r.code;
  case kColName:
    return r.name;
  case kColPosPct:
    return num(r.position_pct);
  case kColDayPct:
    return num(r.day_pnl_pct);
  case kColDay:
    return num(r.day_pnl);
  case kColPnlPct:
    return num(r.pnl_pct);
  case kColMv:
    return num(r.market_value);
  case kColTgt: {
    const live::Position *h = s.positions.find(r.code);
    return static_cast<double>(want_of(v, r.code, h ? h->balance : 0)) * v.price(r.code, hub);
  }
  case kColBars:
    return r.margin_value && r.market_value.value_or(0) > 0 ? *r.margin_value / *r.market_value : kit::kNoKey;
  default:
    assert(false);
    return kit::kNoKey;
  }
}

// 表头点选排序 (三态, 不排 = 帧序; sheet_order): 今日清仓恒在后 (组), 空值恒末
std::vector<const live::board::Row *> sorted(const live::board::Frame &f, const View &v, const app::LiveHub &hub, const live::Snapshot &s) {
  std::vector<const live::board::Row *> rows;
  for (const live::board::Row &r : f.rows)
    rows.push_back(&r);
  const kit::SheetSort so = kit::sheet_sort();
  sheet_order(rows, so, [&](const live::board::Row *r) { return sort_key(*r, so.col, v, hub, s); }, [](const live::board::Row *r) { return r->closed; });
  return rows;
}

void head_tip(int c, const live::board::Frame &f) {
  switch (c) {
  case kColLock:
    return kit::tip("小锁: 点 = 锁仓 / 解锁 (即时生效)\n锁仓 = 整只退出归属、调仓不动, 出各池的持有与理论持股; 解锁回池外未分配");
  case kColCode:
    return kit::tip("点代码 = 选中这只 (调仓范围 = 本只); 点行别处 = 看行情");
  case kColName:
    return kit::tip("名称: 青 = 在账户目标里, 灰 = 今日清仓 / 这次不入的\n表末 = 账户目标里未持有的, 再接名单里未持有的; 悬停看总市值、归宿池、名单序与不补 / 不卖的原因");
  case kColFlow:
    return kit::tip("● 今日成交 · ○ 挂单, 买红卖绿; 悬停看逐笔");
  case kColFin:
    return kit::tip("R = 融资标的且融资状态正常 (两融条款缓存 ∧ 本地两融明细, 试算未出即空); 悬停看折算率 / 保证金比例");
  case kColOrder: {
    std::string s;
    for (const auto [side, k] : kOrderBtns)
      s += strf("%s%s%s %s", s.empty() ? "" : " · ", live::side_name(side), size_text(live::kNotionals[k]).c_str(), slip_text(f.slips[side][k]).c_str());
    return kit::tip("滑点 p = 万分之一, 正 = 成本; 按钮填充 绿 < %.0fp ≤ 黄 < %.0fp ≤ 红, 解锁后点了直接下单 (手动买入的进未分配)\n持仓按占比加权 %s", kSlipOk, kSlipHi, s.c_str());
  }
  case kColDayPct:
  case kColDay:
    return kit::tip("当日盈亏: 按成交价自算 (毛, 不扣费); 与持仓的今买 / 今卖对不上即空; 未持有的当日%% = 现价 / 昨收 − 1\n"
                    "合计行的当日%% = 当日盈亏 / 昨净资产 (现金 + 总市值 − 负债 − 当日盈亏, 信用账户未读即无)");
  case kColPnlPct:
    return kit::tip("持仓盈亏%%: 券商口径, 随现价平移; 悬停看金额");
  case kColPosPct:
  case kColMv:
    return kit::tip("仓位占比 · 总市值; 字色按仓位相对最重的一只, 越轻越灰淡");
  case kColTgt:
    return kit::tip("账户目标市值 (各因子目标 + 未分配) 与现市值之差; 红 = 单票封顶");
  case kColOwn:
    return kit::tip("持有 / 要持有它的因子: 色点 + 池内排名前 x%% (青 = 进线内, 灰 = 跌出出线), ▲▼ = 本次加减; 空心圈 + 金额 = 未分配 (调仓不动); 锁仓 = 锁仓");
  case kColBars:
    return kit::tip("上 = 融资部分, 下 = 可卖部分 (占市值); 悬停看金额");
  case kColSell:
    return kit::tip("调仓先卖的拖卖出\n只停在能成单的档: 够起买股数、够最小单元, 整手或连同零股 (零股只能一次卖完), 末档全卖 (按比例卖的卖满不管最小单元)\n"
                    "卖 = 按比例: 卖出总 bar 按同一比例分到范围内各只的所选部分, 可再逐只调, 总 bar 随之变\n"
                    "卖 = 按目标: 卖出由试算自定, 滑杆只显示\n"
                    "橙 = 本只有融资负债: 担保品卖出的回款先还本只负债 (券商自动), 余下才进现金, 卖后剩下的转为非融资");
  case kColAmt:
    return kit::tip("调仓金额: 买 / 卖 [万], 买红卖绿, 0 占位; 卖 = 拖到的股数 × 现价\n悬停看成本拆分与原因");
  default:
    return;
  }
}

// 卖出滑杆 (配置里的股数, 拖动即 snap 到能成单的); 本只有融资负债且在卖即标橙 (卖出回款先还它); 悬停看股数
void sell_slider(app::LiveHub &hub, const live::rebal::Hold &h, bool priv) {
  const live::rebal::Cfg &cfg = hub.in().cfg;
  int64_t n = live::rebal::selling(h, cfg);
  const bool owed = h.debt > 0 && n > 0;
  if (owed) {
    ImGui::PushStyleColor(ImGuiCol_SliderGrab, kHot);
    ImGui::PushStyleColor(ImGuiCol_SliderGrabActive, kHot);
  }
  const bool by_bar = cfg.how == live::rebal::How::Bar;
  ImGui::BeginDisabled(cfg.how == live::rebal::How::Target || cfg.lock.contains(h.code) || live::rebal::snap(h, cfg.unit, static_cast<double>(h.avail), false, by_bar) == 0 ||
                       hub.busy());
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
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled)) {
    const auto w = [&](int64_t q) { return priv ? std::string(app::kMask) : live::app::wan(static_cast<double>(q) * h.price); };
    kit::Card c{.title = "卖 " + w(n)};
    c.row("可卖", w(h.avail)).row("持仓", w(h.bal)).row("其中非融资", w(h.own));
    if (h.debt > 0)
      c.row("融资负债", priv ? app::kMask : live::app::wan(h.debt)).note("担保品卖出的回款先还它 (券商自动), 余下才进现金; 卖后剩下的转为非融资");
    if (!h.stay.empty())
      c.note("不卖: " + h.stay);
    if (cfg.lock.contains(h.code))
      c.note("锁仓: 不卖");
    c.show();
  }
}

// 一行的调仓: 金额 (买 / 卖)、成本、悬停说明; 持仓行带卖 (h, 拖到 n 股), 要买的带一腿 (t)
struct Amount {
  double buy = 0, sell = 0;
};
struct RowPlan {
  Amount amount;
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
    if (!t->why.empty())
      fails.push_back("不可买: " + t->why);
    else if (!t->skip.empty())
      line("不补: " + t->skip);
    if (t->leg.order) {
      p.amount.buy += t->leg.order->amount;
      take(*t->leg.order);
    } else if (!t->leg.skip.empty())
      fails.push_back(strf("买 %s 不成单: %s", priv ? app::kMask : live::app::wan(t->leg.want).c_str(), t->leg.skip.c_str()));
  }
  if (h && !h->stay.empty())
    line("不卖: " + h->stay);
  if (h && n) {
    p.amount.sell = static_cast<double>(n) * h->price;
    p.owed = h->debt > 0;
    if (n != std::min(h->sell, h->avail))
      p.pending = true;
    else if (const std::optional<live::rebal::Order> &o = h->leg.order) {
      take(*o);
      if (p.owed)
        line(strf("卖出回款先还本只融资负债 (券商自动): 预计还 %s / 负债 %s, 余下进现金", priv ? app::kMask : live::app::wan(o->fin).c_str(), priv ? app::kMask : live::app::wan(h->debt).c_str()));
    } else
      fails.push_back(strf("卖 %s 不成单: %s", priv ? app::kMask : live::app::wan(h->leg.want).c_str(), h->leg.skip.c_str()));
  }
  if (p.slip || p.fee)
    line(strf("成本 %.0f 元: 滑点 %.0f · 费 %.0f", p.slip + p.fee, p.slip, p.fee));
  for (const std::string &s : fails)
    line(s);
  p.failed = !fails.empty();
  return p;
}
// 金额格: 买/卖 W, 买红卖绿 (owed = 卖的这只有融资负债: 卖额橙), 0 占位不着色; 拖了还没回算 …, 有单不成 ✗; 悬停出说明; 计入合计
void amount_cell(const RowPlan &p, bool priv, Amount *sum) {
  if (sum)
    sum->buy += p.amount.buy, sum->sell += p.amount.sell;
  bool hover = false;
  if (p.amount.buy || p.amount.sell) {
    if (priv)
      masked_num(), hover = ImGui::IsItemHovered();
    else {
      const auto num = [](double v, const ImVec4 &c) { return v ? Seg{c, strf("%.1f", v / 1e4)} : Seg{gray(), "0"}; };
      hover = right_segs(std::array{num(p.amount.buy, side_col(live::kBuy)), Seg{gray(), "/"}, num(p.amount.sell, p.owed ? kHot : side_col(live::kSell)),
                                    Seg{gray(), p.pending ? "W…" : p.failed ? "W✗"
                                                                            : "W"}});
    }
  } else if (p.failed || !p.tip.empty()) {
    hover = right(gray(), p.failed ? "✗" : "·");
  }
  if (hover && !p.tip.empty())
    kit::tip("%s", p.tip.c_str());
}

// 归属格: 持有 / 要持有它的各因子 (色点 + 排名 + ▲▼) 与未分配 (空心圈 + 金额); 锁仓的只写「锁仓」; 只说金额, 不说股数
void own_cell(const app::LiveHub &hub, const View &v, const std::string &code) {
  if (hub.in().cfg.lock.contains(code))
    return text_col(kHot, "锁仓");
  bool first = true;
  const auto gap = [&] {
    if (!first)
      ImGui::SameLine(0, ImGui::GetFontSize() * 0.4f);
    first = false;
  };
  for (size_t k = 0; k < v.fs.size(); ++k) {
    const int64_t th = at(v.fs[k].factor->theo, code), tg = at(*v.tgt[k], code);
    if (!th && !tg)
      continue;
    gap();
    ImGui::BeginGroup();
    dot(factor_col(k));
    ImGui::SameLine(0, 0);
    const std::optional<float> p = hub.pct(v.fs[k], code);
    const live::app::Fund::Band b = p ? v.fs[k].factor->band(static_cast<uint16_t>(std::lround(*p * factor::stat::kRankMax))) : live::app::Fund::kOut;
    text_col(b == live::app::Fund::kIn ? kAcc : b == live::app::Fund::kOut ? gray()
                                                                           : text(),
             p ? strf("%.0f", std::max(1.0f, (1 - *p) * 100)) : std::string("—"));
    if (tg != th) {
      ImGui::SameLine(0, 0);
      text_col(side_col(tg > th ? live::kBuy : live::kSell), tg > th ? "▲" : "▼");
    }
    ImGui::EndGroup();
    if (ImGui::IsItemHovered())
      kit::Card{.title = v.fs[k].strat->name + " › " + hub.info(*v.fs[k].factor).name}
          .row("市值", tg != th ? money(hub, static_cast<double>(th) * v.price(code, hub)) + " → " + money(hub, static_cast<double>(tg) * v.price(code, hub))
                                : money(hub, static_cast<double>(th) * v.price(code, hub)))
          .row("排名", rank_text(p))
          .show();
  }
  if (const int64_t fr = v.free_at(code); fr > 0) {
    gap();
    ImGui::BeginGroup();
    const float h = ImGui::GetTextLineHeight();
    const ImVec2 p = ImGui::GetCursorScreenPos();
    ImGui::Dummy(ImVec2(h * 0.6f, h));
    ImGui::GetWindowDrawList()->AddCircle(ImVec2(p.x + h * 0.25f, p.y + h * 0.5f), h * 0.2f, ImGui::GetColorU32(gray()), 0, 1.2f);
    ImGui::SameLine(0, 0);
    text_col(gray(), money(hub, static_cast<double>(fr) * v.price(code, hub)));
    ImGui::EndGroup();
    if (ImGui::IsItemHovered()) {
      kit::Card{.title = "未分配 " + money(hub, static_cast<double>(fr) * v.price(code, hub)) + " · 调仓不动"}
          .note(v.home(code).empty() ? "不在任何池" : "池持有里没被本池因子认领的 (仍算池资金)")
          .show();
    }
  }
}

// 融资 / 可卖两根细条 (占市值); 悬停看金额与占比
void bars_cell(const app::LiveHub &hub, const std::optional<double> &margin, const std::optional<double> &sellable, double mv) {
  if (mv <= 0)
    return;
  const float h = ImGui::GetTextLineHeight(), w = ImGui::GetFontSize() * 2.5f;
  const ImVec2 p = ImGui::GetCursorScreenPos();
  ImGui::Dummy(ImVec2(w, h));
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const auto bar = [&](float y, double v, const ImVec4 &c) {
    const float f = static_cast<float>(std::clamp(v / mv, 0.0, 1.0));
    dl->AddRectFilled(ImVec2(p.x, y), ImVec2(p.x + w, y + h * 0.22f), ImGui::GetColorU32(ImGuiCol_FrameBg));
    dl->AddRectFilled(ImVec2(p.x, y), ImVec2(p.x + w * f, y + h * 0.22f), ImGui::GetColorU32(c));
  };
  bar(p.y + h * 0.2f, margin.value_or(0), kHot);
  bar(p.y + h * 0.58f, sellable.value_or(0), kAcc);
  if (ImGui::IsItemHovered())
    kit::Card{}.row("融资", money(hub, margin.value_or(0)) + " · " + pc(margin.value_or(0) / mv)).row("可卖", money(hub, sellable.value_or(0)) + " · " + pc(sellable.value_or(0) / mv)).show();
}

void table(const state::SharedData &data, app::LiveHub &hub, TabBoardState &st, const View &v, const live::board::Frame &f, bool can) {
  const live::Snapshot &s = *hub.board().snap;
  const Flows flows = flows_of(s);
  const auto &plan = hub.plan().plan;
  const app::Focus &fo = hub.in().focus;
  const bool priv = hub.priv();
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
  // 在不在选中的里: 账户 = 全部; 一只 = 只它 (不滤, 只亮); 未分配 = 其中的; 池 = 池持有 + 其内因子要持有的; 策略 / 因子 = 其内因子持有 / 要持有的
  const bool sub = fo.kind != K::Account && fo.kind != K::Stock;
  const auto in_focus = [&](const std::string &code) {
    if (fo.kind == K::Free || (fo.kind == K::Pool && at(v.free_in(fo.id), code) > 0))
      return at(v.free_in(fo.id), code) > 0;
    if (fo.kind == K::Lock)
      return hub.in().cfg.lock.contains(code);
    for (size_t k = 0; k < v.fs.size(); ++k)
      if (app::in_scope(fo, U::Rebal, v.fs[k]) && (at(v.fs[k].factor->theo, code) > 0 || at(*v.tgt[k], code) > 0))
        return true;
    return false;
  };
  // 表上一行: 名单 · 只看选中的
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 8);
  const app::Inputs::List &list = hub.in().list;
  if (ImGui::BeginCombo("名单", list.name.empty() ? "(无)" : list.name.c_str())) {
    if (ImGui::Selectable("(无)", list.name.empty()))
      hub.set_list("");
    for (const std::string &n : hub.lists())
      if (ImGui::Selectable(n.c_str(), n == list.name))
        hub.set_list(n);
    ImGui::EndCombo();
  }
  if (ImGui::IsItemHovered())
    kit::tip("名单只供看与手动下单, 不进归属: 未持有的接在表末 (按名单序); 买了进未分配\noutput/config/live/lists/<名>.csv, 每行首列一个 6 位代码, 行序即排名; 新在前, 选中即重读");
  if (!list.err.empty()) {
    ImGui::SameLine();
    text_col(kRed, "✗ " + list.err);
  }
  if (sub) {
    ImGui::SameLine(0, ImGui::GetFontSize());
    ImGui::TextDisabled("选中");
    ImGui::SameLine();
    text_col(kAcc, focus_name(hub, st));
    ImGui::SameLine();
    ImGui::Checkbox("只看选中的", &st.only);
  }
  std::vector<const char *> heads(std::begin(kHeads), std::end(kHeads));
  if (!kit::begin_fit("##pos", heads, kFlags | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate, st.pos_fit))
    return;
  for (int c = 0; c < kColCount; ++c)
    ImGui::TableSetupColumn(kHeads[c], col_flags(c));
  ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
  for (int c = 0; c < kColCount; ++c) {
    ImGui::TableSetColumnIndex(c);
    if (c != kColOrder) {
      kit::head_cell({kit::fit_name(kHeads[c], st.pos_fit.wrap).c_str()});
      if (ImGui::IsItemHovered())
        head_tip(c, f);
      continue;
    }
    // 表头只铺底与悬停, 列名与解锁框另画在上面 (TableHeader 之后不能 SameLine)
    const ImVec2 at0 = ImGui::GetCursorScreenPos();
    ImGui::TableHeader("##order");
    if (ImGui::IsItemHovered())
      head_tip(c, f);
    ImGui::SetCursorScreenPos(at0);
    ImGui::TextUnformatted(kHeads[c]);
    ImGui::SameLine();
    ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0, 0));
    ImGui::Checkbox("解锁", &st.armed);
    ImGui::PopStyleVar();
    ImGuiTableColumn &col = ImGui::GetCurrentTable()->Columns[c];
    col.ContentMaxXHeadersIdeal = std::max(col.ContentMaxXHeadersIdeal, ImGui::GetItemRectMax().x);
    if (ImGui::IsItemHovered())
      kit::tip("勾上才下得了单");
  }
  double top = 0;
  for (const live::board::Row &r : f.rows)
    top = std::max(top, r.position_pct.value_or(0));
  int held = 0, fin = 0;
  double pos_pct = 0, margin = 0, sellable = 0, tgt_sum = 0;
  Amount amount;
  // 一行的公共格: 代码 (点 = 选中这只) · 名称 (悬停 = 总市值 / 归宿池 / 名单序 / 原因) · 状态 · 融 · 目标 · 归属 · 金额
  const auto code_cell = [&](const std::string &code) {
    ImGui::TableSetColumnIndex(kColCode);
    const ImVec2 p = ImGui::GetCursorScreenPos();
    if (ImGui::Selectable("##row", st.sel == code, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap))
      st.sel = code;
    if (st.sel == code)
      kit::accent();
    ImGui::SetCursorScreenPos(p);
    if (ImGui::TextLink(priv ? app::kMask : code.c_str()))
      focus(hub, st, K::Stock, code);
    const bool fade = sub && !in_focus(code);
    if (fade || (fo.kind == K::Stock && fo.id == code))
      ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, ImGui::GetColorU32(fade ? ImVec4(0, 0, 0, 0.35f) : ImVec4(kAcc.x, kAcc.y, kAcc.z, 0.18f)));
  };
  const auto name_cell = [&](const ImVec4 &c, const std::string &code, const std::string &name, const RowPlan &rp) {
    ImGui::TableSetColumnIndex(kColName);
    if (priv)
      return masked();
    text_col(c, name);
    if (!ImGui::IsItemHovered())
      return;
    kit::Card card{.title = name};
    if (const auto i = caps.find(code); i != caps.end())
      card.row("总市值", strf("%.0f 亿", i->second));
    std::string owner; // 持有它的池 (黏性) + 池外未分配
    for (const live::app::Fund::Pool &p : hub.fund().pools)
      if (p.held.contains(code))
        owner += (owner.empty() ? "" : " · ") + pool_name(st, p.name);
    if (at(v.free_in(""), code) > 0)
      owner += owner.empty() ? "池外" : " · 池外";
    if (!owner.empty())
      card.row("所属", owner);
    if (const auto i = std::ranges::find(list.codes, code); i != list.codes.end())
      card.row("名单", strf("%s #%td", list.name.c_str(), i - list.codes.begin() + 1));
    if (!rp.tip.empty())
      card.note(rp.tip);
    card.show();
  };
  const auto fin_cell = [&](bool financeable, const std::optional<double> &rate, const std::optional<double> &ratio) {
    ImGui::TableSetColumnIndex(kColFin);
    if (!financeable)
      return;
    text_col(kHot, "R");
    if (ImGui::IsItemHovered())
      kit::Card{}.row("折算率", rate ? strf("%.2f", *rate) : "—").row("保证金比例", ratio ? strf("%.2f", *ratio) : "—").show();
  };
  const auto tgt_cell = [&](const std::string &code, int64_t bal, double mv) {
    ImGui::TableSetColumnIndex(kColTgt);
    const int64_t w = want_of(v, code, bal);
    const double tv = static_cast<double>(w) * v.price(code, hub), d = tv - mv;
    tgt_sum += tv;
    if (!w && !bal)
      return;
    if (priv)
      return masked_num();
    const bool capped = plan && plan->capped.contains(code);
    if (std::abs(d) >= 100)
      right_segs(std::array{Seg{capped ? kRed : text(), live::app::wan(tv)}, Seg{kit::tint(d, 0), " " + live::app::wan(d, true)}});
    else
      right(capped ? kRed : text(), live::app::wan(tv));
    if (ImGui::IsItemHovered()) {
      kit::Card c{.title = "账户目标 " + live::app::wan(tv)};
      c.row("现", live::app::wan(mv));
      if (capped)
        c.note(strf("单票封顶 (%s 总资产)", pc(hub.in().cfg.cap).c_str()));
      c.show();
    }
  };
  const auto pnl_cell = [&](int c, const std::optional<double> &pct, const std::optional<double> &amount_v, const char *what) {
    ImGui::TableSetColumnIndex(c);
    if (!pct)
      return;
    if (priv)
      return masked_num();
    if (right(kit::tint(*pct, 0), strf("%+.2f", *pct)) && amount_v)
      kit::tip("%s %s", what, live::app::wan(*amount_v, true).c_str());
  };
  for (const live::board::Row *p : sorted(f, v, hub, s)) {
    const live::board::Row &r = *p;
    if (sub && st.only && !in_focus(r.code))
      continue;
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
    const live::Position *ps = s.positions.find(r.code);
    const int64_t bal = ps ? ps->balance : 0;

    code_cell(r.code);
    if (!r.closed) {
      ImGui::TableSetColumnIndex(kColLock);
      lock_btn(hub, r.code);
    }
    const ImVec4 wc = weight_col(r.position_pct, top);
    name_cell(r.closed ? gray() : want_of(v, r.code, bal) > 0 ? kAcc
                                                              : text(),
              r.code, r.name, rp);
    ImGui::TableSetColumnIndex(kColPosPct);
    if (r.position_pct)
      right(wc, strf("%.2f", *r.position_pct));
    ImGui::TableSetColumnIndex(kColFlow);
    flow_cell(flows, r.code, priv);
    if (h) {
      fin_cell(h->financeable, h->rate, h->ratio);
      fin += h->financeable;
    }
    ImGui::TableSetColumnIndex(kColOrder);
    order_cell(hub, st, r, can);
    pnl_cell(kColDayPct, r.day_pnl_pct, std::nullopt, "");
    ImGui::TableSetColumnIndex(kColDay);
    if (r.day_pnl && priv)
      masked_num();
    else if (r.day_pnl)
      right(kit::tint(*r.day_pnl, 0), live::app::wan(*r.day_pnl, true));
    pnl_cell(kColPnlPct, r.pnl_pct, r.pnl, "盈亏");
    ImGui::TableSetColumnIndex(kColMv);
    if (r.market_value && priv)
      masked_num();
    else if (r.market_value)
      right(wc, live::app::wan(mv));
    tgt_cell(r.code, bal, mv);
    ImGui::TableSetColumnIndex(kColOwn);
    own_cell(hub, v, r.code);
    ImGui::TableSetColumnIndex(kColBars);
    bars_cell(hub, r.margin_value, r.sellable_value, mv);
    if (h) {
      ImGui::TableSetColumnIndex(kColSell);
      sell_slider(hub, *h, priv);
    }
    ImGui::TableSetColumnIndex(kColAmt);
    amount_cell(rp, priv, &amount);
    ImGui::PopID();
  }
  // 表末: 账户目标里未持有的 (要买的), 再接名单里未持有的 (按名单序); 有行情的 (可买的) 照持仓出买入按钮与当日涨跌
  std::set<std::string> shown;
  for (const live::board::Row &r : f.rows)
    shown.insert(r.code);
  std::vector<std::string> tail;
  if (plan)
    for (const live::rebal::Target &t : plan->targets)
      if (!shown.contains(t.code) && shown.insert(t.code).second)
        tail.push_back(t.code);
  for (const std::string &c : list.codes)
    if (shown.insert(c).second)
      tail.push_back(c);
  const std::shared_ptr<const live::Quotes> &quotes = hub.board().quotes;
  assert(quotes && "帧出了即有行情");
  for (const std::string &code : tail) {
    if (sub && st.only && !in_focus(code))
      continue;
    ImGui::TableNextRow();
    ImGui::PushID(code.c_str());
    const live::rebal::Target *t = lookup(tgts, code);
    const RowPlan rp = row_plan(nullptr, 0, t, priv);
    const std::string name = hub.name_of(code, t ? t->name : code);
    code_cell(code);
    name_cell(rp.amount.buy ? kAcc : gray(), code, name, rp);
    ImGui::TableSetColumnIndex(kColFlow);
    flow_cell(flows, code, priv);
    const live::Term *term = hub.in().terms.merged ? hub.in().terms.merged->find(code) : nullptr;
    if (term)
      fin_cell(term->financeable && live::rebal::why(term).empty(), term->rate, term->ratio);
    if (const auto q = quotes->find(code); q != quotes->end() && live::rebal::why(term).empty()) {
      const live::board::Row r = live::board::quoted(code, name, q->second);
      ImGui::TableSetColumnIndex(kColOrder);
      order_cell(hub, st, r, can);
      pnl_cell(kColDayPct, r.day_pnl_pct, std::nullopt, "");
    }
    tgt_cell(code, 0, 0);
    ImGui::TableSetColumnIndex(kColOwn);
    own_cell(hub, v, code);
    ImGui::TableSetColumnIndex(kColAmt);
    amount_cell(rp, priv, &amount);
    ImGui::PopID();
  }
  ImGui::TableNextRow();
  ImGui::TableSetColumnIndex(kColCode);
  ImGui::TextUnformatted("合计");
  ImGui::Text("%d 只", held);
  ImGui::TableSetColumnIndex(kColPosPct);
  right(strf("%.2f", pos_pct));
  ImGui::TableSetColumnIndex(kColFlow);
  if (priv)
    masked();
  else {
    ImGui::Text("●%zu", s.fills.rows.size());
    ImGui::Text("○%zu", s.pendings.list.size());
  }
  ImGui::TableSetColumnIndex(kColFin);
  if (plan)
    text_col(kHot, std::to_string(fin));
  if (f.synced) {
    ImGui::TableSetColumnIndex(kColDayPct);
    const double ret = f.day_pnl / (s.account.cash + f.market_value - s.account.debt - f.day_pnl) * 100;
    right(kit::tint(ret, 0), strf("%+.2f", ret));
  }
  ImGui::TableSetColumnIndex(kColDay);
  if (f.synced)
    right(kit::tint(f.day_pnl, 0), priv ? std::string(app::kMask) : live::app::wan(f.day_pnl, true));
  else if (priv)
    masked_num();
  else {
    text_col(kRed, "不全");
    if (ImGui::IsItemHovered())
      kit::tip("成交与持仓今买 / 今卖对不上, 当日盈亏不全 (点刷新)");
  }
  ImGui::TableSetColumnIndex(kColPnlPct);
  if (priv)
    masked_num();
  else
    right(kit::tint(f.pnl, 0), live::app::wan(f.pnl, true));
  ImGui::TableSetColumnIndex(kColMv);
  if (priv)
    masked_num();
  else
    right(live::app::wan(f.market_value));
  ImGui::TableSetColumnIndex(kColTgt);
  if (priv)
    masked_num();
  else
    right(live::app::wan(tgt_sum));
  ImGui::TableSetColumnIndex(kColBars);
  bars_cell(hub, margin, sellable, f.market_value);
  ImGui::TableSetColumnIndex(kColAmt);
  RowPlan total;
  total.amount = amount;
  if (plan && plan->cost)
    total.tip = strf("成本 %.0f 元", plan->cost);
  amount_cell(total, priv, nullptr);
  end_fit(heads, st.pos_fit);
}

// 事务日志: 落盘文件 + 留给页面的尾巴, 跟到底
void journal(app::LiveHub &hub, bool priv) {
  const auto &t = hub.task();
  if (!t)
    return;
  if (!kit::fold("事务日志"))
    return;
  ImGui::TextDisabled("%s", t->file.c_str());
  begin_panel("##log", kit::Tone::Mid, ImVec2(0, ImGui::GetTextLineHeightWithSpacing() * 12));
  for (const app::LogLine &l : t->log)
    if (priv)
      ImGui::TextDisabled("%8.2f %s %s", l.t, l.kind.c_str(), app::kMask);
    else
      ImGui::Text("%8.2f %s %s", l.t, l.kind.c_str(), l.text.c_str());
  if (ImGui::GetScrollY() >= ImGui::GetScrollMaxY())
    ImGui::SetScrollHereY(1.0f);
  kit::end_panel();
}

// 右栏: 选中行 (持仓或表末) 的行情图
void chart(state::SharedData &data, market::app::MarketHub &quote, TabBoardState &st, bool priv) {
  if (!data.task_state.database.asset_info_ready)
    return ImGui::TextDisabled("行情图要本地资产库就绪 (见 Database)");
  const std::vector<std::string> &codes = data.asset_info.codes;
  const std::optional<uint32_t> id = st.sel.empty() ? std::nullopt : id_of(data, st.sel);
  market::gui::want(quote, st.stock, id ? *id : market::quote::Ref::kNone);
  std::string title;
  if (const uint32_t k = st.stock.shown; k != market::quote::Ref::kNone) {
    assert(k < codes.size());
    const data::asset::StockInfo *info = k < data.asset_info.stocks.size() ? data.asset_info.find(k) : nullptr;
    title = priv ? app::kMask : (info && !info->name.empty() ? info->name : std::string("-")) + "  " + codes[k];
  }
  market::gui::render_stock_panel(quote, st.stock, title);
}

} // namespace

void render_tab_board(state::SharedData &data, app::LiveHub &hub, market::app::MarketHub &quote, TabBoardState &st) {
  assert(hub.connected());
  if (hub.in().cfg.fee != data.cfg.fee) // 调仓试算的费率 = 系统配置 (同一份费率表)
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.fee = data.cfg.fee; });
  const app::BoardView &bv = hub.board();
  std::set<std::string> held;
  if (bv.frame)
    for (const live::board::Row &r : bv.frame->rows)
      held.insert(r.code);
  const View v = view_of(hub);

  const float w = ImGui::GetContentRegionAvail().x;
  ImGui::BeginChild("##board_left", ImVec2(w * st.split, 0), ImGuiChildFlags_None, ImGuiWindowFlags_HorizontalScrollbar);
  ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kFontScale);
  const float em = ImGui::GetFontSize();
  ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(em * 0.4f, em * 0.15f));
  ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(em * 0.3f, em * 0.05f));
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(em * 0.3f, em * 0.08f));
  overview(hub, st, v);
  groups(hub, st, v);
  info_line(hub, held);
  if (bv.frame)
    table(data, hub, st, v, *bv.frame, st.armed && !hub.busy());
  journal(hub, hub.priv());
  ImGui::PopStyleVar(3);
  ImGui::PopFont();
  ImGui::EndChild();
  ImGui::SameLine();
  kit::begin_panel("##board_right", kit::Tone::Mid, ImVec2(0, ImGui::GetContentRegionAvail().y), 0, kit::kPanelPadTight);
  chart(data, quote, st, hub.priv());
  kit::end_panel();
  confirm_run(hub, st);
  confirm_repay(hub, st);
}

} // namespace live::gui
