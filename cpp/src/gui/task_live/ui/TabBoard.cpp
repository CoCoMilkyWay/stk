#include "gui/task_live/ui/TabBoard.hpp"

#include "features/Panel/PoolSpec.hpp" // 池的显示名 (子池表的别名)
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
#include <filesystem>
#include <functional>
#include <map>
#include <set>
#include <span>
#include <unordered_map>
#include <vector>

namespace GUI::Live {

namespace {

using live::strf;
using Bal = live::rebal::Bal;
using K = Focus::Kind;

const ImVec4 kGreen = kDn, kRed = kUp, kHot = kStratCol, kAcc = kHead;
inline ImVec4 side_col(int s) { return s > 0 ? kRed : kGreen; } // 买红卖绿
inline ImVec4 grey() { return ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled); }
inline ImVec4 text() { return ImGui::GetStyleColorVec4(ImGuiCol_Text); }
// 因子色 (摊平序循环) / 持仓条的两段与竖线
constexpr std::array<ImVec4, 8> kFacCols{ImVec4(0.35f, 0.65f, 1.00f, 1.f), ImVec4(0.97f, 0.47f, 0.73f, 1.f), ImVec4(0.49f, 0.91f, 0.53f, 1.f),
                                         ImVec4(1.00f, 0.65f, 0.34f, 1.f), ImVec4(0.82f, 0.66f, 1.00f, 1.f), ImVec4(0.34f, 0.83f, 0.87f, 1.f),
                                         ImVec4(0.89f, 0.70f, 0.26f, 1.f), ImVec4(1.00f, 0.48f, 0.45f, 1.f)};
inline ImVec4 fac_col(size_t k) { return kFacCols[k % kFacCols.size()]; }
constexpr ImVec4 kZoneIn(0.49f, 0.52f, 0.58f, 1.f), kZoneKeep(0.29f, 0.32f, 0.38f, 1.f), kTick(0.60f, 0.63f, 0.68f, 1.f);

// 表格只留淡横线 (无行底色、无竖线); 线色见 board 左栏的样式
constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_NoHostExtendX;
constexpr size_t kOrderLines = 2; // 下单组的状态行: 最近几单
constexpr size_t kCardRows = 14;  // 悬停卡逐只列至多几只

std::string slip_txt(const std::optional<double> &v) { return v ? strf("%.1fp", *v) : "-"; }
std::optional<ImVec4> slip_col(const std::optional<double> &v) {
  if (!v)
    return std::nullopt;
  return *v < kSlipOk ? kGreen : *v < kSlipHi ? kHot
                                              : kRed;
}

std::string wan_pnl(double v) { return wan(v, true); }
std::string size_txt(double n) { return strf("%.0fW", n / 1e4); } // 下单额 (整万)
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
bool right(const ImVec4 &c, const std::string &s) { return right_segs(std::array{Seg{c, s}}); }
bool right(const std::string &s) { return right(text(), s); }
void masked() { ImGui::TextDisabled("%s", kMask); } // 隐私下遮住的格: 不出悬停提示
void masked_num() { right(grey(), kMask); }
std::string sec_txt(const live::Sec &s, bool priv) { return priv ? kMask : s.code + " " + s.name; }
// 快照里的一只 (券商名) 换本地简称
std::string sec_txt(const LiveHub &hub, const live::Sec &s) { return hub.priv() ? kMask : s.code + " " + hub.name_of(s.code, s.name); }
std::string name_txt(const LiveHub &hub, const std::string &code) { return hub.priv() ? kMask : hub.name_of(code, code); }
std::string money(const LiveHub &hub, double v) { return hub.priv() ? kMask : wan(v); }

// 仓位轻重的字色: 占比相对截面最重的一只, 越轻越灰淡
ImVec4 weight_col(const std::optional<double> &w, double top) {
  const float f = w && top > 0 ? static_cast<float>(std::clamp(*w / top, 0.0, 1.0)) : 0.f;
  ImVec4 lo = grey();
  lo.w *= 0.6f;
  return ImLerp(lo, text(), f);
}

// 悬停卡: 标题 · 「名 值」两列 (名灰, 值右对齐) · 灰注; 不同位置各给所指之物的一张
struct Card {
  std::string title;
  std::vector<std::pair<std::string, std::string>> kv;
  std::vector<std::string> notes;
  Card &row(std::string k, std::string v) {
    kv.emplace_back(std::move(k), std::move(v));
    return *this;
  }
  Card &note(std::string s) {
    notes.push_back(std::move(s));
    return *this;
  }
  void show() const {
    ImGui::BeginTooltip();
    if (!title.empty())
      ImGui::TextUnformatted(title.c_str());
    if (!kv.empty() && ImGui::BeginTable("##card", 2, ImGuiTableFlags_SizingFixedFit)) {
      for (const auto &[k, v] : kv) {
        ImGui::TableNextRow();
        ImGui::TableSetColumnIndex(0);
        ImGui::TextDisabled("%s", k.c_str());
        ImGui::TableSetColumnIndex(1);
        right(v);
      }
      ImGui::EndTable();
    }
    for (const std::string &n : notes)
      ImGui::TextDisabled("%s", n.c_str());
    ImGui::EndTooltip();
  }
};

// ---------- 一帧的资金视图 ----------

// 摊平的因子与各自的目标 (试算对得上即其目标, 否则理论) · 未分配 (快照 − Σ 理论, 锁仓的除外) 按归宿池分 · 锁仓 · 持仓现价与融资占比 · 账户各项 (快照)
struct View {
  std::vector<FacAt> fs;
  std::vector<const Bal *> tgt; // [因子]
  Bal free;
  std::map<std::string, std::vector<std::string>> homes; // 归宿池名 (空 = 池外) → 未分配的各只
  std::vector<std::string> locks;                        // 锁仓的各只 (持仓里的)
  std::map<std::string, double> px, fin;                 // 持仓现价 / 持仓里融资部分的占比 (> 0 的)
  double assets = 0, net = 0, debt = 0, cash = 0, mv = 0, finmv = 0;
  const live::rebal::Plan *plan = nullptr;
  double price(const std::string &c, const LiveHub &hub) const {
    if (const auto i = px.find(c); i != px.end())
      return i->second;
    const auto &q = hub.board().quotes;
    const auto j = q ? q->find(c) : live::Quotes::const_iterator{};
    return q && j != q->end() ? j->second.price : 0;
  }
  double fin_of(const std::string &c) const {
    const auto i = fin.find(c);
    return i == fin.end() ? 0 : i->second;
  }
};
int64_t at(const Bal &b, const std::string &c) {
  const auto i = b.find(c);
  return i == b.end() ? 0 : i->second;
}
View view_of(const LiveHub &hub) {
  View v;
  v.fs = flat(hub.fund());
  const PlanView &pv = hub.plan();
  v.plan = pv.plan ? &*pv.plan : nullptr;
  const bool ok = v.plan && v.plan->tgt.size() == v.fs.size();
  for (size_t k = 0; k < v.fs.size(); ++k)
    v.tgt.push_back(ok ? &v.plan->tgt[k] : &v.fs[k].fac->theo);
  const live::Snapshot *s = hub.snapshot().get();
  if (!s)
    return v;
  Bal theo;
  for (const FacAt &a : v.fs)
    for (const auto &[c, n] : a.fac->theo)
      theo[c] += n;
  for (const live::Position &h : s->pos.list) {
    if (h.balance <= 0)
      continue;
    v.px[h.code] = h.price;
    v.mv += static_cast<double>(h.balance) * h.price;
    if (hub.in().cfg.lock.contains(h.code))
      v.locks.push_back(h.code);
    else if (const int64_t f = h.balance - at(theo, h.code); f > 0) {
      v.free[h.code] = f;
      v.homes[hub.home(h.code)].push_back(h.code);
    }
    if (const live::Debt *d = s->debts.find(h.code); d && d->qty > 0) {
      const double r = static_cast<double>(std::min(d->qty, h.balance)) / static_cast<double>(h.balance);
      v.fin[h.code] = r;
      v.finmv += r * static_cast<double>(h.balance) * h.price;
    }
  }
  v.cash = s->acct.cash;
  v.debt = s->acct.debt;
  v.assets = v.cash + v.mv;
  v.net = v.assets - v.debt;
  return v;
}

bool focused(const LiveHub &hub, K k, const std::string &id = {}) {
  const Focus &f = hub.in().focus;
  return f.kind == k && f.id == id;
}
void focus(LiveHub &hub, BoardState &st, K k, const std::string &id = {}) {
  if (k == K::Stock)
    st.sel = id;
  hub.set_focus({k, id});
}
// 因子 a 在选中的范围里 (账户 / 一只 = 全部; 池 / 策略 / 因子 = 其内的; 未分配 / 锁仓 = 无)
bool covers(const Focus &f, const FacAt &a) {
  switch (f.kind) {
  case K::Acct:
  case K::Stock:
    return true;
  case K::Pool:
    return a.pool->name == f.id;
  case K::Strat:
    return a.strat->name == f.id;
  case K::Fac:
    return a.fac->key == f.id;
  case K::Free:
  case K::Lock:
    return false;
  }
  return false;
}
// 池的显示名: 子池表的别名 (头一回用到即查表); 不在表里 = 池名, 空组合的池 = (空)
const std::string &pool_name(BoardState &st, const std::string &name) {
  if (!st.pools.contains(name)) {
    const std::vector<pool::Spec> ps = pool::load_pools();
    const std::vector<std::string> al = pool::aliases(ps);
    for (size_t i = 0; i < ps.size(); ++i)
      st.pools.emplace(pool::code(ps[i]), al[i]);
    st.pools.emplace(name, name.empty() ? std::string("(空)") : name);
  }
  return st.pools.at(name);
}
// 范围的名字 (执行旁注 / 确认框)
std::string focus_name(const LiveHub &hub, BoardState &st, const View &v) {
  const Focus &f = hub.in().focus;
  switch (f.kind) {
  case K::Acct:
    return "全账户";
  case K::Pool:
    return "池 " + pool_name(st, f.id);
  case K::Strat:
    return "策略 " + f.id;
  case K::Fac:
    for (const FacAt &a : v.fs)
      if (a.fac->key == f.id)
        return "因子 " + hub.info(*a.fac).name;
    return "因子";
  case K::Stock:
    return "本只 " + name_txt(hub, f.id);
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
// 块 (账户 / 池 / 策略 / 侧栏): 圆角淡底 + 很浅的边, 层级靠底色深浅 (账户最深 → 池 → 策略); 选中 = 白细边
enum class Tone : uint8_t { Acct,
                            Pool,
                            Strat };
void begin_box(const char *id, Tone t, bool sel) {
  constexpr ImVec4 kBg[] = {ImVec4(0.055f, 0.063f, 0.078f, 1.f), ImVec4(0.078f, 0.090f, 0.114f, 1.f), ImVec4(0.106f, 0.118f, 0.145f, 1.f)};
  const float em = ImGui::GetFontSize();
  ImGui::PushStyleColor(ImGuiCol_ChildBg, kBg[static_cast<int>(t)]);
  ImGui::PushStyleColor(ImGuiCol_Border, sel ? ImVec4(1.f, 1.f, 1.f, 0.85f) : ImVec4(1.f, 1.f, 1.f, 0.08f));
  ImGui::PushStyleVar(ImGuiStyleVar_ChildRounding, em * 0.3f);
  ImGui::PushStyleVar(ImGuiStyleVar_ChildBorderSize, 1.f);
  ImGui::PushStyleVar(ImGuiStyleVar_WindowPadding, ImVec2(em * 0.4f, em * 0.25f));
  ImGui::BeginChild(id, ImVec2(0, 0), ImGuiChildFlags_Borders | ImGuiChildFlags_AutoResizeY);
  ImGui::PopStyleVar(3);
  ImGui::PopStyleColor(2);
}
// 白细边描住上一项 (块里的一行被选中)
void outline() { ImGui::GetWindowDrawList()->AddRect(ImGui::GetItemRectMin(), ImGui::GetItemRectMax(), IM_COL32(255, 255, 255, 215), ImGui::GetFontSize() * 0.2f); }

// 一块的头 (池 / 策略 / 未分配): 整行可点 (选中由块的白边表示; row = 块里的一行, 选中即自描白边), 名在左、占比段在右; 返回是否悬停
bool box_head(LiveHub &hub, BoardState &st, K kind, const std::string &id, const std::string &name, const ImVec4 &col, std::span<const Seg> segs, bool row = false) {
  const ImVec2 p = ImGui::GetCursorScreenPos();
  if (ImGui::Selectable(strf("##h%d|%s", static_cast<int>(kind), id.c_str()).c_str(), false, ImGuiSelectableFlags_AllowOverlap))
    focus(hub, st, kind, id);
  const bool hov = ImGui::IsItemHovered();
  if (row && focused(hub, kind, id))
    outline();
  ImGui::SetCursorScreenPos(p);
  text_col(col, name);
  ImGui::SameLine();
  right_segs(segs);
  return hov;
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
std::vector<Pick> picks_of(const LiveHub &hub, const View &v, size_t k) {
  const FacAt &a = v.fs[k];
  std::set<std::string> codes;
  for (const auto &[c, n] : a.fac->theo)
    codes.insert(c);
  for (const auto &[c, n] : *v.tgt[k])
    codes.insert(c);
  std::vector<Pick> out;
  for (const std::string &c : codes)
    out.push_back({c, hub.pct(a, c), at(a.fac->theo, c), at(*v.tgt[k], c)});
  std::ranges::sort(out, [](const Pick &x, const Pick &y) { return x.pct.value_or(-1) > y.pct.value_or(-1); });
  return out;
}
std::string rank_txt(const std::optional<float> &p) { return p ? strf("前 %.0f%%", std::max(1.0f, (1 - *p) * 100)) : "无分"; }
const char *act_txt(const Pick &p) { return !p.theo ? "新进" : !p.tgt       ? "卖出"
                                                           : p.tgt > p.theo ? "加"
                                                           : p.tgt < p.theo ? "减"
                                                                            : ""; }

// 持仓条 (见头注): 横 = 池内排名 (左端最前), 亮段进线内 · 暗段到出线 · 小竖线进 / 出线, 每只一个圈; exp = 按目标
void fac_bar(const View &v, const std::vector<Pick> &ps, const Fund::Fac &f, const ImVec4 &col, bool exp) {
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

// 因子 k 此刻的实际权重 = 理论持股 (exp = 试算的目标) 的市值占总资产; 目标权重 = 策略内等权 (FacAt::share), 不可配
double actual(const LiveHub &hub, const View &v, size_t k, bool exp) {
  double mv = 0;
  for (const auto &[c, n] : exp ? *v.tgt[k] : v.fs[k].fac->theo)
    mv += static_cast<double>(n) * v.price(c, hub);
  return v.assets > 0 ? mv / v.assets : 0;
}

// 因子行: 名 · 实际权重 · 持仓条 · 持有 / 满仓 · 年换手; 整行可点, 各格悬停各一张卡
void fac_row(LiveHub &hub, BoardState &st, const View &v, size_t k) {
  const FacAt &a = v.fs[k];
  const Fund::Fac &f = *a.fac;
  const LiveHub::FacInfo info = hub.info(f);
  const auto book = hub.in().books.find(f.key);
  const int cap = book == hub.in().books.end() ? 0 : book->second.cap;
  const double share = a.share(), money_f = share * v.assets, act = actual(hub, v, k, st.exp);
  const std::vector<Pick> ps = picks_of(hub, v, k);
  const auto held = std::ranges::count_if(ps, [&](const Pick &p) { return (st.exp ? p.tgt : p.theo) > 0; });
  const ImVec4 col = fac_col(k);
  const Focus &fo = hub.in().focus;

  ImGui::TableNextRow();
  ImGui::TableSetColumnIndex(0);
  const ImVec2 p = ImGui::GetCursorScreenPos();
  if (ImGui::Selectable(("##f" + f.key).c_str(), false, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap))
    focus(hub, st, K::Fac, f.key);
  if (focused(hub, K::Fac, f.key))
    outline();
  mark(fo.kind == K::Stock && std::ranges::any_of(ps, [&](const Pick &x) { return x.code == fo.id; }), (fo.kind == K::Pool || fo.kind == K::Strat) && covers(fo, a));
  ImGui::SetCursorScreenPos(p);
  dot(col);
  ImGui::SameLine(0, 0);
  ImGui::TextUnformatted(info.name.c_str());
  if (ImGui::IsItemHovered()) {
    Card c{.title = info.name};
    c.note(strf("%s · %s · %s", std::filesystem::path(f.e.file).stem().string().c_str(), Engine::factor_level(f.e.lv).name, std::string(hold_token(f.e.hold)).c_str()));
    if (!info.note.empty())
      c.note(info.note);
    c.show();
  }
  ImGui::TableSetColumnIndex(1);
  if (right(pc(act)))
    Card{.title = "实际 " + pc(act) + " · 目标 " + pc(share)}
        .row("实际市值", money(hub, act * v.assets))
        .row("目标资金", money(hub, money_f))
        .row("每只", cap ? money(hub, money_f / cap) : "—")
        .note(strf("策略内等权 1/%zu (不可配); 实际 = 理论持股的市值", a.strat->facs.size()))
        .show();
  // 持仓条 / 持有数同一张卡: 进出线 + 逐只排名与本次动作
  const auto hold_card = [&] {
    Card c{.title = strf("持有 %d / 满仓 %s", static_cast<int>(held), cap ? std::to_string(cap).c_str() : "—")};
    c.row("进线", "前 " + pc(f.in())).row("出线", "前 " + pc(f.out()));
    if (const auto i = hub.in().pools.find(a.pool->name); i != hub.in().pools.end())
      c.row("池", strf("%zu 只", i->second.size()));
    for (size_t j = 0; j < std::min(ps.size(), kCardRows); ++j) {
      const Pick &x = ps[j];
      c.row(name_txt(hub, x.code), rank_txt(x.pct) + (*act_txt(x) ? std::string(" · ") + act_txt(x) : "") + (x.theo && v.fin_of(x.code) > 0 ? " · 融" : ""));
    }
    if (ps.size() > kCardRows)
      c.note(strf("另 %zu 只", ps.size() - kCardRows));
    c.show();
  };
  ImGui::TableSetColumnIndex(2);
  fac_bar(v, ps, f, col, st.exp);
  if (ImGui::IsItemHovered())
    hold_card();
  ImGui::TableSetColumnIndex(3);
  if (right_segs(std::array{Seg{text(), std::to_string(held)}, Seg{grey(), cap ? strf("/%d", cap) : std::string("/—")}}))
    hold_card();
  ImGui::TableSetColumnIndex(4);
  if (right_segs(std::array{Seg{text(), info.turn ? strf("%.0f", *info.turn) : std::string("—")}, Seg{grey(), "x"}})) {
    Card c{.title = info.turn ? strf("预期年换手 %.0f 倍", *info.turn) : std::string("年换手读不到")};
    c.note(strf("回测缓冲本 (进前 %s · 出前 %s) 的单边换手", pc(f.in()).c_str(), pc(f.out()).c_str()));
    if (info.turn)
      c.row("年成本约", pc(*info.turn * 0.002)).note("按单边 20bp");
    c.show();
  }
}

// 策略的自有 / 融资 / 现金: 各因子理论持股按持仓的融资占比拆, 现金 = 资金高出持仓的
Card money_card(const LiveHub &hub, const View &v, const std::string &title, const std::function<bool(const FacAt &)> &in) {
  double own = 0, fin = 0, cash = 0, all = 0;
  for (const FacAt &a : v.fs) {
    if (!in(a))
      continue;
    double mv = 0, f = 0;
    for (const auto &[c, n] : a.fac->theo) {
      const double x = static_cast<double>(n) * v.price(c, hub);
      mv += x, f += x * v.fin_of(c);
    }
    const double m = a.share() * v.assets;
    own += mv - f, fin += f, cash += std::max(0.0, m - mv), all += m;
  }
  return Card{.title = title}.row("资金", money(hub, all)).row("自有", money(hub, own)).row("融资", money(hub, fin)).row("现金", money(hub, cash));
}

// 一份未分配 (归宿池 home, 空 = 池外): 只数 · 持仓占比 / 留的份额 (超出标橙), 悬停逐只; 选中即调仓范围
void free_row(LiveHub &hub, BoardState &st, const View &v, const std::string &home, double share) {
  const auto it = v.homes.find(home);
  const std::vector<std::string> none;
  const std::vector<std::string> &codes = it == v.homes.end() ? none : it->second;
  double mv = 0;
  for (const std::string &c : codes)
    mv += static_cast<double>(at(v.free, c)) * v.price(c, hub);
  const double held = v.assets > 0 ? mv / v.assets : 0;
  const bool over = held > share + 1e-9;
  const Seg segs[] = {{text(), pc(held)}, {over ? kHot : grey(), " 份额 " + pc(share)}};
  const std::string name = (home.empty() ? std::string("池外未分配") : std::string("未分配")) + strf(" %zu 只", codes.size());
  if (box_head(hub, st, K::Free, home, name, grey(), segs, !home.empty())) {
    Card c{.title = (home.empty() ? std::string("池外") : pool_name(st, home)) + " 未分配 · 调仓不动"};
    c.note(home.empty() ? "不在任何池" : "池里没有因子认领 (不在缓冲带内 / 槽已满)");
    c.row("持仓", pc(held)).row(over ? "留的份额 (超出)" : "留的份额", pc(share));
    for (size_t j = 0; j < std::min(codes.size(), kCardRows); ++j) {
      const std::string &x = codes[j];
      c.row(name_txt(hub, x), money(hub, static_cast<double>(at(v.free, x)) * v.price(x, hub)) + (v.fin_of(x) > 0 ? " · 融" : ""));
    }
    if (codes.size() > kCardRows)
      c.note(strf("另 %zu 只", codes.size() - kCardRows));
    c.show();
  }
  const Focus &fo = hub.in().focus;
  mark(fo.kind == K::Stock && std::ranges::find(codes, fo.id) != codes.end(), false);
}

void strat_box(LiveHub &hub, BoardState &st, const View &v, const Fund::Pool &p, const Fund::Strat &s) {
  ImGui::PushID(s.name.c_str());
  begin_box("##strat", Tone::Strat, focused(hub, K::Strat, s.name));
  const Seg head[] = {{text(), pc(p.e * s.e)}};
  if (box_head(hub, st, K::Strat, s.name, s.why.empty() ? s.name : s.name + " ✗", s.why.empty() ? text() : kRed, head)) {
    Card c = money_card(hub, v, s.name, [&](const FacAt &a) { return a.strat == &s; });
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
    right(grey(), "占比");
    ImGui::TableSetColumnIndex(2);
    ImGui::TextDisabled("多头 ←");
    ImGui::SameLine();
    right(grey(), "→ 空头");
    if (ImGui::IsItemHovered())
      tip("池内排名: 左端排名最前 (多头), 右端最后");
    ImGui::TableSetColumnIndex(3);
    right(grey(), "持有");
    ImGui::TableSetColumnIndex(4);
    right(grey(), "换手");
    for (size_t k = 0; k < v.fs.size(); ++k)
      if (v.fs[k].strat == &s)
        fac_row(hub, st, v, k);
    ImGui::EndTable();
  }
  ImGui::EndChild();
  ImGui::PopID();
}

void pool_box(LiveHub &hub, BoardState &st, const View &v, const Fund::Pool &p) {
  begin_box("##pool", Tone::Pool, focused(hub, K::Pool, p.name));
  const Seg head[] = {{text(), pc(p.e)}};
  if (box_head(hub, st, K::Pool, p.name, pool_name(st, p.name), kAcc, head)) {
    Card c = money_card(hub, v, pool_name(st, p.name), [&](const FacAt &a) { return a.pool == &p; });
    c.note(p.name);
    if (const auto i = hub.in().pools.find(p.name); i != hub.in().pools.end())
      c.row("只数", strf("%zu", i->second.size()));
    c.show();
  }
  double e = 0;
  for (const Fund::Strat &s : p.strats) {
    strat_box(hub, st, v, p, s);
    e += s.e;
  }
  free_row(hub, st, v, p.name, p.e * std::max(0.0, 1 - e));
  ImGui::EndChild();
}

// 锁仓一块 (侧栏, 有锁仓才出): 只数 · 占总资产, 悬停逐只; 点 = 选中 (看各只、逐只解锁); 调仓不动
void lock_box(LiveHub &hub, BoardState &st, const View &v) {
  if (v.locks.empty())
    return;
  double mv = 0;
  for (const std::string &c : v.locks)
    mv += static_cast<double>(hub.snapshot()->pos.find(c)->balance) * v.price(c, hub);
  begin_box("##lock", Tone::Pool, focused(hub, K::Lock));
  const Seg segs[] = {{text(), pc(v.assets > 0 ? mv / v.assets : 0)}};
  const bool hov = box_head(hub, st, K::Lock, "", strf("锁仓 %zu 只", v.locks.size()), kHot, segs);
  const Focus &fo = hub.in().focus;
  mark(fo.kind == K::Stock && std::ranges::find(v.locks, fo.id) != v.locks.end(), false);
  ImGui::EndChild();
  if (!hov)
    return;
  Card c{.title = "锁仓 · 调仓不动"};
  c.note("退出了归属; 锁时其市值已从所在策略的份额里扣, 解锁回未分配 (份额不加回)");
  for (size_t j = 0; j < std::min(v.locks.size(), kCardRows); ++j)
    c.row(name_txt(hub, v.locks[j]), money(hub, static_cast<double>(hub.snapshot()->pos.find(v.locks[j])->balance) * v.price(v.locks[j], hub)));
  if (v.locks.size() > kCardRows)
    c.note(strf("另 %zu 只", v.locks.size() - kCardRows));
  c.show();
}

// 账户构成条 (账户块头下): 整个账户持仓按 各池 (已归属 + 本池未分配) · 锁仓 · 池外未分配 · 现金 分段, 宽 = 占总资产; 悬停各段看额
constexpr std::array<ImVec4, 3> kPoolCols{ImVec4(0.24f, 0.44f, 0.71f, 1.f), ImVec4(0.48f, 0.36f, 0.71f, 1.f), ImVec4(0.18f, 0.56f, 0.51f, 1.f)};
void acct_bar(const LiveHub &hub, BoardState &st, const View &v) {
  struct Part {
    std::string name;
    double own = 0, free = 0; // 已归属 / 未分配 (锁仓、现金记在 own)
    ImVec4 col;
  };
  std::vector<Part> parts;
  const auto val = [&](const std::string &c, int64_t n) { return static_cast<double>(n) * v.price(c, hub); };
  for (size_t i = 0; i < hub.fund().pools.size(); ++i) {
    const Fund::Pool &p = hub.fund().pools[i];
    Part x{.name = pool_name(st, p.name), .col = kPoolCols[i % kPoolCols.size()]};
    for (const FacAt &a : v.fs)
      if (a.pool == &p)
        for (const auto &[c, n] : a.fac->theo)
          x.own += val(c, n);
    if (const auto h = v.homes.find(p.name); h != v.homes.end())
      for (const std::string &c : h->second)
        x.free += val(c, at(v.free, c));
    parts.push_back(std::move(x));
  }
  Part lock{.name = "锁仓", .col = kHot}, out{.name = "池外未分配", .col = grey()};
  for (const std::string &c : v.locks)
    lock.own += val(c, hub.snapshot()->pos.find(c)->balance);
  if (const auto h = v.homes.find(""); h != v.homes.end())
    for (const std::string &c : h->second)
      out.free += val(c, at(v.free, c));
  parts.push_back(std::move(lock));
  parts.push_back(std::move(out));
  parts.push_back({.name = "现金", .own = std::max(0.0, v.cash), .col = ImGui::GetStyleColorVec4(ImGuiCol_FrameBgHovered)});
  const float h = ImGui::GetTextLineHeight() * 0.5f, w = ImGui::GetContentRegionAvail().x;
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::Dummy(ImVec2(w, h));
  const bool hov = ImGui::IsItemHovered();
  const float mx = ImGui::GetIO().MousePos.x;
  ImDrawList *dl = ImGui::GetWindowDrawList();
  dl->AddRectFilled(p0, ImVec2(p0.x + w, p0.y + h), ImGui::GetColorU32(ImGuiCol_FrameBg));
  float x = p0.x;
  for (const Part &q : parts) {
    const float dx = v.assets > 0 ? static_cast<float>((q.own + q.free) / v.assets) * w : 0;
    if (dx <= 0)
      continue;
    ImVec4 lite = q.col;
    lite.w *= 0.45f;
    const float xo = x + static_cast<float>(v.assets > 0 ? q.own / v.assets : 0) * w; // 已归属 实 · 未分配 淡
    dl->AddRectFilled(ImVec2(x, p0.y), ImVec2(xo, p0.y + h), ImGui::GetColorU32(q.col));
    dl->AddRectFilled(ImVec2(xo, p0.y), ImVec2(x + dx, p0.y + h), ImGui::GetColorU32(lite));
    if (hov && mx >= x && mx < x + dx) {
      Card c{.title = q.name + " " + money(hub, q.own + q.free)};
      c.row("占总资产", pc((q.own + q.free) / v.assets));
      if (q.free > 0 && q.own > 0)
        c.row("已归属", money(hub, q.own)).row("未分配", money(hub, q.free));
      c.show();
    }
    x += dx;
  }
}

// 分段按钮: 一组相连的小按钮, 选中的亮底、余者淡; 返回点了的下标 (-1 = 没点)
int seg_btns(std::span<const char *const> labels, int cur, std::span<const char *const> tips) {
  const float em = ImGui::GetFontSize();
  int hit = -1;
  ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(0, 0));
  ImGui::PushStyleVar(ImGuiStyleVar_FrameRounding, em * 0.2f);
  for (size_t i = 0; i < labels.size(); ++i) {
    if (i)
      ImGui::SameLine();
    const bool on = static_cast<int>(i) == cur;
    ImGui::PushStyleColor(ImGuiCol_Text, on ? text() : grey());
    ImGui::PushStyleColor(ImGuiCol_Button, on ? ImVec4(0.22f, 0.27f, 0.35f, 1.f) : ImVec4(1.f, 1.f, 1.f, 0.04f));
    ImGui::PushStyleColor(ImGuiCol_ButtonHovered, ImVec4(0.26f, 0.32f, 0.42f, 1.f));
    ImGui::PushStyleColor(ImGuiCol_ButtonActive, ImVec4(0.30f, 0.37f, 0.48f, 1.f));
    if (ImGui::SmallButton(labels[i]))
      hit = static_cast<int>(i);
    ImGui::PopStyleColor(4);
    if (ImGui::IsItemHovered())
      tip("%s", tips[i]);
  }
  ImGui::PopStyleVar(2);
  return hit;
}

// 顶行 (现 / 调仓后 · 读法) + 账户一大块: 头 (点 = 选中账户) = 总资产 · 持仓 · 杠杆, 账户构成条, 池并排 (宽按份额, 有保底) + 侧栏锁仓 / 池外未分配
void overview(LiveHub &hub, BoardState &st, const View &v) {
  const float em = ImGui::GetFontSize();
  ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(em * 0.4f, em * 0.3f)); // 块与块之间留缝
  constexpr const char *kViews[] = {"现", "调仓后"}, *kViewTips[] = {"各因子按理论持股", "各因子按试算的目标 (范围外的 = 理论)"};
  if (const int i = seg_btns(kViews, st.exp ? 1 : 0, kViewTips); i >= 0)
    st.exp = i == 1;
  ImGui::SameLine(0, em);
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered())
    Card{.title = "读法"}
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
  begin_box("##acct", Tone::Acct, focused(hub, K::Acct));
  const Seg head[] = {{grey(), "总资产 "}, {text(), money(hub, v.assets)}, {grey(), "  持仓 "}, {text(), pc(v.assets > 0 ? v.mv / v.assets : 0)}, {grey(), "  杠杆 "}, {text(), strf("%.2f", v.net > 0 ? v.mv / v.net : 0.0)}};
  if (box_head(hub, st, K::Acct, "", "账户", kAcc, head))
    Card{.title = "账户 (券商真值)"}
        .row("净资产", money(hub, v.net))
        .row("自有", money(hub, v.mv - v.finmv))
        .row("融资", money(hub, v.finmv))
        .row("现金", money(hub, v.cash))
        .row("维持担保", v.debt > 1 ? pc(v.assets / v.debt) : std::string("—"))
        .show();
  acct_bar(hub, st, v);
  const std::vector<Fund::Pool> &pools = hub.fund().pools;
  if (pools.empty())
    ImGui::TextDisabled("还没有策略: 选中账户, 在「选中」一行加组合");
  if (ImGui::BeginTable("##ovw", static_cast<int>(pools.size()) + 1, ImGuiTableFlags_SizingStretchProp | ImGuiTableFlags_NoPadOuterX)) {
    for (size_t i = 0; i < pools.size(); ++i)
      ImGui::TableSetupColumn(strf("##p%zu", i).c_str(), ImGuiTableColumnFlags_WidthStretch, static_cast<float>(pools[i].e) + 0.25f);
    ImGui::TableSetupColumn("##side", ImGuiTableColumnFlags_WidthFixed, em * 8);
    ImGui::TableNextRow();
    double e = 0;
    for (size_t i = 0; i < pools.size(); ++i) {
      ImGui::TableSetColumnIndex(static_cast<int>(i));
      ImGui::PushID(static_cast<int>(i));
      pool_box(hub, st, v, pools[i]);
      ImGui::PopID();
      e += pools[i].e;
    }
    ImGui::TableSetColumnIndex(static_cast<int>(pools.size()));
    lock_box(hub, st, v);
    begin_box("##out", Tone::Pool, focused(hub, K::Free, ""));
    free_row(hub, st, v, "", std::max(0.0, 1 - e));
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
void link(LiveHub &hub, BoardState &st, K kind, const std::string &id, const std::string &label) {
  if (ImGui::TextLink(strf("%s##%d|%s", label.c_str(), static_cast<int>(kind), id.c_str()).c_str()))
    focus(hub, st, kind, id);
}
// 份额滑杆 (0–100%): 拖动中只改显示, 松手才交中枢 (落盘)
void share_slider(LiveHub &hub, BoardState &st, const Focus &f, double v) {
  const std::string id = strf("%d|%s", static_cast<int>(f.kind), f.id.c_str());
  float x = st.drag && st.drag->first == id ? st.drag->second : static_cast<float>(v * 100);
  ImGui::SameLine();
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 5);
  if (ImGui::SliderFloat(("##s" + id).c_str(), &x, 0, 100, "%.0f%%"))
    st.drag = {id, x};
  if (ImGui::IsItemDeactivatedAfterEdit()) {
    hub.set_share(f, x / 100.0);
    st.drag.reset();
  }
}
// 没分给下层 (池 / 策略) 的份额 = 现金 (不买); 分超了标橙
void idle_txt(double v) {
  ImGui::TextDisabled("现金");
  ImGui::SameLine();
  text_col(v < -1e-9 ? kHot : grey(), pc(v));
  if (ImGui::IsItemHovered())
    tip("没分给下层的份额 = 现金 (不买)%s", v < -1e-9 ? "\n分超了: 下层份额之和超过 100%" : "");
}
// 小锁 (持仓才有): 点 = 锁 / 解锁, 即时生效 (口径见 LiveHub.hpp 锁仓); 锁着 = 橙、锁梁扣下, 没锁 = 灰、锁梁抬起
void lock_btn(LiveHub &hub, const std::string &code) {
  const bool on = hub.in().cfg.lock.contains(code);
  const float h = ImGui::GetTextLineHeight();
  const ImVec2 p = ImGui::GetCursorScreenPos();
  ImGui::BeginDisabled(!hub.snapshot() || hub.busy());
  if (ImGui::InvisibleButton(("##lock" + code).c_str(), ImVec2(h * 0.8f, h)))
    hub.set_lock(code, !on);
  const bool hov = ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled);
  ImGui::EndDisabled();
  ImVec4 c = on ? kHot : hov ? text()
                             : grey();
  if (!on && !hov)
    c.w *= 0.6f;
  const ImU32 col = ImGui::GetColorU32(c);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const float x0 = p.x + h * 0.1f, x1 = p.x + h * 0.7f, lift = on ? 0 : h * 0.12f;
  dl->AddRectFilled(ImVec2(x0, p.y + h * 0.45f), ImVec2(x1, p.y + h * 0.9f), col, h * 0.06f);
  dl->PathArcTo(ImVec2((x0 + x1) / 2, p.y + h * 0.45f - lift), h * 0.2f, IM_PI, 2 * IM_PI);
  dl->PathStroke(col, 0, std::max(1.f, h * 0.09f));
  if (hov)
    tip("%s", on ? "已锁仓: 退出归属、调仓不动\n点 = 解锁, 回未分配 (份额不加回)"
                 : "点 = 锁仓: 整只退出归属、调仓不动; 其各因子理论持股的市值从所在策略的份额里扣");
}

// 自动归属 / 解除归属 (范围 = 选中的对象, 即时生效不确认; 口径见 LiveHub.hpp): 对账没过或有事务在跑即灰
void attr_btns(LiveHub &hub, const View &v) {
  const Focus &f = hub.in().focus;
  size_t held = 0;
  for (const FacAt &a : v.fs)
    held += in_scope(f, a) ? a.fac->theo.size() : 0;
  const bool ok = hub.can_attribute();
  const std::string why = !hub.doubt().empty() ? "持仓不齐, 没对账" : !hub.wipe().empty() ? "有待确认的清掉"
                                                                  : hub.busy()            ? "有事务在跑"
                                                                  : !ok                   ? "还没对上账"
                                                                                          : "";
  flow(ImGui::GetFontSize() * 10);
  ImGui::BeginDisabled(!ok);
  if (ImGui::SmallButton("自动归属"))
    hub.attribute(f);
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("范围内的因子按优先级 (左池 › 上策略 › 上因子) 认领本池的未分配%s\n只认缓冲带内 (未跌出出线) 的, 排名靠前的先认; 每只至多一个槽位 (每只额), 满仓即止\n融资部分照常认; 锁仓的不认; 份额为 0 的认不到",
        why.empty() ? "" : (" (" + why + ")").c_str());
  ImGui::SameLine();
  ImGui::BeginDisabled(!ok || !held);
  if (ImGui::SmallButton("解除归属"))
    hub.release(f);
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("范围内各因子的理论持股全部转回未分配 (%zu 只次), 调仓不再动它们%s", held, why.empty() ? "" : (" (" + why + ")").c_str());
}

void sel_ctl(LiveHub &hub, BoardState &st, const View &v) {
  const Focus &f = hub.in().focus;
  const float em = ImGui::GetFontSize();
  const auto path = [&](const Fund::Pool *p, const Fund::Strat *s) {
    link(hub, st, K::Acct, "", "账户");
    if (p) {
      ImGui::SameLine(0, 0);
      ImGui::TextDisabled(" › ");
      ImGui::SameLine(0, 0);
      link(hub, st, K::Pool, p->name, pool_name(st, p->name));
    }
    if (s) {
      ImGui::SameLine(0, 0);
      ImGui::TextDisabled(" › ");
      ImGui::SameLine(0, 0);
      link(hub, st, K::Strat, s->name, s->name);
    }
  };
  const auto find_pool = [&](const std::string &n) -> const Fund::Pool * {
    for (const Fund::Pool &p : hub.fund().pools)
      if (p.name == n)
        return &p;
    return nullptr;
  };
  switch (f.kind) {
  case K::Acct: {
    path(nullptr, nullptr);
    double e = 0;
    for (const Fund::Pool &p : hub.fund().pools) {
      flow(em * 10);
      link(hub, st, K::Pool, p.name, pool_name(st, p.name));
      share_slider(hub, st, {K::Pool, p.name}, p.e);
      e += p.e;
    }
    flow(em * 6);
    idle_txt(1 - e);
    flow(em * 14);
    ImGui::TextDisabled("单票上限");
    if (ImGui::IsItemHovered())
      tip("一只票的账户目标至多占总资产多少; 超了按比例削范围内的因子");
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
        text_col(v.plan->capped.empty() ? grey() : kRed, strf("封顶 %zu 只", v.plan->capped.size()));
      }
    }
    flow(em * 8);
    ImGui::SetNextItemWidth(em * 8);
    if (ImGui::BeginCombo("##add_strat", "+ 策略")) {
      std::set<std::string> have;
      for (const Fund::Pool &p : hub.fund().pools)
        for (const Fund::Strat &s : p.strats)
          have.insert(s.name);
      for (const std::string &n : Engine::ListPortfolios())
        if (!have.contains(n) && ImGui::Selectable(n.c_str()))
          hub.add_strat(n);
      ImGui::EndCombo();
    }
    if (ImGui::IsItemHovered())
      tip("策略 = 组合 (output/market/portfolios, Alpha → Factors 编辑; 须同池), 因子 = 其条目 (进 / 出线 = 加入时的缓冲本)\n新加的份额为 0, 分了份额才调");
    attr_btns(hub, v);
    break;
  }
  case K::Pool: {
    const Fund::Pool *p = find_pool(f.id);
    if (!p)
      return path(nullptr, nullptr);
    path(p, nullptr);
    flow(em * 10);
    ImGui::TextDisabled("占总资产");
    share_slider(hub, st, f, p->e);
    double e = 0;
    for (const Fund::Strat &s : p->strats) {
      flow(em * 10);
      link(hub, st, K::Strat, s.name, s.name);
      share_slider(hub, st, {K::Strat, s.name}, s.e);
      e += s.e;
    }
    flow(em * 6);
    idle_txt(1 - e);
    attr_btns(hub, v);
    break;
  }
  case K::Strat:
  case K::Fac: {
    const FacAt *fa = nullptr;
    const Fund::Pool *p = nullptr;
    const Fund::Strat *s = nullptr;
    for (const FacAt &a : v.fs)
      if ((f.kind == K::Strat && a.strat->name == f.id) || (f.kind == K::Fac && a.fac->key == f.id))
        p = a.pool, s = a.strat, fa = f.kind == K::Fac ? &a : nullptr;
    for (const Fund::Pool &x : hub.fund().pools)
      for (const Fund::Strat &y : x.strats)
        if (f.kind == K::Strat && y.name == f.id)
          p = &x, s = &y;
    if (!s)
      return path(nullptr, nullptr);
    path(p, s);
    if (f.kind == K::Strat) {
      flow(em * 8);
      ImGui::TextDisabled("占池");
      share_slider(hub, st, f, s->e);
      // 各因子等权 (不可配), 只看实际权重
      for (size_t k = 0; k < v.fs.size(); ++k)
        if (v.fs[k].strat == s) {
          flow(em * 12);
          dot(fac_col(k));
          ImGui::SameLine(0, 0);
          link(hub, st, K::Fac, v.fs[k].fac->key, hub.info(*v.fs[k].fac).name);
          ImGui::SameLine();
          ImGui::TextDisabled("%s / %s", pc(actual(hub, v, k, false)).c_str(), pc(v.fs[k].share()).c_str());
          if (ImGui::IsItemHovered())
            tip("实际 / 目标 (占总资产); 策略内等权, 不可配");
        }
      attr_btns(hub, v);
      ImGui::SameLine();
      if (ImGui::SmallButton("移除策略"))
        hub.drop_strat(s->name);
      if (ImGui::IsItemHovered())
        tip("从 Board 移除 (组合文件不动); 其因子的理论持股转回未分配");
      if (!s->why.empty()) {
        flow(em * 12);
        text_col(kRed, "✗ " + s->why);
      }
      break;
    }
    const Fund::Fac &x = *fa->fac;
    const size_t k = static_cast<size_t>(fa - v.fs.data());
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › ");
    ImGui::SameLine(0, 0);
    dot(fac_col(k));
    ImGui::SameLine(0, 0);
    ImGui::TextUnformatted(hub.info(x).name.c_str());
    flow(em * 16);
    ImGui::TextDisabled("实际 %s · 目标 %s (策略内等权 1/%zu)", pc(actual(hub, v, k, false)).c_str(), pc(fa->share()).c_str(), fa->strat->facs.size());
    attr_btns(hub, v);
    const auto book = hub.in().books.find(x.key);
    const int cap = book == hub.in().books.end() ? 0 : book->second.cap;
    const LiveHub::FacInfo info = hub.info(x);
    const double m = fa->share() * v.assets;
    flow(em * 30);
    ImGui::TextDisabled("进前 %s · 出前 %s · 满仓 %s 只 · 年换手 %s · 每只 %s · 上次调仓 %s", pc(x.in()).c_str(), pc(x.out()).c_str(), cap ? std::to_string(cap).c_str() : "—",
                        info.turn ? strf("%.0fx", *info.turn).c_str() : "—", cap ? money(hub, m / cap).c_str() : "—", x.last.empty() ? "—" : x.last.c_str());
    // 持有的各只 (排名降序)
    ImGui::TextDisabled("持有");
    for (const Pick &q : picks_of(hub, v, k)) {
      if (!q.theo)
        continue;
      flow(em * 12);
      link(hub, st, K::Stock, q.code, name_txt(hub, q.code));
      ImGui::SameLine();
      ImGui::TextDisabled("%s · %s%s", money(hub, static_cast<double>(q.theo) * v.price(q.code, hub)).c_str(), rank_txt(q.pct).c_str(), v.fin_of(q.code) > 0 ? " · 融" : "");
    }
    break;
  }
  case K::Stock: {
    const std::string &code = f.id;
    path(nullptr, nullptr);
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › ");
    ImGui::SameLine(0, 0);
    ImGui::TextUnformatted(sec_txt(hub, {code, hub.name_of(code, code), live::market_of(code)}).c_str());
    if (hub.snapshot() && hub.snapshot()->pos.find(code)) {
      ImGui::SameLine();
      lock_btn(hub, code);
    }
    if (hub.in().cfg.lock.contains(code)) {
      flow(em * 10);
      text_col(kHot, "锁仓: 退出归属、调仓不动");
    }
    for (size_t k = 0; k < v.fs.size(); ++k) {
      const int64_t th = at(v.fs[k].fac->theo, code), tg = at(*v.tgt[k], code);
      if (!th && !tg)
        continue;
      flow(em * 14);
      dot(fac_col(k));
      ImGui::SameLine(0, 0);
      link(hub, st, K::Fac, v.fs[k].fac->key, hub.info(*v.fs[k].fac).name);
      ImGui::SameLine();
      right_segs(std::array{Seg{text(), std::to_string(th)}, Seg{grey(), "→"}, Seg{tint(static_cast<double>(tg - th), 0), std::to_string(tg)}});
    }
    if (const int64_t fr = at(v.free, code); fr > 0) {
      flow(em * 16);
      const std::string &home = hub.home(code);
      link(hub, st, K::Free, home, home.empty() ? "池外未分配" : "未分配");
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
          tip("自动换手不卖它 (卖了回款先还负债, 被迫降杠杆); 手动卖掉后再进循环");
      }
    if (v.plan) {
      const live::Snapshot *s = hub.snapshot().get();
      const live::Position *h = s ? s->pos.find(code) : nullptr;
      const int64_t bal = h ? h->balance : 0;
      const auto w = v.plan->want.find(code);
      const int64_t want = w == v.plan->want.end() ? bal : w->second;
      const bool capped = v.plan->capped.contains(code);
      flow(em * 20);
      ImGui::TextDisabled("账户");
      ImGui::SameLine();
      ImGui::Text("%s → %s", money(hub, static_cast<double>(bal) * v.price(code, hub)).c_str(), money(hub, static_cast<double>(want) * v.price(code, hub)).c_str());
      ImGui::SameLine();
      text_col(capped ? kRed : grey(), "/ 上限 " + money(hub, hub.in().cfg.cap * v.assets) + (capped ? " 封顶" : ""));
    }
    break;
  }
  case K::Free: {
    const Fund::Pool *p = f.id.empty() ? nullptr : find_pool(f.id);
    path(p, nullptr);
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › %s", p ? "未分配" : "池外未分配");
    const auto it = v.homes.find(f.id);
    const std::vector<std::string> none;
    std::vector<std::string> codes = it == v.homes.end() ? none : it->second;
    std::ranges::sort(codes, [&](const std::string &a, const std::string &b) {
      return static_cast<double>(at(v.free, a)) * v.price(a, hub) > static_cast<double>(at(v.free, b)) * v.price(b, hub);
    });
    flow(em * 20);
    ImGui::TextDisabled("%s", p ? "调仓不动: 池里没有因子认领" : "调仓不动: 不在任何池");
    if (p)
      attr_btns(hub, v);
    for (const std::string &c : codes) {
      flow(em * 14);
      link(hub, st, K::Stock, c, name_txt(hub, c));
      ImGui::SameLine();
      ImGui::TextDisabled("%s%s", money(hub, static_cast<double>(at(v.free, c)) * v.price(c, hub)).c_str(),
                          v.fin_of(c) > 0 ? " · 融" : "");
    }
    if (codes.empty()) {
      flow(em * 8);
      ImGui::TextDisabled("无未分配持仓");
    }
    break;
  }
  case K::Lock: {
    path(nullptr, nullptr);
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › 锁仓");
    flow(em * 20);
    ImGui::TextDisabled("退出归属、调仓不动; 点小锁 = 解锁, 回未分配 (份额不加回)");
    for (const std::string &c : v.locks) {
      flow(em * 12);
      lock_btn(hub, c);
      ImGui::SameLine();
      link(hub, st, K::Stock, c, name_txt(hub, c));
      ImGui::SameLine();
      ImGui::TextDisabled("%s%s", money(hub, static_cast<double>(hub.snapshot()->pos.find(c)->balance) * v.price(c, hub)).c_str(), v.fin_of(c) > 0 ? " · 融" : "");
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
    tip("遮住代码、名称与金额 (连同其悬停提示与事务日志), 比例、只数、下单与卖出各列照显");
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
    tip("只管持仓行的手动买入 (融资买入 = 手动加杠杆; 调仓只用现金), 卖出一律担保品卖出; 手动买入的进未分配");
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
                               locked ? kHot : text());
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

// 范围下拉 (卖买同形)
void scope_ctl(LiveHub &hub, const char *id, live::rebal::Scope live::rebal::Cfg::*m, bool on, const char *hint) {
  ImGui::TableNextColumn();
  int scope = static_cast<int>(hub.in().cfg.*m);
  ImGui::BeginDisabled(!on);
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 6);
  if (ImGui::Combo(id, &scope, live::rebal::kScopeNames, IM_ARRAYSIZE(live::rebal::kScopeNames)))
    hub.edit_cfg([m, scope](live::rebal::Cfg &c) { c.*m = static_cast<live::rebal::Scope>(scope); });
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("%s", hint);
}

// 调仓配置两行对仗 (列对齐): 侧 | 方式 | 部分 | 范围 | 比例 | 其余
//   卖: 按目标 / 手拖 / 按比例 | 自有 融资 | 范围 | 卖出总 bar   | 最小单元
//   买: 补到目标 (恒)          | 现金 (恒) | 范围 | 现金买入比例 | 执行 · 范围 · 动几只
void rebal_ctl(LiveHub &hub, BoardState &st, const View &v) {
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
      ImGui::SameLine();
    if (ImGui::RadioButton(strf("%s##how", live::rebal::kHows[i].name).c_str(), cfg.how == h))
      hub.edit_cfg([h](live::rebal::Cfg &c) { c.how = h; });
    if (ImGui::IsItemHovered())
      tip("%s", live::rebal::kHows[i].hint);
  }
  ImGui::TableNextColumn();
  const auto box = [&](const char *name, bool Parts::*part, const char *hint) {
    bool on = cfg.sell.parts.*part;
    ImGui::BeginDisabled(!how.parts);
    if (ImGui::Checkbox(strf("%s##sell", name).c_str(), &on))
      hub.edit_cfg([part, on](live::rebal::Cfg &c) { c.sell.parts.*part = on; });
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      tip("%s", hint);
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
      tip("卖的范围: 只动这些持仓 (按两融条款); 按目标与按比例认它, 手拖不看");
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
    tip("元, 不足此额的单不做, 新开仓至少买这么多 (卖买同用); 回车或点别处生效");
  // ---- 买 ----
  ImGui::TableNextRow();
  ImGui::TableNextColumn();
  ImGui::TextUnformatted("买");
  ImGui::TableNextColumn();
  ImGui::TextDisabled("补到目标");
  if (ImGui::IsItemHovered())
    tip("动的各只补到账户目标 (各因子目标 + 未分配); 现金不够时各缺口同比缩 (补齐率)");
  ImGui::TableNextColumn();
  ImGui::TextDisabled("现金");
  if (ImGui::IsItemHovered())
    tip("调仓只用现金买: 融资有成本, 杠杆手动融资买入加");
  scope_ctl(hub, "##scope_buy", &live::rebal::Cfg::buy, true, "买的范围: 只补这些 (按两融条款)");
  ImGui::TableNextColumn();
  int pct = static_cast<int>(std::lround(cfg.pct));
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 9);
  if (ImGui::SliderInt("现金买入", &pct, 0, 100, "%d%%"))
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.pct = pct; });
  if (ImGui::IsItemHovered())
    tip("本次用掉卖后现金的比例; 0 = 只卖");
  ImGui::TableNextColumn();
  const PlanView &pv = hub.plan();
  ImGui::BeginDisabled(!pv.plan || !pv.wait.empty() || pv.plan->orders.empty() || hub.busy() || !hub.doubt().empty() || !hub.wipe().empty());
  if (ImGui::SmallButton("执行调仓"))
    st.run = true;
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled) && (!hub.doubt().empty() || !hub.wipe().empty()))
    tip("对账没过 (见试算状态行): 持仓不齐或有待确认的清掉, 先处理");
  ImGui::SameLine();
  text_col(kAcc, focus_name(hub, st, v));
  if (ImGui::IsItemHovered())
    tip("范围 = 选中的对象 (总览 / 持仓表里点); 范围外的因子不动");
  if (v.plan) {
    const live::Snapshot *s = hub.snapshot().get();
    int n = 0;
    for (const auto &[c, w] : v.plan->want)
      if (const live::Position *h = s ? s->pos.find(c) : nullptr; w != (h ? h->balance : 0))
        ++n;
    ImGui::SameLine();
    ImGui::TextDisabled("动 %d 只", n);
  }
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

// 对账的闸 (先于试算状态, 占同一行): 待确认的清掉 = 各只 + 清掉 / 不清; 持仓不齐 = 原因. 都没有 → false
bool wipe_line(LiveHub &hub) {
  if (const std::vector<std::string> &w = hub.wipe(); !w.empty()) {
    std::string s;
    for (const std::string &c : w)
      s += (s.empty() ? "" : "、") + name_txt(hub, c);
    text_col(kHot, strf("对账要清掉 %zu 只的全部归属 (疑为读漏, 确认前不调仓): %s", w.size(), s.c_str()));
    ImGui::SameLine();
    if (ImGui::SmallButton("清掉"))
      hub.settle_wipe(true);
    if (ImGui::IsItemHovered())
      tip("确是卖光了: 清掉它们在各因子的归属");
    ImGui::SameLine();
    if (ImGui::SmallButton("不清"))
      hub.settle_wipe(false);
    if (ImGui::IsItemHovered())
      tip("是读漏了: 归属留着, 下一份快照再对");
    return true;
  }
  if (const std::string &d = hub.doubt(); !d.empty()) {
    text_col(kHot, "持仓不齐, 没对账、不调仓: " + d);
    if (ImGui::IsItemHovered())
      tip("读漏一行会把它的归属清掉 (清了回不来), 故快照齐了才对账; 点刷新再读一轮");
    return true;
  }
  return false;
}

// 试算: 状态一行 (对账的闸 / 出错 / 试算时刻 · 等什么) + 一表; 未出即空格, 在等即上一份
void plan_sheet(LiveHub &hub, BoardState &st) {
  const PlanView &v = hub.plan();
  if (wipe_line(hub)) {
  } else if (!v.err.empty())
    text_col(kRed, "✗ " + v.err);
  else if (!v.plan)
    ImGui::TextDisabled("%s", v.wait.empty() ? "(等试算)" : v.wait.c_str());
  else
    ImGui::TextDisabled("试算于 %s%s%s", live::fmt_sec(v.plan->sec).c_str(), v.wait.empty() ? "" : " · ", v.wait.c_str());
  // 列序随资金走: 卖 (还款) → 卖后 → 本次买入 (补齐率 · 入选) → 卖不了的 → 省下的 → 成本
  constexpr int kN = 9;
  constexpr const char *kHeads[kN] = {"卖出|还款", "卖后|现金", "卖后|保证金", "本次|买入", "补齐", "入选", "待手|动卖", "抵消", "成本"};
  constexpr int kGrp[kN] = {0, 1, 1, 0, 0, 0, 0, 0, 0};
  if (!begin_fit("##plan", kHeads, kFlags, st.plan_fit))
    return;
  fit_heads(kHeads, st.plan_fit, kGrp);
  ImGui::TableNextRow();
  if (v.plan) {
    const live::rebal::Plan &p = *v.plan;
    const auto w = [&](double x) { return money(hub, x); };
    const std::array<std::string, kN> cells{w(p.R), w(p.C), w(p.X), w(p.use), pc(p.alpha), strf("%d/%d", p.picked, p.gaps), strf("%zu 只", p.frozen.size()), w(p.save), strf("%.0f", p.cost)};
    const std::array<ImVec4, kN> cols{p.R > 0 ? kHot : text(), text(), text(), text(), p.alpha < 0.999 ? kHot : text(), text(), p.frozen.empty() ? grey() : kHot, text(), text()};
    for (int c = 0; c < kN; ++c) {
      ImGui::TableSetColumnIndex(c);
      if (!right(cols[c], cells[c]))
        continue;
      switch (c) {
      case 0:
        tip("手动卖的票里有融资负债的, 担保品卖出回款先还本只负债 (券商自动, 每只至多还清): 这部分不进现金, 负债等额减\n卖后现金 / 保证金与账户「调仓后」都已按它算");
        break;
      case 4:
        tip("各缺口补到的比例: 现金不够时同比缩");
        break;
      case 5:
        tip("下了买单的只数 / 补得了的缺口只数");
        break;
      case 6: {
        std::string t = "要减但有融资负债: 自动换手不卖 (卖了回款先还负债, 被迫降杠杆), 手动卖";
        for (const std::string &code : p.frozen)
          t += "\n  " + name_txt(hub, code);
        tip("%s", t.c_str());
        break;
      }
      case 7:
        tip("同票一因子买、一因子卖, 内部划转不必成交的额");
        break;
      case 8:
        tip("滑点 + 手续费 [元]");
        break;
      default:
        break;
      }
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
                                                            : text(),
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
  if (cap_slider("##pay", pct, pay.top, pay.top, ImGui::GetFontSize() * 9, txt, text()))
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

// 控件分组: 一行一组, 左格组名, 右格控件行与定高的状态行
void groups(LiveHub &hub, BoardState &st, const View &v) {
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
  const PlanView &pv = hub.plan();
  sheet(pv.now ? &*pv.now : nullptr, pv.plan ? &pv.plan->exp : nullptr, hub.priv(), st.acct_fit);
  repay_ctl(hub, st);
  ImGui::EndTable();
}

// ---------- 持仓表 ----------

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
      tips += strf("  %s %s %lld股 @%.3f\n", live::side_name(x->side), live::fmt_sec(x->sec).c_str(), static_cast<long long>(x->qty), x->price);
  }
  if (oi != f.pends.end()) {
    mark_side("○", oi->second);
    tips += strf("挂单 %zu 笔\n", oi->second.size());
    for (const live::Pending *x : oi->second)
      tips += strf("  %s %s %lld%s股 @%.3f %s\n", live::side_name(x->side), live::fmt_sec(x->sec).c_str(), static_cast<long long>(x->qty - x->filled),
                   x->filled ? strf("/%lld", static_cast<long long>(x->qty)).c_str() : "", x->price, x->status.c_str());
  }
  if (any && ImGui::IsItemHovered())
    tip("%s", tips.c_str());
}

// 下单按钮: 买卖镜像各几额一个 (买侧额由大到小 ⇄ 卖侧由小到大, 两侧额大的在外), 填充 = 该额的滑点色;
// 未持有的卖不了; 点了直接下 (解锁与否由 can 管)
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

void confirm_run(LiveHub &hub, BoardState &st, const View &v) {
  if (st.run) {
    ImGui::OpenPopup("确认调仓");
    st.run = false;
  }
  if (!ImGui::BeginPopupModal("确认调仓", nullptr, ImGuiWindowFlags_AlwaysAutoResize))
    return;
  const PlanView &pv = hub.plan();
  const live::rebal::Plan *p = pv.plan && pv.wait.empty() ? &*pv.plan : nullptr;
  if (!p) {
    ImGui::TextDisabled("试算已失效");
  } else {
    int sell = 0, buy = 0;
    for (const live::rebal::Order &o : p->orders)
      (o.side < 0 ? sell : buy)++;
    ImGui::Text("范围 %s: 卖 %d 单、现金买 %d 单, 买入 %s, 成本约 %.0f 元?", focus_name(hub, st, v).c_str(), sell, buy, money(hub, p->use).c_str(), p->cost);
    ImGui::TextDisabled("先卖后买, 一单没下成只记下、接着下; 末了刷新一轮, 按持仓变动回写范围内的因子, 范围外的不动");
  }
  ImGui::BeginDisabled(!p || hub.busy() || !hub.doubt().empty() || !hub.wipe().empty());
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
  C_LOCK,
  C_CODE,
  C_NAME,
  C_POS_PCT,
  C_FLOW,
  C_FIN,
  C_ORDER,
  C_DAY_PCT,
  C_DAY,
  C_PNL_PCT,
  C_MV,
  C_TGT,
  C_OWN,
  C_BARS,
  C_SELL,
  C_AMT,
  C_COUNT
};
constexpr const char *kHeads[C_COUNT] = {"锁", "代码", "名称", "仓位%", "状态", "融", "买 / 卖", "当日%", "当日", "盈亏%", "市值", "目标", "归属", "融资|可卖", "卖出", "金额"};

using Caps = std::unordered_map<std::string, double>;           // 代码 → 总市值 [亿元]
using Holds = std::map<std::string, const live::rebal::Hold *>; // 代码 → 试算的持仓行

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
  switch (c) {
  case C_CODE:
  case C_NAME:
    return 0;
  case C_LOCK:
  case C_FLOW:
  case C_FIN:
  case C_ORDER:
  case C_OWN:
  case C_SELL:
  case C_AMT:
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

// 数值列的排序键; 融资·可卖按融资占市值; 目标按目标市值
std::optional<double> sort_key(const live::board::Row &r, int c, const View &v, const LiveHub &hub, const live::Snapshot &s) {
  switch (c) {
  case C_POS_PCT:
    return r.position_pct;
  case C_DAY_PCT:
    return r.day_pnl_pct;
  case C_DAY:
    return r.day_pnl;
  case C_PNL_PCT:
    return r.pnl_pct;
  case C_MV:
    return r.market_value;
  case C_TGT: {
    const live::Position *h = s.pos.find(r.code);
    return static_cast<double>(want_of(v, r.code, h ? h->balance : 0)) * v.price(r.code, hub);
  }
  case C_BARS:
    return r.margin_value && r.market_value.value_or(0) > 0 ? std::optional<double>(*r.margin_value / *r.market_value) : std::nullopt;
  default:
    assert(false);
    return std::nullopt;
  }
}

// 表头点选排序 (三态, 不排 = 帧序); 今日清仓恒在后, 空值恒在有值后.
// imgui.ini 存的排序列是列下标, 列表改过后可能落在不可排的列上: 当不排
std::vector<const live::board::Row *> sorted(const live::board::Frame &f, const View &v, const LiveHub &hub, const live::Snapshot &s) {
  std::vector<const live::board::Row *> rows;
  for (const live::board::Row &r : f.rows)
    rows.push_back(&r);
  const ImGuiTableSortSpecs *ss = ImGui::TableGetSortSpecs();
  if (!ss || !ss->SpecsCount || ss->Specs[0].ColumnIndex >= C_COUNT || col_flags(ss->Specs[0].ColumnIndex) & ImGuiTableColumnFlags_NoSort)
    return rows;
  const int c = ss->Specs[0].ColumnIndex;
  const bool desc = ss->Specs[0].SortDirection == ImGuiSortDirection_Descending;
  std::stable_sort(rows.begin(), rows.end(), [&](const live::board::Row *a, const live::board::Row *b) {
    if (a->closed != b->closed)
      return b->closed;
    if (c == C_CODE || c == C_NAME) {
      const std::string &x = c == C_CODE ? a->code : a->name, &y = c == C_CODE ? b->code : b->name;
      return desc ? y < x : x < y;
    }
    const std::optional<double> x = sort_key(*a, c, v, hub, s), y = sort_key(*b, c, v, hub, s);
    if (!x || !y)
      return x && !y;
    return desc ? *y < *x : *x < *y;
  });
  return rows;
}

void head_tip(int c, const live::board::Frame &f) {
  switch (c) {
  case C_LOCK:
    return tip("小锁: 点 = 锁仓 / 解锁 (即时生效)\n锁仓 = 整只退出归属、调仓不动, 其各因子理论持股的市值从所在策略的份额里扣; 解锁回未分配, 份额不加回");
  case C_CODE:
    return tip("点代码 = 选中这只 (调仓范围 = 本只); 点行别处 = 看行情");
  case C_NAME:
    return tip("名称: 青 = 在账户目标里, 灰 = 今日清仓 / 这次不入的\n表末 = 账户目标里未持有的, 再接名单里未持有的; 悬停看总市值、归宿池、名单序与不补 / 不卖的原因");
  case C_FLOW:
    return tip("● 今日成交 · ○ 挂单, 买红卖绿; 悬停看逐笔");
  case C_FIN:
    return tip("R = 融资标的且融资状态正常 (两融条款缓存 ∧ 本地两融明细, 试算未出即空); 悬停看折算率 / 保证金比例");
  case C_ORDER: {
    std::string s;
    for (const auto [side, k] : kOrderBtns)
      s += strf("%s%s%s %s", s.empty() ? "" : " · ", live::side_name(side), size_txt(live::kNotionals[k]).c_str(), slip_txt(f.slips[side][k]).c_str());
    return tip("滑点 p = 万分之一, 正 = 成本; 按钮填充 绿 < %.0fp ≤ 黄 < %.0fp ≤ 红, 解锁后点了直接下单 (手动买入的进未分配)\n持仓按占比加权 %s", kSlipOk, kSlipHi, s.c_str());
  }
  case C_DAY_PCT:
  case C_DAY:
    return tip("当日盈亏: 按成交价自算 (毛, 不扣费); 与持仓的今买 / 今卖对不上即空; 未持有的当日%% = 现价 / 昨收 − 1\n"
               "合计行的当日%% = 当日盈亏 / 昨净资产 (现金 + 总市值 − 负债 − 当日盈亏, 信用账户未读即无)");
  case C_PNL_PCT:
    return tip("持仓盈亏%%: 券商口径, 随现价平移; 悬停看金额");
  case C_POS_PCT:
  case C_MV:
    return tip("仓位占比 · 总市值; 字色按仓位相对最重的一只, 越轻越灰淡");
  case C_TGT:
    return tip("账户目标市值 (各因子目标 + 未分配) 与现市值之差; 红 = 单票封顶");
  case C_OWN:
    return tip("持有 / 要持有它的因子: 色点 + 池内排名前 x%% (青 = 进线内, 灰 = 跌出出线), ▲▼ = 本次加减; 空心圈 + 金额 = 未分配 (调仓不动); 锁仓 = 锁仓");
  case C_BARS:
    return tip("上 = 融资部分, 下 = 可卖部分 (占市值); 悬停看金额");
  case C_SELL:
    return tip("调仓先卖的拖卖出\n只停在能成单的档: 够起买股数、够最小单元, 整手或连同零股 (零股只能一次卖完), 末档全卖 (按比例卖的卖满不管最小单元)\n"
               "卖 = 按比例: 卖出总 bar 按同一比例分到范围内各只的所选部分, 可再逐只调, 总 bar 随之变\n"
               "卖 = 按目标: 卖出由试算自定, 滑杆只显示\n"
               "橙 = 本只有融资负债: 担保品卖出的回款先还本只负债 (券商自动), 余下才进现金, 卖后剩下的转为非融资");
  case C_AMT:
    return tip("调仓金额: 买 / 卖 [万], 买红卖绿, 0 占位; 卖 = 拖到的股数 × 现价\n悬停看成本拆分与原因");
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
    const auto w = [&](int64_t q) { return priv ? std::string(kMask) : wan(static_cast<double>(q) * h.px); };
    Card c{.title = "卖 " + w(n)};
    c.row("可卖", w(h.avail)).row("持仓", w(h.bal)).row("其中非融资", w(h.own));
    if (h.debt > 0)
      c.row("融资负债", priv ? kMask : wan(h.debt)).note("担保品卖出的回款先还它 (券商自动), 余下才进现金; 卖后剩下的转为非融资");
    if (!h.stay.empty())
      c.note("不卖: " + h.stay);
    if (cfg.lock.contains(h.code))
      c.note("锁仓: 不卖");
    c.show();
  }
}

// 一行的调仓: 金额 (买 / 卖)、成本、悬停说明; 持仓行带卖 (h, 拖到 n 股), 要买的带一腿 (t)
struct Amt {
  double buy = 0, sell = 0;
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
    if (!t->why.empty())
      fails.push_back("不可买: " + t->why);
    else if (!t->skip.empty())
      line("不补: " + t->skip);
    if (t->leg.order) {
      p.amt.buy += t->leg.order->amount;
      take(*t->leg.order);
    } else if (!t->leg.skip.empty())
      fails.push_back(strf("买 %s 不成单: %s", priv ? kMask : wan(t->leg.want).c_str(), t->leg.skip.c_str()));
  }
  if (h && !h->stay.empty())
    line("不卖: " + h->stay);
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
    line(strf("成本 %.0f 元: 滑点 %.0f · 费 %.0f", p.slip + p.fee, p.slip, p.fee));
  for (const std::string &s : fails)
    line(s);
  p.failed = !fails.empty();
  return p;
}
// 金额格: 买/卖 W, 买红卖绿 (owed = 卖的这只有融资负债: 卖额橙), 0 占位不着色; 拖了还没回算 …, 有单不成 ✗; 悬停出说明; 计入合计
void amt_cell(const RowPlan &p, bool priv, Amt *sum) {
  if (sum)
    sum->buy += p.amt.buy, sum->sell += p.amt.sell;
  bool hov = false;
  if (p.amt.buy || p.amt.sell) {
    if (priv)
      masked_num(), hov = ImGui::IsItemHovered();
    else {
      const auto num = [](double v, const ImVec4 &c) { return v ? Seg{c, strf("%.1f", v / 1e4)} : Seg{grey(), "0"}; };
      hov = right_segs(std::array{num(p.amt.buy, side_col(live::kBuy)), Seg{grey(), "/"}, num(p.amt.sell, p.owed ? kHot : side_col(live::kSell)),
                                  Seg{grey(), p.pending ? "W…" : p.failed ? "W✗"
                                                                          : "W"}});
    }
  } else if (p.failed || !p.tip.empty()) {
    hov = right(grey(), p.failed ? "✗" : "·");
  }
  if (hov && !p.tip.empty())
    tip("%s", p.tip.c_str());
}

// 归属格: 持有 / 要持有它的各因子 (色点 + 排名 + ▲▼) 与未分配 (空心圈 + 金额); 锁仓的只写「锁仓」; 只说金额, 不说股数
void own_cell(const LiveHub &hub, const View &v, const std::string &code) {
  if (hub.in().cfg.lock.contains(code))
    return text_col(kHot, "锁仓");
  bool first = true;
  const auto gap = [&] {
    if (!first)
      ImGui::SameLine(0, ImGui::GetFontSize() * 0.4f);
    first = false;
  };
  for (size_t k = 0; k < v.fs.size(); ++k) {
    const int64_t th = at(v.fs[k].fac->theo, code), tg = at(*v.tgt[k], code);
    if (!th && !tg)
      continue;
    gap();
    ImGui::BeginGroup();
    dot(fac_col(k));
    ImGui::SameLine(0, 0);
    const std::optional<float> p = hub.pct(v.fs[k], code);
    const Fund::Band b = p ? v.fs[k].fac->band(static_cast<uint16_t>(std::lround(*p * factor::stat::kRankMax))) : Fund::Out;
    text_col(b == Fund::In ? kAcc : b == Fund::Out ? grey()
                                                   : text(),
             p ? strf("%.0f", std::max(1.0f, (1 - *p) * 100)) : std::string("—"));
    if (tg != th) {
      ImGui::SameLine(0, 0);
      text_col(side_col(tg > th ? live::kBuy : live::kSell), tg > th ? "▲" : "▼");
    }
    ImGui::EndGroup();
    if (ImGui::IsItemHovered())
      Card{.title = v.fs[k].strat->name + " › " + hub.info(*v.fs[k].fac).name}
          .row("市值", tg != th ? money(hub, static_cast<double>(th) * v.price(code, hub)) + " → " + money(hub, static_cast<double>(tg) * v.price(code, hub))
                                : money(hub, static_cast<double>(th) * v.price(code, hub)))
          .row("排名", rank_txt(p))
          .show();
  }
  if (const int64_t fr = at(v.free, code); fr > 0) {
    gap();
    ImGui::BeginGroup();
    const float h = ImGui::GetTextLineHeight();
    const ImVec2 p = ImGui::GetCursorScreenPos();
    ImGui::Dummy(ImVec2(h * 0.6f, h));
    ImGui::GetWindowDrawList()->AddCircle(ImVec2(p.x + h * 0.25f, p.y + h * 0.5f), h * 0.2f, ImGui::GetColorU32(grey()), 0, 1.2f);
    ImGui::SameLine(0, 0);
    text_col(grey(), money(hub, static_cast<double>(fr) * v.price(code, hub)));
    ImGui::EndGroup();
    if (ImGui::IsItemHovered()) {
      const std::string &home = hub.home(code);
      Card{.title = "未分配 " + money(hub, static_cast<double>(fr) * v.price(code, hub)) + " · 调仓不动"}
          .note(home.empty() ? "不在任何池" : "池里没有因子认领")
          .show();
    }
  }
}

// 融资 / 可卖两根细条 (占市值); 悬停看金额与占比
void bars_cell(const LiveHub &hub, const std::optional<double> &margin, const std::optional<double> &sellable, double mv) {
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
    Card{}.row("融资", money(hub, margin.value_or(0)) + " · " + pc(margin.value_or(0) / mv)).row("可卖", money(hub, sellable.value_or(0)) + " · " + pc(sellable.value_or(0) / mv)).show();
}

void table(const SharedData &data, LiveHub &hub, BoardState &st, const View &v, const live::board::Frame &f, bool can) {
  const live::Snapshot &s = *hub.board().snap;
  const Flows flows = flows_of(s);
  const auto &plan = hub.plan().plan;
  const Focus &fo = hub.in().focus;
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
  // 在不在选中的里: 账户 = 全部; 一只 = 只它 (不滤, 只亮); 未分配 = 其中的; 池 / 策略 / 因子 = 其内因子持有 / 要持有的
  const bool sub = fo.kind != K::Acct && fo.kind != K::Stock;
  const auto in_focus = [&](const std::string &code) {
    if (fo.kind == K::Free)
      return at(v.free, code) > 0 && hub.home(code) == fo.id;
    if (fo.kind == K::Lock)
      return hub.in().cfg.lock.contains(code);
    for (size_t k = 0; k < v.fs.size(); ++k)
      if (covers(fo, v.fs[k]) && (at(v.fs[k].fac->theo, code) > 0 || at(*v.tgt[k], code) > 0))
        return true;
    return false;
  };
  // 表上一行: 名单 · 只看选中的
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 8);
  const Inputs::List &list = hub.in().list;
  if (ImGui::BeginCombo("名单", list.name.empty() ? "(无)" : list.name.c_str())) {
    if (ImGui::Selectable("(无)", list.name.empty()))
      hub.set_list("");
    for (const std::string &n : hub.lists())
      if (ImGui::Selectable(n.c_str(), n == list.name))
        hub.set_list(n);
    ImGui::EndCombo();
  }
  if (ImGui::IsItemHovered())
    tip("名单只供看与手动下单, 不进归属: 未持有的接在表末 (按名单序); 买了进未分配\noutput/config/live/lists/<名>.csv, 每行首列一个 6 位代码, 行序即排名; 新在前, 选中即重读");
  if (!list.err.empty()) {
    ImGui::SameLine();
    text_col(kRed, "✗ " + list.err);
  }
  if (sub) {
    ImGui::SameLine(0, ImGui::GetFontSize());
    ImGui::TextDisabled("选中");
    ImGui::SameLine();
    text_col(kAcc, focus_name(hub, st, v));
    ImGui::SameLine();
    ImGui::Checkbox("只看选中的", &st.only);
  }
  std::vector<const char *> heads(std::begin(kHeads), std::end(kHeads));
  if (!begin_fit("##pos", heads, kFlags | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate, st.pos_fit))
    return;
  for (int c = 0; c < C_COUNT; ++c)
    ImGui::TableSetupColumn(kHeads[c], col_flags(c));
  ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
  for (int c = 0; c < C_COUNT; ++c) {
    ImGui::TableSetColumnIndex(c);
    if (c != C_ORDER) {
      sort_head(head(kHeads[c], st.pos_fit.wrap).c_str());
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
      tip("勾上才下得了单");
  }
  double top = 0;
  for (const live::board::Row &r : f.rows)
    top = std::max(top, r.position_pct.value_or(0));
  int held = 0, fin = 0;
  double pos_pct = 0, margin = 0, sellable = 0, tgt_sum = 0;
  Amt amt;
  // 一行的公共格: 代码 (点 = 选中这只) · 名称 (悬停 = 总市值 / 归宿池 / 名单序 / 原因) · 状态 · 融 · 目标 · 归属 · 金额
  const auto code_cell = [&](const std::string &code) {
    ImGui::TableSetColumnIndex(C_CODE);
    const ImVec2 p = ImGui::GetCursorScreenPos();
    if (ImGui::Selectable("##row", st.sel == code, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap))
      st.sel = code;
    ImGui::SetCursorScreenPos(p);
    if (ImGui::TextLink(priv ? kMask : code.c_str()))
      focus(hub, st, K::Stock, code);
    const bool fade = sub && !in_focus(code);
    if (fade || (fo.kind == K::Stock && fo.id == code))
      ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, ImGui::GetColorU32(fade ? ImVec4(0, 0, 0, 0.35f) : ImVec4(kAcc.x, kAcc.y, kAcc.z, 0.18f)));
  };
  const auto name_cell = [&](const ImVec4 &c, const std::string &code, const std::string &name, const RowPlan &rp) {
    ImGui::TableSetColumnIndex(C_NAME);
    if (priv)
      return masked();
    text_col(c, name);
    if (!ImGui::IsItemHovered())
      return;
    Card card{.title = name};
    if (const auto i = caps.find(code); i != caps.end())
      card.row("总市值", strf("%.0f 亿", i->second));
    if (at(v.free, code) > 0)
      card.row("归宿", hub.home(code).empty() ? std::string("池外") : pool_name(st, hub.home(code)));
    if (const auto i = std::ranges::find(list.codes, code); i != list.codes.end())
      card.row("名单", strf("%s #%td", list.name.c_str(), i - list.codes.begin() + 1));
    if (!rp.tip.empty())
      card.note(rp.tip);
    card.show();
  };
  const auto fin_cell = [&](bool financeable, const std::optional<double> &rate, const std::optional<double> &ratio) {
    ImGui::TableSetColumnIndex(C_FIN);
    if (!financeable)
      return;
    text_col(kHot, "R");
    if (ImGui::IsItemHovered())
      Card{}.row("折算率", rate ? strf("%.2f", *rate) : "—").row("保证金比例", ratio ? strf("%.2f", *ratio) : "—").show();
  };
  const auto tgt_cell = [&](const std::string &code, int64_t bal, double mv) {
    ImGui::TableSetColumnIndex(C_TGT);
    const int64_t w = want_of(v, code, bal);
    const double tv = static_cast<double>(w) * v.price(code, hub), d = tv - mv;
    tgt_sum += tv;
    if (!w && !bal)
      return;
    if (priv)
      return masked_num();
    const bool capped = plan && plan->capped.contains(code);
    if (std::abs(d) >= 100)
      right_segs(std::array{Seg{capped ? kRed : text(), wan(tv)}, Seg{tint(d, 0), " " + wan(d, true)}});
    else
      right(capped ? kRed : text(), wan(tv));
    if (ImGui::IsItemHovered()) {
      Card c{.title = "账户目标 " + wan(tv)};
      c.row("现", wan(mv));
      if (capped)
        c.note(strf("单票封顶 (%s 总资产)", pc(hub.in().cfg.cap).c_str()));
      c.show();
    }
  };
  const auto pnl_cell = [&](int c, const std::optional<double> &pct, const std::optional<double> &amt_v, const char *what) {
    ImGui::TableSetColumnIndex(c);
    if (!pct)
      return;
    if (priv)
      return masked_num();
    if (right(tint(*pct, 0), strf("%+.2f", *pct)) && amt_v)
      tip("%s %s", what, wan_pnl(*amt_v).c_str());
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
    const live::Position *ps = s.pos.find(r.code);
    const int64_t bal = ps ? ps->balance : 0;

    code_cell(r.code);
    if (!r.closed) {
      ImGui::TableSetColumnIndex(C_LOCK);
      lock_btn(hub, r.code);
    }
    const ImVec4 wc = weight_col(r.position_pct, top);
    name_cell(r.closed ? grey() : want_of(v, r.code, bal) > 0 ? kAcc
                                                              : text(),
              r.code, r.name, rp);
    ImGui::TableSetColumnIndex(C_POS_PCT);
    if (r.position_pct)
      right(wc, strf("%.2f", *r.position_pct));
    ImGui::TableSetColumnIndex(C_FLOW);
    flow_cell(flows, r.code, priv);
    if (h) {
      fin_cell(h->financeable, h->rate, h->ratio);
      fin += h->financeable;
    }
    ImGui::TableSetColumnIndex(C_ORDER);
    order_cell(hub, st, r, can);
    pnl_cell(C_DAY_PCT, r.day_pnl_pct, std::nullopt, "");
    ImGui::TableSetColumnIndex(C_DAY);
    if (r.day_pnl && priv)
      masked_num();
    else if (r.day_pnl)
      right(tint(*r.day_pnl, 0), wan_pnl(*r.day_pnl));
    pnl_cell(C_PNL_PCT, r.pnl_pct, r.pnl, "盈亏");
    ImGui::TableSetColumnIndex(C_MV);
    if (r.market_value && priv)
      masked_num();
    else if (r.market_value)
      right(wc, wan(mv));
    tgt_cell(r.code, bal, mv);
    ImGui::TableSetColumnIndex(C_OWN);
    own_cell(hub, v, r.code);
    ImGui::TableSetColumnIndex(C_BARS);
    bars_cell(hub, r.margin_value, r.sellable_value, mv);
    if (h) {
      ImGui::TableSetColumnIndex(C_SELL);
      sell_slider(hub, *h, priv);
    }
    ImGui::TableSetColumnIndex(C_AMT);
    amt_cell(rp, priv, &amt);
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
    name_cell(rp.amt.buy ? kAcc : grey(), code, name, rp);
    ImGui::TableSetColumnIndex(C_FLOW);
    flow_cell(flows, code, priv);
    const live::Term *term = nullptr;
    if (const auto &m = hub.in().terms.merged)
      if (const auto i = m->find(code); i != m->end())
        term = &i->second;
    if (term)
      fin_cell(term->financeable && live::rebal::why(term).empty(), term->rate, term->ratio);
    if (const auto q = quotes->find(code); q != quotes->end() && live::rebal::why(term).empty()) {
      const live::board::Row r = live::board::quoted(code, name, q->second);
      ImGui::TableSetColumnIndex(C_ORDER);
      order_cell(hub, st, r, can);
      pnl_cell(C_DAY_PCT, r.day_pnl_pct, std::nullopt, "");
    }
    tgt_cell(code, 0, 0);
    ImGui::TableSetColumnIndex(C_OWN);
    own_cell(hub, v, code);
    ImGui::TableSetColumnIndex(C_AMT);
    amt_cell(rp, priv, &amt);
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
  if (plan)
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
  ImGui::TableSetColumnIndex(C_PNL_PCT);
  if (priv)
    masked_num();
  else
    right(tint(f.pnl, 0), wan_pnl(f.pnl));
  ImGui::TableSetColumnIndex(C_MV);
  if (priv)
    masked_num();
  else
    right(wan(f.market_value));
  ImGui::TableSetColumnIndex(C_TGT);
  if (priv)
    masked_num();
  else
    right(wan(tgt_sum));
  ImGui::TableSetColumnIndex(C_BARS);
  bars_cell(hub, margin, sellable, f.market_value);
  ImGui::TableSetColumnIndex(C_AMT);
  RowPlan total;
  total.amt = amt;
  if (plan && plan->cost)
    total.tip = strf("成本 %.0f 元", plan->cost);
  amt_cell(total, priv, nullptr);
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

// 右栏: 选中行 (持仓或表末) 的行情图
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
  const BoardView &bv = hub.board();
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
  // 线淡、选中 / 悬停只铺一层薄底 (不整块亮蓝)
  ImGui::PushStyleColor(ImGuiCol_TableBorderLight, ImVec4(1.f, 1.f, 1.f, 0.05f));
  ImGui::PushStyleColor(ImGuiCol_TableBorderStrong, ImVec4(1.f, 1.f, 1.f, 0.12f));
  ImGui::PushStyleColor(ImGuiCol_Header, ImVec4(0.35f, 0.55f, 0.85f, 0.16f));
  ImGui::PushStyleColor(ImGuiCol_HeaderHovered, ImVec4(1.f, 1.f, 1.f, 0.05f));
  ImGui::PushStyleColor(ImGuiCol_HeaderActive, ImVec4(1.f, 1.f, 1.f, 0.09f));
  overview(hub, st, v);
  groups(hub, st, v);
  info_line(hub, held);
  if (bv.frame)
    table(data, hub, st, v, *bv.frame, st.armed && !hub.busy());
  journal(hub, hub.priv());
  ImGui::PopStyleColor(5);
  ImGui::PopStyleVar(3);
  ImGui::PopFont();
  ImGui::EndChild();
  ImGui::SameLine();
  ImGui::BeginChild("##board_right", ImVec2(0, 0), ImGuiChildFlags_Borders);
  chart(data, quote, st, hub.priv());
  ImGui::EndChild();
  confirm_run(hub, st, v);
  confirm_repay(hub, st);
}

} // namespace GUI::Live
