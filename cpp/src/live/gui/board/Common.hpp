// Live 持仓 · 调仓页 (TabBoard) 的内部件 (TabBoard / board/*.cpp 共用): 色 / 成文小件 / 一帧的资金视图 View / 选中 + 各件入口
//   TabBoard = 分栏与各件的序; Overview = 仓位总览; Select = 选中对象的参数与归属; Groups = 控件分组 (数据 / 下单 / 调仓 / 账户 / 现金还款); Table = 持仓表 + 日志 + 行情图
#pragma once

#include "live/gui/TabBoard.hpp"

#include "data/fundamental/Axis.hpp"
#include "features/pool/Spec.hpp" // 池的显示名 (子池表的别名)
#include "kit/chart/Palette.hpp"
#include "kit/table/Sheet.hpp" // sheet_sort / sheet_order: 持仓表的表头排序
#include "kit/widget/Kit.hpp"
#include "live/trade/Attrib.hpp" // split: 归属的一帧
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

namespace live::gui::detail {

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

inline std::string slip_text(const std::optional<double> &v) { return v ? strf("%.1fp", *v) : "-"; }
inline std::optional<ImVec4> slip_col(const std::optional<double> &v) {
  if (!v)
    return std::nullopt;
  return *v < kSlipOk ? kGreen : *v < kSlipHi ? kHot
                                              : kRed;
}

inline std::string size_text(double n) { return base::fin("%.0fW", n, 1e-4); } // 下单额 (整万)
inline std::string pc(double v) { return strf(std::abs(v) < 0.1 ? "%.1f%%" : "%.0f%%", v * 100); }

inline void text_col(const ImVec4 &c, const std::string &s) { ImGui::TextColored(c, "%s", s.c_str()); }
// 数字格右对齐 (可几段异色连写), 不出省略号; 列宽按文字本身量, 取整到上一像素 (表把列宽截成整像素, 不取整则最宽的格差零点几像素)
// 返回是否悬停在其中一段上
using Seg = std::pair<ImVec4, std::string>;
inline bool right_segs(std::span<const Seg> segs) {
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
inline bool right(const ImVec4 &c, const std::string &s) { return right_segs(std::array{Seg{c, s}}); }
inline bool right(const std::string &s) { return right(text(), s); }
inline void masked() { ImGui::TextDisabled("%s", app::kMask); } // 隐私下遮住的格: 不出悬停提示
inline void masked_num() { right(gray(), app::kMask); }
inline std::string sec_text(const live::Sec &s, bool priv) { return priv ? app::kMask : s.code + " " + s.name; }
// 快照里的一只 (券商名) 换本地简称
inline std::string sec_text(const app::LiveHub &hub, const live::Sec &s) { return hub.priv() ? app::kMask : s.code + " " + hub.name_of(s.code, s.name); }
inline std::string name_text(const app::LiveHub &hub, const std::string &code) { return hub.priv() ? app::kMask : hub.name_of(code, code); }
inline std::string money(const app::LiveHub &hub, double v) { return hub.priv() ? app::kMask : live::app::wan(v); }

// 仓位轻重的字色: 占比相对截面最重的一只, 越轻越灰淡
inline ImVec4 weight_col(const std::optional<double> &w, double top) {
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
inline int64_t at(const Bal &b, const std::string &c) {
  const auto i = b.find(c);
  return i == b.end() ? 0 : i->second;
}
inline View view_of(const app::LiveHub &hub) {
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

inline bool focused(const app::LiveHub &hub, K k, const std::string &id = {}) {
  const app::Focus &f = hub.in().focus;
  return f.kind == k && f.id == id;
}
inline void focus(app::LiveHub &hub, TabBoardState &st, K k, const std::string &id = {}) {
  if (k == K::Stock)
    st.sel = id;
  hub.set_focus({k, id});
}
// 池的显示名: 子池表的别名 (头一回用到即查表); 不在表里 = 池名, 空组合的池 = (空)
inline const std::string &pool_name(TabBoardState &st, const std::string &name) {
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
inline std::string focus_name(const app::LiveHub &hub, TabBoardState &st) {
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

// ---------- 仓位总览的小件 (选中 / 持仓表同用) ----------

// 实心小圆点 (行内, 占一个字高)
inline void dot(const ImVec4 &c) {
  const float h = ImGui::GetTextLineHeight();
  const ImVec2 p = ImGui::GetCursorScreenPos();
  ImGui::Dummy(ImVec2(h * 0.6f, h));
  ImGui::GetWindowDrawList()->AddCircleFilled(ImVec2(p.x + h * 0.25f, p.y + h * 0.5f), h * 0.22f, ImGui::GetColorU32(c));
}

// 因子 k 的各只 (理论 ∪ 目标), 按池内排名降序; 无排名的在后
struct Pick {
  std::string code;
  std::optional<float> pct;
  int64_t theo = 0, tgt = 0;
};
inline std::string rank_text(const std::optional<float> &p) { return p ? strf("前 %.0f%%", std::max(1.0f, (1 - *p) * 100)) : "无分"; }

// ---- 各件入口 (实现: board/Overview.cpp · Select.cpp · Groups.cpp · Table.cpp) ----
std::vector<Pick> picks_of(const app::LiveHub &hub, const View &v, size_t k);
double actual(const app::LiveHub &hub, const View &v, size_t k, bool exp);
void overview(app::LiveHub &hub, TabBoardState &st, const View &v);
void lock_btn(app::LiveHub &hub, const std::string &code);
void sel_ctl(app::LiveHub &hub, TabBoardState &st, const View &v);
void groups(app::LiveHub &hub, TabBoardState &st, const View &v);
void confirm_repay(app::LiveHub &hub, TabBoardState &st);
void info_line(app::LiveHub &hub, const std::set<std::string> &held);
void confirm_run(app::LiveHub &hub, TabBoardState &st);
void table(const state::SharedData &data, app::LiveHub &hub, TabBoardState &st, const View &v, const live::board::Frame &f, bool can);
void journal(app::LiveHub &hub, bool priv);
void chart(state::SharedData &data, market::app::MarketHub &quote, TabBoardState &st, bool priv);

} // namespace live::gui::detail
