#include "features/engine/store/file/Pools.hpp"
#include "features/gui/widget/IntradayLine.hpp"
#include "imgui.h"
#include "lib/base/text/Format.hpp"
#include "market/app/hub/MarketHub.hpp"
#include "market/engine/quote/base/Timing.hpp"
#include "market/gui/widget/chart/Common.hpp"
#include "shared/gui/table/Columns.hpp"
#include "shared/gui/task/Task.hpp"
#include "shared/gui/widget/Widget.hpp"
#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <ctime>
#include <memory>
#include <string>
#include <utility>

namespace market::gui {

using namespace detail;

namespace {

// ---- 状态行 (个股图 / 叠加图同一条): 此刻 (本机时刻) + 进度条 (各路在取的与价格库在做的合计) + 盘口快照的出口 (直连 / 代理 + 已用);
//      悬停 = 一张表: 行 = 交易所 (A 股一行, 外盘按所名), 列 = 快照 + 各级 K; 表下另列价格库 (在做 / 用不了) 与日内特征库 (features/engine/compute/intraday/Status.hpp);
//      点击 = 同一张表常驻 (点外面即收; 格上悬停 = 该格的来源与读法), 表上一个刷新 = 两路快照即刻重试;
//      色一律全局色表 (status_color), 表格 / 进度条同一口径: 绿 = 齐 / 紫 = 在取 / 黄 = 缺 / 红 = 失败 · 停滞 / 灰 = 不取 · 无此级 · 未到 ----
constexpr const char *kRouteColName[kRouteCols] = {"1分", "5分", "15分", "30分", "60分", "日"};
// 一格的状态: 色 + 字
struct Mark {
  state::TaskStatus::Kind kind;
  std::string text;
};
Mark snap_mark(const RouteStatus &s) {
  if (s.stalled())
    return {state::TaskStatus::Kind::Error, "停滞"};
  return s.date ? Mark{state::TaskStatus::Kind::Ready, "✓"} : Mark{state::TaskStatus::Kind::Muted, "等首轮"};
}
Mark cell_mark(const RouteCell &c) {
  if (!c.has)
    return {state::TaskStatus::Kind::Muted, "—"};
  if (c.idle)
    return {state::TaskStatus::Kind::Muted, c.idle};
  if (c.fail)
    return {state::TaskStatus::Kind::Error, "失败 " + std::to_string(c.fail)};
  if (c.busy())
    return {state::TaskStatus::Kind::Busy, std::to_string(c.got) + "/" + std::to_string(c.n)};
  if (c.lack)
    return {state::TaskStatus::Kind::Warn, "缺 " + std::to_string(c.lack)};
  return {state::TaskStatus::Kind::Ready, "✓"};
}
// 格上悬停的读法: 快照 / K 两类 × 两路
void route_tip(int r, bool snap) {
  if (snap)
    kit::tip("快照 hq.sinajs.cn: %s, 盘中 %ds 一轮\n• 用途: %s\n• 停滞: 距末次取到超 节拍 + %ds\n• 没取到: 隔 %ds 再问, 不退避 (出口坏了由代理池换); 点刷新即刻再取",
             r == kRouteStock ? "全市场 800 只一批 (另一批订阅码)" : "此刻在市的品种一批", timing::kStockTick,
             r == kRouteStock ? "合成当日分钟 K + 末快照五档" : "拼此刻所在分钟的暂根", timing::kStall, timing::kAgain);
  else if (r == kRouteStock)
    kit::tip("分钟 K 补根 quotes.sina.cn: 快照没盯住的根逐只补, 一只一请求\n• 已取 / 已取 + 待取\n• 缺: 有缺口的只 (缺口所在根定稿才补)\n• 失败: 末次没取到的只 (至多 %ds 后再排)\n• 等快照: 首轮快照未到, 不排补取\n• 不补: 行情日已入基本面",
             timing::kStockPoll);
  else
    kit::tip("K 线 (新浪各族 host): 到点逐品种取\n• 已取 / 到点\n• 缺: 有断链待补的品种\n• 失败: 末次没取到的品种 (隔 %ds 再试)", timing::kForeignRetry);
}
// ---- 盘口快照的出口: 色 = 代理 紫 / 直连 绿 / 提取失败 黄 / 待提 灰 (状态行的底色 / 表下的出口字同一口径;
//      表里快照列的底色 (色晕) 无出口一律黄, 表下有色例) ----
constexpr int kLowLeft = 100; // 余量低于此标红 (快代理后台的默认预警线)
// 出口: 色 + 名 (代理不带地址)
Mark ip_head(const IpStatus &ip) {
  if (!ip.addr.empty())
    return {state::TaskStatus::Kind::Busy, "代理"};
  if (ip.direct)
    return {state::TaskStatus::Kind::Ready, "直连"};
  return ip.why.empty() ? Mark{state::TaskStatus::Kind::Muted, "代理待提"} : Mark{state::TaskStatus::Kind::Warn, "代理提取失败"};
}
// 当前出口已用多久 (无出口 = 空)
std::string ip_age(const IpStatus &ip) { return ip.addr.empty() && !ip.direct ? std::string() : base::dur(static_cast<double>(std::max<std::time_t>(0, std::time(nullptr) - ip.got))); }
// 状态行的一句: 出口 + 已用
Mark ip_mark(const IpStatus &ip) {
  Mark m = ip_head(ip);
  if (const std::string a = ip_age(ip); !a.empty())
    m.text += " " + a;
  return m;
}
// 表格一格的底色 (色晕): 色淡铺
void cell_bg(state::TaskStatus::Kind k) {
  const ImVec4 c = kit::status_color(k);
  ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, ImGui::GetColorU32(ImVec4(c.x, c.y, c.z, 0.22f)));
}
void ip_tip() {
  kit::tip("盘口快照 (hq.sinajs.cn: A 股 / 外盘 / 实盘取价) 的出口 (快代理私密代理池; 分钟 K / 外盘 K 直连)\n• 直连优先: 无 IP 先直连, 直连不通才提 IP; IP 到期 / 判坏后先回试直连\n• 不退避: 没取到即刻再问; 新浪 403 即判坏, 网络错 %ds 内反复都不通判坏; IP 到期前至多 %ds 即弃 (时长照每个 IP 的提取回包)\n• 成功 / 请求: 当前出口 (换出口清零)\n• 落盘: output/data/quote/ip_pool.json, 重启照用未到期的 IP; 凭据见 Settings → 数据源凭据",
           timing::kIpWindow, timing::kIpMargin);
}
// 代理池 (表下, 两行, 只重点着色; 状态行只出 出口 + 已用, 余下的详情都在这里):
//   ① 出口 (IP 带地址) · 已用 / IP 可用时长 · 成功 / 请求 (有败 = 黄) ② 今日已提 · 判坏 (有 = 黄) · 订单余 / 今日余 (低 = 红) · 提取失败的原因 (黄)
void ip_line(const IpStatus &ip) {
  bool lead = true;
  const auto put = [&](state::TaskStatus::Kind k, const std::string &s) { // 接着上一段写 (lead = 新起一行)
    if (!std::exchange(lead, false))
      ImGui::SameLine(0, 0);
    if (k == state::TaskStatus::Kind::Muted)
      ImGui::TextDisabled("%s", s.c_str());
    else
      ImGui::TextColored(kit::status_color(k), "%s", s.c_str());
  };
  constexpr state::TaskStatus::Kind M = state::TaskStatus::Kind::Muted;
  ImGui::BeginGroup();
  const Mark h = ip_head(ip);
  put(h.kind, h.text + (ip.addr.empty() ? "" : " " + ip.addr));
  if (const std::string a = ip_age(ip); !a.empty()) {
    put(M, " · 已用 " + a + (ip.addr.empty() ? "" : " / " + base::dur(static_cast<double>(ip.expire - ip.got))) + " · 成功 ");
    put(ip.ok < ip.sent ? state::TaskStatus::Kind::Warn : M, std::to_string(ip.ok) + "/" + std::to_string(ip.sent));
  }
  lead = true;
  put(M, "今日已提 " + std::to_string(ip.used) + " 个 · 判坏 ");
  put(ip.bad ? state::TaskStatus::Kind::Warn : M, std::to_string(ip.bad));
  if (ip.left >= 0) {
    put(M, ip.daily ? " · 今日余 " : " · 订单余 ");
    put(ip.left < kLowLeft ? state::TaskStatus::Kind::Error : M, std::to_string(ip.left));
  }
  if (!ip.why.empty()) {
    put(M, " · ");
    put(state::TaskStatus::Kind::Warn, ip.why);
  }
  ImGui::EndGroup();
  if (ImGui::IsItemHovered())
    ip_tip();
}
// 色例 (表下): 快照列的底色 = 出口
void ip_legend() {
  const float h = ImGui::GetTextLineHeight();
  ImGui::TextDisabled("快照底色:");
  for (const auto &[k, name] : {std::pair(state::TaskStatus::Kind::Busy, "代理"), std::pair(state::TaskStatus::Kind::Ready, "直连"), std::pair(state::TaskStatus::Kind::Warn, "无出口")}) {
    ImGui::SameLine(0, 8);
    const ImVec2 p = ImGui::GetCursorScreenPos();
    const ImVec4 c = kit::status_color(k);
    ImGui::GetWindowDrawList()->AddRectFilled(ImVec2(p.x, p.y + h * 0.15f), ImVec2(p.x + h * 0.7f, p.y + h * 0.85f), ImGui::GetColorU32(ImVec4(c.x, c.y, c.z, 0.5f)), 2.f);
    ImGui::Dummy(ImVec2(h * 0.7f, h));
    ImGui::SameLine(0, 4);
    ImGui::TextDisabled("%s", name);
  }
}
// 日内特征库 (临时库; 今天由上表 A 股一路的新浪当日驱动, 临时整日由 bar1m 分片): 标题一行, 其下一库一条 "• 池中文名: 一句话" (悬停 = 详情; 同 Compute 库表的临时列)
void live_lines() {
  const std::shared_ptr<const features::intraday::status::Libs> b = features::intraday::status::get();
  if (b->empty()) {
    ImGui::TextDisabled("日内特征库: 未起 (随 Live → Board 选中的组合所用的池起建)");
    return;
  }
  ImGui::TextDisabled("日内特征库 (临时库):");
  for (const auto &[l, s] : *b)
    features::gui::intraday_line(l, s, "• " + features::store::pool_def(features::lib_pool(l)).name_cn + ":");
}
// 悬停 / 常驻的表
void route_table(const Frame &f) {
  if (ImGui::BeginTable("##routes", 2 + kRouteCols, kit::kSheetFlags)) {
    ImGui::TableSetupColumn("交易所");
    ImGui::TableSetupColumn("快照");
    for (const char *c : kRouteColName)
      ImGui::TableSetupColumn(c);
    kit::head_row();
    const auto cell = [](const Mark &m) { // 居中一格
      ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.f, ImGui::GetContentRegionAvail().x - ImGui::CalcTextSize(m.text.c_str()).x) * 0.5f);
      ImGui::TextColored(kit::status_color(m.kind), "%s", m.text.c_str());
    };
    for (int r = 0; r < kRoutes; ++r) {
      const RouteStatus &s = f.route[static_cast<size_t>(r)];
      const Mark snap = snap_mark(s);
      for (const RouteRow &w : s.rows) {
        ImGui::TableNextRow();
        ImGui::TableNextColumn();
        ImGui::TextUnformatted(w.name);
        ImGui::TableNextColumn();
        cell_bg( // 底色 = 盘口快照的出口 (待提 / 提取失败都算无出口)
            f.ip.addr.empty() && !f.ip.direct ? state::TaskStatus::Kind::Warn : ip_head(f.ip).kind);
        cell(snap);
        if (ImGui::IsItemHovered())
          route_tip(r, true);
        for (const RouteCell &c : w.cells) {
          ImGui::TableNextColumn();
          cell(cell_mark(c));
          if (c.has && ImGui::IsItemHovered())
            route_tip(r, false);
        }
      }
    }
    ImGui::EndTable();
  }
  ip_legend();
  if (!f.lack.empty())
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "价格库用不了: %s", f.lack.c_str());
  else if (!f.lib.idle || !f.view)
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Busy), "%s", f.lib.idle ? "价格库待发布…" : f.lib.text().c_str());
  live_lines();
  ip_line(f.ip); // 出网 (最下): 代理池
}

} // namespace

void detail::status_line(app::MarketHub &mk, bool after) {
  const Frame &f = mk.now();
  if (after)
    ImGui::SameLine(0, 10);
  double done = 0, total = 0;
  bool lack = !f.lack.empty(), bad = false; // 黄 = 缺 / 价格库用不了; 红 = 停滞 / 失败
  for (const RouteStatus &s : f.route) {
    bad = bad || s.stalled();
    for (int l = 0; l < kRouteCols; ++l) {
      const RouteCell c = s.col(l);
      bad = bad || c.fail, lack = lack || c.lack;
      if (c.busy())
        done += c.got, total += c.n;
    }
  }
  if (!f.lib.idle && f.lib.total)
    done += static_cast<double>(f.lib.done), total += static_cast<double>(f.lib.total);
  ImGui::BeginGroup();
  ImGui::TextColored(kit::status_color(bad ? state::TaskStatus::Kind::Error : state::TaskStatus::Kind::Muted), "%s", base::hms(base::local_now().sec).c_str());
  ImGui::SameLine(0, 6);
  const float h = ImGui::GetTextLineHeight(), w = ImGui::CalcTextSize("00:00:00").x, bh = std::floor(h * 0.4f);
  const ImVec2 p = ImGui::GetCursorScreenPos(), p0(p.x, p.y + std::floor((h - bh) * 0.5f));
  const ImVec4 k = kit::status_color(bad ? state::TaskStatus::Kind::Error : lack    ? state::TaskStatus::Kind::Warn
                                                                        : total > 0 ? state::TaskStatus::Kind::Busy
                                                                                    : state::TaskStatus::Kind::Ready);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  dl->AddRectFilled(p0, ImVec2(p0.x + w, p0.y + bh), ImGui::GetColorU32(ImVec4(k.x, k.y, k.z, 0.15f)), bh * 0.5f);
  dl->AddRectFilled(p0, ImVec2(p0.x + w * static_cast<float>(total > 0 ? done / total : 1.0), p0.y + bh), ImGui::GetColorU32(ImVec4(k.x, k.y, k.z, 0.75f)), bh * 0.5f);
  ImGui::Dummy(ImVec2(w, h));
  { // 盘口快照的出口: 只 直连 / 代理 + 已用 (底色分出口; 详情在表下)
    const IpStatus &ip = f.ip;
    ImGui::SameLine(0, 8);
    const Mark m = ip_mark(ip);
    const ImVec4 c = kit::status_color(m.kind);
    const ImVec2 at = ImGui::GetCursorScreenPos(), size = ImGui::CalcTextSize(m.text.c_str()), pad(6.f, 1.f);
    dl->AddRectFilled(ImVec2(at.x, at.y - pad.y), ImVec2(at.x + size.x + 2 * pad.x, at.y + size.y + pad.y), ImGui::GetColorU32(ImVec4(c.x, c.y, c.z, 0.3f)), 3.f);
    ImGui::SetCursorScreenPos(ImVec2(at.x + pad.x, at.y));
    ImGui::TextUnformatted(m.text.c_str());
    ImGui::SameLine(0, 0);
    ImGui::Dummy(ImVec2(pad.x, size.y));
  }
  ImGui::EndGroup();
  if (ImGui::IsItemClicked())
    ImGui::OpenPopup("##routes");
  else if (ImGui::IsItemHovered() && !ImGui::IsPopupOpen("##routes")) {
    ImGui::BeginTooltip();
    route_table(f);
    ImGui::EndTooltip();
  }
  if (ImGui::BeginPopup("##routes")) {
    if (ImGui::SmallButton("刷新"))
      mk.kick();
    if (ImGui::IsItemHovered())
      kit::tip("两路各批快照即刻再取一拍");
    route_table(f);
    ImGui::EndPopup();
  }
}

} // namespace market::gui
