#include "beta/gui/tab/style/Common.hpp"
#include "lib/base/time/Date.hpp"
#include "shared/gui/table/Sheet.hpp"
#include "shared/gui/task/Task.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <cstdio>
#include <memory>

namespace beta::gui {

namespace {

constexpr float kRangeH = 90.0f; // 区间条高 (同 Market 行情页)

constexpr const char *kStyleTip =
    "Style = 风格篮子的参数优选 (beta 收益): 选哪组参数做子池\n"
    "• 右表 = 风格 (一列排序键; 名后 = 落地 / 选中的池数), 点一行打开: 按左上参数网格逐组选池回测, 其下列各组的绩效\n"
    "• 网格各维多选, 组 = 笛卡尔积\n"
    "  · 单选维 (每组取一个): 端 (按风格键取低端 / 高端) · 只数 (在端头取前 N) · 周期 (日 = 每日重选 / 周 = 按上周末重选, 权随价漂移) · 权重 (等权 / 总市值加权); 缺省全勾\n"
    "  · 划分维: ST / 板块 / 融资 = 各按一列把在市 A 股分成互斥的类; 勾选的类各自一组 + 勾选的并一组 (全勾时即全, 不切; 不另测全, 未勾的类始终剔除); 缺省全勾\n"
    "  · 过滤维 (次新 / 预警, 不互斥; 下拉多选): 勾选的项各自一组 + 勾选的合一组 + 不剔; 缺省全勾\n"
    "  · 切片 = 各划分维之交 − 过滤项; 在市固定剔次日停牌 / 申万一级行业未知\n"
    "• 网格按钮: 按下色 = 勾; 左键 = 翻转 (单选维至少留一个), 右键 = 只留它 (已只留它 = 该维全开)\n"
    "• 名 = 风格端.只数.周期.权重.ST.板块.融资.过滤 (集合维的段 = 各类 / 项以 + 连; 灰段 = 不起作用: 全 / 不剔); 全程切片为空的组不列\n"
    "• 键覆盖率 (切片内有键的占比) < 80% 的行不建仓: 键未到齐 (如 β 要 156 周历史, 早年财报缺) 时不按残缺截面选\n"
    "• 篮子 = 源行收盘按键选成员, 持有于其后交易日 (无前视); 收益 = 后复权收盘, 不看可成交\n"
    "• 全市场 = 无键, 切片内在市全取 (端 / 只数不起作用), 板块等指数即此; 全A = 全市场不切 (等权 / 加权两池, 行情页同一条), 钉在池表首, 点选不动\n"
    "• 滚动窗 = 以每日收尾的满一年 (自建仓 / 区间起点满一年起): 年化 / 夏普 各取全部窗的平均与中位\n"
    "• 打分 = 夏普分位: 逐日把各线的累计中位夏普截面排名成分位, 区间内取平均 (一直靠前的高)\n"
    "  平均 ≈ 全程, 一时的极端行情照样记满; 中位只看多数窗, 吃老本的参数压不上来\n"
    "• 点表行 / 图上的线 = 选中 ↔ 去掉 (选中的行底色亮; 名色 落地蓝 / 新选橙 / 去掉红; 有选池态的恒在表前); [确认…] 弹窗列出改动, 写 pools.json 即落地并进程内重启, 计算 / 各页随即用新池表\n"
    "• 池表里的池名 = 简称 (风格端 + 只数 + 权重, 如 低β200.等), 同简称按池表序加 A / B / C…; 悬停池名看全部参数\n"
    "• 主图 = 累计中位夏普: 每日 = 自首窗到该日各窗夏普的中位 (末日值 = 右表中位夏普), 任一日的截面 = 到该日为止的名次\n"
    "• 底部区间条 (同行情页) 选回测区间: 右表 / 主图只算区间内 (起点 = 1), 只重算绩效\n"
    "• [含晚起]: 缺省不列首个有仓日晚于区间起点与本风格最早建仓一个月以上的组 (如纯科创板), 名次只在列出的线内排\n"
    "  键要历史时整个风格同晚 (如 β 156 周), 不算晚起\n"
    "• 线色 = 中位夏普名次 (绿好 → 红差); 悬停网格条某一维 = 按该维取值着色 (按钮字色即图例), 看哪个取值整体占优; 悬停到某个取值 = 只亮该取值的线\n"
    "• 细线 = 未选, 粗线 = 落地 / 新选 / 去掉, 灰 = 全A; 悬停图上 / 表行 = 白粗线 + 逐维拆解";

// 状态: 进度 / 算不了的原因 / 结果跨度
void status(const app::StyleService &service, const TabStyleState &ui, const app::StyleResult *r, bool fresh) {
  const base::Phase ph = service.phase.load(std::memory_order_acquire);
  const size_t done = service.done.load(std::memory_order_relaxed), total = service.total.load(std::memory_order_relaxed);
  if (ui.open < 0)
    ImGui::TextDisabled("右表点开一个风格");
  else if (ph == base::Phase::Loading)
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Busy), "读 all.bar %zu/%zu 日", done, total);
  else if (ph == base::Phase::Running)
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Busy), "回测 %zu/%zu 组", done, total);
  else if (r && !r->lack.empty())
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "%s", r->lack.c_str());
  else if (r && fresh) {
    ImGui::TextDisabled("%s ~ %s  ·  %zu 线  ·  %zu 组空", base::dash(r->dates.front()).c_str(), base::dash(r->dates.back()).c_str(), r->lines.size(),
                        r->empty);
    if (ImGui::IsItemHovered())
      kit::tip("组空 = 切片全程无资产 (如 退市整理 ∩ 科创板 ∩ 融资), 不列");
  } else
    ImGui::TextDisabled("计算中…");
  if (ph == base::Phase::Loading && ImGui::IsItemHovered())
    kit::tip("首次读 all.bar 全部已落盘日的选池原料 (资产态 / 收益 / 市值) 常驻; 换风格只补读该风格的键并逐行排序, 改网格只算新出现的组");
}

} // namespace

void sync_style_pools(TabStyleState &ui) {
  if (ui.loaded)
    return;
  ui.loaded = true;
  ui.landed = ui.chosen = features::pool::load_pools();
  ++ui.pick_gen;
}

bool render_tab_style(app::StyleService &service, const rule::Fee &fee, TabStyleState &ui) {
  using namespace detail;
  const ImVec2 av = ImGui::GetContentRegionAvail();
  const float right = kit::sheet_width(av.x), left = av.x - right - ImGui::GetStyle().ItemSpacing.x, h = av.y;
  if (ui.open >= 0) {
    ui.grid.bits[features::pool::kDimStyle] = static_cast<uint16_t>(1u << ui.open);
    ui.sent.send(service, {.grid = ui.grid, .lo = ui.lo, .hi = ui.hi, .fee = fee});
  }
  const std::shared_ptr<const app::StyleResult> r = base::latest(service);
  const bool mine = ui.open >= 0 && r && r->req.grid.bits[features::pool::kDimStyle] == ui.grid.bits[features::pool::kDimStyle]; // 本风格的 (网格改了时新的还在算, 先显旧的)
  const app::StyleResult *show = mine && r->lack.empty() ? r.get() : nullptr;
  if (show)
    derive(ui, *show);
  ui.sync.begin();

  ImGui::BeginChild("##style_left", ImVec2(left, h));
  grid_bar(ui);
  status(service, ui, mine ? r.get() : nullptr, mine && r->req.gen == ui.sent.req.gen);
  const bool landed = changes(ui);
  if (show) {
    ImGui::SameLine(0, 16);
    char label[32];
    std::snprintf(label, sizeof(label), "含晚起 %zu###late", ui.view.val.n_late);
    if (kit::toggle_btn(label, ui.late))
      ui.late = !ui.late;
    if (ImGui::IsItemHovered())
      kit::tip("晚起 = 首个有仓日晚于区间起点与本风格最早建仓一个月以上的组 (切片中途才有成分, 如纯科创板 / 融资): 起点不同, 绩效不可比\n"
               "• 关 (缺省) = 表 / 图不列, 名次只在其余线内排; 开 = 一并列出");
  }
  ImGui::SameLine(0, 16);
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered())
    kit::tip("%s", kStyleTip);
  if (show) {
    derive(ui, *show); // 改动 (撤销 / 写入) 可能刚变
    const ImVec2 pa = ImGui::GetContentRegionAvail();
    plot(ui, *show, ImVec2(pa.x, pa.y - kRangeH - ImGui::GetStyle().ItemSpacing.y));
    range(ui, *show, ImVec2(pa.x, kRangeH));
  }
  ImGui::EndChild();
  ImGui::SameLine();
  begin_panel("##style_right", kit::Tone::Mid, ImVec2(right, h));
  sheet(ui, mine ? r.get() : nullptr);
  kit::end_panel();
  return landed;
}

} // namespace beta::gui
