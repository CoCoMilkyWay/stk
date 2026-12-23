#include "beta/app/hub/RiskHub.hpp"
#include "beta/engine/risk/Model.hpp"
#include "beta/gui/tab/risk/Common.hpp"
#include "features/engine/store/file/Pools.hpp"
#include "features/gui/widget/PoolTip.hpp"
#include "lib/base/time/Date.hpp"
#include "shared/app/SharedData.hpp" // 费率 / asset::Info / 池调序
#include "shared/gui/task/Task.hpp"  // status_color
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <algorithm>
#include <cfloat>
#include <memory>
#include <optional>

namespace beta::gui {

namespace {

constexpr float kCarFrac = 0.45f;     // 右栏上 (CAR) 占页高, 余下 = 事件表
constexpr float kCondEm = 50.0f;      // 条件表未量时的左栏宽 [字宽]
constexpr float kCondMaxFrac = 0.66f; // 左栏至多占整宽

constexpr const char *kRiskTip =
    "Risk = 公告风控的事件研究 (只研究利空, 持有视角): 事件前已持有, 条件 (标题关键词 / 数据判据) 触发后各持有期的超额收益与卖出成功率\n"
    "• 收益列 = 收益期限图 (各事件的中位, 画形状; 幅度看悬停): 毛 = 自零线起的面积 (理想, 不看可成交; = 理想 CAR) · 净 = 细线 (最优卖出方案的卖法) · 毛 → 净 的损耗 = 淡红带\n"
    "  卖法 = 名义价点卖不出时怎么顺延, 两种里取该条件最优卖出方案用的那种: 首个可交易 = 顺延到之后首个可卖时刻 (日线近似: 逐日先看开盘 > 跌停 → 开盘价, 再看最高 > 跌停 → 跌停价)\n"
    "  ⇄ 首个可交易收盘 = 名义平仓日起首个收盘可卖的交易日收盘; 无最优方案 (强度弱) 只画毛\n"
    "  卖不出的结清: 基准行起 25 个交易日 (T+21 起 = 名义平仓日后 5 个交易日) 仍卖不出按其收盘; 减卖出税佣\n"
    "• 卖出列 = 卖出期限图 (占比柱, 底起 可卖 / 封跌停 / 停牌, 合计 100%): 名义价点的成交 (已退市的事件不计); T+1开 = 次日开盘, T+N = 第 N 日收盘\n"
    "• 迷你图横轴 = 持有期 T+1开, T+1 … T+250 逐日 (对数刻度, 竖线 = 1 / 2 / 3 / 5 / 10 / 20 / 50 / 100 / 250 日), 收益图纵轴各图自己铺满 (零线在范围内才画), 卖出图纵轴 0–100%; 悬停 = 放大图 + 几个刻度期限的读数\n"
    "• 超额 = 减基准同期收益; 基准 = 同组成员同期收益的截面中位: 组 = 基准行当日成员 (全市场 = 全A 在市; 选了池 = 池成员) 按前 60 日波动率分五档, 事件股比同档\n"
    "  (随机抽股的超额中位 = 0; 等权平均作基准时个股收益右偏, 超额中位天然为负, 越长越高波动越负); 毛 / 名义价点可卖的净 到名义平仓时点 (T+1开 = 同档隔夜中位), 顺延的净 (首个可交易收盘) 到实际卖出日收盘\n"
    "• 事件 = 同股同条件只记首次触发: 首篇起 20 个交易日内的同条件公告并进首篇 (悬停标题可见), 之后的再起一件; 事件日 = 首篇发布日\n"
    "• 基准行 = 首个能反应的交易日的前一交易日: 首篇 15:00 后发布 → 不晚于发布日的末个交易日; 其余 (含只有日期的 0 点: 巨潮把当晚披露的记在次一交易日) → 早于发布日的末个交易日\n"
    "  反应日不在 all.bar 库内 / 不在 all.bar 轴的事件不计\n"
    "• 池 = 只计基准行当日在该池的事件\n"
    "• 首个可卖日 = 基准行之后首个有成交且最高 > 跌停的交易日 (价为 f16 落盘值, 跌停上方一档可能判成跌停, 偏严)\n"
    "• 条件表点行 = 选中: 右上理想 CAR (自基准行收盘起的后复权收盘超额路径; 中位 / 25% / 75% 分位), 右下事件表 (悬停标题 = 所并各篇, 双击 = 开首篇附件)\n"
    "• 分类 (格里只写档, 读数悬停; 全市场计入不足 50 件的条件不列, 按全市场数 ⇒ 小池里次数少的照列): 最大跌幅 = 毛的超额中位曲线 (平滑) 的谷底 (预期最大跌幅);\n"
    "  强度 = 最大跌幅 ≤ −10% 强 / ≤ −5% 中 / 否则弱 (弱 = 整行淡出); 按强度排时同档里危险的在前\n"
    "  异动组合 / 减持组合按本池 T+20 超额中位定档, 须有 50 件、均值为负且跑输率 ≥ 70%; 反应日起固定标记 10 日, 不按远期谷底解除\n"
    "  次日 = 次日可卖 (有成交且最高 > 跌停) 的占比 < 60% 标危险\n"
    "• 解除 (强度 ≥ 中) = 风险解除的期限: 预期剩余最大跌幅 (中位曲线此后的最低点到此期之差) < 3%, 且卖出图里卖不出 (封跌停 + 停牌) 的占比自此到 T+250 都 ≤ 10%, 两者都满足的最早一期;\n"
    "  卖不出一直下不来 = T+250后\n"
    "• 最优卖出 (强度 ≥ 中): T+d开 / T+d收 (d ≤ 20) × 两种卖法里净超额中位最高的方案 (名义在第 d 日开盘 / 收盘卖, 卖不出按卖法顺延, 减卖出税佣); 其卖法即净线的卖法\n"
    "  最优卖出 @ = 名义点的毛超额中位 (理想; T+1开 即次日低开幅度)\n"
    "• 预期卖出 = 照最优卖出执行 (名义点卖不出按其卖法顺延) 实际卖出时点的中位 (盘中打开跌停记作当日收); @ = 净超额中位 (实际能拿到的); 时点不在 T+1 = 红\n"
    "• 重叠 (悬停条件名): 独占 = 不与别的条件共窗 (同股同基准行) 的事件 → 剥掉同篇别的条件后本条件自己的读数; 共窗 = 与之共窗最多的别的条件\n"
    "• 事件列 = 计入的事件数 (过滤后) + 括号里的过滤比例 (计入 / 该条件去重后的全部事件; 不在库内 / 反应日不在市 / 不在池的不计); 少于 50 件标红 (读数不稳)\n"
    "• 条件表: 缺省按强度排 (强在前); 检索框 = 条件名 / 组 / 关键词 / 情形含之\n"
    "• 右下档位条: 事件表 ⇄ 审阅清单 (调关键词用; 不受池筛, 不去重): 命中 = 看误报 · 被挡 = 进入词中但排除词或联合条件挡下, 看误杀 · 同组他中 = 同组别的条件中而本条件没中, 看漏召\n"
    "• 条件两源: 标题条件 (公告标题关键词; 备选以 | 分隔, 备选内以 & 连的词皆含) ⇄ 数据条件 (业绩预告 / 快报 / 股东户数 / 停复牌 / 面值 / 市值; 每次触发合成一篇, 标题 = 读数)\n"
    "• 条件改关键词 = beta/engine/risk/Cond.hpp (每条带正例 / 反例标题, 编译期核; 重编后进页即重扫)\n"
    "• 训练 = 各池 (全市场 + 池表各子池) 的全期统计 → 风控模型 output/beta/risk.json (条件 → 档 / 次日危险 / 最大跌幅 / 解除日; 标的前的风控牌按它挂, 当日警示表每日自动更新)\n"
    "  顺带写实验报告 output/run/beta/risk/report.md: 各池 × 全期 / 样本内 / 样本外的条件表 + 暴跌段的覆盖 + 样本内选出的组合在样本外的回避 + 找新条件的标题模板 + 全文缓存候选";

// ---- 顶条 ----
void pool_combo(TabRiskState &ui, state::SharedData &data) {
  if (static_cast<size_t>(ui.filter.pool) >= features::store::feature_pools().size())
    ui.filter.pool = features::kAllPool;
  ImGui::TextDisabled("池");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(kit::em(10.0f));
  if (ImGui::BeginCombo("##risk_pool", features::store::pool_def(ui.filter.pool).name_cn.c_str())) {
    if (ImGui::IsWindowAppearing())
      ui.pools = features::gui::pool_marks();
    if (const std::optional<features::PoolId> p = features::gui::pool_items(data, ui.filter.pool, ui.pools, "##risk_pool_order"))
      ui.filter.pool = *p;
    ImGui::EndCombo();
  }
  if (ImGui::IsItemHovered())
    kit::tip("全市场 = 全部事件, 基准成员 = 全A 在市\n子池 = 只计基准行当日在池的事件, 基准成员 = 池成员\n基准 = 成员按前 60 日波动率分五档, 事件股所在档同期收益的中位");
}

void status(const app::RiskService &service, const app::RiskResult *r, bool fresh) {
  const base::Phase ph = service.phase.load(std::memory_order_acquire);
  const size_t done = service.done.load(std::memory_order_relaxed), total = service.total.load(std::memory_order_relaxed);
  const ImVec4 busy = kit::status_color(state::TaskStatus::Kind::Busy);
  if (ph == base::Phase::Loading) {
    constexpr const char *kWhat[] = {"读 all.bar 原料", "读收盘带", "扫公告月件", "读事件窗", "统计", "训练"};
    ImGui::TextColored(busy, "%s %zu/%zu", kWhat[static_cast<size_t>(service.stage.load(std::memory_order_relaxed))], done, total);
  } else if (ph == base::Phase::Running && service.stage.load(std::memory_order_relaxed) == app::RiskStage::Fit)
    ImGui::TextColored(busy, "训练 (各池统计 + 实验报告) %zu/%zu", done, total);
  else if (ph == base::Phase::Running)
    ImGui::TextColored(busy, "统计中…");
  else if (r && !r->lack.empty())
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "%s", r->lack.c_str());
  else if (r && fresh) {
    const features::pool::Strip &t = *r->win->strip;
    ImGui::TextDisabled("篇 %zu (公告命中或被挡 + 数据条件) · 事件 %zu · 库 %s ~ %s", r->win->events->docs.size(), r->win->events->events.size(), base::dash(t.dates.front()).c_str(),
                        base::dash(t.dates.back()).c_str());
  } else
    ImGui::TextDisabled("计算中…");
}

// 训练 (⇄ 停 = 次数拨回已训练完的) + 盘上模型的摘要
void train_bar(const app::RiskService &service, TabRiskState &ui, const risk::Model *m) {
  const uint32_t done = service.trained.load(std::memory_order_relaxed);
  if (ui.train != done) {
    if (kit::tone("停止", kit::theme::kBad, kit::btn_size()))
      ui.train = done;
  } else if (kit::primary("训练", kit::btn_size())) {
    ui.train = done + 1;
  }
  if (ImGui::IsItemHovered())
    kit::tip("用各池 (全市场 + 池表各子池) 的全期统计标定风控模型 (条件 → 档 / 次日危险 / 最大跌幅 / 解除日), 落盘 output/beta/risk.json;\n"
             "顺带写实验报告 output/run/beta/risk/report.md. 标的前的风控牌 (Board / 行情页 / ASSET) 按它挂, 当日警示表每日自动更新");
  ImGui::SameLine();
  if (!m) {
    ImGui::TextDisabled("还没有风控模型: 点训练 (标的前的风控牌按它挂)");
    return;
  }
  const auto hung = [](const risk::MarkPool &p) { return std::ranges::count_if(p.conds, [](const risk::MarkCond &c) { return c.tier >= 0; }); };
  ImGui::Text("模型: 库 %s ~ %s · 篇 %zu · 事件 %zu · 全市场挂 %td 条件 · 最长解除 T+%d", base::dash(m->sample.first).c_str(), base::dash(m->sample.last).c_str(), m->sample.docs, m->sample.events,
              hung(m->pools.front()), std::max(0, std::ranges::max(m->limits())));
  if (ImGui::IsItemHovered()) {
    std::string tip = "各池挂的条件数:";
    for (const risk::MarkPool &p : m->pools)
      tip += base::strf("\n  %s  %td", p.pool.c_str(), hung(p));
    kit::tip("%s", tip.c_str());
  }
}

} // namespace

void render_tab_risk(app::RiskService &service, app::RiskHub &hub, state::SharedData &data, TabRiskState &ui) {
  using namespace detail;
  const data::asset::Info &info = data.asset_info;
  ui.filter.fee = data.cfg.fee;
  train_bar(service, ui, hub.model());
  pool_combo(ui, data);
  ui.sent.send(service, {.filter = ui.filter, .facts = hub.facts(info), .train = ui.train});
  const std::shared_ptr<const app::RiskResult> r = base::latest(service);
  const app::RiskResult *show = r && r->lack.empty() && r->win ? r.get() : nullptr;

  ImGui::SameLine(0, 16);
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered())
    kit::tip("%s", kRiskTip);
  ImGui::SameLine(0, 16);
  status(service, r.get(), r && r->req.filter == ui.filter && r->req.facts == ui.sent.req.facts);
  if (!show)
    return;

  // 左 = 条件表 (宽 = 上帧内容宽 + 面板内边距 / 边 / 竖滚条), 右 = CAR 上 · 事件表下
  const ImVec2 av = ImGui::GetContentRegionAvail();
  const ImGuiStyle &st = ImGui::GetStyle();
  const float frame = 2.0f * (kit::em(kit::kPanelPad.x) + 1.0f) + st.ScrollbarSize;
  const float left = std::min(ui.cond_w > 0.0f ? ui.cond_w + frame : kit::em(kCondEm), av.x * kCondMaxFrac);
  const float right = av.x - left - st.ItemSpacing.x, top = av.y * kCarFrac, low = av.y - top - st.ItemSpacing.y;
  kit::begin_panel("##risk_cond_panel", kit::Tone::Mid, ImVec2(left, av.y));
  ImGui::SetNextItemWidth(-FLT_MIN);
  kit::input_text("##risk_cond_search", ui.cond_search, "检索条件 (名 / 组 / 关键词 / 情形)");
  condition_sheet(ui, *show);
  kit::end_panel();
  ui.cond = std::clamp(ui.cond, 0, static_cast<int>(kCondCount) - 1);
  ImGui::SameLine();
  ImGui::BeginGroup();
  kit::begin_panel("##risk_car_panel", kit::Tone::Mid, ImVec2(right, top), 0, kit::kPanelPadTight);
  car_plot(ui, *show, ImGui::GetContentRegionAvail());
  kit::end_panel();
  kit::begin_panel("##risk_ev_panel", kit::Tone::Mid, ImVec2(right, low));
  review_bar(ui, *show);
  if (ui.view == 0)
    event_sheet(ui, *show, info);
  else
    review_sheet(ui, *show, info);
  kit::end_panel();
  ImGui::EndGroup();
}

} // namespace beta::gui
