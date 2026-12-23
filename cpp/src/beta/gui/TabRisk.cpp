#include "beta/gui/TabRisk.hpp"
#include "beta/gui/RiskBadge.hpp"
#include "beta/risk/Marks.hpp" // horizon
#include "beta/risk/Model.hpp"
#include "beta/risk/Text.hpp"

#include "data/asset/Info.hpp"
#include "features/gui/PoolTip.hpp"
#include "features/store/Lib.hpp" // feature_pools
#include "imgui.h"
#include "imgui_internal.h" // TableFindByID (条件表内容宽)
#include "implot.h"
#include "lib/base/text/Format.hpp"
#include "lib/base/text/Keys.hpp" // first_key (审阅清单的词)
#include "lib/base/time/Date.hpp"
#include "lib/kit/chart/Palette.hpp"
#include "lib/kit/chart/Sparkline.hpp" // spark_visible / spark_hover
#include "lib/kit/table/Columns.hpp"
#include "lib/kit/task/Task.hpp" // status_color
#include "lib/kit/widget/Widget.hpp"
#include "lib/state/SharedData.hpp" // 费率 / asset::Info / 池调序

#include <algorithm>
#include <array>
#include <cassert>
#include <cfloat>
#include <cmath>
#include <cstdio>
#include <initializer_list>
#include <iterator>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace beta::gui {

namespace {

using risk::exit_name;
using risk::kCondCount;
using risk::kConds;
using risk::kH;
using risk::pct;
using risk::pct0;
using risk::plan_name;
using risk::release_name;
using risk::share;
using risk::term_name;

constexpr float kCarFrac = 0.45f;     // 右栏上 (CAR) 占页高, 余下 = 事件表
constexpr float kCondEm = 50.0f;      // 条件表未量时的左栏宽 [字宽]
constexpr float kCondMaxFrac = 0.66f; // 左栏至多占整宽
constexpr float kCondPadX = 0.5f;     // 条件表格内横边距 / 缺省 (紧凑)
constexpr float kHeadFont = 0.85f;    // 三张表的表头字号 / 正文
constexpr size_t kCardDocs = 12;      // 事件悬停卡至多列几篇

constexpr const char *kGrossName = "毛 (理想)", *kNetName = "净 (最优卖法)";
constexpr ImVec4 kNetCol = kit::theme::kAcc;
constexpr ImVec4 kOkCol = kit::theme::kOk, kLimitCol = kit::theme::kBad, kHaltCol = kit::theme::kWarn;
constexpr const char *kFillNames[] = {"可卖", "封跌停", "停牌"};
constexpr kit::HeadKey kRetKeys[] = {{"毛", kit::kDn}, {"净", kNetCol}, {"损", kLimitCol}}; // 收益列表头的图例: 毛面积 / 净线 / 损耗带
constexpr kit::HeadKey kFillKeys[] = {{"可", kOkCol}, {"封", kLimitCol}, {"停", kHaltCol}}; // 卖出列表头的图例: 占比柱三段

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
    "  次日 = 次日可卖 (有成交且最高 > 跌停) 的占比 < 60% 标危险\n"
    "• 解除 (强度 ≥ 中) = 风险解除的期限: 预期剩余最大跌幅 (中位曲线此后的最低点到此期之差) < 3%, 且卖出图里卖不出 (封跌停 + 停牌) 的占比自此到 T+250 都 ≤ 10%, 两者都满足的最早一期;\n"
    "  卖不出一直下不来 = T+250后\n"
    "• 最优卖出 (强度 ≥ 中): T+d开 / T+d收 (d ≤ 20) × 两种卖法里净超额中位最高的方案 (名义在第 d 日开盘 / 收盘卖, 卖不出按卖法顺延, 减卖出税佣); 其卖法即净线的卖法\n"
    "  最优卖出 @ = 名义点的毛超额中位 (理想; T+1开 即次日低开幅度)\n"
    "• 预期卖出 = 照最优卖出执行 (名义点卖不出按其卖法顺延) 实际卖出时点的中位 (盘中打开跌停记作当日收); @ = 净超额中位 (实际能拿到的); 时点不在 T+1 = 红\n"
    "• 重叠 (悬停条件名): 独占 = 不与别的条件共窗 (同股同基准行) 的事件 → 剥掉同篇别的条件后本条件自己的读数; 共窗 = 与之共窗最多的别的条件\n"
    "• 事件列 = 计入的事件数 (过滤后) + 括号里的过滤比例 (计入 / 该条件去重后的全部事件; 不在库内 / 反应日不在市 / 不在池的不计); 少于 50 件标红 (读数不稳)\n"
    "• 条件表: 缺省按强度排 (强在前); 检索框 = 条件名 / 组 / 关键词 / 情形含之\n"
    "• 右下档位条: 事件表 ⇄ 审阅清单 (调关键词用; 不受池筛, 不去重): 命中 = 看误报 · 被挡 = 进入词中而被排除词挡下, 看误杀 · 同组他中 = 同组别的条件中而本条件没中, 看漏召\n"
    "• 条件两源: 标题条件 (公告标题关键词; 备选以 | 分隔, 备选内以 & 连的词皆含) ⇄ 数据条件 (业绩预告 / 快报 / 股东户数 / 停复牌 / 面值 / 市值; 每次触发合成一篇, 标题 = 读数)\n"
    "• 条件改关键词 = beta/risk/Cond.hpp (每条带正例 / 反例标题, 编译期核; 重编后进页即重扫)\n"
    "• 训练 = 各池 (全市场 + 池表各子池) 的全期统计 → 风控模型 output/beta/risk.json (条件 → 档 / 次日危险 / 最大跌幅 / 解除日; 标的前的风控牌按它挂, 当日警示表每日自动更新)\n"
    "  顺带写实验报告 output/run/beta/risk/report.md: 各池 × 全期 / 样本内 / 样本外的条件表 + 暴跌段的覆盖 + 样本内选出的组合在样本外的回避 + 找新条件的标题模板 + 全文缓存候选";

ImVec4 ret_col(float x) { return std::isfinite(x) ? kit::tint(x, 0.0) : kit::theme::kDim; }

const std::string &name_of(const data::asset::Info &info, uint32_t id) {
  static const std::string none;
  return id < info.stocks.size() ? info.stocks[id].name : none;
}
const std::string &code_of(const data::asset::Info &info, uint32_t id) {
  static const std::string none;
  return id < info.codes.size() ? info.codes[id] : none;
}

// ---- 迷你期限图 (横轴 = 持有期对数刻度 (T+1开 落在 0.5 日), 刻度竖线): 格内一字高 (同因子表), 悬停放大到 spark_tip_size 同一画法 + 读数表 ----
constexpr int kTicks[] = {1, 2, 3, 5, 10, 20, 50, 100, 250};       // 刻度 = 期限下标 (T+N 的下标 = N)
constexpr int kTipTerms[] = {0, 1, 2, 3, 5, 10, 20, 50, 100, 250}; // 悬停表列出的期限
constexpr float kPad = 2.0f;                                       // 图内左右留白 [px]
ImVec2 spark_size() { return ImVec2(kit::spark_width() * 4.0f / 3.0f, ImGui::GetTextLineHeight()); }
// 期限 h 的横坐标: x0 + w · log(1 + 日数) / log(1 + kMaxDays) (T+1开 = 0.5 日)
float term_x(int h, float x0, float w) {
  const float d = h == 0 ? 0.5f : static_cast<float>(risk::kTerms[static_cast<size_t>(h)].n);
  return x0 + w * std::log1p(d) / std::log1p(static_cast<float>(risk::kMaxDays));
}
// 格内一张: 不可见只占位; draw(p0, size) 画; 返回是否悬停
template <class Draw>
bool spark_cell(const Draw &draw) {
  const ImVec2 size = spark_size();
  if (!kit::spark_visible(size))
    return false;
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  const bool hot = kit::spark_hover(size);
  draw(p0, size);
  return hot;
}
// 悬停放大 (悬停卡里): draw(p0, size) 画在 spark_tip_size 上, 下沿标刻度日数
template <class Draw>
void spark_zoom(const Draw &draw) {
  const ImVec2 size = kit::spark_tip_size(), p0 = ImGui::GetCursorScreenPos();
  ImGui::Dummy(ImVec2(size.x, size.y + ImGui::GetTextLineHeight()));
  draw(p0, size);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  for (const int h : kTicks) {
    const std::string s = std::to_string(h);
    dl->AddText(ImVec2(term_x(h, p0.x + kPad, size.x - 2.0f * kPad) - 0.5f * ImGui::CalcTextSize(s.c_str()).x, p0.y + size.y), ImGui::GetColorU32(ImGuiCol_TextDisabled), s.c_str());
  }
}
// 收益期限图 ([kH] 各一条): 毛 g = 自零线起的面积 (涨红跌绿) · 净 f (最优卖法; nullptr = 不画) = 细线 + 毛 → 净 的损耗 = 淡红带; 纵轴铺满其线与零 (各图自己的尺)
void ret_draw(ImVec2 p0, ImVec2 size, const float *g, const float *f) {
  const ImVec2 p1(p0.x + size.x, p0.y + size.y);
  float lo = 0.0f, hi = 0.0f;
  for (const float *ln : {g, f})
    for (int h = 0; ln && h < kH; ++h)
      if (std::isfinite(ln[h]))
        lo = std::min(lo, ln[h]), hi = std::max(hi, ln[h]);
  const float m = std::max(hi - lo, 1e-3f) * 0.06f;
  lo -= m, hi += m;
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const auto px = [&](int h) { return term_x(h, p0.x + kPad, size.x - 2.0f * kPad); };
  const auto py = [&](float v) { return p0.y + 1.0f + (size.y - 2.0f) * (1.0f - (v - lo) / (hi - lo)); };
  const auto alpha = [](ImVec4 c, float a) { return ImGui::GetColorU32(ImVec4(c.x, c.y, c.z, a)); };
  dl->AddRectFilled(p0, p1, ImGui::GetColorU32(kit::theme::kFrame));
  for (const int h : kTicks)
    dl->AddLine(ImVec2(px(h), p0.y), ImVec2(px(h), p1.y), ImGui::GetColorU32(kit::theme::kLineFaint));
  const float y0 = py(0.0f);
  for (int h = 0; h + 1 < kH; ++h) {
    const float xa = px(h), xb = px(h + 1);
    if (!std::isfinite(g[h]) || !std::isfinite(g[h + 1]))
      continue;
    // 毛的面积 (段色 = 段中点的正负)
    dl->AddQuadFilled(ImVec2(xa, y0), ImVec2(xa, py(g[h])), ImVec2(xb, py(g[h + 1])), ImVec2(xb, y0), alpha(g[h] + g[h + 1] >= 0.0f ? kit::kUp : kit::kDn, 0.35f));
    if (f && std::isfinite(f[h]) && std::isfinite(f[h + 1]) && f[h] + f[h + 1] < g[h] + g[h + 1]) // 损耗带
      dl->AddQuadFilled(ImVec2(xa, py(g[h])), ImVec2(xa, py(f[h])), ImVec2(xb, py(f[h + 1])), ImVec2(xb, py(g[h + 1])), alpha(kLimitCol, 0.45f));
  }
  dl->AddLine(ImVec2(p0.x, y0), ImVec2(p1.x, y0), ImGui::GetColorU32(kit::kRefLine));
  if (!f)
    return;
  const ImU32 col = ImGui::GetColorU32(kNetCol);
  for (int h = 0; h + 1 < kH; ++h)
    if (std::isfinite(f[h]) && std::isfinite(f[h + 1]))
      dl->AddLine(ImVec2(px(h), py(f[h])), ImVec2(px(h + 1), py(f[h + 1])), col, 1.0f);
}
// 条件 cs 的净线 = 最优卖出方案的卖法那条 (无最优方案 = −1: 只画毛)
int net_line(const risk::CondStat &cs) { return cs.best < 0 ? -1 : risk::plan_line(cs.best); }
// 卖出占比柱 (横轴同 ret_draw; 期 h 的柱跨到与相邻期的中点; 纵轴 0–100%, 底起 可卖 / 封跌停 / 停牌)
void fill_draw(ImVec2 p0, ImVec2 size, const float *ok, const float *halt) {
  const ImVec2 p1(p0.x + size.x, p0.y + size.y);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const auto px = [&](int h) { return term_x(h, p0.x + kPad, size.x - 2.0f * kPad); };
  const auto py = [&](float v) { return p1.y - 1.0f - (size.y - 2.0f) * v; };
  dl->AddRectFilled(p0, p1, ImGui::GetColorU32(kit::theme::kFrame));
  const ImU32 cols[3] = {ImGui::GetColorU32(kOkCol), ImGui::GetColorU32(kLimitCol), ImGui::GetColorU32(kHaltCol)};
  for (int h = 0; h < kH; ++h) {
    if (!std::isfinite(ok[h]))
      continue;
    const float xa = h > 0 ? 0.5f * (px(h - 1) + px(h)) : px(h) - 0.5f * (px(h + 1) - px(h)), xb = h + 1 < kH ? 0.5f * (px(h) + px(h + 1)) : px(h);
    const float cut[4] = {0.0f, ok[h], 1.0f - halt[h], 1.0f};
    for (int k = 0; k < 3; ++k)
      if (cut[k + 1] > cut[k])
        dl->AddRectFilled(ImVec2(xa, py(cut[k + 1])), ImVec2(std::max(xb, xa + 1.0f), py(cut[k])), cols[k]);
  }
  for (const int h : kTicks)
    dl->AddLine(ImVec2(px(h), p0.y), ImVec2(px(h), p1.y), ImGui::GetColorU32(kit::theme::kLineFaint));
}
// 迷你图的悬停卡: 标题 + 放大图 (draw 同格内) + 读数表 (行 = 刻度期限 kTipTerms, 列 = heads, 格 = cell(列, 期限下标) 画一格)
template <class Draw, class Cell>
void term_tip(const std::string &title, const Draw &draw, std::initializer_list<const char *> heads, const Cell &cell) {
  ImGui::BeginTooltip();
  ImGui::TextColored(kit::theme::kHi, "%s", title.c_str());
  spark_zoom(draw);
  const int n = static_cast<int>(heads.size());
  if (ImGui::BeginTable("##term_tip", n + 1, ImGuiTableFlags_SizingFixedFit | kit::kSheetFlags)) {
    ImGui::TableSetupColumn("期限");
    for (const char *h : heads)
      ImGui::TableSetupColumn(h);
    ImGui::TableHeadersRow();
    for (const int h : kTipTerms) {
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(0);
      ImGui::TextUnformatted(term_name(h).c_str());
      for (int k = 0; k < n; ++k) {
        ImGui::TableSetColumnIndex(k + 1);
        cell(k, h);
      }
    }
    ImGui::EndTable();
  }
  ImGui::EndTooltip();
}
void ret_text(float x) {
  if (std::isfinite(x))
    ImGui::TextColored(ret_col(x), "%+.2f%%", 100.0 * x);
  else
    ImGui::TextDisabled("%s", base::kNa);
}
constexpr uint32_t kFewEvents = 50; // 计入的事件少于它 = 数量标红 (读数不稳)
// 浏览器打开附件
void open_url(const std::string &url) {
  const auto open = ImGui::GetPlatformIO().Platform_OpenInShellFn;
  assert(open && "ImGui: 无 Platform_OpenInShellFn");
  open(ImGui::GetCurrentContext(), url.c_str());
}

// ---- 重叠 (条件名悬停 / CAR 头悬停同一份) ----
void overlap_rows(kit::Card &card, const risk::CondStat &cs) {
  card.row("独占", cs.trough < 0 ? base::strf("%u 件", cs.solo) : base::strf("%u 件 · %s 的毛超额中位 %s", cs.solo, term_name(cs.trough).c_str(), pct(cs.solo_med).c_str()));
  std::string ov;
  for (const auto &[o, n] : cs.overlap)
    ov += base::strf("%s%s %u", ov.empty() ? "" : " · ", kConds[o].name, n);
  card.row("共窗", ov.empty() ? std::string(base::kNa) : ov);
}

// ---- 条件表 ----
enum CondCol : int { kCMark,
                     kCName,
                     kCEvents,
                     kCStrength,
                     kCDrop,
                     kCRelease,
                     kCSevere,
                     kCBest,
                     kCExpect,
                     kCRet,
                     kCFill,
                     kCCols };
// 分类的显示: 格里只写档, 读数在悬停
constexpr ImVec4 kTierCols[] = {kit::theme::kDim, kit::theme::kWarn, kit::theme::kRisk}; // 弱 → 中 → 强 (同风控标志)
constexpr float kWeakAlpha = 0.35f;                                                      // 弱利空的行整行淡出
// 卖出格: 时点 (左对齐, 占最宽的 "T+20收"; 字色 col) + " @" + 超额 (整数 %, 跌绿涨红, 右对齐) ⇒ 整列的 @ 与 % 各自对齐
void exit_cell(const std::string &when, float ret, const ImVec4 &col = kit::theme::kText) {
  const float x0 = ImGui::GetCursorPosX();
  ImGui::TextColored(col, "%s", when.c_str());
  ImGui::SameLine(0, 0);
  ImGui::SetCursorPosX(x0 + ImGui::CalcTextSize("T+20收").x);
  ImGui::TextDisabled(" @");
  ImGui::SameLine(0, 0);
  kit::text_right(ImGui::CalcTextSize("+99%").x, ret_col(ret), pct0(ret));
}
// 卖出方案的悬停: 逐日 开盘 / 收盘 两列, 格 = 两种卖法里较好的净超额中位, 最优标亮
void plan_tip(const std::string &title, const risk::CondStat &cs) {
  ImGui::BeginTooltip();
  ImGui::TextColored(kit::theme::kHi, "%s", title.c_str());
  ImGui::TextDisabled("名义在第 d 日 开盘 / 收盘 卖, 卖不出按卖法顺延 (两种取较好); 净超额的中位 (减卖出税佣); 最优 = 最高");
  if (ImGui::BeginTable("##plan_tip", 3, ImGuiTableFlags_SizingFixedFit | kit::kSheetFlags)) {
    ImGui::TableSetupColumn("日");
    ImGui::TableSetupColumn("开盘");
    ImGui::TableSetupColumn("收盘");
    ImGui::TableHeadersRow();
    for (int d = 1; d <= risk::kPlanDays; ++d) {
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(0);
      ImGui::Text("T+%d", d);
      for (int k = 0; k < 2; ++k) {
        const int q = 4 * (d - 1) + 2 * k; // 该格两种卖法 q / q + 1 (plan_line)
        const float a = cs.plan[q], b = cs.plan[q + 1];
        ImGui::TableSetColumnIndex(k + 1);
        if (cs.best == q || cs.best == q + 1)
          ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, ImGui::GetColorU32(kit::theme::kSel));
        ret_text(!std::isfinite(a) || b > a ? b : a);
      }
    }
    ImGui::EndTable();
  }
  ImGui::EndTooltip();
}

void cond_tip(const risk::CondStat &cs, size_t c) {
  const risk::CondDef &d = kConds[c];
  std::string years;
  for (const auto &[y, n] : cs.years)
    years += base::strf("%s%d: %u", years.empty() ? "" : " · ", y, n);
  kit::Card card{.title = std::string(d.name) + "  ·  " + d.group};
  card.row("情形", d.clause).row("标记日", base::strf("%d 个交易日 (当风控用时事件反应日起回避这么久)", d.hold));
  if (d.fact == risk::Fact::Title)
    card.row("进入词", std::string(d.any)).row("排除词", d.none.empty() ? std::string(base::kNa) : std::string(d.none));
  else
    card.row("源", "数据条件 (beta/risk/Fact.hpp): 每次触发合成一篇, 标题 = 读数");
  card.row("库外事件", std::to_string(cs.outside));
  overlap_rows(card, cs);
  card.note(years.empty() ? "无事件" : "按年: " + years);
  card.show();
}
// 条件 c 合检索 q (空 = 都合): 条件名 / 组 / 关键词 / 情形含之
bool cond_match(size_t c, const std::string &q) {
  const risk::CondDef &d = kConds[c];
  return q.empty() || std::string_view(d.name).find(q) != std::string_view::npos || std::string_view(d.group).find(q) != std::string_view::npos ||
         std::string_view(d.clause).find(q) != std::string_view::npos || d.any.find(q) != std::string_view::npos || d.none.find(q) != std::string_view::npos;
}

void cond_sheet(TabRiskState &s, const app::RiskResult &r) {
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_ScrollX | ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate |
                                     ImGuiTableFlags_NoSavedSettings | kit::kSheetFlags;
  const ImVec2 pad = ImGui::GetStyle().CellPadding;
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(pad.x * kCondPadX, pad.y)); // 紧凑: 列间距收窄
  const bool open = ImGui::BeginTable("##risk_conds", kCCols, kFlags);
  ImGui::PopStyleVar();
  if (!open)
    return;
  ImGui::TableSetupScrollFreeze(2, 1);
  for (int c = 0; c < kCCols; ++c) // 排序一律跌幅为本: 数值列先降序, ▼ = 跌得最多 / 最差 (强 / 深 / 晚解除 / 难卖 / 卖得差) 在前
    ImGui::TableSetupColumn("##c", c == kCRet || c == kCFill ? ImGuiTableColumnFlags_NoSort | ImGuiTableColumnFlags_WidthFixed : c == kCName   ? ImGuiTableColumnFlags_None
                                                                                                                             : c == kCStrength ? ImGuiTableColumnFlags_DefaultSort | ImGuiTableColumnFlags_PreferSortDescending
                                                                                                                                               : ImGuiTableColumnFlags_PreferSortDescending,
                            c == kCRet || c == kCFill ? spark_size().x : 0.0f);
  ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kHeadFont); // 表头小一号
  kit::head_row(kCCols, [&](int c) -> kit::Head {
    switch (c) {
    case kCMark:
      return {"标", "风控标志 (Board / NAV 的标的前同此; 一律字 + 描边):\n• 字 = 风控类别 (条件所在组: 退 警 罚 监 治 审 绩 股 组 经 量 财)\n"
                    "• 边与字的色 = 强度: 品红 = 强 / 琥珀 = 中 / 灰 = 弱\n• 红底 = 次日危险 (多半卖不掉)\n"
                    "• 时长不上牌: 标的上自事件起挂到风险解除 (解除列), 越近解除越淡; 多件同时挂着只显最强的一件, 其后 +N = 另有的件数",
              0, false};
    case kCName:
      return {"条件", "条件表 beta/risk/Cond.hpp (悬停 = 情形 / 关键词 / 重叠 / 按年事件数); 点行 = 选中\n强度弱的行淡出 (不给卖出方案)"};
    case kCEvents:
      return {"事件", "计入的事件数 (过滤后; 少于 50 件标红) + 括号里的过滤比例 = 计入 / 该条件去重后的全部事件\n不在库内 / 反应日不在市 / 不在池的不计", 0, true};
    case kCStrength:
      return {"强度", "毛的超额中位曲线 (平滑) 的谷底: ≤ −10% 强 / ≤ −5% 中 / 否则弱 (弱 = 整行淡出, 不给卖出方案); 悬停格 = 谷底读数"};
    case kCDrop:
      return {"最大跌幅", "预期最大跌幅 = 毛的超额中位曲线 (平滑) 的谷底; 悬停格 = 谷底所在期限", 0, true};
    case kCRelease:
      return {"解除", "风险解除的期限 (强度 ≥ 中): 预期剩余最大跌幅 (中位曲线此后的最低点到此期之差) < 3% ⇄ 卖出图里卖不出 (封跌停 + 停牌) 的占比自此到 T+250 都 ≤ 10%, 两者都满足的最早一期\n"
                      "卖不出一直下不来 = T+250后; 悬停格 = 两项各自的期限"};
    case kCSevere:
      return {"次日", "基准行次日可卖 (有成交且最高 > 跌停) 的占比 < 60% = 危险; 悬停格 = 占比"};
    case kCBest:
      return {"最优卖出", "强度 ≥ 中: 卖出方案 T+d开 / T+d收 (d ≤ 20, 名义在第 d 日开盘 / 收盘卖, 卖不出按卖法顺延) 里净超额中位最高的一个\n"
                          "@ = 名义点的毛超额中位 (理想: 名义点即卖得掉; T+1开 即次日低开幅度); 悬停格 = 全部方案"};
    case kCExpect:
      return {"预期卖出", "照最优卖出执行 (名义点卖不出按其卖法顺延) 实际卖出时点的中位 (不在 T+1 = 红)\n@ = 净超额中位 (实际能拿到的, 减卖出税佣); 盘中打开跌停按跌停价卖的记作当日收; 悬停格 = 到该时点累计已卖出的占比"};
    case kCRet:
      return {.name = "收益",
              .tip = "超额收益的中位 × 持有期 (形状; 读数看悬停):\n• 面积 = 毛 (理想, 自零线起, 涨红跌绿)\n• 细线 = 净 (按最优卖出方案的卖法; 强度弱无方案 = 不画)\n"
                     "• 淡红带 = 毛 → 净 的损耗 (卖不掉的代价)\n纵轴本图铺满 (含零线); T+10 起按 ±日数/10 的邻期中位平滑显示; 悬停 = 放大图 + 原值",
              .keys = kRetKeys};
    default:
      return {.name = "卖出", .tip = "名义价点的成交占比 × 持有期: 每期一柱, 底起 可卖 (绿) / 封跌停 (红) / 停牌 (黄), 合计 100%; 悬停 = 读数", .keys = kFillKeys};
    }
  });
  ImGui::PopFont();
  const risk::Study &st = r.study;
  const kit::SheetSort so = kit::sheet_sort();
  if (s.of_gen != r.req.gen || s.of_sort != so || s.of_search != s.cond_search) {
    s.of_gen = r.req.gen, s.of_sort = so, s.of_search = s.cond_search;
    s.order.clear();
    for (uint32_t c = 0; c < kCondCount; ++c)
      if (st.conds[c].market >= risk::kMinEvents && cond_match(c, s.cond_search))
        s.order.push_back(c);
    kit::sheet_order(s.order, so, [&](uint32_t c) {
      const risk::CondStat &x = st.conds[c];
      switch (so.col) {
      case kCMark:     // 同强度列
      case kCStrength: // 键 = 档 → 同档危险在前 → 谷底深度 (降序 = 强在前)
        return x.trough < 0 ? kit::SheetKey(kit::kNoKey) : kit::SheetKey(static_cast<double>(x.strength) * 10.0 + (x.severe ? 2.0 : 0.0) - static_cast<double>(x.drop));
      case kCDrop:
        return kit::SheetKey(x.trough < 0 ? kit::kNoKey : -static_cast<double>(x.drop));
      case kCEvents:
        return kit::SheetKey(static_cast<double>(x.events));
      case kCRelease:
        return kit::SheetKey(x.release < 0 ? kit::kNoKey : static_cast<double>(x.release));
      case kCSevere:
        return kit::SheetKey(std::isfinite(x.sell1) ? -static_cast<double>(x.sell1) : kit::kNoKey);
      case kCBest:
        return kit::SheetKey(x.best < 0 ? kit::kNoKey : -static_cast<double>(x.ideal));
      case kCExpect:
        return kit::SheetKey(x.best < 0 ? kit::kNoKey : -static_cast<double>(x.plan[x.best]));
      default:
        return kit::SheetKey(static_cast<double>(c));
      }
    });
  }
  // 事件列: 数 (右对齐到 n_w) + 过滤比例 (右对齐到 p_w), 两段各自整列对齐; 整列右缘 = 表头右缘
  const risk::Events &ev = *r.win->events;
  const auto ratio = [&](uint32_t c) {
    const uint32_t all = ev.lo[c + 1] - ev.lo[c];
    return all ? base::strf("（%.0f%%）", 100.0 * st.conds[c].events / all) : std::string("（—）");
  };
  const float drop_w = std::max(ImGui::CalcTextSize("最大跌幅").x, ImGui::CalcTextSize("-100%").x); // 最大跌幅列右对齐的宽
  const float p_w = ImGui::CalcTextSize("（100%）").x;
  float n_w = ImGui::CalcTextSize("事件").x - p_w;
  for (const risk::CondStat &x : st.conds)
    n_w = std::max(n_w, ImGui::CalcTextSize(std::to_string(x.events).c_str()).x);
  for (const uint32_t c : s.order) {
    const risk::CondStat &cs = st.conds[c];
    ImGui::TableNextRow();
    ImGui::PushID(static_cast<int>(c));
    ImGui::TableSetColumnIndex(kCMark);
    if (s.cond == static_cast<int>(c))
      kit::sel_row();
    const bool weak = cs.strength == risk::kWeak;
    if (weak)
      ImGui::PushStyleVar(ImGuiStyleVar_Alpha, kWeakAlpha);
    const ImVec2 at = ImGui::GetCursorPos();
    if (ImGui::Selectable("##pick", false, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap))
      s.cond = static_cast<int>(c);
    const bool row_hot = ImGui::IsItemHovered();
    const auto hot = [&](int col) { return row_hot && ImGui::TableGetHoveredColumn() == col; };
    ImGui::SetCursorPos(at);
    const Badge bd = badge_of(cs, c);
    risk_badge(bd);
    if (hot(kCMark))
      kit::tip("%s · %s · 强度 %s (最大跌幅 %s)%s · 解除 %s", bd.glyph, kConds[c].group, kTierNames[cs.strength], pct0(cs.drop).c_str(),
               bd.danger ? base::strf(" · 红底 = 次日危险 (次日可卖 %.0f%%)", 100.0 * cs.sell1).c_str() : "", release_name(cs.release).c_str());
    ImGui::TableSetColumnIndex(kCName);
    ImGui::TextUnformatted(kConds[c].name);
    if (hot(kCName))
      cond_tip(cs, c);
    ImGui::TableSetColumnIndex(kCEvents);
    kit::text_right(n_w, !cs.events ? kit::theme::kDim : cs.events < kFewEvents ? kit::theme::kBad
                                                                                : kit::theme::kText,
                    std::to_string(cs.events));
    ImGui::SameLine(0, 0);
    kit::text_right(p_w, kit::theme::kDim, ratio(c));
    // 分类: 格里只写档 (无 = −), 读数在悬停
    ImGui::TableSetColumnIndex(kCStrength);
    if (cs.trough >= 0) {
      ImGui::TextColored(kTierCols[cs.strength], "%s", kTierNames[cs.strength]);
      if (hot(kCStrength))
        kit::tip("谷底 %+.1f%% @ %s (毛的超额中位, 平滑)", 100.0 * cs.drop, term_name(cs.trough).c_str());
    } else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(kCDrop);
    if (cs.trough >= 0) {
      kit::text_right(drop_w, ret_col(cs.drop), pct0(cs.drop));
      if (hot(kCDrop))
        kit::tip("谷底在 %s", term_name(cs.trough).c_str());
    } else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(kCRelease);
    if (cs.release >= 0) {
      ImGui::TextUnformatted(release_name(cs.release).c_str());
      if (hot(kCRelease))
        kit::tip("预期剩余最大跌幅 < 3%%: %s (最大跌幅 %s @ %s)\n卖不出自此 ≤ 10%%: %s", term_name(cs.release_left).c_str(), pct0(cs.drop).c_str(), term_name(cs.trough).c_str(),
                 release_name(cs.release_block).c_str());
    } else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(kCSevere);
    if (cs.severe)
      ImGui::TextColored(kit::theme::kBad, "危险");
    if (std::isfinite(cs.sell1) && hot(kCSevere))
      kit::tip("次日可卖 %.0f%%", 100.0 * cs.sell1);
    ImGui::TableSetColumnIndex(kCBest);
    if (cs.best >= 0) {
      exit_cell(plan_name(cs.best), cs.ideal);
      if (hot(kCBest))
        plan_tip(std::string(kConds[c].name) + "  ·  卖出方案", cs);
    } else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(kCExpect);
    if (cs.expect >= 0) {
      exit_cell(exit_name(cs.expect), cs.plan[cs.best], risk::exit_day(cs.expect) == 1 ? kit::theme::kText : kit::theme::kBad); // 次日卖不掉 = 红
      if (hot(kCExpect))
        kit::tip("到 %s 累计已卖出 %.0f%%", exit_name(cs.expect).c_str(), 100.0 * cs.expect_rate);
    } else
      ImGui::TextDisabled("%s", base::kNa);
    // 毛 + 净 (最优卖法; 无 = 只画毛): 中位曲线, 图上平滑 (统计时算好的 CondStat::curve), 悬停原值
    const int nl = net_line(cs);
    const auto med = [&](int k, int hh) { return k == 0 ? cs.d[risk::kGross][hh].med : nl < 0 ? risk::kNaN
                                                                                              : cs.d[nl][hh].med; };
    const auto ret_at = [&](ImVec2 p, ImVec2 sz) { ret_draw(p, sz, cs.curve[0], nl < 0 ? nullptr : cs.curve[1]); };
    ImGui::TableSetColumnIndex(kCRet);
    if (spark_cell(ret_at))
      term_tip(std::string(kConds[c].name) + "  ·  超额收益的中位", ret_at, {kGrossName, kNetName, "事件"}, [&](int k, int hh) {
        if (k < 2)
          ret_text(med(k, hh));
        else
          ImGui::Text("%u", cs.d[risk::kGross][hh].n);
      });
    const auto fill_at = [&](ImVec2 p, ImVec2 sz) { fill_draw(p, sz, cs.ok, cs.halt); };
    ImGui::TableSetColumnIndex(kCFill);
    if (spark_cell(fill_at))
      term_tip(std::string(kConds[c].name) + "  ·  名义价点的成交", fill_at, {kFillNames[0], kFillNames[1], kFillNames[2]}, [&](int k, int hh) {
        const float x = k == 0 ? cs.ok[hh] : k == 2 ? cs.halt[hh]
                                                    : 1.0f - cs.ok[hh] - cs.halt[hh];
        ImGui::TextUnformatted(share(x).c_str());
      });
    if (weak)
      ImGui::PopStyleVar();
    ImGui::PopID();
  }
  ImGui::EndTable();
  s.cond_w = ImGui::TableFindByID(ImGui::GetID("##risk_conds"))->ColumnsAutoFitWidth;
}

// ---- CAR (头一行 = 条件名 + 分类档; 读数 / 次日 / 首个可卖日的分布在悬停) ----
void car_head(const risk::CondStat &cs, size_t c) {
  ImGui::BeginGroup();
  ImGui::TextColored(kit::theme::kAcc, "%s", kConds[c].name);
  ImGui::SameLine();
  ImGui::TextDisabled("理想 CAR %%");
  if (cs.trough >= 0) {
    const auto tag = [](const ImVec4 &col, const char *s) {
      ImGui::SameLine();
      ImGui::TextColored(col, "%s", s);
    };
    tag(kTierCols[cs.strength], (std::string(kTierNames[cs.strength]) + "利空").c_str());
    if (cs.release >= 0)
      tag(kit::theme::kText, ("解除 " + release_name(cs.release)).c_str());
    if (cs.severe)
      tag(kit::theme::kBad, "次日危险");
    if (cs.best >= 0)
      tag(kit::theme::kAcc, ("最优卖出 " + plan_name(cs.best) + " @" + pct0(cs.ideal)).c_str());
    if (cs.expect >= 0)
      tag(kit::theme::kText, ("预期卖出 " + exit_name(cs.expect) + " @" + pct0(cs.plan[cs.best])).c_str());
  } else {
    ImGui::SameLine();
    ImGui::TextDisabled("无事件");
  }
  ImGui::EndGroup();
  if (!ImGui::IsItemHovered())
    return;
  kit::Card card{.title = std::string(kConds[c].name) + "  ·  理想 CAR (超额, 后复权收盘, 不看可成交)"};
  card.row("事件", std::to_string(cs.events));
  if (cs.trough >= 0)
    card.row("谷底", base::strf("%+.1f%% @ %s (毛的超额中位, 平滑)", 100.0 * cs.drop, term_name(cs.trough).c_str()));
  if (std::isfinite(cs.open1))
    card.row("次日开盘", base::strf("超额中位 %+.1f%% · 可卖 %s · 停牌 %s", 100.0 * cs.open1, share(cs.ok[0]).c_str(), share(cs.halt[0]).c_str()));
  if (std::isfinite(cs.sell1))
    card.row("次日可卖", share(cs.sell1));
  std::string sell;
  for (int b = 0; b < risk::kSellBins; ++b)
    sell += base::strf("%s%s日 %s", b ? " · " : "", risk::kSellBinNames[b], share(cs.sell_n ? static_cast<float>(cs.sell[b]) / static_cast<float>(cs.sell_n) : risk::kNaN).c_str());
  card.row("首个可卖日", sell);
  if (cs.best >= 0)
    card.row("最优卖出", base::strf("%s  名义点毛超额中位 %+.2f%%", plan_name(cs.best).c_str(), 100.0 * cs.ideal));
  if (cs.expect >= 0)
    card.row("预期卖出", base::strf("%s  净超额中位 %+.2f%% · 到它累计已卖出 %.0f%%", exit_name(cs.expect).c_str(), 100.0 * cs.plan[cs.best], 100.0 * cs.expect_rate));
  overlap_rows(card, cs);
  card.show();
}

void car_plot(TabRiskState &s, const app::RiskResult &r, const ImVec2 &size) {
  const risk::CondStat &cs = r.study.conds[static_cast<size_t>(s.cond)];
  car_head(cs, static_cast<size_t>(s.cond));
  const float used = ImGui::GetTextLineHeightWithSpacing();
  const int key = s.cond;
  if (s.fit_gen != r.req.gen || s.fit_key != key)
    ImPlot::SetNextAxesToFit();
  s.fit_gen = r.req.gen, s.fit_key = key;
  if (!ImPlot::BeginPlot("##risk_car", ImVec2(size.x, size.y - used), ImPlotFlags_NoTitle | ImPlotFlags_NoMenus))
    return;
  ImPlot::SetupAxes("相对基准行 [交易日]", nullptr);
  ImPlot::SetupLegend(ImPlotLocation_SouthWest);
  float xs[risk::kCarW], y[risk::kBands][risk::kCarW];
  for (int k = 0; k < risk::kCarW; ++k) {
    xs[k] = static_cast<float>(k - risk::kPre);
    for (int b = 0; b < risk::kBands; ++b)
      y[b][k] = 100.0f * cs.car[b][k];
  }
  const double zero = 0.0;
  ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
  ImPlot::PlotInfLines("##x0", &zero, 1);
  ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
  ImPlot::PlotInfLines("##y0", &zero, 1, ImPlotInfLinesFlags_Horizontal);
  ImPlot::SetNextLineStyle(kit::theme::kSub, 1.0f);
  ImPlot::PlotLine("75% 分位", xs, y[risk::kBandHi], risk::kCarW);
  ImPlot::SetNextLineStyle(kit::theme::kAcc, 2.0f);
  ImPlot::PlotLine("中位", xs, y[risk::kBandMed], risk::kCarW);
  ImPlot::SetNextLineStyle(kit::theme::kSub, 1.0f);
  ImPlot::PlotLine("25% 分位", xs, y[risk::kBandLo], risk::kCarW);
  ImPlot::EndPlot();
}

// ---- 事件表 ----
enum EvCol : int { kEDate,
                   kECode,
                   kEName,
                   kERet,
                   kESell,
                   kETitle, // 末列吃余宽, 长的截断 (表无横滚)
                   kECols };

void ev_card(const risk::Events &ev, uint32_t e, const data::asset::Info &info) {
  const risk::Event &x = ev.events[e];
  const std::span<const uint32_t> ds = ev.of[e];
  kit::Card card{.title = name_of(info, x.id) + "  " + code_of(info, x.id) + "  ·  " + kConds[x.cond].name};
  for (size_t i = 0; i < std::min(ds.size(), kCardDocs); ++i) {
    const risk::Doc &d = ev.docs[ds[i]];
    card.row(base::dash(d.d) + (d.minute ? " " + base::hm(d.minute) : std::string()), d.title);
  }
  if (ds.size() > kCardDocs)
    card.note(base::strf("… 另 %zu 篇", ds.size() - kCardDocs));
  card.note(ev.docs[ds[0]].url.empty() ? "首篇无附件" : "双击 = 浏览器打开首篇附件");
  card.show();
  if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left) && !ev.docs[ds[0]].url.empty())
    open_url(ev.docs[ds[0]].url);
}

void ev_sheet(TabRiskState &s, const app::RiskResult &r, const data::asset::Info &info) {
  const risk::Events &ev = *r.win->events;
  const risk::Windows &win = *r.win;
  const risk::Study &st = r.study;
  const size_t c = static_cast<size_t>(s.cond);
  const int nl = net_line(st.conds[c]); // 净线 = 本条件最优卖出方案的卖法
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate | ImGuiTableFlags_NoSavedSettings |
                                     kit::kSheetFlags;
  if (!ImGui::BeginTable("##risk_events", kECols, kFlags))
    return;
  ImGui::TableSetupScrollFreeze(0, 1);
  for (int k = 0; k < kECols; ++k) // ▼ = 最新 / 最难卖的在前
    ImGui::TableSetupColumn("##e", k == kETitle ? ImGuiTableColumnFlags_WidthStretch : k == kERet               ? ImGuiTableColumnFlags_WidthFixed | ImGuiTableColumnFlags_NoSort
                                                                                   : k == kEDate || k == kESell ? ImGuiTableColumnFlags_PreferSortDescending
                                                                                                                : ImGuiTableColumnFlags_None,
                            k == kERet ? spark_size().x : 0.0f);
  ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kHeadFont); // 表头小一号
  kit::head_row(kECols, [&](int k) -> kit::Head {
    switch (k) {
    case kEDate:
      return {"事件日", "首篇发布日"};
    case kECode:
      return {"代码"};
    case kEName:
      return {"名称", "当前简称"};
    case kETitle:
      return {"首篇标题", "悬停 = 所并各篇; 双击 = 浏览器打开首篇附件"};
    case kERet:
      return {.name = "收益", .tip = "本事件的超额收益 × 持有期 (画法同条件表, 净 = 本条件最优卖出方案的卖法, 不平滑); 纵轴本图铺满; 悬停 = 放大图 + 读数 + 名义价点的成交", .keys = kRetKeys};
    default:
      return {"首可卖", "首个可卖日 (第几个交易日; >25 = 窗内都不可卖, — = 窗被库末截断)", 0, true};
    }
  });
  ImGui::PopFont();
  const kit::SheetSort so = kit::sheet_sort();
  const int key = static_cast<int>(c);
  if (s.ev_gen != r.req.gen || s.ev_key != key || s.ev_sort != so) {
    s.ev_gen = r.req.gen, s.ev_key = key, s.ev_sort = so;
    s.events.clear();
    for (uint32_t i = st.lo[c + 1]; i-- > st.lo[c];)
      s.events.push_back(i);
    kit::sheet_order(s.events, so, [&](uint32_t i) {
      const uint32_t e = st.rows[i];
      const risk::Path &w = st.path_of(win, e);
      const risk::Event &x = ev.events[e];
      switch (so.col) {
      case kECode:
        return kit::SheetKey(code_of(info, x.id));
      case kEName:
        return kit::SheetKey(name_of(info, x.id));
      case kETitle:
        return kit::SheetKey(ev.docs[ev.of[e][0]].title);
      case kESell:
        return kit::SheetKey(w.sell < 0 ? kit::kNoKey : w.sell == 0 ? 99.0
                                                                    : static_cast<double>(w.sell));
      default:
        return kit::SheetKey(static_cast<double>(x.d));
      }
    });
  }
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(s.events.size()), ImGui::GetTextLineHeight() + ImGui::GetStyle().CellPadding.y * 2.0f);
  while (clip.Step())
    for (int k = clip.DisplayStart; k < clip.DisplayEnd; ++k) {
      const uint32_t e = st.rows[s.events[static_cast<size_t>(k)]];
      const risk::Path &w = st.path_of(win, e);
      const risk::Event &x = ev.events[e];
      ImGui::TableNextRow();
      ImGui::PushID(k);
      ImGui::TableSetColumnIndex(kEDate);
      ImGui::TextUnformatted(base::dash(x.d).c_str());
      ImGui::TableSetColumnIndex(kECode);
      ImGui::TextDisabled("%s", code_of(info, x.id).c_str());
      ImGui::TableSetColumnIndex(kEName);
      ImGui::TextUnformatted(name_of(info, x.id).c_str());
      ImGui::TableSetColumnIndex(kETitle);
      const std::span<const uint32_t> ds = ev.of[e];
      ImGui::Selectable(ds.size() > 1 ? base::strf("%s  (+%zu)", ev.docs[ds[0]].title.c_str(), ds.size() - 1).c_str() : ev.docs[ds[0]].title.c_str(), false,
                        ImGuiSelectableFlags_AllowDoubleClick);
      if (ImGui::IsItemHovered())
        ev_card(ev, e, info);
      const float *net = nl < 0 ? nullptr : w.y[nl];
      const auto ret_at = [&](ImVec2 p, ImVec2 sz) { ret_draw(p, sz, w.y[risk::kGross], net); };
      ImGui::TableSetColumnIndex(kERet);
      if (spark_cell(ret_at))
        term_tip(name_of(info, x.id) + "  " + base::dash(x.d) + "  ·  超额收益", ret_at, {kGrossName, kNetName, "名义价点"}, [&](int kk, int hh) {
          if (kk == 0)
            ret_text(w.y[risk::kGross][hh]);
          else if (kk == 1)
            ret_text(net ? net[hh] : risk::kNaN);
          else if (w.fill[hh] == risk::kFillNa)
            ImGui::TextDisabled("%s", base::kNa);
          else
            ImGui::TextColored(w.fill[hh] == risk::kFillOk ? kOkCol : w.fill[hh] == risk::kFillHalt ? kHaltCol
                                                                                                    : kLimitCol,
                               "%s", kFillNames[static_cast<size_t>(w.fill[hh])]);
        });
      ImGui::TableSetColumnIndex(kESell);
      if (w.sell < 0)
        ImGui::TextDisabled("%s", base::kNa);
      else if (w.sell == 0)
        ImGui::TextColored(kit::kDn, ">%d", risk::kPost);
      else
        ImGui::Text("%d", w.sell);
      ImGui::PopID();
    }
  ImGui::EndTable();
}

// ---- 审阅清单 (调关键词; 不受池筛, 不去重): 命中 = 看误报 / 被挡 = 看误杀 / 同组他中 = 看漏召 ----
enum RvCol : int { kRDate,
                   kRCode,
                   kRName,
                   kRKey,
                   kRTitle, // 末列吃余宽, 长的截断 (表无横滚)
                   kRCols };
constexpr const char *kViewNames[] = {"事件", "命中", "被挡", "同组他中"};
constexpr const char *kViewTips[] = {
    "本条件计入的事件 (受池筛, 同股 20 个交易日内去重)",
    "标题命中本条件的全部公告 (不受池筛, 不去重): 看误报; 词 = 命中的进入词",
    "进入词中了但被排除词挡下的公告: 看误杀; 词 = 进入词 · 排除词",
    "同组别的条件命中而本条件没中的公告: 看漏召; 词 = 命中的同组条件"};
static_assert(std::size(kViewNames) == size_t{risk::kReviews} + 1 && std::size(kViewTips) == size_t{risk::kReviews} + 1);

// 条件下标表 → 名 (" · " 连)
std::string cond_names(std::span<const risk::CondId> cs) {
  std::string out;
  for (const risk::CondId c : cs)
    out += (out.empty() ? "" : " · ") + std::string(kConds[c].name);
  return out.empty() ? std::string(base::kNa) : out;
}
void doc_card(const risk::Doc &d, const data::asset::Info &info) {
  kit::Card card{.title = name_of(info, d.id) + "  " + code_of(info, d.id) + "  ·  " + base::dash(d.d) + (d.minute ? " " + base::hm(d.minute) : std::string())};
  card.row("标题", d.title).row("命中", cond_names(d.conds)).row("被挡", cond_names(d.blocked));
  card.note(d.url.empty() ? "无附件" : "双击 = 浏览器打开附件");
  card.show();
  if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left) && !d.url.empty())
    open_url(d.url);
}

void review_sheet(TabRiskState &s, const app::RiskResult &r, const data::asset::Info &info) {
  const risk::Events &ev = *r.win->events;
  const size_t c = static_cast<size_t>(s.cond);
  const int kind = s.view - 1;
  if (s.rv_gen != r.req.gen || s.rv_key != s.cond || s.rv_view != s.view || s.rv_of != s.rv_search) {
    s.rv_gen = r.req.gen, s.rv_key = s.cond, s.rv_view = s.view, s.rv_of = s.rv_search;
    s.rv_rows.clear();
    const std::span<const uint32_t> ds = ev.review[kind][c];
    for (size_t i = ds.size(); i-- > 0;)
      if (s.rv_search.empty() || ev.docs[ds[i]].title.find(s.rv_search) != std::string::npos)
        s.rv_rows.push_back(ds[i]);
  }
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_NoSavedSettings | kit::kSheetFlags;
  if (!ImGui::BeginTable("##risk_review", kRCols, kFlags))
    return;
  ImGui::TableSetupScrollFreeze(0, 1);
  for (int k = 0; k < kRCols; ++k)
    ImGui::TableSetupColumn("##r", k == kRTitle ? ImGuiTableColumnFlags_WidthStretch : ImGuiTableColumnFlags_None);
  ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kHeadFont); // 表头小一号
  kit::head_row(kRCols, [&](int k) -> kit::Head {
    switch (k) {
    case kRDate:
      return {"发布日", "降序"};
    case kRCode:
      return {"代码"};
    case kRName:
      return {"名称", "当前简称"};
    case kRTitle:
      return {"标题", "悬停 = 该篇命中 / 被挡的各条件; 双击 = 浏览器打开附件"};
    default:
      return {"词", kViewTips[s.view]};
    }
  });
  ImGui::PopFont();
  const risk::CondDef &d = kConds[c];
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(s.rv_rows.size()), ImGui::GetTextLineHeight() + ImGui::GetStyle().CellPadding.y * 2.0f);
  while (clip.Step())
    for (int k = clip.DisplayStart; k < clip.DisplayEnd; ++k) {
      const risk::Doc &x = ev.docs[s.rv_rows[static_cast<size_t>(k)]];
      ImGui::TableNextRow();
      ImGui::PushID(k);
      ImGui::TableSetColumnIndex(kRDate);
      ImGui::TextUnformatted(base::dash(x.d).c_str());
      ImGui::TableSetColumnIndex(kRCode);
      ImGui::TextDisabled("%s", code_of(info, x.id).c_str());
      ImGui::TableSetColumnIndex(kRName);
      ImGui::TextUnformatted(name_of(info, x.id).c_str());
      ImGui::TableSetColumnIndex(kRTitle);
      ImGui::Selectable(x.title.c_str(), false, ImGuiSelectableFlags_AllowDoubleClick);
      if (ImGui::IsItemHovered())
        doc_card(x, info);
      ImGui::TableSetColumnIndex(kRKey);
      if (kind == risk::kReviewHit)
        ImGui::TextUnformatted(std::string(base::keys::first_key(x.title, d.any)).c_str());
      else if (kind == risk::kReviewBlocked) {
        ImGui::TextUnformatted(std::string(base::keys::first_key(x.title, d.any)).c_str());
        ImGui::SameLine();
        ImGui::TextColored(kit::theme::kBad, "· %s", std::string(base::keys::first_key(x.title, d.none)).c_str());
      } else {
        std::vector<risk::CondId> peer;
        for (const risk::CondId o : x.conds)
          if (risk::kGroupOf[o] == risk::kGroupOf[c])
            peer.push_back(o);
        ImGui::TextUnformatted(cond_names(peer).c_str());
      }
      ImGui::PopID();
    }
  ImGui::EndTable();
}

// 右下的档位条: 事件表 ⇄ 三张审阅清单 (各带条数) + 审阅清单的检索框
void lower_bar(TabRiskState &s, const app::RiskResult &r) {
  const risk::Events &ev = *r.win->events;
  const size_t c = static_cast<size_t>(s.cond);
  for (int k = 0; k <= risk::kReviews; ++k) {
    if (k)
      ImGui::SameLine(0, 2);
    const size_t n = k == 0 ? r.study.lo[c + 1] - r.study.lo[c] : ev.review[k - 1][c].size();
    if (kit::toggle_btn(base::strf("%s %zu###risk_view%d", kViewNames[k], n, k).c_str(), s.view == k))
      s.view = k;
    if (ImGui::IsItemHovered())
      kit::tip("%s", kViewTips[k]);
  }
  if (s.view == 0)
    return;
  ImGui::SameLine(0, 16);
  ImGui::SetNextItemWidth(kit::em(16.0f));
  kit::input_text("##risk_rv_search", s.rv_search, "检索标题");
}

// ---- 顶条 ----
void pool_combo(TabRiskState &s, state::SharedData &data) {
  if (static_cast<size_t>(s.filter.pool) >= features::store::feature_pools().size())
    s.filter.pool = features::kAllPool;
  ImGui::TextDisabled("池");
  ImGui::SameLine();
  ImGui::SetNextItemWidth(kit::em(10.0f));
  if (ImGui::BeginCombo("##risk_pool", features::store::pool_def(s.filter.pool).name_cn.c_str())) {
    if (ImGui::IsWindowAppearing())
      s.pools = features::gui::pool_marks();
    if (const std::optional<features::PoolId> p = features::gui::pool_items(data, s.filter.pool, s.pools, "##risk_pool_order"))
      s.filter.pool = *p;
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
void train_bar(const app::RiskService &service, TabRiskState &s) {
  const uint32_t done = service.trained.load(std::memory_order_relaxed);
  if (s.train != done) {
    if (kit::tone("停止", kit::theme::kBad, kit::btn_size()))
      s.train = done;
  } else if (kit::primary("训练", kit::btn_size())) {
    s.train = done + 1;
  }
  if (ImGui::IsItemHovered())
    kit::tip("用各池 (全市场 + 池表各子池) 的全期统计标定风控模型 (条件 → 档 / 次日危险 / 最大跌幅 / 解除日), 落盘 output/beta/risk.json;\n"
             "顺带写实验报告 output/run/beta/risk/report.md. 标的前的风控牌 (Board / 行情页 / ASSET) 按它挂, 当日警示表每日自动更新");
  ImGui::SameLine();
  const std::shared_ptr<const risk::Model> m = risk::cur();
  if (!m) {
    ImGui::TextDisabled("还没有风控模型: 点训练 (标的前的风控牌按它挂)");
    return;
  }
  const auto hung = [](const risk::MarkPool &p) { return std::ranges::count_if(p.conds, [](const risk::MarkCond &c) { return c.tier >= 0; }); };
  ImGui::Text("模型: 库 %s ~ %s · 篇 %zu · 事件 %zu · 全市场挂 %td 条件 · 最长解除 T+%d", base::dash(m->sample.first).c_str(), base::dash(m->sample.last).c_str(), m->sample.docs, m->sample.events,
              hung(m->pools.front()), risk::horizon(*m));
  if (ImGui::IsItemHovered()) {
    std::string tip = "各池挂的条件数:";
    for (const risk::MarkPool &p : m->pools)
      tip += base::strf("\n  %s  %td", p.pool.c_str(), hung(p));
    kit::tip("%s", tip.c_str());
  }
}

} // namespace

void render_tab_risk(app::RiskService &service, TabRiskState &s, state::SharedData &data) {
  const data::asset::Info &info = data.asset_info;
  s.filter.fee = data.cfg.fee;
  if (info.events.seq && (!s.facts || s.facts->events.seq != info.events.seq))
    s.facts = risk::facts_of(info);
  s.sent.send(service, {.filter = s.filter, .facts = s.facts, .train = s.train});
  const std::shared_ptr<const app::RiskResult> r = base::latest(service);
  const app::RiskResult *show = r && r->lack.empty() && r->win ? r.get() : nullptr;

  train_bar(service, s);
  pool_combo(s, data);
  ImGui::SameLine(0, 16);
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered())
    kit::tip("%s", kRiskTip);
  ImGui::SameLine(0, 16);
  status(service, r.get(), r && r->req.gen == s.sent.req.gen);
  if (!show)
    return;

  // 左 = 条件表 (宽 = 上帧内容宽 + 面板内边距 / 边 / 竖滚条), 右 = CAR 上 · 事件表下
  const ImVec2 av = ImGui::GetContentRegionAvail();
  const ImGuiStyle &st = ImGui::GetStyle();
  const float frame = 2.0f * (kit::em(kit::kPanelPad.x) + 1.0f) + st.ScrollbarSize;
  const float left = std::min(s.cond_w > 0.0f ? s.cond_w + frame : kit::em(kCondEm), av.x * kCondMaxFrac);
  const float right = av.x - left - st.ItemSpacing.x, top = av.y * kCarFrac, low = av.y - top - st.ItemSpacing.y;
  kit::begin_panel("##risk_cond_panel", kit::Tone::Mid, ImVec2(left, av.y));
  ImGui::SetNextItemWidth(-FLT_MIN);
  kit::input_text("##risk_cond_search", s.cond_search, "检索条件 (名 / 组 / 关键词 / 情形)");
  cond_sheet(s, *show);
  kit::end_panel();
  s.cond = std::clamp(s.cond, 0, static_cast<int>(kCondCount) - 1);
  ImGui::SameLine();
  ImGui::BeginGroup();
  kit::begin_panel("##risk_car_panel", kit::Tone::Mid, ImVec2(right, top), 0, kit::kPanelPadTight);
  car_plot(s, *show, ImGui::GetContentRegionAvail());
  kit::end_panel();
  kit::begin_panel("##risk_ev_panel", kit::Tone::Mid, ImVec2(right, low));
  lower_bar(s, *show);
  if (s.view == 0)
    ev_sheet(s, *show, info);
  else
    review_sheet(s, *show, info);
  kit::end_panel();
  ImGui::EndGroup();
}

} // namespace beta::gui
