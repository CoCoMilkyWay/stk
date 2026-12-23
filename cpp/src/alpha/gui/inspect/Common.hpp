// Alpha → Inspect 页 (TabInspect) 的内部件 (TabInspect / inspect/*.cpp 共用): 色 / 视野行段 / 秩色 / 资产名 + 各件的入口
//   TabInspect = 自动起算 + 骨架 (锚点行 / 现结果 / 请求 key → 各件的序); Head = 左上头部 (头信息行 / 控件行 / 作用域行 + 状态行); Derive = 派生四级;
//   Grid = 下面 2×2 图的布局; Kline = 右上资产轴 + K 线; Dist = 左下分布 + 日内 rIC; Term = 右下期限结构 + 调仓缓冲
#pragma once

#include "alpha/gui/TabInspect.hpp"
#include "data/asset/Asset.hpp"  // asset::Item (资产代码 / 名称)
#include "lib/kit/task/Task.hpp" // status_color

#include "imgui.h"
#include "implot.h"
#include "implot_internal.h" // BeginItem (累计 rIC 逐段自绘) / GImPlot (图例显隐)

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

namespace alpha::gui::detail {

using namespace layers;

constexpr int K = factor::stat::kGroups;
using factor::stat::end_period;
using factor::stat::kBot;
using factor::stat::kTop;

constexpr ImVec4 kColIndex(0.55f, 0.47f, 0.15f, 0.40f);  // 右上 K 线叠加的 池等权指数线 (视野首根重锚; 背景, 深淡)
constexpr ImVec4 kColRef(0.15f, 0.45f, 0.48f, 0.40f);    // 右上 K 线叠加的滚动重锚指数线 (背景, 深淡)
constexpr ImVec4 kColIcHigh(0.30f, 0.60f, 1.00f, 0.85f); // 右上 K 线叠加的累计 rIC (右轴): 新高色
constexpr ImVec4 kColIcDd(1.00f, 0.25f, 0.25f, 0.85f);   // 同上: 全段最大回撤处的色 (中间按回撤渐变)
constexpr ImVec4 kColBuf(1.00f, 0.62f, 0.10f, 1.00f);    // 期限结构的缓冲多头 (偏橙)
constexpr ImVec4 kColPin(1.00f, 0.85f, 0.20f, 1.00f);    // 手点钉住的调仓时刻 (日内 rIC 柱 / 控件行; 同因子表 tod~ 的黄点); 自动 (日内 rIC 最高) = kColTop
constexpr double kTermSpan = 200.0;                      // 期限结构 y 半幅上限 (年化 %): 更大的线出界即裁
constexpr float kCtlGap = 14.f;                          // 头部各切换控件之间的间隔 (不然 "▸ 分层 ◂" 连成一片)

// 视野 r 内的评估期行 [a, b) ⊂ [lo, hi) (含右侧一行; 视野在域外 → 空)
struct Rows {
  int a, b;
};
inline Rows rows_in(const ImPlotRange &r, int lo, int hi) {
  const int a = std::clamp(static_cast<int>(std::floor(r.Min)), lo, hi);
  return {a, std::clamp(static_cast<int>(std::ceil(r.Max)) + 1, a, hi)};
}

// r16 → R ∈ [0,1] (与组号同向: 1 = G20 侧); 无效 → −1
inline float r_of(uint16_t r16) {
  if (r16 == factor::stat::kRankNone)
    return -1.f;
  return static_cast<float>(r16) / static_cast<float>(factor::stat::kRankMax);
}
// R → 组色; 池外 (pooled = false, 秩来自 rx_all) 半透明淡化; 无值 → 暗灰 (比中段灰暗, 分得开)
inline ImU32 r_color(float r, bool pooled = true) {
  if (r < 0.f)
    return IM_COL32(70, 70, 70, 255);
  ImVec4 c = layers::lerp_color(r);
  c.w = pooled ? 1.f : 0.45f;
  return ImGui::ColorConvertFloat4ToU32(c);
}
inline int r_group(float r) { return factor::stat::group_of(static_cast<unsigned>(std::lround(static_cast<double>(r) * factor::stat::kRankMax))); }

// "代码-市场 名称"; 全局 id 不在资产轴内 → "#id"
inline void asset_label(const FactorsUIContext &ctx, uint32_t gid, char *buf, size_t n) {
  if (ctx.assets && gid < ctx.assets->size()) {
    const data::asset::Item &it = (*ctx.assets)[gid];
    std::snprintf(buf, n, "%s-%s %s", it.asset_code.c_str(), rule::kExchDefs[it.exch].name, it.asset_name.c_str());
  } else {
    std::snprintf(buf, n, "#%u", gid);
  }
}

// 池等权逐行指数 (KlineStream::index). 基准取 L 分钟前的 EMA_L: 当前价不进基准 (近期偏移不被吸收), 基准本身平滑 (过去的高频波动不干扰当前); 指数偏移再 EMA_S 压指数自身
// 的分钟噪声 (个股侧 EMA_L(P) 已平滑, 不另压). 线 = "个股若跟着指数近期走应在的价", 自发贴住蜡烛, 蜡烛 − 线 = 个股相对指数的近期偏移.
// 跨日连续算 (EMA 不按日重置); pandas ewm(span, adjust=False) 口径: α = 2/(span+1), 首个样本起算. 只用已发布前缀 (pub_days 日 / pub_pts 根), 个股在
// [首根有效蜡烛, pub_days·S) 有值; 线定义域 [t0, t1) = [首根 + L, pub_days·S) (基准要 L 分钟前有值). 全量重算 (T ≤ 几万, 微秒级)
// L = kRefDays 交易日 (周级) = kRefDays · seg 行
constexpr int kRefDays = 5;    // L (交易日)
constexpr int kRefSmooth = 10; // S (行)

// ---- 左上头部 (inspect/Head.cpp): sel = 锚点行 (◂ ▸ / 自动起算 / 重算的对象); row = 显示行 = 现结果的权重 (切换期间整页继续画旧的, 新结果到了一次性换), 无结果时 = sel ----
// 头信息行: ◂ ▸ 按表的显示序切相邻有效权重 + 名字 (→ 切换中的锚点) + 口径 + 规范串 + note; 显示行 BROKEN → false (整页到此为止)
bool factor_line(FactorView &v, const FactorRow &sel, const FactorRow &row);
// 控件行: Hold + 开清仓 [+ 调仓时刻] / 口径 / 窗口 (只改怎么画, 不发请求); 返回当前 Hold
rule::HoldId controls(FactorView &v, TabInspectState &ui, const app::InspectResult *res, const FactorsUIContext &ctx);
// 作用域行 (样本内 / 外 + 作用域 + 重算 / 停止) + 状态行; key = 当前请求 key; 手动重算 → ask (记下 key 免自动起算重起)
void scope_row(app::InspectService &isvc, TabInspectState &ui, const FactorRow &sel, const FactorRow &row, const std::shared_ptr<const app::InspectResult> &snap, const std::string &key,
               const FactorsUIContext &ctx, std::optional<app::InspectAsk> &ask);
// ---- 派生四级 (inspect/Derive.cpp) ----
// 四级 Stage 按现结果推进 (资产级换代即发 K 线请求); 返回右上选中资产 (结果 A 轴下标; −1 = 无)
int derive(const app::InspectResult &res, int sel_hold, TabInspectState &ui, app::KlineService &ksvc);
void derive_res(const app::InspectResult &res, ResDer &o);
void derive_hold(const app::InspectResult &res, int hi, bool absolute, HoldDer &d);
void derive_day(const app::InspectResult &res, int day, DayDer &o);
void derive_asset(const app::InspectResult &res, int sub, AssetDer &o);
app::KlineRequest kline_req(const app::InspectResult &res, int sub, uint64_t gen);
// ---- 2×2 图 (inspect/Grid.cpp): res 空 = 各格占位 ----
void grid(TabInspectState &ui, app::KlineService &ksvc, const app::InspectResult *res, const FactorRow &row, int k_sub, int sel_hold, rule::HoldId cur_hold, bool busy,
          const FactorsUIContext &ctx);
// ---- 右上: 资产轴 + K 线 (inspect/Kline.cpp) ----
bool plot_asset_axis(TabInspectState &ui, const FactorsUIContext &ctx, int &pos, const ImVec2 &size);
void plot_kline(TabInspectState &ui, const app::InspectResult &res, const app::KlineStream &ks, int &cursor_day, const char *title, const ImVec2 &size);
// ---- 左下: 分布 / 日内 rIC (inspect/Dist.cpp) ----
void plot_ic(const app::InspectResult &res, const HoldDer &d, int hi, const ImVec2 &size);
void plot_alpha(const app::InspectResult &res, const ImVec2 &size);
int plot_tod(const HoldDer &d, const ResDer &occ, bool pick, int pin, const ImVec2 &size);
// 日内 rIC 里 r 往 dir (±1) 方向首个有值的行 (控件行 ◂ ▸ 步进; 无 → −1); tod = [S]
int tod_step(const float *tod, int S, int r, int dir);
// ---- 右下: 期限结构 / 调仓缓冲 (inspect/Term.cpp) ----
void plot_term(const EvalStat &e, const float *pool_ann, const rule::Fee &fee, int sel_hold, const char *src, const ImVec2 &size);
void plot_buf(const EvalStat &e, const rule::Fee &fee, rule::AmountId amount, int sel_hold, BufMetric &metric, const ImVec2 &size);

} // namespace alpha::gui::detail
