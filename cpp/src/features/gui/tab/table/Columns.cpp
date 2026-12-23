#include "features/engine/schema/Integrity.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "features/gui/tab/table/Common.hpp"
#include "features/gui/widget/Analysis.hpp" // 作用域条 / 账目着色
#include "implot.h"
#include "lib/base/text/Format.hpp"       // base::fmt_width
#include "lib/base/text/Str.hpp"          // split
#include "lib/disk/Json.hpp"              // sig4
#include "shared/gui/chart/Sparkline.hpp" // 迷你图 (分布 / 日内频谱 列)
#include "shared/gui/widget/Latex.hpp"    // 公式渲染 (Name CN 悬停)

#include <algorithm>
#include <array>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>

namespace features::gui::detail {

namespace {

void text_tip(const char *text, const char *tip) {
  ImGui::TextUnformatted(text);
  if (ImGui::IsItemHovered())
    kit::tip("%s", tip);
}
// 归一化单元: Method 名 (None → "-"), 悬停给中文
void norm_cell(EnumStr m, bool none) {
  if (none)
    ImGui::TextDisabled("%s", base::kNa);
  else
    text_tip(m.en, m.cn);
}

// 账目两列 (与 Distribution 完整性条同口径同着色, 抽样格子逐轮累积):
//   Stat:  invalid / nan / zero / -inf / +inf 五个占比, 每个恰 3 字符 (invalid/nan/inf 相对全部格子, zero 相对有效值);
//          invalid = ts_valid 门控不过 (特征应稠密, 排最前)
//   Range: min -1sd +1sd max 四个数, 每个恰 4 字符 (sd 来自 sketch 矩)
constexpr const char *kStatKeys[5] = {"invalid%", "nan%", "zero%", "-inf%", "+inf%"};
constexpr const char *kRangeKeys[4] = {"min", "-1sd", "+1sd", "max"};
std::array<float, 5> stat_of(const Integrity &it) {
  const float n = static_cast<float>(it.n_total);
  return {it.invalid_pct(), it.nan_pct(), it.zero_pct(), 100.0f * it.n_neg_inf / n, 100.0f * it.n_pos_inf / n};
}
std::array<float, 4> range_of(const Cell &c) {
  return {c.integrity.val_min, c.mean - c.sd, c.mean + c.sd, c.integrity.val_max};
}

void draw_stat(const Row &r) {
  const Integrity &it = r.cell.integrity;
  if (it.n_total == 0) {
    ImGui::TextDisabled("—");
    return;
  }
  const std::array<float, 5> pct = stat_of(it);
  char s[8];
  for (size_t k = 0; k < pct.size(); ++k) {
    if (k > 0) {
      ImGui::SameLine(0, 0);
      ImGui::TextUnformatted(",");
      ImGui::SameLine(0, 0);
    }
    base::fmt_width(s, sizeof(s), pct[k], 3, /*fixed_zero_ok=*/true); // 百分比有界 [0,100]: 小量显示 "0.0", 不走 SI
    ImGui::TextColored(k == 2 ? zero_pct_color(pct[k]) : nan_inf_pct_color(pct[k]), "%s", s);
  }
  ImGui::SameLine(0, 0);
  ImGui::TextUnformatted("%");
  if (ImGui::IsItemHovered())
    kit::tip("invalid %zu, nan %zu, zero %zu, -inf %zu, +inf %zu  /  格子 %zu, 有效 %zu",
             it.n_invalid(), it.n_nan, it.n_zero, it.n_neg_inf, it.n_pos_inf, it.n_total, it.n_valid);
}

void draw_range(const Row &r) {
  const Cell &c = r.cell;
  if (c.integrity.n_valid == 0) {
    ImGui::TextDisabled("—");
    return;
  }
  const std::array<float, 4> v = range_of(c);
  char s[4][8];
  for (size_t k = 0; k < v.size(); ++k)
    base::fmt_width(s[k], sizeof(s[k]), v[k], 4);
  ImGui::TextColored(min_max_color(std::max(std::fabs(v[0]), std::fabs(v[3]))), "%s %s %s %s", s[0], s[1], s[2], s[3]);
  if (ImGui::IsItemHovered())
    kit::tip("min %.4g  -1sd %.4g  +1sd %.4g  max %.4g\nmean %.4g  sd %.4g  n %llu",
             v[0], v[1], v[2], v[3], c.mean, c.sd, static_cast<unsigned long long>(c.n));
}

// Dist 列: PDF 迷你图 (worker 已截尾并含住 0, 全表同口径可比; 以 0 为界 x > 0 红 / x < 0 绿) + hover 放大
void draw_dist(const Row &r) {
  const Cell &c = r.cell;
  const ImVec2 size(kit::spark_width(), ImGui::GetTextLineHeight());
  if (c.pdf_n < 2) {
    ImGui::TextDisabled("—");
    return;
  }
  if (!kit::spark_visible(size))
    return;
  const float *xs = c.pdf_x.data(), *ys = c.pdf_y.data();
  const int n = static_cast<int>(c.pdf_n);
  if (!kit::sparkline(xs, ys, n, size, kit::kUp, &kit::kDn))
    return;
  ImGui::BeginTooltip();
  ImGui::Text("%s  平均分布 (n = %llu)", r.f.code, static_cast<unsigned long long>(c.n));
  if (ImPlot::BeginPlot("##pv_pdf", kit::spark_tip_size(), ImPlotFlags_NoLegend)) {
    ImPlot::SetupAxes(nullptr, "pdf", 0, ImPlotAxisFlags_AutoFit);           // 点列已裁到域内, y 直接 AutoFit
    ImPlot::SetupAxisLimits(ImAxis_X1, xs[0], xs[n - 1], ImPlotCond_Always); // 与迷你图同域
    // 跨 0 的那段两色各画一次 (重叠一段, 视觉无碍), 与迷你图着色一致
    const int k = static_cast<int>(std::find_if(xs, xs + n, [](float x) { return x >= 0.0f; }) - xs);
    if (k > 0) {
      ImPlot::SetNextLineStyle(kit::kDn, 2.0f);
      ImPlot::PlotLine("##pdf_neg", xs, ys, std::min(k + 1, n));
    }
    if (k < n) {
      ImPlot::SetNextLineStyle(kit::kUp, 2.0f);
      ImPlot::PlotLine("##pdf_pos", xs + k, ys + k, n - k);
    }
    ImPlot::EndPlot();
  }
  ImGui::EndTooltip();
}

// PSD 列: log10 谱迷你图 (x = 该层谱桶轴 log10 周期升序, 与 TabTransform 的 PSD 周期轴同向; 同层全表同轴绝对可比)
const ImVec4 kSparkPsdColor{1.0f, 0.8f, 0.2f, 1.0f};
constexpr ImU32 kPsdCutColor = IM_COL32(80, 200, 255, 255); // 谱重心竖刀 (亮青, 与黄谱线 / 灰白噪声参照区分)
// 白噪声参照: 桶内每 bin 占比 × N/2 = 1 (Parseval 归一后全层恒定), 高于线 = 超白噪声份额
constexpr float kPsdWhiteRef = 0.0f;
// y 固定域 (全表同尺: 按数据铺满会把均值的抽样残差 ±1/√n 铺满格高): 白噪声之下半个数量级 ~ 之上 1.5 个数量级;
// 峰超过上界 (能量集中单 bin) 只放宽上界不裁
constexpr float kPsdYLo = kPsdWhiteRef - 0.5f, kPsdYHi = kPsdWhiteRef + 1.5f;
// 桶密度染色 (锚在白噪声): 低 1 个数量级 → 纯绿, 高 2 个数量级 → 纯红, 中间渐进 (黄 = kSparkPsdColor)
ImU32 psd_color(float v) {
  const float t = std::clamp((v - (kPsdWhiteRef - 1.0f)) / 3.0f, 0.0f, 1.0f);
  return ImGui::GetColorU32(t < 0.5f ? ImVec4(0.2f + 1.6f * t, 0.8f, 0.2f, 1.0f) : ImVec4(1.0f, 0.8f - 1.2f * (t - 0.5f), 0.2f, 1.0f));
}

void draw_psd(const Row &r) {
  const Cell &c = r.cell;
  const ImVec2 size(kit::spark_width(), ImGui::GetTextLineHeight());
  if (c.psd_n == 0) {
    ImGui::TextDisabled("—");
    return;
  }
  if (!kit::spark_visible(size))
    return;
  const app::Preview::PsdAxis &ax = app::Preview::psd_axis(r.ref.level);
  const int n = static_cast<int>(ax.n);
  std::array<ImU32, app::Preview::kPsdBins> cs{};
  float y_dom[2] = {kPsdYLo, kPsdYHi};
  for (int j = 0; j < n; ++j) {
    cs[j] = psd_color(c.psd[j]);
    y_dom[1] = std::max(y_dom[1], c.psd[j] + 0.1f);
  }
  const float x_dom[2] = {ax.log_period[0], ax.log_period[n - 1]};
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  const bool hovered = kit::sparkline(ax.log_period.data(), c.psd.data(), n, size, kSparkPsdColor, nullptr, cs.data(), x_dom, y_dom);
  const bool has_mid = c.psd_mid > 0.0f;
  if (has_mid) {
    const float x = p0.x + (c.psd_mid - x_dom[0]) / (x_dom[1] - x_dom[0]) * size.x;
    ImGui::GetWindowDrawList()->AddLine(ImVec2(x, p0.y), ImVec2(x, p0.y + size.y), kPsdCutColor, 2.0f);
  }
  if (!hovered)
    return;
  const char *unit = level_unit(r.ref.level);
  const float mid = std::pow(10.0f, c.psd_mid); // 网格行
  ImGui::BeginTooltip();
  if (has_mid)
    ImGui::Text("%s  n = %u  重心 %.0f %s", r.f.code, c.psd_n, mid, unit);
  else
    ImGui::Text("%s  n = %u  段内恒值", r.f.code, c.psd_n);
  if (ImPlot::BeginPlot("##pv_psd", kit::spark_tip_size(), ImPlotFlags_NoLegend)) {
    // y autofit: 迷你图固定尺是为了跨行比, 放大图看的是单行细节
    char xlabel[32];
    std::snprintf(xlabel, sizeof(xlabel), "周期 (%s)", unit);
    ImPlot::SetupAxes(xlabel, "log10 密度 / 白噪声", 0, ImPlotAxisFlags_AutoFit);
    ImPlot::SetupAxisScale(ImAxis_X1, ImPlotScale_Log10);
    ImPlot::SetupAxisLimits(ImAxis_X1, ax.period[0], ax.period[n - 1], ImPlotCond_Always); // 与迷你图同域
    ImPlot::SetNextLineStyle(kit::kRefLine, 1.0f);
    ImPlot::PlotInfLines("##white_ref", &kPsdWhiteRef, 1, ImPlotInfLinesFlags_Horizontal);
    if (has_mid) { // 与迷你图同一把刀
      ImPlot::SetNextLineStyle(ImGui::ColorConvertU32ToFloat4(kPsdCutColor), 2.5f);
      ImPlot::PlotInfLines("##med_ref", &mid, 1, 0);
    }
    ImPlot::SetNextLineStyle(kSparkPsdColor, 2.0f);
    ImPlot::PlotLine("##psd", ax.period.data(), c.psd.data(), n);
    ImPlot::EndPlot();
  }
  ImGui::EndTooltip();
}

const Column kDefs[] = {
    {.name = "选",
     .tip = "多选: 选择多个特征进行对比\n• 首个作为主特征",
     .draw = [](const Row &r) {
       bool on = r.sel->picked.contains(r.ref);
       if (ImGui::Checkbox("##multi", &on)) {
         if (on)
           r.sel->picked.insert(r.ref);
         else
           r.sel->picked.erase(r.ref);
       }
     }},
    {.name = "代码", .tip = "代码: 特征的唯一标识符", .draw = [](const Row &r) { ImGui::TextUnformatted(r.f.code); }, .sort = [](const Row &r) -> kit::SheetKey { return r.f.code; }, .key = "code", .dump = [](const Row &r) -> Json { return r.f.code; }},
    {.name = "粒度", .tip = "有效粒度\n• ALL = 全部\n• DATA = 数据\n• DEPTH = 深度 (仅 L_sec)", .draw = [](const Row &r) { text_tip(to_str(r.f.valid_type).en, to_str(r.f.valid_type).cn); }, .sort = [](const Row &r) -> kit::SheetKey { return r.f.valid_type; }, .key = "valid", .dump = [](const Row &r) -> Json { return to_str(r.f.valid_type).en; }},
    {.name = "名称", .tip = "中文名称: 特征的描述性名称", .draw = [](const Row &r) {
       ImGui::TextUnformatted(r.f.name_cn);
       if (!ImGui::IsItemHovered())
         return;
       ImGui::BeginTooltip();
       ImGui::PushTextWrapPos(ImGui::GetFontSize() * 35.0f);
       ImGui::TextColored(kit::theme::kWarn, "%s", r.f.name_en);
       ImGui::Separator();
       ImGui::TextDisabled("公式");
       if (tex::TeXRender *render = kit::latex::get(r.f.formula, 32.0f)) // 与 Operators 表共用缓存
         kit::latex::draw(render);
       else
         ImGui::TextWrapped("%s", r.f.formula);
       ImGui::Spacing();
       ImGui::TextDisabled("说明");
       ImGui::TextWrapped("%s", r.f.desc);
       ImGui::PopTextWrapPos();
       ImGui::EndTooltip(); }, .sort = [](const Row &r) -> kit::SheetKey { return r.f.name_cn; }, .key = "name_cn", .dump = [](const Row &r) -> Json { return r.f.name_cn; }},
    {.name = "类型", .tip = "数据类型\n• TS = 时序\n• CS = 截面\n• LB = 标签\n• SH = 共享\n• META = 元数据", .draw = [](const Row &r) { ImGui::TextUnformatted(to_str(r.f.data_type).en); }, .sort = [](const Row &r) -> kit::SheetKey { return r.f.data_type; }, .key = "type", .dump = [](const Row &r) -> Json { return to_str(r.f.data_type).en; }},
    {.name = "一级", .tip = "一级分类: 特征的类别\n• 同色同组相邻", .draw = [](const Row &r) { ImGui::TextUnformatted(r.f.cat_l1); }, .sort = [](const Row &r) -> kit::SheetKey { return r.f.cat_l1; }, .key = "cat_l1", .dump = [](const Row &r) -> Json { return r.f.cat_l1; }},
    {.name = "二级", .tip = "二级分类: 值域自动探测\n• 取值: price / flag / rank / ratio_pos / ratio_neg / ratio / raw\n• 绿字 = 字段表人工赋值覆盖", .draw = [](const Row &r) {
       if (cat2_manual(r.f))
         ImGui::TextColored(kit::theme::kOk, "%s", r.cat2);
       else if (r.cat2 == kCat2Unknown)
         ImGui::TextDisabled("%s", r.cat2);
       else
         ImGui::TextUnformatted(r.cat2); }, .width = [] {
       float w = 0.0f;
       for (const char *s : cat2_items())
         w = std::max(w, text_width(s));
       return w; }, .sort = [](const Row &r) -> kit::SheetKey { return r.cat2; }, .key = "cat_l2", .dump = [](const Row &r) -> Json { return r.cat2; }},
    {.name = "账目", .tip = "账目: invalid / nan / zero / -inf / +inf 占比%\n• invalid = ts_valid 门控不过\n• 特征应稠密", .draw = draw_stat, .width = [] { return text_width("000,000,000,000,000%"); }, .sort = [](const Row &r) -> kit::SheetKey { return r.cell.integrity.invalid_pct(); }, // invalid%
     .key = "stat",
     .dump = [](const Row &r) -> Json {
       const Integrity &it = r.cell.integrity;
       if (it.n_total == 0)
         return nullptr;
       const std::array<float, 5> pct = stat_of(it);
       Json j;
       for (size_t k = 0; k < pct.size(); ++k)
         j[kStatKeys[k]] = disk::sig4(pct[k]);
       j["n"] = it.n_total;
       return j;
     }},
    {.name = "值域", .tip = "值域: min -1sd +1sd max", .draw = draw_range, .width = [] { return text_width("0000 0000 0000 0000"); }, .sort = [](const Row &r) -> kit::SheetKey { return r.cell.sd; }, .key = "range", .dump = [](const Row &r) -> Json {
       if (r.cell.integrity.n_valid == 0)
         return nullptr;
       const std::array<float, 4> v = range_of(r.cell);
       Json j;
       for (size_t k = 0; k < v.size(); ++k)
         j[kRangeKeys[k]] = disk::sig4(v[k]);
       j["mean"] = disk::sig4(r.cell.mean);
       j["sd"] = disk::sig4(r.cell.sd);
       return j; }},
    {.name = "分布", .tip = "平均分布: 抽样 (日 × 资产) 的 PDF", .draw = draw_dist, .width = [] { return kit::spark_width(); }},
    {.name = "日内频谱", .tip = "日内频谱: 单段 PSD 每 bin 能量占比均值\n• x = 周期 2~256 min\n• 灰线 = 白噪声\n• 青刀 = 谱重心\n• 日频特征 = 地板线", .draw = draw_psd, .width = [] { return kit::spark_width(); }},
    {.name = "文件", .tip = "节点文件: 定义该列 FIELDS_ 行的文件\n• 悬停看完整路径", .draw = [](const Row &r) {
       const char *slash = std::strrchr(r.f.file, '/');
       text_tip(slash ? slash + 1 : r.f.file, r.f.file); }, .sort = [](const Row &r) -> kit::SheetKey { return r.f.file; }, .key = "file", .dump = [](const Row &r) -> Json { return r.f.file; }},
    {.name = "时序归一", .tip = "时序归一化: SRC 列 TS(..., Tf, Method) 推出", .draw = [](const Row &r) { norm_cell(to_str(r.f.ts_tf), r.f.ts_tf == ts::TfId::None); }, .sort = [](const Row &r) -> kit::SheetKey { return r.f.ts_tf; }, .key = "ts_tf", .dump = [](const Row &r) -> Json { return to_str(r.f.ts_tf).en; }},
    {.name = "截面归一", .tip = "截面归一化: SRC 列 CS(..., Tf, Method) 推出", .draw = [](const Row &r) { norm_cell(to_str(r.f.cs_method), r.f.cs_method == cs::MethodId::None); }, .sort = [](const Row &r) -> kit::SheetKey { return r.f.cs_method; }, .key = "cs_norm", .dump = [](const Row &r) -> Json { return to_str(r.f.cs_method).en; }},
    {.name = "依赖", .tip = "直接依赖: 该特征计算所依赖的其他特征 code", .draw = [](const Row &r) {
       if (r.deps.empty())
         ImGui::TextDisabled("—");
       else
         text_tip(r.deps.c_str(), r.deps.c_str()); }, .sort = [](const Row &r) -> kit::SheetKey { return r.deps; }, .key = "deps", .dump = [](const Row &r) -> Json {
       Json j = Json::array();
       if (!r.deps.empty())
         for (const std::string_view d : base::str::split(r.deps, ";"))
           j.push_back(std::string(d));
       return j; }},
};

} // namespace

constinit const std::span<const Column> kColumns{kDefs};

// (需持 preview 锁)
Row make_row(const Feature &feature, const app::Preview &pv, ColRef ref, Feature::Selection *sel) {
  const Feature::Metadata &m = feature.meta(ref.tier());
  assert(ref.col < m.features[ref.level].size() && m.deps[ref.level].size() == m.features[ref.level].size());
  const ColMeta &f = m.features[ref.level][ref.col];
  const Cell &cell = pv.cell(ref);
  return {ref, f, m.deps[ref.level][ref.col], cell, effective_cat2(f, cell), sel};
}

} // namespace features::gui::detail
