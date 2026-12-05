#include "gui/task_features/ui/TabTable.hpp"
#include "disk/Disk.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "gui/task_features/ui/Common.hpp" // 作用域条 / 账目着色
#include "gui/util/Latex.hpp"              // 公式渲染 (Name CN 悬停)
#include "gui/util/Sparkline.hpp"          // 迷你图 (Dist / PSD 列)
#include "misc/format.hpp"                 // misc::fmt_width
#include "shared/Feature.hpp"
#include "shared/SharedData.hpp"

#include "imgui.h"
#include "imgui_internal.h" // TableSetColumnWidthAutoAll (强制列宽贴合)
#include "implot.h"
#include "nlohmann/json.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <numeric>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

namespace GUI::Features {

using json = nlohmann::ordered_json; // 保插入序: 键序 = 列序
using analysis::Integrity;
using Cell = Preview::Cell;

// ============================================================================
// Cat2 自动探测 (值域启发, 与 Range 列同口径: 预览抽样 min/max):
//   字段表 cat_l2 = AUTO (dummy) 的行按值域归类; 写了别的 token = 人类强行赋值,
//   覆盖探测并绿字显示. 无预览 (非预览档 / 未就绪 / 无有效样本) → "?".
//   price:     逐日笼内 (Cell::caged): 每个抽样日每资产的有效值都落在该资产当日 [lim_dn, lim_up] 内
//   flag:      有效值全整数 (Cell::int_only) 且 |min|,|max| < 1024
//              (f16 格距 < 1 才分得出小数, 再往上什么都是整数, 判定失效); 先于 rank (0/1 的 CS 列不是 rank)
//   rank:      CS 且值域 ⊆ [0, 1]
//   ratio_*:   全绿 (|min|,|max| ≤ 100, 同 GetMinMaxColor): ≥0 → ratio_pos, ≤0 → ratio_neg, 跨零 → ratio
//   raw:       其余
// ============================================================================

static constexpr const char *kCat2Dummy = "AUTO";
static constexpr const char *kCat2Unknown = "?";
static constexpr const char *kCat2Classes[7] = {"price", "flag", "rank", "ratio_pos", "ratio_neg", "ratio", "raw"};

static bool cat2_overridden(const FeatureMetadata &f) { return std::strcmp(f.cat_l2, kCat2Dummy) != 0; }

const char *EffectiveCat2(const FeatureMetadata &f, const Cell &cell) {
  if (cat2_overridden(f))
    return f.cat_l2;
  const Integrity &it = cell.integrity;
  if (it.n_valid == 0)
    return kCat2Unknown;
  if (cell.caged)
    return kCat2Classes[0]; // price
  const float abs_max = std::max(std::fabs(it.val_min), std::fabs(it.val_max));
  if (cell.int_only && abs_max < 1024.0f)
    return kCat2Classes[1]; // flag
  if (f.data_type == FeatureDataType::CS && it.val_min >= 0.0f && it.val_max <= 1.0f)
    return kCat2Classes[2]; // rank
  if (abs_max <= 100.0f)
    return kCat2Classes[it.val_min >= 0.0f ? 3 : it.val_max <= 0.0f ? 4
                                                                    : 5]; // ratio_pos / ratio_neg / ratio
  return kCat2Classes[6];                                                 // raw
}

// Cat2 过滤项 = 探测类 + 字段表人工 token (两档并集; dummy AUTO 不列, 与探测类重名去重)
static std::span<const char *const> cat2_items() {
  static const std::vector<const char *> v = [] {
    std::vector<const char *> out(std::begin(kCat2Classes), std::end(kCat2Classes));
    for (size_t tier = 0; tier < TIER_COUNT; ++tier)
      for (const char *t : feature_meta::categories_l2(static_cast<TierId>(tier)))
        if (std::strcmp(t, kCat2Dummy) != 0 && std::none_of(out.begin(), out.end(), [&](const char *u) { return std::strcmp(u, t) == 0; }))
          out.push_back(t);
    return out;
  }();
  return v;
}

// ============================================================================
// 过滤: 每维一个集合 (空 = 不限)
// ============================================================================

template <class K, class V>
static bool admits(const std::set<K> &s, const V &v) { return s.empty() || s.contains(v); }

static bool passes(const Feature::Selection &sel, const FeatureMetadata &f, const char *cat2) {
  return admits(sel.filter_data_type, f.data_type) && admits(sel.filter_cat_l1, std::string_view(f.cat_l1)) &&
         admits(sel.filter_cat_l2, std::string_view(cat2)) && admits(sel.filter_ts_tf, f.ts_tf) &&
         admits(sel.filter_cs_method, f.cs_method); // CS Tf 不参与过滤
}

// (需持 preview 锁) 当前层过滤后的行集
static void filter_rows(const Feature &feature, const Preview &pv, std::vector<int> &out) {
  const Feature::Selection &sel = feature.selection;
  const auto &features = feature.meta().features[sel.selected_level];
  out.clear();
  for (size_t i = 0; i < features.size(); ++i)
    if (passes(sel, features[i], EffectiveCat2(features[i], pv.cell(sel.tier, sel.selected_level, i))))
      out.push_back(static_cast<int>(i));
}

void FilteredFeatureIndices(const Feature &feature, const Preview &pv, std::vector<int> &out) {
  std::lock_guard<std::mutex> preview_lock(pv.mutex);
  filter_rows(feature, pv, out);
}

// 多选过滤下拉: 按钮 (All / 已选数) → 弹窗逐项勾选; text(v) = 项的显示名
template <class Set, class Items, class Text>
static void render_filter(const char *label, Set &selected, const Items &items, Text &&text) {
  ImGui::PushID(label);
  ImGui::Text("%s:", label);
  ImGui::SameLine();
  char button[32];
  if (selected.empty())
    std::snprintf(button, sizeof(button), "All###button");
  else
    std::snprintf(button, sizeof(button), "%zu###button", selected.size());
  if (ImGui::Button(button, ImVec2(80, 0)))
    ImGui::OpenPopup("pick");
  ImGui::SetNextWindowPos(ImVec2(ImGui::GetItemRectMin().x, ImGui::GetItemRectMax().y), ImGuiCond_Appearing); // 贴按钮下沿
  if (ImGui::BeginPopup("pick")) {
    for (const auto &v : items) {
      bool on = selected.contains(v);
      if (ImGui::Checkbox(text(v).c_str(), &on)) {
        if (on)
          selected.insert(v);
        else
          selected.erase(v);
      }
    }
    ImGui::EndPopup();
  }
  ImGui::PopID();
}
static std::string enum_text(auto v) {
  const EnumStr s = to_string(v);
  return std::string(s.en) + " (" + s.cn + ")";
}
static std::string str_text(const char *v) { return v; }

// ============================================================================
// Within-group ordering: 拓扑依赖序 + 名字相似度聚类.
// 仅在单个 cat_l1 组内生效, 只考虑组内依赖 (跨组依赖被忽略, cat_l1 分组优先).
// 相似度设计原则: 数字只当序号不当身份 —— 去掉数字后算 token / bigram 相似度,
// 数字差异只影响自然序 (natural_compare). 这样 cost_buy_1/5/10 相似度全等
// (由自然序排 1,5,10), 而不会被 "_1"/"10" 的 bigram 巧合干扰.
// ============================================================================

// 按 sep 切分 (空段丢弃)
static std::vector<std::string> split(std::string_view s, char sep) {
  std::vector<std::string> out;
  for (size_t start = 0; start <= s.size();) {
    const size_t e = std::min(s.find(sep, start), s.size());
    if (e > start)
      out.emplace_back(s.substr(start, e - start));
    start = e + 1;
  }
  return out;
}
static std::vector<std::string> sorted_set(std::vector<std::string> v) {
  std::sort(v.begin(), v.end());
  v.erase(std::unique(v.begin(), v.end()), v.end());
  return v;
}

// 去掉全部数字字符, 再去掉首尾 '_'
static std::string strip_digits(std::string_view s) {
  std::string out;
  for (const char c : s)
    if (!std::isdigit(static_cast<unsigned char>(c)))
      out.push_back(c);
  const size_t b = out.find_first_not_of('_'), e = out.find_last_not_of('_');
  return b == std::string::npos ? std::string() : out.substr(b, e - b + 1);
}
// token 集合 (按 '_' 切, 聚类主信号: mcap / mcap_cs 共享 "mcap") / bigram 集合 (次信号: mcap ↔ fmcap 靠此靠近)
static std::vector<std::string> token_set(const std::string &s) { return sorted_set(split(s, '_')); }
static std::vector<std::string> bigram_set(const std::string &s) {
  std::vector<std::string> out;
  for (size_t i = 0; i + 1 < s.size(); ++i)
    out.push_back(s.substr(i, 2));
  return sorted_set(std::move(out));
}

// Jaccard 相似度 (两侧已排序去重)
static double jaccard(const std::vector<std::string> &a, const std::vector<std::string> &b) {
  if (a.empty() || b.empty())
    return 0.0;
  size_t i = 0, j = 0, inter = 0;
  while (i < a.size() && j < b.size()) {
    if (a[i] < b[j])
      ++i;
    else if (b[j] < a[i])
      ++j;
    else
      ++inter, ++i, ++j;
  }
  return static_cast<double>(inter) / static_cast<double>(a.size() + b.size() - inter);
}

// 自然序比较: 字母段按字典序, 数字段按数值. "cost_buy_1" < "cost_buy_5" < "cost_buy_10"
static int natural_compare(std::string_view a, std::string_view b) {
  const auto digit = [](char c) { return std::isdigit(static_cast<unsigned char>(c)) != 0; };
  size_t i = 0, j = 0;
  while (i < a.size() && j < b.size()) {
    const bool da = digit(a[i]), db = digit(b[j]);
    if (da != db)
      return da ? -1 : 1; // 数字段 < 字母段
    if (!da) {
      if (a[i] != b[j])
        return static_cast<unsigned char>(a[i]) < static_cast<unsigned char>(b[j]) ? -1 : 1;
      ++i, ++j;
      continue;
    }
    size_t sa = i, sb = j;
    while (i < a.size() && digit(a[i]))
      ++i;
    while (j < b.size() && digit(b[j]))
      ++j;
    while (sa < i && a[sa] == '0')
      ++sa;
    while (sb < j && b[sb] == '0')
      ++sb;
    if (i - sa != j - sb)
      return i - sa < j - sb ? -1 : 1;
    if (const int c = a.substr(sa, i - sa).compare(b.substr(sb, j - sb)); c != 0)
      return c < 0 ? -1 : 1;
  }
  return i < a.size() ? 1 : j < b.size() ? -1
                                         : 0;
}

// 单个 cat_l1 组内排序 (四个正交组件, Python 原型在真实特征表上验证过).
// 依赖只是约束 (先后满足即可), 不参与聚类 —— 聚类纯看名称 match (*_ttm12 互相抱团, 而不是各自贴依赖源):
//   1. 相似度: 2×token Jaccard + 1×bigram Jaccard (均去数字); 无共享 token 时 fallback 字符级前/后缀 (绑住 pb/pe/ps/pcf 缩写族)
//   2. 平均链接凝聚聚类, 平局取 (簇代表自然序名次) 最小对 (确定性); 簇代表 = 自然序最小成员
//   3. 聚类树线性化: 依赖定向 (被依赖侧在前), 无依赖按代表自然序
//   4. 粘性 Kahn 拓扑修复: 优先取上一节点的提议后继 (保簇邻接), 否则取提议序最靠前的就绪节点; 无就绪节点 = 依赖成环 (assert)
static std::vector<int> topo_cluster_group(const std::vector<int> &group, const std::vector<FeatureMetadata> &features,
                                           const std::vector<std::string> &deps_list) {
  const int n = static_cast<int>(group.size());
  if (n <= 1)
    return group;
  const auto code = [&](int local) -> std::string_view { return features[group[local]].code; };

  // 自然序名次 (全部比较兜底只看它)
  std::vector<int> nat(n), by(n);
  std::iota(by.begin(), by.end(), 0);
  std::sort(by.begin(), by.end(), [&](int a, int b) { return natural_compare(code(a), code(b)) < 0; });
  for (int k = 0; k < n; ++k)
    nat[by[k]] = k;

  // 组内依赖邻接 (跨组依赖忽略: cat_l1 分组优先级更高)
  std::unordered_map<std::string_view, int> local_of;
  for (int i = 0; i < n; ++i)
    local_of.emplace(code(i), i);
  std::vector<std::vector<int>> deps(n);
  for (int i = 0; i < n; ++i)
    for (const std::string &c : split(deps_list[group[i]], ';'))
      if (const auto it = local_of.find(c); it != local_of.end())
        deps[i].push_back(it->second);

  // ---- 1. 相似度 → 簇间相似度和 (簇 id: 0..n-1 叶, n..2n-2 内部节点) ----
  const int total = 2 * n - 1;
  std::vector<double> sum(static_cast<size_t>(total) * total, 0.0);
  const auto at = [&](int a, int b) -> double & { return sum[static_cast<size_t>(a) * total + b]; };
  std::vector<std::string> stripped(n);
  std::vector<std::vector<std::string>> toks(n), bigs(n);
  for (int i = 0; i < n; ++i) {
    stripped[i] = strip_digits(code(i));
    toks[i] = token_set(stripped[i]);
    bigs[i] = bigram_set(stripped[i]);
  }
  for (int i = 0; i < n; ++i)
    for (int j = i + 1; j < n; ++j) {
      const double tok = jaccard(toks[i], toks[j]);
      double s = 2.0 * tok + jaccard(bigs[i], bigs[j]);
      if (tok == 0.0) {
        // fallback: 无共享 token 的缩写名, 用字符级共同前/后缀近似; 有 token 信号时不加
        // (避免前缀把派生拉回主体, 压过 ttm/cs 等变换族的 token 抱团)
        const std::string &a = stripped[i], &b = stripped[j];
        const size_t mn = std::min(a.size(), b.size()), mx = std::max(a.size(), b.size());
        size_t pre = 0, suf = 0;
        while (pre < mn && a[pre] == b[pre])
          ++pre;
        while (suf < mn && a[a.size() - 1 - suf] == b[b.size() - 1 - suf])
          ++suf;
        if (mx > 0)
          s += 0.5 * static_cast<double>(pre + suf) / static_cast<double>(mx);
      }
      at(i, j) = at(j, i) = s;
    }

  // ---- 2. 平均链接凝聚聚类 ----
  std::vector<int> sz(total, 1), rep(total);
  std::vector<std::array<int, 2>> kids(total, {-1, -1});
  std::vector<std::vector<int>> members(total);
  std::vector<char> active(total, 0);
  for (int i = 0; i < n; ++i) {
    rep[i] = nat[i];
    members[i] = {i};
    active[i] = 1;
  }
  for (int nid = n; nid < total; ++nid) {
    int ba = -1, bb = -1;
    double best = -1e18;
    std::pair<int, int> best_rep;
    for (int a = 0; a < nid; ++a)
      for (int b = a + 1; b < nid; ++b) {
        if (!active[a] || !active[b])
          continue;
        const double avg = at(a, b) / (static_cast<double>(sz[a]) * sz[b]);
        const std::pair<int, int> rp = std::minmax(rep[a], rep[b]);
        if (avg > best + 1e-12 || (std::fabs(avg - best) <= 1e-12 && rp < best_rep)) {
          best = avg;
          best_rep = rp;
          ba = a;
          bb = b;
        }
      }
    assert(ba >= 0 && bb >= 0);
    kids[nid] = {ba, bb};
    sz[nid] = sz[ba] + sz[bb];
    rep[nid] = std::min(rep[ba], rep[bb]);
    members[nid] = members[ba];
    members[nid].insert(members[nid].end(), members[bb].begin(), members[bb].end());
    for (int c = 0; c < nid; ++c)
      if (active[c])
        at(nid, c) = at(c, nid) = at(ba, c) + at(bb, c);
    active[ba] = active[bb] = 0;
    active[nid] = 1;
  }

  // ---- 3. 树线性化: 有依赖跨子树 → 被依赖侧在前; 双向 (只能靠修复) / 无依赖 → 代表自然序小的在前 ----
  std::vector<int> prop;
  prop.reserve(n);
  std::vector<char> mark(n, 0); // 1 = l 成员, 2 = r 成员
  const auto lin = [&](const auto &self, int cid) -> void {
    if (cid < n) {
      prop.push_back(cid);
      return;
    }
    auto [l, r] = kids[cid];
    for (const int x : members[l])
      mark[x] = 1;
    for (const int x : members[r])
      mark[x] = 2;
    const auto leans = [&](int side, char other) { // side 的成员依赖 other 侧
      return std::ranges::any_of(members[side], [&](int x) { return std::ranges::any_of(deps[x], [&](int d) { return mark[d] == other; }); });
    };
    const bool l_first = leans(r, 1), r_first = leans(l, 2);
    for (const int x : members[cid])
      mark[x] = 0;
    if (l_first != r_first ? r_first : rep[r] < rep[l])
      std::swap(l, r);
    self(self, l);
    self(self, r);
  };
  lin(lin, total - 1);

  // ---- 4. 粘性 Kahn 拓扑修复 ----
  std::vector<int> pos(n);
  for (int k = 0; k < n; ++k)
    pos[prop[k]] = k;
  std::vector<char> emitted(n, 0);
  const auto ready = [&](int x) { return !emitted[x] && std::ranges::all_of(deps[x], [&](int d) { return emitted[d] != 0; }); };
  std::vector<int> out;
  out.reserve(n);
  while (static_cast<int>(out.size()) < n) {
    int pick = -1;
    if (!out.empty() && pos[out.back()] + 1 < n && ready(prop[pos[out.back()] + 1]))
      pick = prop[pos[out.back()] + 1];
    if (pick < 0)
      if (const auto it = std::ranges::find_if(prop, ready); it != prop.end())
        pick = *it;
    assert(pick >= 0 && "组内依赖成环");
    emitted[pick] = 1;
    out.push_back(pick);
  }
  for (int &x : out)
    x = group[x];
  return out;
}

// 基序: cat_l1 升序分组 (同组相邻), 组内拓扑聚类
static std::vector<int> base_order(std::vector<int> rows, const std::vector<FeatureMetadata> &features,
                                   const std::vector<std::string> &deps_list) {
  const auto cat = [&](int i) { return std::string_view(features[i].cat_l1); };
  std::stable_sort(rows.begin(), rows.end(), [&](int a, int b) { return cat(a) < cat(b); });
  for (auto it = rows.begin(), g_end = it; it != rows.end(); it = g_end) {
    g_end = std::find_if(it, rows.end(), [&](int i) { return cat(i) != cat(*it); });
    const std::vector<int> group = topo_cluster_group({it, g_end}, features, deps_list);
    std::copy(group.begin(), group.end(), it);
  }
  return rows;
}

// ============================================================================
// 列表: 一行一列 —— 表头 / 提示 / 定宽 / 绘制 / 排序 / 落地 JSON 同一份
// ============================================================================

namespace {
// 一行的全部输入 (列各函数只读它; sel 仅表格绘制时非空)
struct Row {
  ColRef ref;
  const FeatureMetadata &f;
  const std::string &deps;
  const Cell &cell;
  const char *cat2;
  Feature::Selection *sel;
};
struct Column {
  const char *name;                               // 表头
  const char *tip;                                // 表头悬停
  void (*draw)(const Row &);                      // 格
  float (*width)() = nullptr;                     // 定宽内容 (px); nullptr = 按内容贴合
  int (*cmp)(const Row &, const Row &) = nullptr; // nullptr = 不可排序
  const char *key = nullptr;                      // JSON 键 (nullptr = 不落)
  json (*dump)(const Row &) = nullptr;            // JSON 值 (null = 该行不落键)
};
} // namespace

// (需持 preview 锁)
static Row make_row(const Feature &feature, const Preview &pv, ColRef ref, Feature::Selection *sel) {
  const Feature::Metadata &m = feature.meta(ref.tier());
  assert(ref.col < m.features[ref.level].size() && m.deps[ref.level].size() == m.features[ref.level].size());
  const FeatureMetadata &f = m.features[ref.level][ref.col];
  const Cell &cell = pv.cell(ref);
  return {ref, f, m.deps[ref.level][ref.col], cell, EffectiveCat2(f, cell), sel};
}

template <class T>
static int cmp3(T a, T b) { return a < b ? -1 : (b < a ? 1 : 0); }
static int cmp_str(const char *a, const char *b) { return std::strcmp(a, b); }
// 4 位有效数字 (人读; 全精度 float 一串尾数只添噪)
static double sig4(float v) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%.4g", static_cast<double>(v));
  return std::strtod(buf, nullptr);
}

static void text_tip(const char *text, const char *tip) {
  ImGui::TextUnformatted(text);
  if (ImGui::IsItemHovered())
    ImGui::SetTooltip("%s", tip);
}
// 归一化单元: Method 名 (None → "-"), 悬停给中文
static void norm_cell(EnumStr m, bool none) {
  if (none)
    ImGui::TextDisabled("-");
  else
    text_tip(m.en, m.cn);
}

// 账目两列 (与 Distribution 完整性条同口径同着色, 抽样格子逐轮累积):
//   Stat:  invalid / nan / zero / -inf / +inf 五个占比, 每个恰 3 字符 (invalid/nan/inf 相对全部格子, zero 相对有效值);
//          invalid = ts_valid 门控不过 (特征应稠密, 排最前)
//   Range: min -1sd +1sd max 四个数, 每个恰 4 字符 (sd 来自 sketch 矩)
static constexpr const char *kStatKeys[5] = {"invalid%", "nan%", "zero%", "-inf%", "+inf%"};
static constexpr const char *kRangeKeys[4] = {"min", "-1sd", "+1sd", "max"};
static std::array<float, 5> stat_of(const Integrity &it) {
  const float n = static_cast<float>(it.n_total);
  return {it.invalid_pct(), it.nan_pct(), it.zero_pct(), 100.0f * it.n_neg_inf / n, 100.0f * it.n_pos_inf / n};
}
static std::array<float, 4> range_of(const Cell &c) {
  return {c.integrity.val_min, c.mean - c.sd, c.mean + c.sd, c.integrity.val_max};
}

static void draw_stat(const Row &r) {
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
    misc::fmt_width(s, sizeof(s), pct[k], 3, /*fixed_zero_ok=*/true); // 百分比有界 [0,100]: 小量显示 "0.0", 不走 SI
    ImGui::TextColored(k == 2 ? GetZeroPctColor(pct[k]) : GetNanInfPctColor(pct[k]), "%s", s);
  }
  ImGui::SameLine(0, 0);
  ImGui::TextUnformatted("%");
  if (ImGui::IsItemHovered())
    ImGui::SetTooltip("invalid %zu, nan %zu, zero %zu, -inf %zu, +inf %zu  /  格子 %zu, 有效 %zu",
                      it.n_invalid(), it.n_nan, it.n_zero, it.n_neg_inf, it.n_pos_inf, it.n_total, it.n_valid);
}

static void draw_range(const Row &r) {
  const Cell &c = r.cell;
  if (c.integrity.n_valid == 0) {
    ImGui::TextDisabled("—");
    return;
  }
  const std::array<float, 4> v = range_of(c);
  char s[4][8];
  for (size_t k = 0; k < v.size(); ++k)
    misc::fmt_width(s[k], sizeof(s[k]), v[k], 4);
  ImGui::TextColored(GetMinMaxColor(std::max(std::fabs(v[0]), std::fabs(v[3]))), "%s %s %s %s", s[0], s[1], s[2], s[3]);
  if (ImGui::IsItemHovered())
    ImGui::SetTooltip("min %.4g  -1sd %.4g  +1sd %.4g  max %.4g\nmean %.4g  sd %.4g  n %llu",
                      v[0], v[1], v[2], v[3], c.mean, c.sd, static_cast<unsigned long long>(c.n));
}

// 迷你图格: 视野外行 (列宽贴合帧全行提交) 占位即可, 不画
static bool spark_visible(ImVec2 size) {
  if (ImGui::IsRectVisible(size))
    return true;
  ImGui::Dummy(size);
  return false;
}

// Dist 列: PDF 迷你图 (worker 已截尾并含住 0, 全表同口径可比; 以 0 为界 x > 0 红 / x < 0 绿) + hover 放大
static void draw_dist(const Row &r) {
  const Cell &c = r.cell;
  const ImVec2 size(kSparkWidth, ImGui::GetTextLineHeight());
  if (c.pdf_n < 2) {
    ImGui::TextDisabled("—");
    return;
  }
  if (!spark_visible(size))
    return;
  const float *xs = c.pdf_x.data(), *ys = c.pdf_y.data();
  const int n = static_cast<int>(c.pdf_n);
  if (!sparkline("##spark_dist", xs, ys, n, size, kSparkPosColor, &kSparkNegColor))
    return;
  ImGui::BeginTooltip();
  ImGui::Text("%s  平均分布 (n = %llu)", r.f.code, static_cast<unsigned long long>(c.n));
  if (ImPlot::BeginPlot("##pv_pdf", ImVec2(360, 200), ImPlotFlags_NoLegend)) {
    ImPlot::SetupAxes(nullptr, "pdf", 0, ImPlotAxisFlags_AutoFit);           // 点列已裁到域内, y 直接 AutoFit
    ImPlot::SetupAxisLimits(ImAxis_X1, xs[0], xs[n - 1], ImPlotCond_Always); // 与迷你图同域
    // 跨 0 的那段两色各画一次 (重叠一段, 视觉无碍), 与迷你图着色一致
    const int k = static_cast<int>(std::find_if(xs, xs + n, [](float x) { return x >= 0.0f; }) - xs);
    if (k > 0) {
      ImPlot::SetNextLineStyle(kSparkNegColor, 2.0f);
      ImPlot::PlotLine("##pdf_neg", xs, ys, std::min(k + 1, n));
    }
    if (k < n) {
      ImPlot::SetNextLineStyle(kSparkPosColor, 2.0f);
      ImPlot::PlotLine("##pdf_pos", xs + k, ys + k, n - k);
    }
    ImPlot::EndPlot();
  }
  ImGui::EndTooltip();
}

// PSD 列: log10 谱迷你图 (x = 该层谱桶轴 log10 周期升序, 与 TabTransform 的 PSD 周期轴同向; 同层全表同轴绝对可比)
static const ImVec4 kSparkPsdColor{1.0f, 0.8f, 0.2f, 1.0f};
static constexpr ImU32 kPsdCutColor = IM_COL32(80, 200, 255, 255); // 谱重心竖刀 (亮青, 与黄谱线 / 灰白噪声参照区分)
// 白噪声参照: 桶内每 bin 占比 × N/2 = 1 (Parseval 归一后全层恒定), 高于线 = 超白噪声份额
static constexpr float kPsdWhiteRef = 0.0f;
// y 固定域 (全表同尺: 按数据铺满会把均值的抽样残差 ±1/√n 铺满格高): 白噪声之下半个数量级 ~ 之上 1.5 个数量级;
// 峰超过上界 (能量集中单 bin) 只放宽上界不裁
static constexpr float kPsdYLo = kPsdWhiteRef - 0.5f, kPsdYHi = kPsdWhiteRef + 1.5f;
// 桶密度染色 (锚在白噪声): 低 1 个数量级 → 纯绿, 高 2 个数量级 → 纯红, 中间渐进 (黄 = kSparkPsdColor)
static ImU32 psd_color(float v) {
  const float t = std::clamp((v - (kPsdWhiteRef - 1.0f)) / 3.0f, 0.0f, 1.0f);
  return ImGui::GetColorU32(t < 0.5f ? ImVec4(0.2f + 1.6f * t, 0.8f, 0.2f, 1.0f) : ImVec4(1.0f, 0.8f - 1.2f * (t - 0.5f), 0.2f, 1.0f));
}

static void draw_psd(const Row &r) {
  const Cell &c = r.cell;
  const ImVec2 size(kSparkWidth, ImGui::GetTextLineHeight());
  if (c.psd_n == 0) {
    ImGui::TextDisabled("—");
    return;
  }
  if (!spark_visible(size))
    return;
  const Preview::PsdAxis &ax = Preview::psd_axis(r.ref.level);
  const int n = static_cast<int>(ax.n);
  std::array<ImU32, Preview::kPsdBins> cs{};
  float y_dom[2] = {kPsdYLo, kPsdYHi};
  for (int j = 0; j < n; ++j) {
    cs[j] = psd_color(c.psd[j]);
    y_dom[1] = std::max(y_dom[1], c.psd[j] + 0.1f);
  }
  const float x_dom[2] = {ax.log_period[0], ax.log_period[n - 1]};
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  const bool hovered = sparkline("##spark_psd", ax.log_period.data(), c.psd.data(), n, size, kSparkPsdColor, nullptr, cs.data(), x_dom, y_dom);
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
  if (ImPlot::BeginPlot("##pv_psd", ImVec2(360, 200), ImPlotFlags_NoLegend)) {
    // y autofit: 迷你图固定尺是为了跨行比, 放大图看的是单行细节
    char xlabel[32];
    std::snprintf(xlabel, sizeof(xlabel), "周期 (%s)", unit);
    ImPlot::SetupAxes(xlabel, "log10 密度 / 白噪声", 0, ImPlotAxisFlags_AutoFit);
    ImPlot::SetupAxisScale(ImAxis_X1, ImPlotScale_Log10);
    ImPlot::SetupAxisLimits(ImAxis_X1, ax.period[0], ax.period[n - 1], ImPlotCond_Always); // 与迷你图同域
    ImPlot::SetNextLineStyle(ImVec4(0.6f, 0.6f, 0.6f, 0.8f), 1.0f);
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

static float text_width(const char *s) { return ImGui::CalcTextSize(s).x; }

static const Column kColumns[] = {
    {.name = "Multi",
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
    {.name = "Code", .tip = "代码: 特征的唯一标识符", .draw = [](const Row &r) { ImGui::TextUnformatted(r.f.code); }, .cmp = [](const Row &a, const Row &b) { return cmp_str(a.f.code, b.f.code); }, .key = "code", .dump = [](const Row &r) -> json { return r.f.code; }},
    {.name = "Valid", .tip = "有效粒度\n• ALL = 全部\n• DATA = 数据\n• DEPTH = 深度 (仅 L_sec)", .draw = [](const Row &r) { text_tip(to_string(r.f.valid_type).en, to_string(r.f.valid_type).cn); }, .cmp = [](const Row &a, const Row &b) { return cmp3(a.f.valid_type, b.f.valid_type); }, .key = "valid", .dump = [](const Row &r) -> json { return to_string(r.f.valid_type).en; }},
    {.name = "Name CN", .tip = "中文名称: 特征的描述性名称", .draw = [](const Row &r) {
       ImGui::TextUnformatted(r.f.name_cn);
       if (!ImGui::IsItemHovered())
         return;
       ImGui::BeginTooltip();
       ImGui::PushTextWrapPos(ImGui::GetFontSize() * 35.0f);
       ImGui::TextColored(ImVec4(1.0f, 1.0f, 0.0f, 1.0f), "%s", r.f.name_en);
       ImGui::Separator();
       ImGui::Text("Formula:");
       if (tex::TeXRender *render = Latex::Get(r.f.formula, 32.0f)) // 与 Operators 表共用缓存
         Latex::Draw(render);
       else
         ImGui::TextWrapped("%s", r.f.formula);
       ImGui::Spacing();
       ImGui::Text("Description:");
       ImGui::TextWrapped("%s", r.f.description);
       ImGui::PopTextWrapPos();
       ImGui::EndTooltip(); }, .cmp = [](const Row &a, const Row &b) { return cmp_str(a.f.name_cn, b.f.name_cn); }, .key = "name_cn", .dump = [](const Row &r) -> json { return r.f.name_cn; }},
    {.name = "Type", .tip = "数据类型\n• TS = 时序\n• CS = 截面\n• LB = 标签\n• SH = 共享\n• META = 元数据", .draw = [](const Row &r) { ImGui::TextUnformatted(to_string(r.f.data_type).en); }, .cmp = [](const Row &a, const Row &b) { return cmp3(a.f.data_type, b.f.data_type); }, .key = "type", .dump = [](const Row &r) -> json { return to_string(r.f.data_type).en; }},
    {.name = "Cat1", .tip = "一级分类: 特征的类别\n• 同色同组相邻", .draw = [](const Row &r) { ImGui::TextUnformatted(r.f.cat_l1); }, .cmp = [](const Row &a, const Row &b) { return cmp_str(a.f.cat_l1, b.f.cat_l1); }, .key = "cat_l1", .dump = [](const Row &r) -> json { return r.f.cat_l1; }},
    {.name = "Cat2", .tip = "二级分类: 值域自动探测\n• 取值: price / flag / rank / ratio_pos / ratio_neg / ratio / raw\n• 绿字 = 字段表人工赋值覆盖", .draw = [](const Row &r) {
       if (cat2_overridden(r.f))
         ImGui::TextColored(ImVec4(0.2f, 0.8f, 0.4f, 1.0f), "%s", r.cat2);
       else if (r.cat2 == kCat2Unknown)
         ImGui::TextDisabled("%s", r.cat2);
       else
         ImGui::TextUnformatted(r.cat2); }, .width = [] {
       float w = 0.0f;
       for (const char *s : cat2_items())
         w = std::max(w, text_width(s));
       return w; }, .cmp = [](const Row &a, const Row &b) { return cmp_str(a.cat2, b.cat2); }, .key = "cat_l2", .dump = [](const Row &r) -> json { return r.cat2; }},
    {.name = "Stat", .tip = "账目: invalid / nan / zero / -inf / +inf 占比%\n• invalid = ts_valid 门控不过\n• 特征应稠密", .draw = draw_stat, .width = [] { return text_width("000,000,000,000,000%"); }, .cmp = [](const Row &a, const Row &b) { // invalid% (次键 nan%)
       const Integrity &x = a.cell.integrity, &y = b.cell.integrity;
       const int c = cmp3(x.invalid_pct(), y.invalid_pct());
       return c != 0 ? c : cmp3(x.nan_pct(), y.nan_pct());
     },
     .key = "stat",
     .dump = [](const Row &r) -> json {
       const Integrity &it = r.cell.integrity;
       if (it.n_total == 0)
         return nullptr;
       const std::array<float, 5> pct = stat_of(it);
       json j;
       for (size_t k = 0; k < pct.size(); ++k)
         j[kStatKeys[k]] = sig4(pct[k]);
       j["n"] = it.n_total;
       return j;
     }},
    {.name = "Range", .tip = "值域: min -1sd +1sd max", .draw = draw_range, .width = [] { return text_width("0000 0000 0000 0000"); }, .cmp = [](const Row &a, const Row &b) { return cmp3(a.cell.sd, b.cell.sd); }, .key = "range", .dump = [](const Row &r) -> json {
       if (r.cell.integrity.n_valid == 0)
         return nullptr;
       const std::array<float, 4> v = range_of(r.cell);
       json j;
       for (size_t k = 0; k < v.size(); ++k)
         j[kRangeKeys[k]] = sig4(v[k]);
       j["mean"] = sig4(r.cell.mean);
       j["sd"] = sig4(r.cell.sd);
       return j; }},
    {.name = "Dist", .tip = "平均分布: 抽样 (日 × 资产) 的 PDF", .draw = draw_dist, .width = [] { return kSparkWidth; }},
    {.name = "PSD (intraday)", .tip = "日内频谱: 单段 PSD 每 bin 能量占比均值\n• x = 周期 2~256 min\n• 灰线 = 白噪声\n• 青刀 = 谱重心\n• 日频特征 = 地板线", .draw = draw_psd, .width = [] { return kSparkWidth; }},
    {.name = "File", .tip = "节点文件: 定义该列 FIELDS_ 行的文件\n• 悬停看完整路径", .draw = [](const Row &r) {
       const char *slash = std::strrchr(r.f.file, '/');
       text_tip(slash ? slash + 1 : r.f.file, r.f.file); }, .cmp = [](const Row &a, const Row &b) { return cmp_str(a.f.file, b.f.file); }, .key = "file", .dump = [](const Row &r) -> json { return r.f.file; }},
    {.name = "TS Tf", .tip = "时序归一化: SRC 列 TS(..., Tf, Method) 推出", .draw = [](const Row &r) { norm_cell(to_string(r.f.ts_tf), r.f.ts_tf == ts::TfId::None); }, .cmp = [](const Row &a, const Row &b) { return cmp3(a.f.ts_tf, b.f.ts_tf); }, .key = "ts_tf", .dump = [](const Row &r) -> json { return to_string(r.f.ts_tf).en; }},
    {.name = "CS Norm", .tip = "截面归一化: SRC 列 CS(..., Tf, Method) 推出", .draw = [](const Row &r) { norm_cell(to_string(r.f.cs_method), r.f.cs_method == cs::MethodId::None); }, .cmp = [](const Row &a, const Row &b) { return cmp3(a.f.cs_method, b.f.cs_method); }, .key = "cs_norm", .dump = [](const Row &r) -> json { return to_string(r.f.cs_method).en; }},
    {.name = "Deps", .tip = "直接依赖: 该特征计算所依赖的其他特征 code", .draw = [](const Row &r) {
       if (r.deps.empty())
         ImGui::TextDisabled("—");
       else
         text_tip(r.deps.c_str(), r.deps.c_str()); }, .cmp = [](const Row &a, const Row &b) { return a.deps.compare(b.deps); }, .key = "deps", .dump = [](const Row &r) -> json { return split(r.deps, ';'); }},
};
static constexpr int kNumCols = static_cast<int>(std::size(kColumns));

// 行底色 = cat_l1 哈希色 (同色同组)
static ImU32 category_color(std::string_view cat) {
  uint32_t h = 2166136261u;
  for (const char c : cat)
    h = (h ^ static_cast<unsigned char>(c)) * 16777619u;
  float r, g, b;
  ImGui::ColorConvertHSVtoRGB(static_cast<float>(h % 360u) / 360.0f, 0.45f, 0.95f, r, g, b);
  return ImGui::GetColorU32(ImVec4(r, g, b, 0.15f));
}

// ============================================================================
// Main Render Function
// ============================================================================

void RenderTabTable(SharedData &data, const Preview &pv, TableUIState &ui) {
  Feature &feature = data.feature;
  Feature::Selection &sel = feature.selection;
  RenderScope(data);

  // ---- 2. Filters ----
  ImGui::TextColored(ImVec4(0.4f, 0.8f, 1.0f, 1.0f), "2. Filters:");
  ImGui::SameLine();
  render_filter("Type", sel.filter_data_type, FeatureDataType_ALL, enum_text<FeatureDataType>);
  ImGui::SameLine();
  render_filter("Cat1", sel.filter_cat_l1, feature_meta::categories_l1(sel.tier), str_text);
  ImGui::SameLine();
  render_filter("Cat2", sel.filter_cat_l2, cat2_items(), str_text);
  ImGui::SameLine();
  render_filter("TS Tf", sel.filter_ts_tf, ts_TfId_ALL, enum_text<ts::TfId>);
  ImGui::SameLine();
  render_filter("CS Norm", sel.filter_cs_method, cs_MethodId_ALL, enum_text<cs::MethodId>);
  ImGui::SameLine();
  if (ImGui::Button("Reset", ImVec2(60, 0))) {
    sel.clear_filters();
    ui.sort_column = -1;
  }
  ImGui::Separator();

  // ---- 3. Features (持 preview 锁覆盖 过滤 + 排序 + 行循环: 三者都读 cells; worker 只在块末短锁发布, 不会长等) ----
  const size_t level = static_cast<size_t>(sel.selected_level);
  const auto &features = feature.meta().features[level];
  const LibId lib = sel.lib();
  std::lock_guard<std::mutex> preview_lock(pv.mutex);
  const auto row = [&](int i) { return make_row(feature, pv, {lib, static_cast<uint8_t>(level), static_cast<uint16_t>(i)}, &sel); };
  static std::vector<int> rows, view; // GUI 单线程, 帧内复用
  filter_rows(feature, pv, rows);

  ImGui::TextColored(ImVec4(0.4f, 0.8f, 1.0f, 1.0f), "3. Features:");
  ImGui::SameLine();
  ImGui::Text("Showing %zu / %zu", rows.size(), features.size());
  if (pv.busy()) { // 构建进度 (免锁读原子)
    ImGui::SameLine();
    ImGui::TextDisabled("(preview %zu/%zu)", pv.done.load(std::memory_order_relaxed), pv.total.load(std::memory_order_relaxed));
  }

  // 基序变了 (档 / 层 / 过滤行集) → 列宽贴合窗 (5 帧, 递减后 4→1 共 4 帧全行提交: 喂测量 / 请求 ×2 / 落定)
  if (ui.order.update({sel.tier, sel.selected_level, rows}, [&](std::vector<int> &out) { out = base_order(rows, features, feature.meta().deps[level]); }))
    ui.fit_frames = 5;

  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(4.0f, 2.0f));
  const float table_height = std::max(ImGui::GetContentRegionAvail().y - ImGui::GetFrameHeightWithSpacing(), ImGui::GetFrameHeight());
  if (ImGui::BeginTable("FeatureTable", kNumCols,
                        ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Borders | ImGuiTableFlags_RowBg |
                            ImGuiTableFlags_ScrollY | ImGuiTableFlags_ScrollX | ImGuiTableFlags_Resizable |
                            ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate | ImGuiTableFlags_NoSavedSettings,
                        ImVec2(0, table_height))) {
    // 定宽列: WidthFixed + NoResize + 初始宽 → 自动贴合恒取初始宽 (TableGetColumnWidthAuto); 含表头 + 排序箭头
    for (const Column &c : kColumns)
      ImGui::TableSetupColumn(c.name,
                              ImGuiTableColumnFlags_WidthFixed | (c.cmp ? 0 : ImGuiTableColumnFlags_NoSort) | (c.width ? ImGuiTableColumnFlags_NoResize : 0),
                              c.width ? std::max(c.width(), text_width(c.name) + ImGui::GetFontSize()) : 0.0f);
    ImGui::TableSetupScrollFreeze(0, 1);

    // 贴合窗全程全行提交, 但只在中段两帧真正请求贴合: 请求用的是上一帧的测量 —— 若上一帧是 clipper 帧
    // (只量到视野内行), 列宽会先缩窄再弹回 (肉眼抽搐). 首帧先把全行喂进测量, 尾帧让最后一次请求在全量测量下落定
    if (ui.fit_frames > 0 && (--ui.fit_frames == 2 || ui.fit_frames == 3))
      ImGui::TableSetColumnWidthAutoAll(ImGui::GetCurrentTable());

    ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
    for (int k = 0; k < kNumCols; ++k) {
      ImGui::TableSetColumnIndex(k);
      ImGui::TableHeader(kColumns[k].name);
      if (ImGui::IsItemHovered())
        ImGui::SetTooltip("%s", kColumns[k].tip);
    }
    if (ImGuiTableSortSpecs *specs = ImGui::TableGetSortSpecs(); specs && specs->SpecsDirty) {
      ui.sort_column = specs->SpecsCount > 0 ? specs->Specs[0].ColumnIndex : -1;
      ui.sort_ascending = specs->SpecsCount > 0 && specs->Specs[0].SortDirection == ImGuiSortDirection_Ascending;
      specs->SpecsDirty = false;
    }

    // 行序: 基序; 选了列 → 组内 (cat_l1 恒为主键) 按该列稳定排序 (平局保基序)
    view = ui.order.val;
    if (ui.sort_column >= 0) {
      const Column &col = kColumns[ui.sort_column];
      std::stable_sort(view.begin(), view.end(), [&](int a, int b) {
        if (const int g = std::strcmp(features[a].cat_l1, features[b].cat_l1); g != 0)
          return g < 0;
        const int c = col.cmp(row(a), row(b));
        return ui.sort_ascending ? c < 0 : c > 0;
      });
    }

    const auto render_row = [&](int idx) {
      const Row r = row(idx);
      ImGui::TableNextRow();
      ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg0, category_color(r.f.cat_l1));
      if (sel.picked.contains(r.ref)) // 选中行叠在分类底色上
        ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, ImGui::GetColorU32(ImVec4(0.2f, 0.4f, 0.6f, 0.3f)));
      ImGui::PushID(idx);
      for (const Column &c : kColumns) {
        ImGui::TableNextColumn();
        c.draw(r);
      }
      ImGui::PopID();
    };
    if (ui.fit_frames > 0) {
      for (const int idx : view) // 贴合帧: 全行提交 (视野外行的列宽也要量到; 迷你图列占位早退, 便宜)
        render_row(idx);
    } else {
      ImGuiListClipper clipper; // 等高行 → 只提交视野内行 (几百行表格的主滚动开销就在这)
      clipper.Begin(static_cast<int>(view.size()));
      while (clipper.Step())
        for (int i = clipper.DisplayStart; i < clipper.DisplayEnd; ++i)
          render_row(view[i]);
    }
    ImGui::EndTable();
  }
  ImGui::PopStyleVar();

  if (ImGui::Button("Clear All", ImVec2(80, 0)))
    sel.picked.clear();
  if (!sel.picked.empty()) {
    ImGui::SameLine();
    ImGui::TextDisabled("Picked %zu", sel.picked.size());
    if (ImGui::IsItemHovered()) {
      ImGui::BeginTooltip();
      for (const ColRef &c : sel.picked)
        ImGui::Text("%s %s %s", lib_name(c.lib).c_str(), level_name(c.level), feature.meta(c).code);
      ImGui::EndTooltip();
    }
  }
}

// ============================================================================
// 特征表落地 JSON (给人看: 列表的 JSON 列, 一行一特征; 手写外层, 一行一 dump)
// ============================================================================

void SaveFeatureTableJson(const SharedData &data, const Preview &pv) {
  const Feature &feature = data.feature;
  const Feature::Metadata &meta = feature.meta();
  const FeatureLib lib = load_lib(feature.selection.lib());
  assert(lib.ready() && "features.json: 当前库未建");

  std::ostringstream file;
  file << "{\n";
  file << " \"tier\": " << json(tier_name(meta.tier)).dump() << ",\n";
  file << " \"pool\": " << json(pool_def(lib.pool()).name).dump() << ",\n";
  file << " \"start_date\": " << json(misc::dash(lib.dates.front())).dump() << ",\n";
  file << " \"end_date\": " << json(misc::dash(lib.dates.back())).dump() << ",\n";
  file << " \"preview\": {\"rounds\": " << Preview::kRounds << ", \"assets_per_round\": " << Preview::kDraw << "},\n";

  std::lock_guard<std::mutex> preview_lock(pv.mutex);
  bool first_level = true;
  for (size_t lvl = 0; lvl < LEVEL_COUNT; ++lvl) {
    if (!has_level(meta.tier, lvl))
      continue;
    const size_t n = meta.features[lvl].size();
    file << (first_level ? "" : ",\n") << " \"" << level_name(lvl) << "\": [\n";
    first_level = false;
    for (size_t i = 0; i < n; ++i) {
      const Row r = make_row(feature, pv, {lib.id, static_cast<uint8_t>(lvl), static_cast<uint16_t>(i)}, nullptr);
      json j;
      j["col"] = i;
      for (const Column &c : kColumns)
        if (c.key)
          if (json v = c.dump(r); !v.is_null())
            j[c.key] = std::move(v);
      file << "  " << j.dump() << (i + 1 < n ? ",\n" : "\n");
    }
    file << " ]";
  }
  file << "\n}\n";
  disk::write(disk::LibPreview, lib_key(lib.id), file.str());
}

} // namespace GUI::Features
