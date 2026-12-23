#include "features/gui/tab/table/Common.hpp"
#include "lib/base/text/Str.hpp" // split

#include <algorithm>
#include <array>
#include <cassert>
#include <cctype>
#include <cmath>
#include <numeric>
#include <string_view>
#include <unordered_map>
#include <utility>

namespace features::gui::detail {

namespace {

// ============================================================================
// Within-group ordering: 拓扑依赖序 + 名字相似度聚类.
// 仅在单个 cat_l1 组内生效, 只考虑组内依赖 (跨组依赖被忽略, cat_l1 分组优先).
// 相似度设计原则: 数字只当序号不当身份 —— 去掉数字后算 token / bigram 相似度,
// 数字差异只影响自然序 (natural_compare). 这样 cost_buy_1/5/10 相似度全等
// (由自然序排 1,5,10), 而不会被 "_1"/"10" 的 bigram 巧合干扰.
// ============================================================================

// 非空段的升序去重集
std::vector<std::string> sorted_set(std::vector<std::string> v) {
  std::erase(v, std::string());
  std::sort(v.begin(), v.end());
  v.erase(std::unique(v.begin(), v.end()), v.end());
  return v;
}

// 去掉全部数字字符, 再去掉首尾 '_'
std::string strip_digits(std::string_view s) {
  std::string out;
  for (const char c : s)
    if (!std::isdigit(static_cast<unsigned char>(c)))
      out.push_back(c);
  const size_t b = out.find_first_not_of('_'), e = out.find_last_not_of('_');
  return b == std::string::npos ? std::string() : out.substr(b, e - b + 1);
}
// token 集合 (按 '_' 切, 聚类主信号: mcap / mcap_cs 共享 "mcap") / bigram 集合 (次信号: mcap ↔ fmcap 靠此靠近)
std::vector<std::string> token_set(const std::string &s) {
  const std::vector<std::string_view> t = base::str::split(s, "_");
  return sorted_set(std::vector<std::string>(t.begin(), t.end()));
}
std::vector<std::string> bigram_set(const std::string &s) {
  std::vector<std::string> out;
  for (size_t i = 0; i + 1 < s.size(); ++i)
    out.push_back(s.substr(i, 2));
  return sorted_set(std::move(out));
}

// Jaccard 相似度 (两侧已排序去重)
double jaccard(const std::vector<std::string> &a, const std::vector<std::string> &b) {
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
int natural_compare(std::string_view a, std::string_view b) {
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
std::vector<int> topo_cluster_group(const std::vector<int> &group, const std::vector<ColMeta> &features,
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
    for (const std::string_view c : base::str::split(deps_list[group[i]], ";"))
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
  std::vector<int> size(total, 1), rep(total);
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
        const double mean = at(a, b) / (static_cast<double>(size[a]) * size[b]);
        const std::pair<int, int> rp = std::minmax(rep[a], rep[b]);
        if (mean > best + 1e-12 || (std::fabs(mean - best) <= 1e-12 && rp < best_rep)) {
          best = mean;
          best_rep = rp;
          ba = a;
          bb = b;
        }
      }
    assert(ba >= 0 && bb >= 0);
    kids[nid] = {ba, bb};
    size[nid] = size[ba] + size[bb];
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

} // namespace

// 基序: cat_l1 升序分组 (同组相邻), 组内拓扑聚类
std::vector<int> base_order(std::vector<int> rows, const std::vector<ColMeta> &features,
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

} // namespace features::gui::detail
