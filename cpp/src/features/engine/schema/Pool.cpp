#include "features/engine/schema/Pool.hpp"
#include "features/engine/schema/Levels.hpp" // kMaxPools
#include "lib/disk/Json.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <map>
#include <set>

namespace features::pool {

namespace {

// 池表件 output/config/beta/pools.json = {pools: [池名…]} (dump(2) 即一池一行, 人能直接读 / diff)
struct PoolsDoc {
  std::vector<std::string> pools;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(PoolsDoc, pools)

// 全市场无键: 端 / 只数不起作用
bool dead(const Spec &s, int d) { return s.style() == kStyleMkt && (d == kDimEnd || d == kDimN); }

// 维 d 的段 (池名 / 中文名): 单选维 = 取值的码 / value_cn; 集合维 = 各位的码 / value_cn 以 "+" 连 (位序), 0 → all / none_cn; 不起作用的单选维 → "-" / 全市场 / 全部
std::string segment(const Spec &s, int d, bool cn) {
  const uint8_t m = s.v[d];
  const std::span<const DimValue> vs = kDimDefs[d].values;
  const auto one = [&](int i) { return std::string(cn ? value_cn(d, i, s.style()) : vs[i].code); };
  if (dead(s, d))
    return !cn ? "-" : d == kDimEnd ? value_cn(d, 0, s.style())
                                    : "全部";
  if (!is_set(d))
    return one(m);
  if (!m)
    return cn ? none_cn(d) : "all";
  std::string t;
  for (int i = 0; i < dim_size(d); ++i)
    if (m >> i & 1)
      t += (t.empty() ? "" : "+") + one(i);
  return t;
}

// 简称主体 (不带权重后缀) = 端名 + 只数; 全市场 = 起作用的切片段以 "." 连, 无则 全A
std::string short_body(const Spec &s) {
  if (s.style() != kStyleMkt)
    return segment(s, kDimEnd, true) + std::to_string(s.n());
  std::string b;
  for (int d = kDimSt; d < kDims; ++d)
    if (s.v[d])
      b += (b.empty() ? "" : ".") + segment(s, d, true);
  return b.empty() ? "全A" : b;
}

// 全A 两池搬到表首 (缺则补), 余者保序
std::vector<Spec> pinned(std::vector<Spec> v) {
  const Spec a[kWeights] = {all_a(kWeightEq), all_a(kWeightCap)};
  std::erase_if(v, [&](const Spec &s) { return s == a[kWeightEq] || s == a[kWeightCap]; });
  v.insert(v.begin(), std::begin(a), std::end(a));
  return v;
}

} // namespace

Spec canon(Spec s) {
  for (int d = 0; d < kDims; ++d)
    if ((kDimDefs[d].kind == kKindPart && s.v[d] == full_mask(d)) || dead(s, d))
      s.v[d] = 0;
  return s;
}

Spec unweighted(Spec s) {
  s.v[kDimWeight] = 0;
  return s;
}

Spec all_a(Weight w) {
  Spec s;
  s.v[kDimStyle] = kStyleMkt, s.v[kDimWeight] = w;
  return s;
}

bool on(const Spec &s, int d) { return !dead(s, d) && (!is_set(d) || s.v[d] != 0); }

int slot(const Spec &s, int d) {
  const uint8_t m = s.v[d];
  if (!is_set(d))
    return m;
  return !m ? slot_none(d) : std::has_single_bit(m) ? std::countr_zero(m)
                                                    : slot_union(d);
}

std::string code(const Spec &s) {
  std::string c;
  for (int d = 0; d < kDims; ++d)
    c += (d ? "." : "") + segment(s, d, false);
  return c;
}

bool parse(std::string_view c, Spec &out) {
  std::vector<std::string_view> seg;
  for (size_t i = 0;;) {
    const size_t j = c.find('.', i);
    seg.push_back(c.substr(i, j - i));
    if (j == std::string_view::npos)
      break;
    i = j + 1;
  }
  if (seg.size() != kDims) // 段数须是维数
    return false;
  Spec s;
  for (int d = 0; d < kDims; ++d) {
    const std::span<const DimValue> vs = kDimDefs[d].values;
    const auto find = [&](std::string_view x) { // 段在该维取值表里的下标; 不在 → −1
      const auto it = std::ranges::find_if(vs, [&](const DimValue &v) { return x == v.code; });
      return it == vs.end() ? -1 : static_cast<int>(it - vs.begin());
    };
    if (!is_set(d)) {
      if (seg[d] == "-")
        continue;
      const int k = find(seg[d]);
      if (k < 0)
        return false;
      s.v[d] = static_cast<uint8_t>(k);
      continue;
    }
    if (seg[d] == "all")
      continue;
    for (size_t i = 0;;) {
      const size_t j = seg[d].find('+', i);
      const int k = find(seg[d].substr(i, j - i));
      if (k < 0)
        return false;
      s.v[d] |= static_cast<uint8_t>(1u << k);
      if (j == std::string_view::npos)
        break;
      i = j + 1;
    }
  }
  if (code(s) != c || canon(s) != s) // 不是规范拼法
    return false;
  out = s;
  return true;
}

Spec parse(std::string_view c) {
  Spec s;
  [[maybe_unused]] const bool ok = parse(c, s);
  assert(ok && "池名: 不是规范池名 (段数 / 取值 / 拼法)");
  return s;
}

std::array<Part, kParts> parts(const Spec &s) {
  std::array<Part, kParts> p;
  for (int d = kDimEnd; d < kDims; ++d)
    p[d - kDimEnd] = {segment(s, d, true), on(s, d)};
  return p;
}

std::string name_cn(const Spec &s) {
  std::string c;
  for (const Part &p : parts(s))
    c += (c.empty() ? "" : ".") + p.cn;
  return c;
}

std::string short_cn(const Spec &s) { return short_body(s) + weight_suffix(s.weight()); }

std::array<DimDetail, kDims> detail(const Spec &s) {
  std::array<DimDetail, kDims> v;
  for (int d = 0; d < kDims; ++d) {
    const std::span<const DimValue> vs = kDimDefs[d].values;
    std::string n;
    if (dead(s, d))
      n = "不起作用 (全市场整片取)";
    else if (!is_set(d))
      n = vs[s.v[d]].tip;
    else if (!s.v[d])
      n = kDimDefs[d].kind == kKindFilter ? "不剔" : "不切 (全部类)";
    else
      for (int i = 0; i < dim_size(d); ++i)
        if (s.v[d] >> i & 1)
          n += (n.empty() ? "" : "\n") + std::string(vs[i].name_cn) + " = " + vs[i].tip;
    v[d] = {segment(s, d, true), std::move(n), on(s, d)};
  }
  return v;
}

std::vector<std::string> aliases(const std::vector<Spec> &pools) {
  std::vector<std::string> v;
  std::map<std::string, int> total, seen;
  for (const Spec &s : pools)
    ++total[v.emplace_back(short_cn(s))];
  for (size_t i = 0; i < v.size(); ++i)
    if (std::string &x = v[i]; total[x] > 1) {
      std::string suf;
      for (int k = seen[x]++ + 1; k > 0; k = (k - 1) / 26)
        suf.insert(suf.begin(), static_cast<char>('A' + (k - 1) % 26));
      x = short_body(pools[i]) + suf + weight_suffix(pools[i].weight());
    }
  return v;
}

std::vector<Spec> default_pools() {
  const auto bit = [](int i) { return static_cast<uint8_t>(1u << i); };
  Spec base; // 非ST, 剔次新 / 预警
  base.v[kDimSt] = bit(kStNone), base.v[kDimFilter] = bit(kFltNew) | bit(kFltWarn);
  std::vector<Spec> v;
  const auto two = [&](Style st, End sd, uint8_t mg = 0) {
    for (const Count n : {kCount400, kCount200}) {
      Spec s = base;
      s.v[kDimStyle] = st, s.v[kDimEnd] = sd, s.v[kDimN] = n, s.v[kDimMargin] = mg;
      v.push_back(s);
    }
  };
  two(kStyleSize, kEndLow), two(kStyleSize, kEndHigh), two(kStyleSize, kEndLow, bit(kMarginOn));
  two(kStyleEp, kEndHigh), two(kStyleEp, kEndLow), two(kStyleBp, kEndHigh), two(kStyleBp, kEndLow), two(kStyleDy, kEndHigh);
  two(kStyleRoe, kEndHigh), two(kStyleRoe, kEndLow), two(kStyleInv, kEndLow), two(kStyleInv, kEndHigh);
  two(kStyleMom, kEndHigh), two(kStyleMom, kEndLow), two(kStyleRev, kEndLow), two(kStyleRev, kEndHigh);
  two(kStyleTurn, kEndLow), two(kStyleTurn, kEndHigh), two(kStyleIvol, kEndLow), two(kStyleIvol, kEndHigh);
  two(kStyleResvol, kEndLow), two(kStyleResvol, kEndHigh), two(kStyleBeta, kEndLow), two(kStyleBeta, kEndHigh);
  two(kStyleTrend, kEndHigh), two(kStyleTrend, kEndLow), two(kStylePrice, kEndHigh), two(kStylePrice, kEndLow);
  for (int b = 0; b < kBoards; ++b) {
    Spec s = all_a(kWeightEq);
    s.v[kDimBoard] = bit(b);
    v.push_back(s);
  }
  return pinned(std::move(v));
}

// 读不回 (坏 JSON / 非规范池名 / 池重复 / 超出池表上限) → 停下 (布局表属 State: 池名是盘上各池目录的值域, 换表即清它们的库); 无件 → 落默认池表
std::vector<Spec> load_pools() {
  PoolsDoc d;
  for (const Spec &s : default_pools())
    d.pools.push_back(code(s));
  std::vector<Spec> v;
  if (!disk::load_json(disk::PoolsFile, d, [&](const PoolsDoc &x) {
        std::set<Spec> seen;
        for (const std::string &c : x.pools) {
          Spec s;
          if (!parse(c, s) || !seen.insert(s).second)
            return false;
          v.push_back(s);
        }
        return pinned(v).size() + 1 <= kMaxPools; // + all
      }))
    return default_pools();
  return pinned(std::move(v));
}

void save_pools(std::vector<Spec> pools) {
  PoolsDoc d;
  for (const Spec &s : pinned(std::move(pools)))
    d.pools.push_back(code(s));
  disk::write_json(disk::PoolsFile, {}, d);
}

Style Grid::style() const {
  assert(std::popcount(bits[kDimStyle]) == 1 && "网格: 风格维须只勾一个");
  return static_cast<Style>(std::countr_zero(bits[kDimStyle]));
}

uint16_t Grid::slots(int d) const {
  const uint16_t b = bits[d];
  if (!is_set(d))
    return b;
  const bool part = kDimDefs[d].kind == kKindPart, full = part && b == full_mask(d);
  const bool many = std::popcount(b) > 1 && !full, none = !part || !b || full;
  return static_cast<uint16_t>(b | (many ? 1u << slot_union(d) : 0u) | (none ? 1u << slot_none(d) : 0u));
}

std::vector<Spec> specs_of(const Grid &g) {
  std::array<std::vector<uint8_t>, kDims> vals; // [维] 各取值槽的 Spec::v (单选维 = 下标, 集合维 = 位集)
  for (int d = 0; d < kDims; ++d) {
    const uint16_t b = g.bits[d];
    assert(b >> dim_size(d) == 0 && (b || is_set(d)) && "网格: 单选维至少勾一个, 不越取值表");
    for (uint16_t k = g.slots(d); k; k &= static_cast<uint16_t>(k - 1)) {
      const int i = std::countr_zero(k);
      vals[d].push_back(static_cast<uint8_t>(!is_set(d) ? i : i < dim_size(d)  ? 1u << i
                                                          : i == slot_union(d) ? b
                                                                               : 0u));
    }
  }
  std::vector<Spec> v;
  std::set<Spec> seen;
  std::array<size_t, kDims> k{};
  for (;;) {
    Spec s;
    for (int d = 0; d < kDims; ++d)
      s.v[d] = vals[d][k[d]];
    if (const Spec c = canon(s); seen.insert(c).second)
      v.push_back(c);
    int d = kDims - 1;
    for (; d >= 0 && ++k[d] == vals[d].size(); --d)
      k[d] = 0;
    if (d < 0)
      return v;
  }
}

} // namespace features::pool
