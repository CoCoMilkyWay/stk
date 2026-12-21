// Table — include 因子契约头 (lib/rule/Label.hpp: hold_ok / close_entry), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/factors/Table.hpp"

#include "features/store/Lib.hpp"
#include "lib/base/thread/Epoch.hpp"
#include "lib/base/time/Date.hpp"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <ctime>
#include <mutex>
#include <string_view>
#include <utility>

namespace alpha::factors {

std::string now_str() {
  const std::time_t t = std::time(nullptr);
  char buf[32];
  std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M", std::localtime(&t));
  return buf;
}

const FeatureCol *XCols::find(std::string_view code) const {
  const auto it = index.find(code);
  return it == index.end() ? nullptr : &leaves[it->second];
}

std::vector<LeafId> XCols::ids(const std::vector<std::string> &codes) const {
  std::vector<LeafId> out;
  for (const std::string &code : codes) {
    const auto it = index.find(code);
    assert(it != index.end() && "叶不在字段表里");
    out.push_back(it->second);
  }
  return out;
}

std::string FeatureTable::name() const { return grid == lv ? factor_level(lv).name : std::string(factor_level(grid).name) + "." + factor_level(lv).name; }

factor::expr::FeatureLookup FeatureTable::lookup() const {
  factor::expr::FeatureLookup fl;
  fl.feature = [this](std::string_view code) {
    if (const FeatureCol *c = x.find(code))
      return c->allowed ? factor::expr::FeatureState::Ok : factor::expr::FeatureState::Forbidden;
    // 档.层.列 的层比因子层细 (字段表只收不细于因子层的层)
    const size_t p = code.find('.'), q = p == std::string_view::npos ? p : code.find('.', p + 1);
    if (q != std::string_view::npos)
      for (size_t l = 0; l < factor_level(lv).level; ++l)
        if (code.substr(p + 1, q - p - 1) == features::kLevelToken[l])
          return factor::expr::FeatureState::Finer;
    return factor::expr::FeatureState::Missing;
  };
  fl.label = [this](rule::HoldId hold) { return label_leaf(hold); };
  return fl;
}

std::string FeatureTable::label_leaf(rule::HoldId hold) const {
  if (!y.has(hold))
    return {};
  const Col &c = y.lab[hold].lv;
  return std::string(features::tier_name(c.tier)) + "." + features::kLevelToken[c.level] + "." + feature->meta(c.tier).features[c.level][c.col].code;
}

bool FeatureTable::check_grid(const factor::expr::Expr &e, std::string &err) const {
  const FactorLevel &l = factor_level(lv);
  size_t finest = features::kLevelCount;
  for (const factor::expr::Node &n : e.nodes)
    if (n.op < 0 && !n.target) {
      const FeatureCol *c = x.find(n.feature);
      assert(c && "parse 过的叶须在字段表里");
      finest = std::min(finest, c->level);
    }
  if (finest == features::kLevelCount || finest == l.level) // 无特征叶 (纯生成算子) 随目录层
    return true;
  assert(finest > l.level);
  err = std::string("最细的特征层是 ") + features::kLevelToken[finest] + ", 比因子层 " + l.name + " 粗: 因子层 = 所用特征的最细层, 放到对应层目录";
  return false;
}

factor::expr::Expr FeatureTable::reparse(std::string_view canon) const {
  factor::expr::Expr e;
  std::string err;
  const bool ok = factor::expr::parse(canon, lookup(), eseg(), e, err);
  assert(ok && "已校验的规范串必可再解析");
  (void)ok;
  return e;
}

factor::expr::Expr FeatureTable::reparse_at(std::string_view canon, rule::HoldId hold) const {
  const factor::expr::Expr t = reparse(canon);
  return factor::expr::free_hold(t) ? reparse(factor::expr::bind_hold(t, hold)) : t;
}

FactorLevelId factor_level_of(std::string_view name) {
  for (const FactorLevel &l : kFactorLevels)
    if (l.name == name)
      return l.id;
  assert(false && "name 不是因子层");
  __builtin_unreachable();
}

HoldPts hold_pts(rule::HoldId hold, FactorLevelId lv) {
  const FactorLevel &L = factor_level(lv);
  const bool at_close = close_entry(0, L.geo());
  const std::string price = "次分钟VWAP", close_price = "收盘撮合价", open_price = "开盘撮合价";
  const std::string at = at_close ? "C(T)" : "C(" + std::string(features::level_unit(L.level)) + ")";
  const HoldPoint open{at, at_close ? close_price : price};
  if (hold_kind(hold) == rule::HoldKind::Min)
    return {open, {at + "+" + std::to_string(hold_n(hold)) + "m", price}};
  if (hold_kind(hold) == rule::HoldKind::Close)
    return {open, {"C(T)", close_price}};
  const std::string n = std::to_string(hold_days(hold));
  if (hold_kind(hold) == rule::HoldKind::Open)
    return {open, {"O(T+" + n + ")", open_price}};
  return {open, at_close ? HoldPoint{"C(T+" + n + ")", close_price} : HoldPoint{at + "+" + n + "日 (同刻)", price}};
}

std::string hold_desc(rule::HoldId hold, FactorLevelId lv) {
  const HoldPts p = hold_pts(hold, lv);
  return "开仓: " + p.open.at + " @ " + p.open.price + ", 清仓: " + p.close.at + " @ " + p.close.price;
}

std::vector<std::string> row_clocks(FactorLevelId lv) {
  const factor::Geo g = factor_level(lv).geo();
  std::vector<std::string> out;
  for (int k = 0; k < g.S; ++k)
    out.push_back(base::hm(g.end_clock(k) / 60));
  return out;
}

disk::Key FactorDir::of(std::string_view name) const {
  disk::Key k = key;
  [[maybe_unused]] const bool ok = disk::parse(file, name, k);
  assert(ok && "因子文件名不合布局 (<名>.json)");
  return k;
}

std::vector<disk::Key> FactorDir::weights_of(std::string_view name) const {
  disk::Key k = of(name);
  bool pooled = false; // 基的路径含池段
  for (disk::Node n = file; n != disk::Root; n = disk::def(n).parent)
    pooled = pooled || disk::def(n).seg == disk::Seg::Pool;
  if (!pooled) // 基各池共享: 权重的池段逐池展开
    k.pool.clear();
  return disk::list(weight, k);
}

std::string FactorDir::dir() const { return disk::path(disk::def(file).parent, key).string() + " | " + disk::path(disk::def(weight).parent, key).string(); }

std::vector<std::string> FactorDir::files() const {
  std::vector<std::string> out;
  for (const disk::Key &k : disk::list(file, key))
    out.push_back(disk::name(file, k));
  return out;
}

FactorDir factor_dir_of(const std::string &pool, FactorLevelId lv) { return {.key = {.pool = pool, .level = factor_level(lv).name}}; }

features::PerLib<features::store::Lib> factor_libs(const std::string &pool) {
  features::PerLib<features::store::Lib> libs;
  for (const features::TierId t : features::kTierIds) {
    const features::LibId l = features::lib_id(features::store::pool_id(pool), t);
    libs[l] = features::store::load_lib(l);
  }
  return libs;
}

FeatureTable build_feature_table(const features::Feature &feature, FactorLevelId id) {
  const FactorLevel &lv = factor_level(id);
  FeatureTable t;
  t.lv = t.grid = id;
  t.seg = lv.seg;
  t.feature = &feature;
  for (const features::TierId tier : {features::TierId::Lob, features::TierId::Bar}) {
    for (size_t l = lv.level; l < features::kLevelCount; ++l) {
      if (!features::has_level(tier, l))
        continue;
      const auto &list = feature.meta(tier).features[l];
      const std::string pre = std::string(features::tier_name(tier)) + "." + features::kLevelToken[l] + ".";
      for (size_t i = 0; i < list.size(); ++i) {
        const features::ColMeta &f = list[i];
        t.x.leaves.push_back({{tier, l, static_cast<uint32_t>(i)}, pre + f.code, f.valid_type, f.data_type == features::FeatureDataType::TS || f.data_type == features::FeatureDataType::CS});
        t.x.leaves.back().tf = f.ts_tf;
        const bool fresh = t.x.index.emplace(t.x.leaves.back().code, static_cast<LeafId>(t.x.leaves.size() - 1)).second;
        assert(fresh && "叶名重复");
        (void)fresh;
      }
    }
  }
  const auto own = [&](uint32_t c) { return Col{features::TierId::Bar, lv.level, c}; };                                                                                         // Bar 档网格层本层列
  const auto named = [&](const char *code) { return Col{features::TierId::Bar, lv.level, static_cast<uint32_t>(features::level_col(features::TierId::Bar, lv.level, code))}; }; // Bar 档网格层的列 code
  t.y.ts = named("ts_valid");
  t.y.cs = named("cs_valid");
  // K 线叶: Bar 档 level 层的列 code (缺 = 空); 叶 = 可作因子输入的
  const auto kcol = [&](size_t level, const std::string &code) -> BarCol {
    const auto &list = feature.meta(features::TierId::Bar).features[level];
    for (size_t i = 0; i < list.size(); ++i)
      if (code == list[i].code) {
        const FeatureCol *c = t.x.find(std::string(features::tier_name(features::TierId::Bar)) + "." + features::kLevelToken[level] + "." + code);
        assert(c && "Bar 档不细于网格的列须是叶");
        return {{features::TierId::Bar, level, static_cast<uint32_t>(i)}, c->allowed ? static_cast<LeafId>(c - t.x.leaves.data()) : kNoCol, list[i].ts_tf};
      }
    return {};
  };
  const auto kline = [&](const char *f) { return kcol(lv.level, features::kline_code(lv.level, f)); };
  const auto flow = [&](const char *f) { // 本层式化名, 无则裸名
    const BarCol c = kline(f);
    return c.has() ? c : kcol(lv.level, f);
  };
  t.b[Bar::Open] = kline("open"), t.b[Bar::High] = kline("high"), t.b[Bar::Low] = kline("low"), t.b[Bar::Close] = kline("close");
  t.b[Bar::Volume] = flow("volume"), t.b[Bar::Amount] = flow("amount");
  t.b[Bar::PreClose] = kcol(features::L_1day, "pre_close"), t.b[Bar::LimUp] = kcol(features::L_1day, "lim_up"), t.b[Bar::LimDn] = kcol(features::L_1day, "lim_dn");
  t.b[Bar::Ind] = kcol(features::L_1day, "ind_l1"), t.b[Bar::Shares] = kcol(features::L_1day, "total_shares");
  for (const Bar k : {Bar::Open, Bar::High, Bar::Low, Bar::Close, Bar::PreClose})
    assert(t.b[k].has() && "开高低收 / 前收须在字段表");
  t.y.entry = named("lb_entry_ok");
  // 档 tier 网格层的列 code 的下标; 无 → −1
  const auto find = [&](features::TierId tier, const std::string &code) {
    const auto &list = feature.meta(tier).features[lv.level];
    for (size_t i = 0; i < list.size(); ++i)
      if (code == list[i].code)
        return static_cast<int>(i);
    return -1;
  };
  // 标签: 本层合法的持有期 (hold_ok) 恰是落了列的 (字段表 HOLDS_AT_<LVL> 与之一致); 名义列只偏移型
  for (int i = 0; i < rule::kHoldCount; ++i) {
    const rule::HoldId h = static_cast<rule::HoldId>(i);
    const std::string tok(hold_token(h));
    const int lv_col = find(features::TierId::Bar, "lb_" + tok);
    assert((lv_col >= 0) == hold_ok(h, lv.geo()) && "本层的标签列与持有期合法性不符 (HOLDS_AT_<LVL> ⇄ hold_ok)");
    if (lv_col < 0)
      continue;
    t.y.holds = t.y.holds.with(h);
    t.y.lab[h].lv = own(static_cast<uint32_t>(lv_col));
    t.y.lab[h].nv = hold_offset(h) ? named(("lb_nom_" + tok).c_str()) : own(kNoCol);
    const auto it = t.x.index.find(t.label_leaf(h));
    assert(it != t.x.index.end() && "做多标签列须是本层叶");
    t.x.leaves[it->second].target = true;
  }
  assert(t.y.holds.n > 0 && "本层无合法持有期");
  // 成本模型的两半: 标签库 (Bar) 的 L_1day 列 (装载按前一交易日读, 各层同) ⇄ L_1min 列 (读计划 level_asof 投影到本层行: 分钟各层 = 行末分钟, 日层 = 收盘行)
  const std::vector<size_t> cd = features::level_cols(features::TierId::Bar, features::L_1day, cost::kDayCols), cr = features::level_cols(features::TierId::Bar, features::L_1min, cost::kRowCols);
  for (size_t i = 0; i < cost::kDayN; ++i)
    t.y.cost_day[i] = {features::TierId::Bar, features::L_1day, static_cast<uint32_t>(cd[i])};
  for (size_t i = 0; i < cost::kRowN; ++i)
    t.y.cost_row[i] = {features::TierId::Bar, features::L_1min, static_cast<uint32_t>(cr[i])};
  return t;
}

namespace {

// 列 (档, 层, 列) 的来源键: 同一个量在各层的采样同键 (提频认兄弟列) — TS = 档:节点.口 ⇄ CS = 截面法 (源列的来源键); 别的空
std::string origin_of(const features::Feature &feature, features::TierId tier, size_t level, size_t col) {
  const features::ColMeta &m = feature.meta(tier).features[level][col];
  if (m.data_type == features::FeatureDataType::TS)
    return std::string(features::tier_name(tier)) + ":" + m.node + "." + m.port;
  if (m.data_type != features::FeatureDataType::CS)
    return {};
  const std::string s = origin_of(feature, m.src_tier, m.src_level, m.src_col);
  return s.empty() ? s : "cs" + std::to_string(static_cast<int>(m.cs_tf)) + "," + std::to_string(static_cast<int>(m.cs_method)) + "(" + s + ")";
}
// 因子层 level 本层列 col 的兄弟列: 同档、网格层与 level 之间最细的一层里同源的列; 无 → 空
Col sibling_of(const features::Feature &feature, features::TierId tier, size_t level, size_t col) {
  const std::string key = origin_of(feature, tier, level, col);
  if (key.empty())
    return {};
  for (size_t l = factor_level(kLiveLevel).level; l < level; ++l) {
    if (!features::has_level(tier, l))
      continue;
    const auto &list = feature.meta(tier).features[l];
    for (size_t i = 0; i < list.size(); ++i)
      if (origin_of(feature, tier, l, i) == key)
        return {tier, l, static_cast<uint32_t>(i)};
  }
  return {};
}

// 层 lv (P > 1) 的提频表 (【提频】): live 档的表 (网格 / 门控 / 标签 / 成本 / K 线) 换上 lv 表的叶 + 网格层标签 (回归目标); lv 本层盘中叶按来源标提频
FeatureTable build_lift_table(const features::Feature &feature, FactorLevelId lv) {
  assert(!factor_level(lv).live);
  FeatureTable t = build_feature_table(feature, kLiveLevel);
  FeatureTable s = build_feature_table(feature, lv);
  t.lv = lv;
  t.lift = factor::lift_of(factor_level(lv).geo());
  assert(t.lift.P > 1);
  std::vector<FeatureCol> targets; // 网格层的做多标签 (回归目标)
  for (const FeatureCol &c : t.x.leaves)
    if (c.target)
      targets.push_back(c);
  t.x = std::move(s.x);
  for (FeatureCol &c : t.x.leaves)
    c.target = false; // 因子层的标签不是提频表的目标
  for (FeatureCol &c : targets) {
    const bool fresh = t.x.index.emplace(c.code, static_cast<LeafId>(t.x.leaves.size())).second;
    assert(fresh && "网格层标签与因子层的叶重名");
    (void)fresh;
    t.x.leaves.push_back(std::move(c));
  }
  for (BarCol &k : t.b.at) // K 线叶号指 live 档的叶; 提频表的叶是因子层的
    k.leaf = kNoCol;
  const size_t level = factor_level(lv).level;
  const features::Trigger beat = features::beat_of(level);
  for (FeatureCol &c : t.x.leaves) {
    if (c.level != level || features::level_info(c.tier, level).fields[c.col].settle)
      continue;
    const features::ColMeta &m = feature.meta(c.tier).features[level][c.col];
    if (m.merge != features::Merge::None) {
      c.merge = m.merge, c.adj = m.adj;
      continue;
    }
    if (m.data_type == features::FeatureDataType::TS && m.beat >= beat) // 本层节拍的递推节点: 持有前值
      continue;
    c.sib = sibling_of(feature, c.tier, level, c.col);
    if (c.sib.has())
      c.sib_tf = feature.meta(c.tier).features[c.sib.level][c.sib.col].ts_tf;
  }
  return t;
}

struct TableShelf {
  std::mutex mu;
  PerFactorLevel<std::shared_ptr<const FeatureTable>> v, lift;
};
TableShelf &shelf() {
  static base::Epochal<TableShelf> s;
  return s.get();
}

} // namespace

std::shared_ptr<const FeatureTable> table_of(const features::Feature &feature, FactorLevelId lv) {
  TableShelf &s = shelf();
  std::lock_guard<std::mutex> lock(s.mu);
  if (!s.v[lv])
    s.v[lv] = std::make_shared<FeatureTable>(build_feature_table(feature, lv));
  return s.v[lv];
}

std::shared_ptr<const FeatureTable> lift_of(const features::Feature &feature, FactorLevelId lv) {
  if (factor::lift_of(factor_level(lv).geo()).P == 1) // 因子层即网格层: 提频表就是原层表
    return table_of(feature, lv);
  TableShelf &s = shelf();
  std::lock_guard<std::mutex> lock(s.mu);
  if (!s.lift[lv])
    s.lift[lv] = std::make_shared<FeatureTable>(build_lift_table(feature, lv));
  return s.lift[lv];
}

bool lift_parse(const FeatureTable &lt, std::string_view src, factor::expr::Expr &e, std::string &err) { return factor::expr::parse(src, lt.lookup(), lt.eseg(), e, err); }

bool make_factor_scope(bool axis_ready, const rule::CostSpec &cost, std::shared_ptr<const FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorScope &sc) {
  assert(ft && years >= 0);
  const FactorLevelId lv = ft->lv;
  sc = FactorScope{};
  sc.lv = lv;
  sc.pool = pool;
  sc.dir = factor_dir_of(pool, lv);
  sc.ft = std::move(ft);
  sc.years = years;
  sc.cost = cost;
  sc.gpu = gpu;
  if (!axis_ready)
    return false; // 资产轴未就绪 (数据库未扫), 读不了特征库
  sc.libs = factor_libs(pool);
  return sc.libs[label_lib(features::store::pool_id(pool))].ready(); // 标签库未建 → false; 叶所在库未建由评估域报 (span_of)
}

FactorScope lift_scope(const FactorScope &sc, FactorLevelId lv) {
  assert(factor_level(sc.lv).live && "提频作用域从 live 档换");
  FactorScope s = sc;
  s.lv = lv;
  s.ft = lift_of(*sc.ft->feature, lv);
  return s;
}

namespace {
std::mutex g_caps_mu;
std::map<std::pair<std::string, std::string>, int> g_caps;
} // namespace

void cap_years(const std::string &pool, const std::string &table, int years) {
  assert(years >= 1);
  std::lock_guard<std::mutex> lock(g_caps_mu);
  const auto [it, fresh] = g_caps.try_emplace({pool, table}, years);
  if (!fresh)
    it->second = std::min(it->second, years);
}

int year_cap(const std::string &pool, FactorLevelId lv) {
  std::lock_guard<std::mutex> lock(g_caps_mu);
  const auto cap = [&](const std::string &table) {
    const auto it = g_caps.find({pool, table});
    return it == g_caps.end() ? 0 : it->second;
  };
  if (!factor_level(lv).live)
    return cap(factor_level(lv).name);
  int m = 0;
  for (const FactorLevel &l : kFactorLevels)
    if (const int c = l.live                            ? 0
                      : factor::lift_of(l.geo()).P == 1 ? cap(l.name)
                                                        : cap(std::string(factor_level(kLiveLevel).name) + "." + l.name);
        c > 0)
      m = m > 0 ? std::min(m, c) : c;
  return m;
}

} // namespace alpha::factors