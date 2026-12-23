#include "alpha/engine/factors/model/Table.hpp"
#include "features/engine/schema/Meta.hpp"
#include "lib/base/thread/Epoch.hpp"
#include "lib/factor/expr/Expr.hpp"
#include <algorithm>
#include <cassert>
#include <cstdio>
#include <mutex>
#include <utility>

namespace alpha::factors {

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

factor::expr::FeatureLookup FeatureTable::lookup() const {
  factor::expr::FeatureLookup fl;
  fl.feature = [this](std::string_view code) {
    if (const FeatureCol *c = x.find(code))
      return c->allowed ? factor::expr::FeatureState::Ok : factor::expr::FeatureState::Forbidden;
    // 档.层.列 的层比网格细 (字段表只收不细于网格的层)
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
  return std::string(features::tier_name(c.tier)) + "." + features::kLevelToken[c.level] + "." + features::meta::features(c.tier, c.level)[c.col].code;
}

void XCols::Use::add(const FeatureCol &c) {
  assert(c.allowed || c.target);
  if (c.target) {
    if (!target)
      target = &c;
    return;
  }
  finest = std::min(finest, c.level);
  if (!lob && c.tier == features::TierId::Lob)
    lob = &c;
}

XCols::Use XCols::use(const factor::expr::Expr &e) const {
  Use out;
  for (const factor::expr::Node &n : e.nodes)
    if (n.op < 0) {
      const FeatureCol *c = find(n.feature);
      assert(c);
      out.add(*c);
    }
  return out;
}

bool FeatureTable::parse_template(std::string_view src, factor::expr::Expr &e, factor::stat::Frame &frame, std::string &err) const {
  return factor::expr::parse(src, lookup(), seg, e, err) && factor::expr::tmpl_ok(e, err) && check_root(e, frame, err);
}

bool FeatureTable::parse_value(std::string_view src, factor::expr::Expr &e, std::string &err) const {
  if (!factor::expr::parse(src, lookup(), seg, e, err))
    return false;
  if (!e.is_template())
    return true;
  err = "含自由参数 (裸 d / k / k2 / h / w): 具体式须写数字，h 写持有期 token，w 写 [数字, ...]";
  return false;
}

bool FeatureTable::check_root(const factor::expr::Expr &e, factor::stat::Frame &frame, std::string &err) const {
  if (!factor::expr::root_frame(e, seg, frame, err))
    return false;
  const FactorLevel &l = factor_level(lv);
  const size_t finest = x.use(e).finest;
  if (finest == features::kLevelCount || finest == l.level) // 无特征叶 (纯生成算子) 随目录层
    return true;
  assert(finest > l.level);
  err = std::string("最细的特征层是 ") + features::kLevelToken[finest] + ", 比因子层 " + l.name + " 粗: 因子层 = 所用特征的最细层, 放到对应层目录";
  return false;
}

factor::expr::Expr FeatureTable::reparse(std::string_view canon) const {
  factor::expr::Expr e;
  std::string err;
  const bool ok = factor::expr::parse(canon, lookup(), seg, e, err);
  assert(ok && "已校验的规范串必可再解析");
  (void)ok;
  return e;
}

namespace {

// LB 列按协议表 (lib/rule/Label.hpp) 拼名定位: Bar 档 lb_<token> / lb_nom_<token> 标签 + lb_entry_ok
FeatureTable build_feature_table(FactorLevelId id) {
  const FactorLevel &lv = factor_level(id);
  FeatureTable t;
  t.lv = id;
  t.seg = lv.seg;
  for (const features::TierId tier : features::kTierIds) {
    for (size_t l = lv.level; l < features::kLevelCount; ++l) {
      if (!features::has_level(tier, l))
        continue;
      const auto list = features::meta::features(tier, l);
      const std::string pre = std::string(features::tier_name(tier)) + "." + features::kLevelToken[l] + ".";
      for (size_t i = 0; i < list.size(); ++i) {
        const features::ColMeta &f = list[i];
        t.x.leaves.push_back({{tier, l, static_cast<uint32_t>(i)}, pre + f.code, f.valid_type, f.data_type == features::FeatureDataType::TS || f.data_type == features::FeatureDataType::CS});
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
    const auto list = features::meta::features(features::TierId::Bar, level);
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
    const auto list = features::meta::features(tier, lv.level);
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

struct TableShelf {
  std::mutex mu;
  PerFactorLevel<std::shared_ptr<const FeatureTable>> v;
};
} // namespace

std::shared_ptr<const FeatureTable> table_of(FactorLevelId lv) {
  static base::Epochal<TableShelf> shelf;
  auto &[mu, v] = shelf.get();
  std::lock_guard<std::mutex> lock(mu);
  if (!v[lv])
    v[lv] = std::make_shared<FeatureTable>(build_feature_table(lv));
  return v[lv];
}

} // namespace alpha::factors
