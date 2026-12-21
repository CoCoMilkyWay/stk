// File — include 因子契约头 (Expr → Contract.hpp: isfinite), CMake 列入 MATH_PRECISE 源.
#include "alpha/engine/File.hpp"

#include "alpha/engine/StatJson.hpp"
#include "factor/expr/Dag.hpp"  // build (n_features / n_slots 列)
#include "factor/stat/Book.hpp" // pnl (live 档入选的缓冲本净多头)

#include "nlohmann/json.hpp"
#include "utfcpp/utf8.hpp"

#include <algorithm>
#include <cassert>
#include <iterator>
#include <optional>
#include <string_view>
#include <utility>

namespace alpha::engine {

// 一档的头 (档 = 键, 不在头里): 搜时的评估期 (清单两向, disk/Json.hpp)
template <class Ar>
void io(Ar &ar, SearchMark &m) {
  disk::ymd(ar, "start_date", m.start_date);
  disk::ymd(ar, "end_date", m.end_date);
  ar("days", m.days);
}

namespace {

using json = nlohmann::json;
using ojson = nlohmann::ordered_json;

// 嵌套高度: 标量 0, 容器 = 1 + 子之最
int height(const ojson &j) {
  int h = 0;
  if (j.is_structured())
    for (const ojson &c : j)
      h = std::max(h, height(c));
  return j.is_structured() ? h + 1 : 0;
}
// 因子文件排版 (给人看, 合法 JSON; 键序 = 写入序): 根与高度 > 2 的容器一子一行, 其余一行
std::string dump(const ojson &j, int ind = 0) {
  if (ind > 0 && height(j) <= 2)
    return j.dump();
  const bool obj = j.is_object();
  std::string s(1, obj ? '{' : '[');
  for (auto it = j.begin(); it != j.end(); ++it)
    s += (it == j.begin() ? "\n" : ",\n") + std::string(ind + 1, ' ') + (obj ? ojson(it.key()).dump() + ": " : "") + dump(*it, ind + 1);
  return s + "\n" + std::string(ind, ' ') + (obj ? '}' : ']');
}

// type 键 (收益口径 token) → Ret; 缺 / 不合 → false (J = json / ordered_json)
template <class J>
bool json_ret(const J &o, factor::stat::Ret &r) {
  const auto it = o.find("type");
  if (it == o.end() || !it->is_string())
    return false;
  for (const factor::stat::Ret x : {factor::stat::Ret::Excess, factor::stat::Ret::Abs})
    if (it->template get_ref<const std::string &>() == factor::stat::ret_token(x)) {
      r = x;
      return true;
    }
  return false;
}

// 人写的基读回: 不在 / 非 JSON / 顶层不是对象 → discarded / 非对象 (人随时改删, 由调用方判)
ojson read_json(const FactorDir &dir, std::string_view file) {
  const std::optional<std::string> text = disk::hand(dir.file, dir.of(file));
  return text ? ojson::parse(*text, nullptr, /*allow_exceptions=*/false) : ojson(ojson::value_t::discarded);
}

void write_json(const FactorDir &dir, std::string_view file, const ojson &j) { disk::write(dir.file, dir.of(file), dump(j) + "\n"); }

// 基 file 在各池的权重全部作废 (模板 / 收益口径换了, 或基删了)
void drop_weights(const FactorDir &dir, std::string_view file) {
  for (const disk::Key &k : dir.weights_of(file))
    disk::remove(dir.weight, k);
}

constexpr const char *kTmplNeg = "模板不带方向 (前导 -): 方向由 Search 定, 写进权重";

// 模板源串 → 规范串 (parse + 参数全交 Search + 无方向 + 格点 + root_frame 过); 不合法 → false + err
bool parse_template(const FeatureTable &features, std::string_view src, factor::expr::Expr &e, std::string &err) {
  factor::stat::Frame fr;
  if (!factor::expr::parse(src, features.lookup(), features.seg, e, err) || !factor::expr::tmpl_ok(e, err))
    return false;
  if (e.neg) {
    err = kTmplNeg;
    return false;
  }
  return features.check_grid(e, err) && factor::expr::root_frame(e, features.seg, fr, err);
}

} // namespace

// ============================================================================
// 名字 / 目标
// ============================================================================

bool valid_factor_name(std::string_view name) {
  if (name.empty() || name.size() > 64)
    return false;
  for (char c : name)
    if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'))
      return false;
  return true;
}

bool valid_factor_name_cn(std::string_view name) {
  if (name.empty() || !utf8::is_valid(name.begin(), name.end()))
    return false;
  int n = 0;
  for (auto it = name.begin(); it != name.end(); ++n) {
    const utf8::utfchar32_t cp = utf8::next(it, name.end());
    const bool cjk = cp >= 0x4E00 && cp <= 0x9FFF;
    const bool ascii = (cp >= 'a' && cp <= 'z') || (cp >= 'A' && cp <= 'Z') || (cp >= '0' && cp <= '9') || cp == '#';
    if (!cjk && !ascii)
      return false;
  }
  return n <= 10;
}

const factor::stat::Roll *roll_of(const EvalStat &st, rule::HoldId hold) {
  const factor::stat::HoldStat *h = st.find_hold(hold);
  if (!h)
    return nullptr;
  const factor::stat::Roll &x = st.roll_of(*h);
  return x.ok() ? &x : nullptr;
}

rule::Holds unsearched(const FactorRow &r, rule::Holds hd) {
  rule::Holds out;
  if (!searchable(r))
    return out;
  for (int i = 0; i < hd.n; ++i)
    if (std::none_of(r.searched.begin(), r.searched.end(), [&](const SearchMark &m) { return m.hold == hd.k[i]; }))
      out = out.with(hd.k[i]);
  return out;
}

// ============================================================================
// Factor: 读 load_factor ⇄ 写 save_factor; 行 rows_of
// ============================================================================

const FactorHold *Factor::find(rule::HoldId h) const {
  const auto it = std::ranges::find(holds, h, [](const FactorHold &x) { return x.mark.hold; });
  return it != holds.end() ? &*it : nullptr;
}

Factor load_factor(const FactorDir &dir, std::string_view file, const FeatureTable &ft) {
  const factor::expr::FeatureLookup fl = ft.lookup();
  Factor f;
  f.lv = ft.lv;
  f.file = std::string(file);
  f.name_en = dir.of(file).name;
  const ojson j = read_json(dir, file);
  if (j.is_discarded() || !j.is_object()) {
    f.error = "文件不在 / JSON 解析失败 / 顶层不是对象";
    return f;
  }
  if (const auto it = j.find("note"); it != j.end() && it->is_string())
    f.note = it->get<std::string>();
  if (const auto it = j.find("name_cn"); it != j.end() && it->is_string())
    f.name_cn = it->get<std::string>();
  if (!valid_factor_name_cn(f.name_cn)) {
    f.error = "缺 name_cn 键或值不合 (汉字 / ASCII 字母数字 / #, 1..10 字)";
    return f;
  }
  const auto eit = j.find("expr");
  if (eit == j.end() || !eit->is_string()) {
    f.error = "缺 expr 键或不是字串";
    return f;
  }
  f.expr_raw = eit->get<std::string>();
  if (!json_ret(j, f.ret)) {
    f.error = "缺 type 键或值不合 (excess | absolute)";
    return f;
  }
  factor::expr::Expr t; // 模板
  if (!factor::expr::parse(f.expr_raw, fl, ft.seg, t, f.error) || !factor::expr::tmpl_ok(t, f.error) || !ft.check_grid(t, f.error))
    return f;
  if (t.neg) {
    f.error = kTmplNeg;
    return f;
  }
  f.tmpl = t.canon; // 表里显示规范串, 便于看根
  if (!factor::expr::root_frame(t, ft.seg, f.frame, f.error))
    return f;
  // 本池权重: 对得上基 (tmpl 按现行写法重解析后与基模板同一规范串 ∧ type = 基收益口径) 才用; 对不上 = 孤儿 (基的模板 / 口径换过), 同读不回 (按布局表处置: 删); 皆无权重.
  //   本层标签档逐档 (档序) 取头; 带 expr 的档核是模板的实例, 再取 stat
  if (!disk::load(dir.weight, dir.of(file), [&](const std::string &text) {
        const json wj = json::parse(text);
        const auto it = wj.find("tmpl");
        factor::stat::Ret r = factor::stat::Ret::Excess;
        disk::need(wj.is_object() && it != wj.end() && it->is_string() && json_ret(wj, r), "权重: 缺 tmpl / type");
        factor::expr::Expr wt;
        std::string err;
        disk::need(factor::expr::parse(it->get<std::string>(), fl, ft.seg, wt, err) && wt.canon == t.canon && r == f.ret, "权重: 与基的模板 / 收益口径对不上 (孤儿)");
        const auto run = wj.find("run");
        const auto hs = wj.find("holds");
        for (int i = 0; hs != wj.end() && i < ft.y.holds.n; ++i) {
          SearchMark mk{.hold = ft.y.holds.k[i]};
          const auto x = hs->find(std::string(hold_token(mk.hold)));
          if (x == hs->end())
            continue;
          disk::json_to(*x, mk);
          FactorHold &h = f.holds.emplace_back(FactorHold{.mark = mk});
          const auto e = x->find("expr");
          if (e == x->end() || !e->is_string())
            continue;
          h.expr = e->get<std::string>();
          const std::string at = "holds." + std::string(hold_token(mk.hold));
          factor::expr::Expr w;
          if (!factor::expr::parse(h.expr, fl, ft.seg, w, h.error)) {
            h.error = at + ": " + h.error;
            continue;
          }
          if (!factor::expr::instance_of(ft.reparse_at(t.canon, mk.hold), w)) {
            h.error = at + " 不是模板的实例 (结构 / 固定参数须同模板, 自由参数须落值; 自由 h 落为该档)";
            continue;
          }
          h.expr = w.canon;
          // stat / peak 是派生数据: 作用域版本不符 → 忽略 (不算 BROKEN, 下次 Run 覆盖)
          for (const auto &[key, dst] : {std::pair{"stat", &h.stat}, std::pair{"peak", &h.peak}})
            if (EvalStat st; run != wj.end() && x->contains(key) && load_eval(*run, x->at(key), ft.seg, st))
              *dst = std::move(st);
        }
        return true;
      }))
    f.holds.clear();
  return f;
}

void save_factor(const FactorDir &dir, const Factor &f) {
  assert(!f.tmpl.empty() && "只有模板解析过的因子有权重");
  ojson hs = ojson::object(), run;
  for (const FactorHold &h : f.holds) {
    ojson o = disk::json_of(h.mark);
    if (!h.expr.empty())
      o["expr"] = h.expr;
    for (const auto &[key, st] : {std::pair{"stat", &h.stat}, std::pair{"peak", &h.peak}})
      if (*st) {
        const ojson r = disk::json_of((*st)->scope);
        assert((run.is_null() || run == r) && "各档 stat / peak 同一作用域");
        run = r;
        o[key] = disk::json_of(**st);
      }
    hs[std::string(hold_token(h.mark.hold))] = std::move(o);
  }
  ojson o;
  o["tmpl"] = f.tmpl;
  o["type"] = factor::stat::ret_token(f.ret);
  if (!run.is_null())
    o["run"] = std::move(run);
  o["holds"] = std::move(hs);
  disk::write(dir.weight, dir.of(f.file), dump(o) + "\n");
}

void rows_of(const Factor &f, const FeatureTable &ft, std::vector<FactorRow> &out) {
  FactorRow r;
  r.lv = f.lv, r.file = f.file, r.name_en = f.name_en, r.name_cn = f.name_cn;
  r.ret = f.ret, r.frame = f.frame;
  r.expr_raw = f.expr_raw, r.tmpl = f.tmpl, r.note = f.note, r.error = f.error;
  for (const FactorHold &h : f.holds)
    r.searched.push_back(h.mark);
  const auto emit = [&](FactorRow &&x) {
    x.key = row_key(x.file, x.hold_src);
    out.push_back(std::move(x));
  };
  bool any = false;
  const bool tm = timed(f.frame, ft.seg);
  for (const FactorHold &h : f.holds) {
    if (h.expr.empty())
      continue;
    any = true;
    FactorRow w = r;
    w.hold_src = h.mark.hold;
    w.error = h.error.empty() ? h.fail : h.error;
    if (w.error.empty()) {
      const factor::expr::Expr e = ft.reparse(h.expr);
      const factor::Dag d = factor::build(e);
      w.expr = h.expr;
      w.n_ops = e.n_ops, w.n_features = static_cast<int>(d.features.size()), w.n_slots = d.n_slots;
      if (const std::optional<EvalStat> &st = tm ? h.peak : h.stat)
        static_cast<EvalStat &>(w) = *st, w.has_stat = true;
    }
    emit(std::move(w));
  }
  if (!any) // 未搜索 / 无权重
    emit(std::move(r));
}

// ============================================================================
// 写: 构建器 Add / Update / Delete / set_factor_type
// ============================================================================

std::string add_factor_file(const FactorDir &dir, const FeatureTable &features, std::string_view name, std::string_view name_cn,
                            std::string_view expr_src, std::string_view note, std::string &err) {
  assert(valid_factor_name(name) && valid_factor_name_cn(name_cn));
  factor::expr::Expr e;
  if (!parse_template(features, expr_src, e, err))
    return "";
  const std::string file = std::string(name) + ".json";
  if (disk::exists(dir.file, dir.of(file))) {
    err = "已存在 " + file;
    return "";
  }
  ojson j;
  j["type"] = factor::stat::ret_token(factor::stat::Ret::Excess);
  j["name_cn"] = std::string(name_cn);
  j["expr"] = e.canon;
  if (!note.empty())
    j["note"] = std::string(note);
  write_json(dir, file, j);
  return file;
}

std::string update_factor_file(const FactorDir &dir, const FeatureTable &features, std::string_view file, std::string_view new_name,
                               std::string_view name_cn, std::string_view expr_src, std::string_view note, std::string &err) {
  assert(valid_factor_name(new_name) && valid_factor_name_cn(name_cn));
  factor::expr::Expr e;
  if (!parse_template(features, expr_src, e, err))
    return "";
  const std::string new_file = std::string(new_name) + ".json";
  if (!disk::exists(dir.file, dir.of(file))) {
    err = "已不在 " + std::string(file);
    return "";
  }
  if (new_file != file && disk::exists(dir.file, dir.of(new_file))) {
    err = "已存在 " + new_file;
    return "";
  }
  // 原文件可能是 BROKEN (非 JSON / 非对象): 那就从空对象重建; 否则保留人加的其他键
  ojson j = read_json(dir, file);
  if (!j.is_object())
    j = ojson::object();
  if (factor::stat::Ret r; !json_ret(j, r))
    j["type"] = factor::stat::ret_token(factor::stat::Ret::Excess);
  j["name_cn"] = std::string(name_cn);
  bool expr_changed = true; // 按规范串比 (文件原串可能是非规范写法)
  if (const auto old_expr = j.find("expr"); old_expr != j.end() && old_expr->is_string()) {
    factor::expr::Expr old_e;
    std::string old_err;
    if (factor::expr::parse(old_expr->get<std::string>(), features.lookup(), features.seg, old_e, old_err))
      expr_changed = old_e.canon != e.canon;
  }
  j["expr"] = e.canon;
  if (note.empty())
    j.erase("note");
  else
    j["note"] = std::string(note);
  if (expr_changed) // 各池的旧权重 / 搜索结局是别的模板的
    drop_weights(dir, file);
  write_json(dir, file, j);
  if (new_file != file) {
    disk::rename(dir.file, dir.of(file), dir.of(new_file));
    for (const disk::Key &k : dir.weights_of(file)) { // 各池权重随基改名
      disk::Key to = k;
      to.name = dir.of(new_file).name;
      disk::remove(dir.weight, to);
      disk::rename(dir.weight, k, to);
    }
  }
  return new_file;
}

void delete_factor_file(const FactorDir &dir, std::string_view file) {
  drop_weights(dir, file);
  disk::remove(dir.file, dir.of(file));
}

void set_factor_type(const FactorDir &dir, std::string_view file, factor::stat::Ret ret) {
  ojson j = read_json(dir, file);
  if (!j.is_object()) // 人刚改坏 / 删掉: 不动它 (下次扫描报 BROKEN)
    return;
  j["type"] = factor::stat::ret_token(ret);
  drop_weights(dir, file);
  write_json(dir, file, j);
}

void prune_factor_dir(const FactorDir &dir) {
  for (const disk::Node n : {dir.weight, dir.log})
    for (const disk::Key &k : disk::list(n, dir.key))
      if (!disk::exists(dir.file, k))
        disk::remove(n, k);
}

// ============================================================================
// 层汇总 ⇄ live 档
// ============================================================================

namespace {

// 持有期 h (e.hold[] 之一) 的调仓缓冲本里 (日均持仓 ≥ kBufMinHold) 最优的满仓年化净多头 (同因子表 buf~); 有效行 < 3 / 无有效本 → 空
std::optional<double> buf_best_net(const EvalStat &e, const factor::stat::HoldStat &h, const rule::Fee &fee, rule::AmountId amount) {
  std::optional<double> best;
  if (h.n < 3)
    return best;
  const BufStat &b = e.buf_of(h);
  for (int r = 0; r < factor::stat::kBufRowN; ++r)
    for (int n = 0; n < factor::stat::kBufs; ++n)
      if (b.hold[r][n] >= kBufMinHold) {
        const double v = factor::stat::pnl(h, factor::stat::per_period(h, b.ret[r][n]), b.flow[r][n], amount, fee).ann();
        best = best ? std::max(*best, v) : v;
      }
  return best;
}

} // namespace

LevelScan scan_levels(const features::Feature &feature, const std::string &pool, const rule::Fee &fee, rule::AmountId amount) {
  LevelScan out;
  const FeatureTable &grid = *table_of(feature, kLiveLevel);
  for (const FactorLevel &l : kFactorLevels) {
    if (l.live)
      continue;
    const FeatureTable &ft = *table_of(feature, l.id);
    const FactorDir dir = factor_dir_of(pool, l.id);
    std::vector<Factor> picks; // 本层过线的 (层搜全才收)
    for (const std::string &file : dir.files()) {
      const Factor b = load_factor(dir, file, ft);
      if (std::any_of(ft.y.holds.k, ft.y.holds.k + ft.y.holds.n, [&](rule::HoldId h) { return !b.find(h); })) {
        ++out.unsearched[l.id];
        continue;
      }
      if (!liftable(l.id))
        continue;
      Factor f;
      const bool tm = timed(b.frame, ft.seg);
      for (const FactorHold &w : b.holds) {
        const std::optional<EvalStat> &st = tm ? w.peak : w.stat;
        const factor::stat::HoldStat *hs = w.weighted() && st && grid.y.has(w.mark.hold) ? st->find_hold(w.mark.hold) : nullptr;
        if (hs && hs->n >= 3 && hs->mono > kLiveMono && buf_best_net(*st, *hs, fee, amount) > kLiveBuf)
          f.holds.push_back({.mark = w.mark, .expr = w.expr});
      }
      if (f.holds.empty())
        continue;
      f.lv = l.id, f.file = std::string(l.name) + "/" + file;
      f.name_en = b.name_en, f.name_cn = b.name_cn, f.ret = b.ret, f.frame = b.frame, f.expr_raw = b.expr_raw, f.tmpl = b.tmpl, f.note = b.note;
      const FeatureTable &lt = *lift_of(feature, l.id);
      std::string err;
      if (factor::expr::Expr t; !lift_parse(lt, f.tmpl, t, err))
        f.error = "提频: " + err;
      for (FactorHold &h : f.holds)
        if (factor::expr::Expr x; !f.error.empty())
          h.error = f.error;
        else if (!lift_parse(lt, h.expr, x, err))
          h.error = "提频: " + err;
      picks.push_back(std::move(f));
    }
    if (out.unsearched[l.id] == 0)
      std::ranges::move(picks, std::back_inserter(out.live));
  }
  return out;
}

} // namespace alpha::engine
