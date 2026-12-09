// File — 见头文件. include 因子契约头 (Expr → Contract.hpp: isfinite), CMake 列入 MATH_PRECISE 源.
#include "gui/engine/File.hpp"

#include "factor/Dag.hpp"           // build (n_feats / n_slots 列)
#include "factor/Search/Config.hpp" // search_hold
#include "gui/engine/StatJson.hpp"

#include "nlohmann/json.hpp"
#include "utfcpp/utf8.hpp"

#include <algorithm>
#include <cassert>
#include <string_view>
#include <utility>

namespace GUI::Engine {

namespace {

using json = nlohmann::json;
using ojson = nlohmann::ordered_json;

// 一档的 stat: 标量 (valid_pct / rank_pct / eval_ms) 首行, 其余结构值各一行, turn / buf 每持有期一行
std::string stat_block(const ojson &st) {
  std::string head, body;
  for (auto it = st.begin(); it != st.end(); ++it) {
    const ojson &v = it.value();
    const std::string kv = ojson(it.key()).dump() + ":";
    if ((it.key() == "turn" || it.key() == "buf") && v.is_array() && !v.empty()) {
      body += ",\n    " + kv + "[";
      for (size_t c = 0; c < v.size(); ++c)
        body += "\n     " + v[c].dump() + (c + 1 < v.size() ? "," : "");
      body += "]";
    } else if (v.is_structured()) {
      body += ",\n    " + kv + v.dump();
    } else {
      head += (head.empty() ? "" : ",") + kv + v.dump();
    }
  }
  assert(!head.empty() && "eval_json 恒以标量起头");
  return "{" + head + body + "}";
}

// 本池权重的 holds: 一档一块 = 头 (评估期 + expr) 一行 [+ stat 块]
std::string holds_block(const ojson &hs) {
  std::string s = "{";
  for (auto it = hs.begin(); it != hs.end(); ++it) {
    ojson head = it.value();
    head.erase("stat");
    std::string h = head.dump();
    if (const auto st = it->find("stat"); st != it->end())
      h.insert(h.size() - 1, ",\n   \"stat\": " + stat_block(*st));
    s += std::string(it == hs.begin() ? "\n  " : ",\n  ") + ojson(it.key()).dump() + ": " + h;
  }
  return s + (hs.empty() ? "}" : "\n }");
}

// 因子文件排版 (给人看, 合法 JSON): 顶层一键一行 (键序 = 写入序), holds 一档一块
std::string format_json(const ojson &j) {
  assert(j.is_object());
  std::string out = "{";
  for (auto it = j.begin(); it != j.end(); ++it)
    out += std::string(it == j.begin() ? "\n " : ",\n ") + ojson(it.key()).dump() + ": " + (it.key() == "holds" ? holds_block(*it) : it->dump());
  return out + "\n}\n";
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

// 一档的头 ↔ SearchMark (档 = 键, 不在头里)
ojson mark_json(const SearchMark &mk) {
  ojson o;
  o["start_date"] = misc::dash(mk.start_date);
  o["end_date"] = misc::dash(mk.end_date);
  o["days"] = mk.days;
  return o;
}

// mark_json 的逆 (mk.hold 由调用方定): 不合 → false (派生数据, 略去即可, 下次 Search 覆盖)
bool load_mark(const json &o, SearchMark &mk) {
  if (!o.is_object() || !json_int(o, "days", mk.days))
    return false;
  const auto ymd = [&](const char *key, misc::Ymd &out) {
    const auto it = o.find(key);
    if (it == o.end() || !it->is_string())
      return false;
    out = misc::parse_ymd(it->get<std::string>());
    return out != 0;
  };
  return ymd("start_date", mk.start_date) && ymd("end_date", mk.end_date);
}

// 已扫描过的基读回 (须是对象: 扫描时已解析过, 不该变)
ojson read_json(const FactorDir &dir, std::string_view file) {
  ojson j = ojson::parse(disk::read(dir.file, dir.of(file)), nullptr, /*allow_exceptions=*/false);
  assert(j.is_object() && "因子基扫描时已解析过, 不该变");
  return j;
}

void write_json(const FactorDir &dir, std::string_view file, const ojson &j) { disk::write(dir.file, dir.of(file), format_json(j)); }

// 本池权重文件: 对得上基 (对象 ∧ tmpl = 基模板规范串 ∧ type = 基收益口径) 才用; 对不上 = 孤儿, 强删. 无 / 删了 → 空对象
json weight_json(const FactorDir &dir, std::string_view file, const std::string &tmpl, factor::stat::Ret ret) {
  const disk::Key k = dir.of(file);
  if (!disk::exists(dir.weight, k))
    return json::object();
  json w = json::parse(disk::read(dir.weight, k), nullptr, /*allow_exceptions=*/false);
  factor::stat::Ret r = factor::stat::Ret::Excess;
  if (w.is_object() && w.contains("tmpl") && w["tmpl"].is_string() && w["tmpl"].get<std::string>() == tmpl && json_ret(w, r) && r == ret)
    return w;
  disk::remove(dir.weight, k);
  return json::object();
}

// 基 file 在各池的权重全部作废 (模板 / 收益口径换了, 或基删了)
void drop_weights(const FactorDir &dir, std::string_view file) {
  for (const disk::Key &k : dir.weights_of(file))
    disk::remove(dir.weight, k);
}

constexpr const char *kTmplNeg = "模板不带方向 (前导 -): 方向由 Search 定, 写进权重";

// 模板源串 → 规范串 (parse + 无方向 + 格点 + root_frame 过); 不合法 → false + err
bool parse_template(const FeatureTable &feats, std::string_view src, factor::expr::Expr &e, std::string &err) {
  factor::stat::Frame fr;
  if (!factor::expr::parse(src, feats.lookup(), feats.seg, e, err))
    return false;
  if (e.neg) {
    err = kTmplNeg;
    return false;
  }
  return feats.check_grid(e, err) && factor::expr::root_frame(e, feats.seg, fr, err);
}

} // namespace

// ============================================================================
// 名字 / 目标
// ============================================================================

bool ValidFactorName(std::string_view name) {
  if (name.empty() || name.size() > 64)
    return false;
  for (char c : name)
    if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'))
      return false;
  return true;
}

bool ValidFactorNameCn(std::string_view name) {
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

const factor::stat::Roll *RollOf(const EvalStat &st, HoldId hold) {
  const factor::stat::HoldStat *h = st.find_hold(hold);
  if (!h)
    return nullptr;
  const factor::stat::Roll &x = st.roll_of(*h);
  return x.ok() ? &x : nullptr;
}

SearchTargets SearchTargets::load() {
  SearchTargets t;
  disk::load_config(disk::TargetsFile, [&](const std::string &text) {
    json::parse(text).get_to(t.v);
    return true;
  });
  return t;
}

Holds SearchTargets::of(const std::string &pool, const FeatureTable &ft) const {
  Holds out;
  const std::vector<std::string> *toks = nullptr;
  if (const auto p = v.find(pool); p != v.end())
    if (const auto l = p->second.find(factor_level(ft.lv).name); l != p->second.end())
      toks = &l->second;
  if (!toks) {
    for (int i = 0; i < ft.y.holds.n; ++i)
      if (factor::search::search_hold(ft.y.holds.k[i]))
        out = out.with(ft.y.holds.k[i]);
    return out;
  }
  for (const std::string &tok : *toks)
    if (HoldId h = kHoldT1; hold_parse(tok, h) && ft.y.has(h) && factor::search::search_hold(h))
      out = out.with(h);
  return out;
}

void SearchTargets::set(const std::string &pool, const FeatureTable &ft, Holds hs) {
  std::vector<std::string> &toks = v[pool][factor_level(ft.lv).name];
  toks.clear();
  for (int i = 0; i < hs.n; ++i) {
    assert(ft.y.has(hs.k[i]) && factor::search::search_hold(hs.k[i]));
    toks.emplace_back(hold_token(hs.k[i]));
  }
  disk::write(disk::TargetsFile, {}, json(v).dump(2) + "\n");
}

Holds Unsearched(const FactorRow &r, Holds goal) {
  Holds out;
  if (!searchable(r))
    return out;
  for (int i = 0; i < goal.n; ++i)
    if (std::none_of(r.searched.begin(), r.searched.end(), [&](const SearchMark &m) { return m.hold == goal.k[i]; }))
      out = out.with(goal.k[i]);
  return out;
}

// ============================================================================
// Factor: 读 LoadFactor ⇄ 写 SaveFactor; 行 RowsOf
// ============================================================================

FactorHold *Factor::find(HoldId h) {
  const auto it = std::ranges::find(holds, h, [](const FactorHold &x) { return x.mark.hold; });
  return it != holds.end() ? &*it : nullptr;
}

bool Factor::keep(Holds hs) { return std::erase_if(holds, [&](const FactorHold &x) { return !hs.has(x.mark.hold); }) > 0; }

Factor LoadFactor(const FactorDir &dir, std::string_view file, const FeatureTable &ft) {
  const factor::expr::FeatureLookup fl = ft.lookup();
  Factor f;
  f.file = std::string(file);
  f.name_en = dir.of(file).name;
  const json j = json::parse(disk::read(dir.file, dir.of(file)), nullptr, /*allow_exceptions=*/false);
  if (j.is_discarded() || !j.is_object()) {
    f.error = "JSON 解析失败 / 顶层不是对象";
    return f;
  }
  if (const auto it = j.find("note"); it != j.end() && it->is_string())
    f.note = it->get<std::string>();
  if (const auto it = j.find("name_cn"); it != j.end() && it->is_string())
    f.name_cn = it->get<std::string>();
  if (!ValidFactorNameCn(f.name_cn)) {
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
  if (!factor::expr::parse(f.expr_raw, fl, ft.seg, t, f.error) || !ft.check_grid(t, f.error))
    return f;
  if (t.neg) {
    f.error = kTmplNeg;
    return f;
  }
  f.tmpl = t.canon; // 表里显示规范串, 便于看根
  if (!factor::expr::root_frame(t, ft.seg, f.frame, f.error))
    return f;
  // 本池权重 (对不上基的已强删): 本层可搜档逐档取头; 带 expr 的档核是模板的实例, 再取 stat
  const json wj = weight_json(dir, file, t.canon, f.ret);
  const auto run = wj.find("run");
  const auto hs = wj.find("holds");
  for (int i = 0; hs != wj.end() && hs->is_object() && i < ft.y.holds.n; ++i) {
    SearchMark mk{.hold = ft.y.holds.k[i]};
    const auto x = hs->find(std::string(hold_token(mk.hold)));
    if (!factor::search::search_hold(mk.hold) || x == hs->end() || !load_mark(*x, mk))
      continue;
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
    // stat 是派生数据: 不合 / 作用域版本不符 → 忽略 (不算 BROKEN, 下次 Run 覆盖)
    if (EvalStat st; run != wj.end() && x->contains("stat") && load_eval(*run, x->at("stat"), ft.seg, st))
      h.stat = std::move(st);
  }
  return f;
}

void SaveFactor(const FactorDir &dir, const Factor &f) {
  assert(!f.tmpl.empty() && "只有模板解析过的因子有权重");
  ojson hs = ojson::object(), run;
  for (const FactorHold &h : f.holds) {
    ojson o = mark_json(h.mark);
    if (!h.expr.empty())
      o["expr"] = h.expr;
    if (h.stat) {
      const ojson r = scope_json(h.stat->scope);
      assert((run.is_null() || run == r) && "各档 stat 同一作用域");
      run = r;
      o["stat"] = eval_json(*h.stat);
    }
    hs[std::string(hold_token(h.mark.hold))] = std::move(o);
  }
  ojson o;
  o["tmpl"] = f.tmpl;
  o["type"] = factor::stat::ret_token(f.ret);
  if (!run.is_null())
    o["run"] = std::move(run);
  o["holds"] = std::move(hs);
  disk::write(dir.weight, dir.of(f.file), format_json(o));
}

void RowsOf(const Factor &f, const FeatureTable &ft, std::vector<FactorRow> &out) {
  FactorRow r;
  r.file = f.file, r.name_en = f.name_en, r.name_cn = f.name_cn;
  r.ret = f.ret, r.frame = f.frame;
  r.expr_raw = f.expr_raw, r.tmpl = f.tmpl, r.note = f.note, r.error = f.error;
  for (const FactorHold &h : f.holds)
    r.searched.push_back(h.mark);
  const auto emit = [&](FactorRow &&x) {
    x.key = row_key(x.file, x.hold_src);
    out.push_back(std::move(x));
  };
  bool any = false;
  for (const FactorHold &h : f.holds) {
    if (h.expr.empty())
      continue;
    any = true;
    FactorRow w = r;
    w.hold_src = h.mark.hold;
    w.error = h.error;
    if (h.error.empty()) {
      const factor::expr::Expr e = ft.reparse(h.expr);
      const factor::Dag d = factor::build(e);
      w.expr = h.expr;
      w.n_ops = e.n_ops, w.n_feats = static_cast<int>(d.feats.size()), w.n_slots = d.n_slots;
      if (h.stat)
        static_cast<EvalStat &>(w) = *h.stat, w.has_stat = true;
    }
    emit(std::move(w));
  }
  if (!any) // 未搜索 / 无权重
    emit(std::move(r));
}

// ============================================================================
// 写: 构建器 Add / Update / Delete / SetFactorType
// ============================================================================

std::string AddFactorFile(const FactorDir &dir, const FeatureTable &feats, std::string_view name, std::string_view name_cn,
                          std::string_view expr_src, std::string_view note, std::string &err) {
  assert(ValidFactorName(name) && ValidFactorNameCn(name_cn));
  factor::expr::Expr e;
  if (!parse_template(feats, expr_src, e, err))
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

std::string UpdateFactorFile(const FactorDir &dir, const FeatureTable &feats, std::string_view file, std::string_view new_name,
                             std::string_view name_cn, std::string_view expr_src, std::string_view note, std::string &err) {
  assert(ValidFactorName(new_name) && ValidFactorNameCn(name_cn));
  factor::expr::Expr e;
  if (!parse_template(feats, expr_src, e, err))
    return "";
  const std::string new_file = std::string(new_name) + ".json";
  assert(disk::exists(dir.file, dir.of(file)));
  if (new_file != file && disk::exists(dir.file, dir.of(new_file))) {
    err = "已存在 " + new_file;
    return "";
  }
  // 原文件可能是 BROKEN (非 JSON / 非对象): 那就从空对象重建; 否则保留人加的其他键
  ojson j = ojson::parse(disk::read(dir.file, dir.of(file)), nullptr, /*allow_exceptions=*/false);
  if (!j.is_object())
    j = ojson::object();
  if (factor::stat::Ret r; !json_ret(j, r))
    j["type"] = factor::stat::ret_token(factor::stat::Ret::Excess);
  j["name_cn"] = std::string(name_cn);
  bool expr_changed = true; // 按规范串比 (文件原串可能是非规范写法)
  if (const auto old_expr = j.find("expr"); old_expr != j.end() && old_expr->is_string()) {
    factor::expr::Expr old_e;
    std::string old_err;
    if (factor::expr::parse(old_expr->get<std::string>(), feats.lookup(), feats.seg, old_e, old_err))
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

void DeleteFactorFile(const FactorDir &dir, std::string_view file) {
  assert(disk::exists(dir.file, dir.of(file)));
  drop_weights(dir, file);
  disk::remove(dir.file, dir.of(file));
}

void SetFactorType(const FactorDir &dir, std::string_view file, factor::stat::Ret ret) {
  ojson j = read_json(dir, file);
  j["type"] = factor::stat::ret_token(ret);
  drop_weights(dir, file);
  write_json(dir, file, j);
}

void PruneFactorDir(const FactorDir &dir) {
  for (const disk::Node n : {dir.weight, dir.log})
    for (const disk::Key &k : disk::list(n, dir.key))
      if (!disk::exists(dir.file, k))
        disk::remove(n, k);
}

} // namespace GUI::Engine
