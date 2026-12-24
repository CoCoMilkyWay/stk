// File — 因子文件按受控浮点语义读写 (MATH_PRECISE).
#include "alpha/engine/factors/library/File.hpp"

#include "alpha/engine/factors/library/StatJson.hpp"
#include "alpha/engine/factors/model/Table.hpp"
#include "lib/disk/Disk.hpp"
#include "lib/disk/Json.hpp"
#include "lib/factor/expr/Dag.hpp" // build (n_features / n_slots 列)

#include "nlohmann/json.hpp"
#include "utfcpp/utf8.hpp"

#include <algorithm>
#include <cassert>
#include <optional>
#include <string_view>
#include <utility>

namespace alpha::factors {

// 一档的头 (档 = 键, 不在头里): 搜时的评估期 (清单两向, lib/disk/Json.hpp)
template <class Ar>
void io(Ar &ar, SearchMark &m) {
  disk::ymd(ar, "start_date", m.start_date);
  disk::ymd(ar, "end_date", m.end_date);
  ar("days", m.days);
}

template <class Ar>
void io(Ar &ar, JobMs &m) {
  ar("search", m.search);
  ar("run", m.run);
  ar("load", m.load);
  ar("transfer", m.transfer);
  ar("dag", m.dag);
  ar("rank", m.eval.rank);
  ar("stat", m.eval.stat);
  ar("turn", m.turn);
  ar("buf_grid", m.buf);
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

const SearchMark &search_mark(const FactorRow &r) {
  assert(inspectable(r));
  const auto it = std::find_if(r.searched.begin(), r.searched.end(), [&](const SearchMark &m) { return static_cast<int>(m.hold) == r.hold_src; });
  assert(it != r.searched.end() && it->start_date > 0 && "有效权重行必有所在档的 Search 结局");
  return *it;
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
  Factor f;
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
  if (!ft.parse_template(f.expr_raw, t, f.frame, f.error))
    return f;
  f.tmpl = t.canon; // 表里显示规范串, 便于看根
  // 本池权重: 对得上基 (tmpl 按现行写法重解析后与基模板同一规范串 ∧ type = 基收益口径) 才用; 对不上 = 孤儿 (基的模板 / 口径换过), 同读不回 (按布局表处置: 删); 皆无权重.
  //   本层标签档逐档 (档序) 取头; 带 expr 的档核是模板的实例, 再取 stat
  if (!disk::load(dir.weight, dir.of(file), [&](const std::string &text) {
        const json wj = json::parse(text);
        const auto it = wj.find("tmpl");
        factor::stat::Ret r = factor::stat::Ret::Excess;
        disk::need(wj.is_object() && it != wj.end() && it->is_string() && json_ret(wj, r), "权重: 缺 tmpl / type");
        factor::expr::Expr wt;
        factor::stat::Frame frame;
        std::string err;
        disk::need(ft.parse_template(it->get<std::string>(), wt, frame, err) && wt.canon == t.canon && r == f.ret, "权重: 与基的模板 / 收益口径对不上 (孤儿)");
        const auto run = wj.find("run");
        const auto hs = wj.find("holds");
        const bool trial = dir.weight == disk::AgentWeightFile;
        if (const auto ms = wj.find("timing_ms"); ms != wj.end())
          disk::json_to(*ms, f.timing);
        for (int i = 0; hs != wj.end() && i < ft.y.holds.n; ++i) {
          SearchMark mk{.hold = ft.y.holds.k[i]};
          if (trial && hold_token(mk.hold) != dir.key.hold)
            continue;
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
          if (!ft.parse_value(h.expr, w, h.error)) {
            h.error = at + ": " + h.error;
            continue;
          }
          if (!factor::expr::instance_of(t, w, nullptr, &mk.hold)) {
            h.error = at + " 不是模板的实例 (结构 / 固定参数须同模板, 自由参数须落值; 自由 h 落为该档)";
            continue;
          }
          h.expr = w.canon;
          const auto read_stat = [&](const char *key, std::optional<EvalStat> &dst) {
            if (EvalStat st{.trial = trial}; run != wj.end() && x->contains(key) && load_eval(*run, x->at(key), ft.seg, st)) {
              assert(!trial || (st.n_hold() == 1 && st.find_hold(mk.hold)));
              dst = std::move(st);
            }
          };
          read_stat(trial ? "trial" : "stat", h.stat);
          if (!trial)
            read_stat("peak", h.peak);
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
    assert(dir.weight != disk::AgentWeightFile || (f.holds.size() == 1 && hold_token(h.mark.hold) == dir.key.hold && !h.peak));
    ojson o = disk::json_of(h.mark);
    if (!h.expr.empty())
      o["expr"] = h.expr;
    for (const auto &[key, st] : {std::pair{"stat", &h.stat}, std::pair{"peak", &h.peak}})
      if (*st) {
        const ojson r = disk::json_of((*st)->scope);
        assert((run.is_null() || run == r) && "各档 stat / peak 同一作用域");
        run = r;
        assert((*st)->trial == (dir.weight == disk::AgentWeightFile));
        assert(!(*st)->trial || (st == &h.stat && (*st)->n_hold() == 1 && (*st)->find_hold(h.mark.hold)));
        // 会话从盘上读回后判门槛, 不在比较前舍入 mono 和换手。
        o[(*st)->trial ? "trial" : key] = disk::json_of(**st, (*st)->trial ? disk::Digits::Full : disk::Digits::Sig4);
      }
    hs[std::string(hold_token(h.mark.hold))] = std::move(o);
  }
  ojson o;
  o["tmpl"] = f.tmpl;
  o["type"] = factor::stat::ret_token(f.ret);
  if (!run.is_null()) {
    o["run"] = std::move(run);
    if (f.timing.run > 0 && dir.weight != disk::AgentWeightFile)
      o["timing_ms"] = disk::json_of(f.timing);
  }
  o["holds"] = std::move(hs);
  disk::write(dir.weight, dir.of(f.file), dump(o) + "\n");
}

void rows_of(const Factor &f, const FeatureTable &ft, std::vector<FactorRow> &out) {
  FactorRow r;
  r.timing = f.timing;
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
    w.error = h.error.empty() ? h.fail : h.error;
    if (w.error.empty()) {
      const factor::expr::Expr e = ft.reparse(h.expr);
      const factor::expr::Dag d = factor::expr::build(e);
      w.expr = h.expr;
      w.n_ops = e.n_ops, w.n_features = static_cast<int>(d.features.size()), w.n_slots = d.n_slots;
      if (const EvalStat *st = f.display(h, ft.seg))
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

std::string add_factor_file(const FactorDir &dir, std::string_view name, std::string_view name_cn,
                            const factor::expr::Expr &e, std::string_view note, std::string &err) {
  assert(valid_factor_name(name) && valid_factor_name_cn(name_cn) && !e.canon.empty() && !e.neg);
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
                               std::string_view name_cn, const factor::expr::Expr &e, std::string_view note, std::string &err) {
  assert(valid_factor_name(new_name) && valid_factor_name_cn(name_cn) && !e.canon.empty() && !e.neg);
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
    factor::stat::Frame frame;
    if (features.parse_template(old_expr->get<std::string>(), old_e, frame, old_err))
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

PerFactorLevel<size_t> unsearched_levels(const std::string &pool) {
  PerFactorLevel<size_t> out;
  for (const FactorLevel &l : kFactorLevels) {
    const FeatureTable &ft = *table_of(l.id);
    const FactorDir dir = factor_dir_of(pool, l.id);
    for (const std::string &file : dir.files()) {
      const Factor b = load_factor(dir, file, ft);
      out[l.id] += std::any_of(ft.y.holds.k, ft.y.holds.k + ft.y.holds.n, [&](rule::HoldId h) { return !b.find(h); });
    }
  }
  return out;
}

} // namespace alpha::factors
