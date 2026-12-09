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

// 本池权重文件 (J = json / ordered_json): 对得上基 (对象 ∧ tmpl = 基模板规范串 ∧ type = 基收益口径) 才用; 对不上 = 孤儿, 强删. 无 / 删了 → 空对象
template <class J>
J weight_json(const FactorDir &dir, std::string_view file, const std::string &tmpl, factor::stat::Ret ret) {
  const disk::Key k = dir.of(file);
  if (!disk::exists(dir.weight, k))
    return J::object();
  J w = J::parse(disk::read(dir.weight, k), nullptr, /*allow_exceptions=*/false);
  factor::stat::Ret r = factor::stat::Ret::Excess;
  if (w.is_object() && w.contains("tmpl") && w["tmpl"].is_string() && w["tmpl"].template get<std::string>() == tmpl && json_ret(w, r) && r == ret)
    return w;
  disk::remove(dir.weight, k);
  return J::object();
}

// 权重的 holds 对象 (缺 / 不合 → 空对象)
ojson &holds_of(ojson &j) {
  ojson &hs = j["holds"];
  if (!hs.is_object())
    hs = ojson::object();
  return hs;
}

// 写本池权重: 所对的基 (模板规范串 + 收益口径) → run (有档带 stat 才留) → holds (档序; 不认得的档丢)
void write_weight(const FactorDir &dir, const FactorRow &row, const ojson &w) {
  assert(!row.tmpl.empty());
  ojson hs = ojson::object();
  bool stat = false;
  if (const auto it = w.find("holds"); it != w.end() && it->is_object())
    for (int h = 0; h < kHoldCount; ++h)
      if (const auto x = it->find(std::string(hold_token(static_cast<HoldId>(h)))); x != it->end()) {
        hs[x.key()] = *x;
        stat = stat || x->contains("stat");
      }
  ojson o;
  o["tmpl"] = row.tmpl;
  o["type"] = factor::stat::ret_token(row.ret);
  if (const auto r = w.find("run"); stat && r != w.end())
    o["run"] = *r;
  o["holds"] = std::move(hs);
  disk::write(dir.weight, dir.of(row.file), format_json(o));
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

const factor::stat::Roll *RowRoll(const FactorRow &r, HoldId hold) {
  const factor::stat::HoldStat *h = r.has_stat ? r.find_hold(hold) : nullptr;
  if (!h)
    return nullptr;
  const factor::stat::Roll &x = r.roll_of(*h);
  return x.ok() ? &x : nullptr;
}

// ============================================================================
// 读: ScanFactorFile
// ============================================================================

void ScanFactorFile(const FactorDir &dir, std::string_view file, const FeatureTable &ft, std::vector<FactorRow> &out) {
  const factor::expr::FeatureLookup fl = ft.lookup();
  const auto emit = [&](FactorRow &r) {
    r.key = row_key(r.file, r.hold_src);
    out.push_back(r);
  };
  FactorRow r;
  r.file = std::string(file);
  r.name_en = dir.of(file).name;
  r.status = RowState::Pending;
  const json j = json::parse(disk::read(dir.file, dir.of(file)), nullptr, /*allow_exceptions=*/false);
  if (j.is_discarded() || !j.is_object()) {
    r.error = "JSON 解析失败 / 顶层不是对象";
    emit(r);
    return;
  }
  if (const auto it = j.find("note"); it != j.end() && it->is_string())
    r.note = it->get<std::string>();
  if (const auto it = j.find("name_cn"); it != j.end() && it->is_string())
    r.name_cn = it->get<std::string>();
  if (!ValidFactorNameCn(r.name_cn)) {
    r.error = "缺 name_cn 键或值不合 (汉字 / ASCII 字母数字 / #, 1..10 字)";
    emit(r);
    return;
  }
  const auto eit = j.find("expr");
  if (eit == j.end() || !eit->is_string()) {
    r.error = "缺 expr 键或不是字串";
    emit(r);
    return;
  }
  r.expr_raw = eit->get<std::string>();
  if (!json_ret(j, r.ret)) {
    r.error = "缺 type 键或值不合 (excess | absolute)";
    emit(r);
    return;
  }
  factor::expr::Expr t; // 模板
  if (!factor::expr::parse(r.expr_raw, fl, ft.seg, t, r.error) || !ft.check_grid(t, r.error)) {
    emit(r);
    return;
  }
  if (t.neg) {
    r.error = kTmplNeg;
    emit(r);
    return;
  }
  r.tmpl = t.canon; // 表里显示规范串, 便于看根
  if (!factor::expr::root_frame(t, ft.seg, r.frame, r.error)) {
    emit(r);
    return;
  }
  // 本池权重 (对不上基的已强删): 本层可搜档逐档取头 → searched, 带 expr 的档各一行
  const json wj = weight_json<json>(dir, file, t.canon, r.ret);
  const auto run = wj.find("run");
  const auto hs = wj.find("holds");
  std::vector<std::pair<HoldId, const json *>> ws;
  for (int i = 0; hs != wj.end() && hs->is_object() && i < ft.y.holds.n; ++i) {
    SearchMark mk{.hold = ft.y.holds.k[i]};
    const auto x = hs->find(std::string(hold_token(mk.hold)));
    if (!factor::search::search_hold(mk.hold) || x == hs->end() || !load_mark(*x, mk))
      continue;
    r.searched.push_back(mk);
    if (const auto e = x->find("expr"); e != x->end() && e->is_string())
      ws.emplace_back(mk.hold, &*x);
  }
  if (ws.empty()) { // 未搜索 / 无权重
    r.status = RowState::Done;
    emit(r);
    return;
  }
  for (const auto &[h, o] : ws) {
    FactorRow w = r;
    w.hold_src = h;
    const std::string at = "holds." + std::string(hold_token(h));
    factor::expr::Expr e;
    if (!factor::expr::parse(o->at("expr").get_ref<const std::string &>(), fl, ft.seg, e, w.error)) {
      w.error = at + ": " + w.error;
      emit(w);
      continue;
    }
    if (!factor::expr::instance_of(ft.reparse_at(t.canon, h), e)) {
      w.error = at + " 不是模板的实例 (结构 / 固定参数须同模板, 自由参数须落值; 自由 h 落为该档)";
      emit(w);
      continue;
    }
    w.expr = e.canon;
    w.n_ops = e.n_ops;
    const factor::Dag d = factor::build(e);
    w.n_feats = static_cast<int>(d.feats.size());
    w.n_slots = d.n_slots;
    // stat 是派生数据: 不合 / 作用域版本不符 → 忽略 (不算 BROKEN, 下次 Run 覆盖)
    if (const auto st = o->find("stat"); run != wj.end() && st != o->end() && load_eval(*run, *st, ft.seg, w))
      w.has_stat = w.stat_from_file = true;
    emit(w);
  }
}

// ============================================================================
// 写: 构建器 Add / Update / Delete / SetFactorType, 裁档 PruneFactorHolds, Search WriteFactorSearch ⇄ Run WriteFactorRun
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

void PruneFactorHolds(const FactorDir &dir, const FactorRow &row, Holds keep) {
  if (!disk::exists(dir.weight, dir.of(row.file)))
    return;
  ojson j = weight_json<ojson>(dir, row.file, row.tmpl, row.ret);
  ojson &hs = holds_of(j);
  ojson kept = ojson::object();
  for (int i = 0; i < keep.n; ++i)
    if (const auto it = hs.find(std::string(hold_token(keep.k[i]))); it != hs.end())
      kept[it.key()] = *it;
  hs = std::move(kept);
  write_weight(dir, row, j);
}

void WriteFactorSearch(const FactorDir &dir, const FactorRow &row, const SearchMark &mk, const std::string &expr) {
  assert(mk.start_date && mk.end_date && mk.days > 0 && factor::search::search_hold(mk.hold));
  ojson j = weight_json<ojson>(dir, row.file, row.tmpl, row.ret);
  ojson o = mark_json(mk);
  if (!expr.empty())
    o["expr"] = expr;
  holds_of(j)[std::string(hold_token(mk.hold))] = std::move(o);
  write_weight(dir, row, j);
}

void WriteFactorRun(const FactorDir &dir, std::span<const FactorRow> rows) {
  const auto now = [](const FactorRow &r) { return r.hold_src >= 0 && r.has_stat && !r.stat_from_file; }; // 本轮算出的
  const auto r0 = std::ranges::find_if(rows, now);
  if (r0 == rows.end())
    return;
  ojson j = weight_json<ojson>(dir, r0->file, r0->tmpl, r0->ret);
  const ojson run = scope_json(r0->scope);
  j["run"] = run;
  ojson &hs = holds_of(j); // j 不再加键 (ordered_json 加键会挪动成员)
  for (const FactorRow &r : rows) {
    if (r.hold_src < 0)
      continue;
    const auto it = hs.find(std::string(hold_token(static_cast<HoldId>(r.hold_src))));
    assert(r.file == r0->file && it != hs.end() && "权重档与扫描时不符");
    it->erase("stat");
    if (!now(r))
      continue;
    assert(scope_json(r.scope) == run && "同文件一轮评估同一作用域");
    (*it)["stat"] = eval_json(r);
  }
  write_weight(dir, *r0, j);
}

} // namespace GUI::Engine
