// File — 见头文件. include 因子契约头 (Expr → Contract.hpp: isfinite), CMake 列入 MATH_PRECISE 源.
#include "gui/engine/File.hpp"

#include "factor/Dag.hpp"           // build (n_feats / n_slots 列)
#include "factor/Search/Config.hpp" // search_hold
#include "gui/engine/StatJson.hpp"

#include "nlohmann/json.hpp"
#include "utfcpp/utf8.hpp"

#include <algorithm>
#include <cassert>
#include <iterator>
#include <string_view>

namespace GUI::Engine {

namespace {

using json = nlohmann::json;
using ojson = nlohmann::ordered_json;

// 评估派生数据 (run + 表头 + stats): 只描述当前 weights, 权重整体换掉 / 清空时一起删
void erase_stats(ojson &j) {
  j.erase("run");
  j.erase("hold_cols");
  j.erase("turn_cols");
  j.erase("buf_cols");
  j.erase("stats");
}

// 一个 stat: 标量 (time / valid_pct / …) 首行, 其余结构值各一行 (holds 一行), turn / buf 每持有期一行
std::string stat_block(const ojson &st) {
  if (!st.is_object())
    return st.dump();
  std::string head, body;
  for (auto it = st.begin(); it != st.end(); ++it) {
    const ojson &v = it.value();
    const std::string kv = ojson(it.key()).dump() + ":";
    if ((it.key() == "turn" || it.key() == "buf") && v.is_array() && !v.empty()) {
      body += ",\n   " + kv + "[";
      for (size_t c = 0; c < v.size(); ++c)
        body += "\n    " + v[c].dump() + (c + 1 < v.size() ? "," : "");
      body += "]";
    } else if (v.is_structured()) {
      body += ",\n   " + kv + v.dump();
    } else {
      head += (head.empty() ? "" : ",") + kv + v.dump();
    }
  }
  if (head.empty() && !body.empty())
    body.erase(0, 1); // 无标量: 去掉首段前的逗号
  return "{" + head + body + "}";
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

// 持有期键 hold (token) → HoldId; 缺 / 不合 → false
bool json_hold(const json &o, HoldId &h) {
  const auto it = o.find("hold");
  return it != o.end() && it->is_string() && hold_parse(it->get<std::string>(), h);
}

// search[] 一项 ↔ SearchMark
ojson search_json(const SearchMark &mk) {
  ojson o;
  o["hold"] = std::string(hold_token(mk.hold));
  o["start_date"] = misc::dash(mk.start_date);
  o["end_date"] = misc::dash(mk.end_date);
  o["days"] = mk.days;
  return o;
}

// search_json 的逆: 不合 → false (派生数据, 略去即可, 下次 Search 覆盖)
bool load_search(const json &o, SearchMark &mk) {
  if (!o.is_object() || !json_hold(o, mk.hold) || !json_int(o, "days", mk.days))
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

// 因子文件排版 (给人看, 合法 JSON): 顶层一键一行, 人写的键 (type / name_cn / expr / note / …) 在前, 之后 weights → search → 评估派生
// (run / hold_cols / turn_cols / buf_cols / stats); weights / search 一元素一行, stats 一元素一块 (stat_block; stats[i] ↔ weights[i]), 数值表密排不展开
std::string format_factor(const ojson &j) {
  assert(j.is_object());
  static constexpr std::string_view kTail[] = {"weights", "search", "run", "hold_cols", "turn_cols", "buf_cols", "stats"};
  std::vector<std::string> top; // 顶层一键一段 (段间 ",\n")
  const auto add = [&](const std::string &k, const ojson &v) {
    std::string s = " " + ojson(k).dump() + ": ";
    if ((k == "weights" || k == "search" || k == "stats") && v.is_array() && !v.empty()) {
      s += "[\n";
      for (size_t i = 0; i < v.size(); ++i)
        s += "  " + (k == "stats" ? stat_block(v[i]) : v[i].dump()) + (i + 1 < v.size() ? ",\n" : "\n");
      s += " ]";
    } else {
      s += v.dump();
    }
    top.push_back(s);
  };
  for (auto it = j.begin(); it != j.end(); ++it)
    if (std::find(std::begin(kTail), std::end(kTail), it.key()) == std::end(kTail))
      add(it.key(), it.value());
  for (std::string_view k : kTail)
    if (const auto it = j.find(std::string(k)); it != j.end())
      add(it.key(), it.value());
  std::string out = "{\n";
  for (size_t i = 0; i < top.size(); ++i)
    out += top[i] + (i + 1 < top.size() ? ",\n" : "\n");
  return out + "}\n";
}

// 已扫描过的基读回 (须是对象: 扫描时已解析过, 不该变)
ojson read_json(const FactorDir &dir, std::string_view file) {
  ojson j = ojson::parse(disk::read(dir.file, dir.of(file)), nullptr, /*allow_exceptions=*/false);
  assert(j.is_object() && "因子基扫描时已解析过, 不该变");
  return j;
}

void write_json(const FactorDir &dir, std::string_view file, const ojson &j) { disk::write(dir.file, dir.of(file), format_factor(j)); }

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

// 写本池权重 (头两键 = 所对的基: 模板规范串 + 收益口径)
void write_weight(const FactorDir &dir, const FactorRow &row, ojson w) {
  assert(!row.tmpl.empty());
  ojson o;
  o["tmpl"] = row.tmpl;
  o["type"] = factor::stat::ret_token(row.ret);
  w.erase("tmpl");
  w.erase("type");
  o.update(w);
  disk::write(dir.weight, dir.of(row.file), format_factor(o));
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
    r.key = row_key(r.file, r.widx);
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
  const json wj = weight_json<json>(dir, file, t.canon, r.ret); // 本池权重 (对不上基的已强删)
  if (const auto sit = wj.find("search"); sit != wj.end() && sit->is_array())
    for (const json &o : *sit)
      if (SearchMark mk; load_search(o, mk) && ft.y.has(mk.hold))
        r.searched.push_back(std::move(mk));
  // 权重: weights 数组每项一行; 无 weights 时, 模板具体且没搜过 → 手填唯一权重, 否则 "未搜索 / 无权重" 一行
  struct W {
    int hold = -1; // HoldId; −1 = 手填 (hold: null)
    std::string expr, err;
  };
  std::vector<W> ws;
  if (const auto wit = wj.find("weights"); wit != wj.end() && !(wit->is_array() && wit->empty())) {
    if (!wit->is_array()) {
      r.error = "weights 须是数组";
      emit(r);
      return;
    }
    for (size_t i = 0; i < wit->size(); ++i) {
      const json &o = (*wit)[i];
      W w;
      HoldId h = kHoldT1;
      const bool manual = o.is_object() && o.contains("hold") && o["hold"].is_null();
      if (!o.is_object() || !(manual || json_hold(o, h))) {
        w.err = "weights[" + std::to_string(i) + "] 须是对象且 hold 为持有期 token (5m / close / t1o / t1 …) 或 null (手填)";
      } else if (!manual && !ft.y.has(h)) {
        w.err = "weights[" + std::to_string(i) + "] 的 hold " + std::string(hold_token(h)) + " 不在本层持有期里, 作废";
      } else if (const auto xit = o.find("expr"); xit == o.end() || !xit->is_string()) {
        w.err = "weights[" + std::to_string(i) + "] 缺 expr 键或不是字串";
      } else {
        w.expr = xit->get<std::string>();
        w.hold = manual ? -1 : h;
      }
      ws.push_back(std::move(w));
    }
  } else if (!t.is_template() && r.searched.empty()) {
    ws.push_back(W{-1, t.canon, {}});
  }
  if (ws.empty()) { // 未搜索 / 无权重
    r.status = RowState::Done;
    emit(r);
    return;
  }
  // run + 表头对得上当前代码且 stats 与 weights 同长才吃 stats[i] (否则全部忽略, 下次 Run 覆盖)
  const json *run = nullptr, *stats = nullptr;
  if (const auto rit = wj.find("run"), sit = wj.find("stats"); rit != wj.end() && sit != wj.end() && sit->is_array() && sit->size() == ws.size() &&
                                                               json_cols_are(wj, "hold_cols", hold_cols()) && json_cols_are(wj, "turn_cols", turn_cols()) &&
                                                               json_cols_are(wj, "buf_cols", buf_cols()))
    run = &*rit, stats = &*sit;
  for (size_t i = 0; i < ws.size(); ++i) {
    FactorRow w = r;
    w.widx = static_cast<int>(i);
    w.hold_src = ws[i].hold;
    if (!ws[i].err.empty()) {
      w.error = ws[i].err;
      emit(w);
      continue;
    }
    factor::expr::Expr e;
    if (!factor::expr::parse(ws[i].expr, fl, ft.seg, e, w.error)) {
      w.error = "weights[" + std::to_string(i) + "]: " + w.error;
      emit(w);
      continue;
    }
    if (factor::expr::free_hold(t) && ws[i].hold < 0) {
      w.error = "weights[" + std::to_string(i) + "]: 模板的 h 自由, 权重须带搜过的 hold";
      emit(w);
      continue;
    }
    if (!factor::expr::instance_of(factor::expr::free_hold(t) ? ft.reparse_at(t.canon, static_cast<HoldId>(ws[i].hold)) : t, e)) {
      w.error = "weights[" + std::to_string(i) + "] 不是模板的实例 (结构 / 固定参数须同模板, 自由参数须落值; 自由 h 落为 hold)";
      emit(w);
      continue;
    }
    w.expr = e.canon;
    w.n_ops = e.n_ops;
    const factor::Dag d = factor::build(e);
    w.n_feats = static_cast<int>(d.feats.size());
    w.n_slots = d.n_slots;
    // stat 是派生数据: 不合 / 口径与当前根不符 → 整块忽略 (不算 BROKEN, 下次 Run 覆盖)
    if (stats && load_eval(*run, (*stats)[i], ft.seg, w.frame, w.ret, w))
      w.has_stat = w.stat_from_file = true;
    emit(w);
  }
}

// ============================================================================
// 写: 构建器 Add / Update / Delete, Search WriteFactorSearch, Run WriteFactorStats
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

void WriteFactorSearch(const FactorDir &dir, const FactorRow &row, bool fresh, const SearchMark &mk, const std::vector<SearchWeight> &ws) {
  const HoldId hold = mk.hold;
  assert(mk.start_date && mk.end_date && mk.days > 0);
  ojson j = weight_json<ojson>(dir, row.file, row.tmpl, row.ret);
  erase_stats(j);
  // 别的可搜档 (≠ hold) 的项留; 不合的 weights 项也留 (扫描时 BROKEN, 人处理), 不合的 search 项丢 (派生数据)
  const auto keep = [&](const ojson &o) {
    HoldId h = kHoldT1;
    return o.is_object() && json_hold(o, h) && h != hold && factor::search::search_hold(h);
  };
  ojson marks = ojson::array();
  if (!fresh && j.contains("search") && j["search"].is_array())
    for (const ojson &o : j["search"])
      if (keep(o))
        marks.push_back(o);
  marks.push_back(search_json(mk));
  j["search"] = std::move(marks);
  // 手填权重 (hold null) 与本趟搜出的同式 (不论方向) → 由搜出的取代
  const auto superseded = [&](const ojson &o) {
    return o.is_object() && o.contains("hold") && o["hold"].is_null() && o.contains("expr") && o["expr"].is_string() &&
           std::any_of(ws.begin(), ws.end(), [&](const SearchWeight &w) {
             return factor::expr::unsigned_of(o["expr"].get_ref<const std::string &>()) == factor::expr::unsigned_of(w.expr);
           });
  };
  ojson arr = ojson::array();
  if (!fresh && j.contains("weights")) {
    assert(j["weights"].is_array() && "搜索落盘: weights 扫描时已校验过");
    for (const ojson &o : j["weights"])
      if (HoldId h = kHoldT1; (!o.is_object() || !json_hold(o, h) || keep(o)) && !superseded(o))
        arr.push_back(o);
  }
  for (const SearchWeight &w : ws) {
    assert(w.hold == hold);
    ojson o = ojson::object();
    o["hold"] = std::string(hold_token(w.hold));
    o["expr"] = w.expr;
    arr.push_back(std::move(o));
  }
  if (arr.empty())
    j.erase("weights");
  else
    j["weights"] = std::move(arr);
  write_weight(dir, row, std::move(j));
}

void WriteFactorStats(const FactorDir &dir, const std::vector<const FactorRow *> &rs) {
  assert(!rs.empty());
  const FactorRow &r0 = *rs.front();
  ojson j = weight_json<ojson>(dir, r0.file, r0.tmpl, r0.ret);
  if (const auto wit = j.find("weights"); wit == j.end() || !wit->is_array() || wit->empty()) {
    assert(rs.size() == 1 && r0.widx == 0 && r0.hold_src < 0 && "无 weights 的文件只可能有手填权重 (widx 0)");
    ojson w = ojson::object();
    w["hold"] = nullptr;
    w["expr"] = r0.expr;
    j["weights"] = ojson::array({w});
  }
  const size_t nw = j["weights"].size();
  const ojson run = scope_json(r0.scope, r0.frame, r0.ret);
  const auto old_run = j.find("run");
  const auto old_stats = j.find("stats");
  const bool keep = old_run != j.end() && *old_run == run && json_cols_are(j, "hold_cols", hold_cols()) && json_cols_are(j, "turn_cols", turn_cols()) &&
                    json_cols_are(j, "buf_cols", buf_cols()) && old_stats != j.end() && old_stats->is_array() && old_stats->size() == nw;
  ojson stats = keep ? *old_stats : ojson::array();
  while (stats.size() < nw)
    stats.push_back(nullptr);
  for (const FactorRow *r : rs) {
    const size_t w = static_cast<size_t>(r->widx);
    assert(r->widx >= 0 && !r->expr.empty() && r->has_stat && !r->stat_from_file && r->file == r0.file);
    assert(w < nw && j["weights"][w].is_object() && "权重项与扫描时不符");
    assert(scope_json(r->scope, r->frame, r->ret) == run && "同文件一轮评估同一 run 口径");
    stats[w] = eval_json(*r);
  }
  j["run"] = run;
  j["hold_cols"] = cols_json(hold_cols());
  j["turn_cols"] = cols_json(turn_cols());
  j["buf_cols"] = cols_json(buf_cols());
  j["stats"] = std::move(stats);
  write_weight(dir, r0, std::move(j));
}

} // namespace GUI::Engine