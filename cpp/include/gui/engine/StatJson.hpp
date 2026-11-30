// Stat 二级汇总 (factor::stat::HoldStat) 的 JSON 编解码: 因子文件 stats[i].holds[] 每项 = 按 hold_cols() 列序的数组
// (列名 = HoldStat 字段名: 计数 hold / n / n_rac / n_all / n_trig, 逐行量的矩 <ric|rac|ls>_<矩>, 标量 beta / mono / end_n / cap / ann / sharpe,
// 末列 grp 数组; 数值 4 位有效). 列名只在文件顶层 hold_cols 写一次, 载入先比表头 (json_cols_are), 对不上整份 stat 作废.
// 文件只落读文件行的地方 (因子表列 / 悬停表 / Inspect 期限结构 / agent 结果) 用得到的字段, 不多不少; 没落的字段载入后为 0, 文件行上不可读.
// load_hold 是 Save 的逆: 长度 / 类型不对 → false (不 assert: 文件是上次运行留下的, 可能半截崩的 / 人手改的; 不合的 stat 即作废重算).
// 换手流水 (TurnStat, 因子文件 stats[i].turn[hold]) 同款 turn_json / load_turn: 一行 = turn_cols() 列序 (整组两端 × TurnFlow 字段), 可算的盘口段 stats[i].lob;
// 调仓缓冲 (BufStat, stats[i].buf[hold]) 同款 buf_json / load_buf: 一行 = buf_cols() 列序 (各本 × (收益和 + TurnFlow 字段 + 日均持仓只数)), 锚点型持有期 null;
// 因子表迷你 PDF (MiniPdf) mini_pdf_json / load_mini_pdf; 分年 (YearStat) / 滚动窗 (Roll) 在 eval_json 内联;
// 一个根的评估结果 (EvalStat) 两半写 scope_json (文件顶层 run) + eval_json (stats[i]), 一次读 load_eval.
#pragma once

#include "factor/Stat/Contract.hpp"
#include "factor/Stat/Fold.hpp"
#include "gui/engine/Table.hpp" // TurnStat / MiniPdf / EvalStat
#include "misc/date.hpp"

#include "nlohmann/json.hpp"

#include <cassert>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Engine {

// 4 位有效数字 (人读; 耗时 / 误差全精度只添噪)
inline double sig4(double v) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%.4g", v);
  return std::strtod(buf, nullptr);
}

inline bool json_num(const nlohmann::json &j, const char *key, double &out) {
  const auto it = j.find(key);
  if (it == j.end() || !it->is_number())
    return false;
  out = it->get<double>();
  return true;
}

inline bool json_int(const nlohmann::json &j, const char *key, int &out) {
  const auto it = j.find(key);
  if (it == j.end() || !it->is_number_integer())
    return false;
  out = it->get<int>();
  return true;
}

inline bool json_str_is(const nlohmann::json &j, const char *key, const char *want) {
  const auto it = j.find(key);
  return it != j.end() && it->is_string() && it->get_ref<const std::string &>() == want;
}

inline bool json_ll(const nlohmann::json &j, const char *key, long long &out) {
  const auto it = j.find(key);
  if (it == j.end() || !it->is_number_integer())
    return false;
  out = it->get<long long>();
  return true;
}

// TurnStat 整组 (lv[0]) 的两端 (与 factor::stat::End 同序) × TurnFlow 字段 (两侧量 / 卖不出的量 / 各盘口段两侧冲击)
inline constexpr const char *kEndKeys[factor::stat::kEnds] = {"top", "bot"};
inline constexpr const char *kSideKeys[kSides] = {"buy", "sell"};

namespace detail {
// 逐个 (键, 字段) 访问 HoldStat 落文件的浮点字段 = 文件行的读者 (因子表列 / 悬停表 / 期限结构 / agent) 要的, 其余 (矩的 skew / kurt 等) 不落;
// H = HoldStat 或 const HoldStat
template <class H, class F>
void for_each_field(H &h, F &&f) {
  using P = decltype(&h.mono);
  const std::pair<const char *, P> fs[] = {
      {"ric_mean", &h.ric.mean}, {"ric_sd", &h.ric.sd}, {"ric_ir", &h.ric.ir}, {"ric_t", &h.ric.t}, {"ric_pos", &h.ric.pos}, {"rac_mean", &h.rac.mean}, {"rac_sd", &h.rac.sd}, {"ls_mean", &h.ls.mean}, {"ls_sd", &h.ls.sd}, {"ls_ir", &h.ls.ir}, {"ls_t", &h.ls.t}, {"ls_pos", &h.ls.pos}, {"beta", &h.beta}, {"mono", &h.mono}, {"end_n", &h.end_n}, {"cap", &h.cap}, {"ann", &h.ann}, {"sharpe", &h.sharpe}};
  for (const auto &[k, p] : fs)
    f(std::string(k), *p);
}
} // namespace detail

// 行式表的列名 (因子文件顶层 hold_cols / turn_cols): 与 hold_json / turn_json 的元素一一对应
inline std::vector<std::string> hold_cols() {
  std::vector<std::string> c = {"hold", "n", "n_rac", "n_all", "n_trig"};
  factor::stat::HoldStat h{};
  detail::for_each_field(h, [&](const std::string &k, const float &) { c.push_back(k); });
  c.push_back("grp");
  return c;
}
inline std::vector<std::string> flow_keys() {
  std::vector<std::string> c;
  for (const char *sd : kSideKeys)
    c.push_back(std::string("vol_") + sd);
  c.push_back("stuck");
  for (int k = 0; k < kLobAmts; ++k)
    for (const char *sd : kSideKeys)
      c.push_back("imp" + std::to_string(kLobWan[k]) + "w_" + sd);
  return c;
}
inline std::vector<std::string> turn_cols() {
  std::vector<std::string> c;
  for (const char *e : kEndKeys)
    for (const std::string &f : flow_keys())
      c.push_back(std::string(e) + "." + f);
  return c;
}
// 缓冲本的名 (表头片段 / UI): 持仓率行 r × 缓冲率档 n → "A5.N0.4" (A = 多头交集 M%, B = 空头补集 H%)
inline std::string buf_key(int r, int n) {
  const factor::stat::BufRow &br = factor::stat::kBufRows[r];
  char k[32];
  std::snprintf(k, sizeof(k), "%c%g.N%g", br.mode == factor::stat::BufMode::A ? 'A' : 'B', br.ratio * 100.0, factor::stat::buf_n(n));
  return k;
}
// 缓冲表头 (因子文件顶层 buf_cols): 各本 (行 × 档) × (收益和 ret + 流水字段 + 日均持仓只数 hold)
inline std::vector<std::string> buf_cols() {
  std::vector<std::string> c;
  for (int r = 0; r < factor::stat::kBufRowN; ++r)
    for (int n = 0; n < factor::stat::kBufs; ++n) {
      const std::string k = buf_key(r, n) + ".";
      c.push_back(k + "ret");
      for (const std::string &f : flow_keys())
        c.push_back(k + f);
      c.push_back(k + "hold");
    }
  return c;
}
inline nlohmann::ordered_json cols_json(const std::vector<std::string> &cols) {
  nlohmann::ordered_json a = nlohmann::ordered_json::array();
  for (const std::string &c : cols)
    a.push_back(c);
  return a;
}
// j[key] 是否恰为当前代码的列名表 (J = json / ordered_json: 扫描读 / 回写比)
template <class J>
bool json_cols_are(const J &j, const char *key, const std::vector<std::string> &want) {
  const auto it = j.find(key);
  if (it == j.end() || !it->is_array() || it->size() != want.size())
    return false;
  for (size_t i = 0; i < want.size(); ++i)
    if (!(*it)[i].is_string() || (*it)[i].template get_ref<const std::string &>() != want[i])
      return false;
  return true;
}

inline nlohmann::ordered_json hold_json(const factor::stat::HoldStat &h) {
  nlohmann::ordered_json o = nlohmann::ordered_json::array();
  o.push_back(std::string(hold_token(h.hold)));
  for (int v : {h.n, h.n_rac, h.n_all, h.n_trig})
    o.push_back(v);
  detail::for_each_field(h, [&](const std::string &, const float &v) { o.push_back(sig4(v)); });
  nlohmann::ordered_json g = nlohmann::ordered_json::array();
  for (int k = 0; k < factor::stat::kGroups; ++k)
    g.push_back(sig4(h.grp[k]));
  o.push_back(g);
  return o;
}

// seg = 因子目录所在层 (HoldStat::seg 不落文件)
inline bool load_hold(const nlohmann::json &o, int seg, factor::stat::HoldStat &dst) {
  if (!o.is_array() || o.size() != hold_cols().size())
    return false;
  factor::stat::HoldStat h;
  size_t c = 0;
  if (!o[c].is_string() || !hold_parse(o[c++].get<std::string>(), h.hold))
    return false;
  for (int *p : {&h.n, &h.n_rac, &h.n_all, &h.n_trig}) {
    const nlohmann::json &e = o[c++];
    if (!e.is_number_integer())
      return false;
    *p = e.get<int>();
  }
  bool ok = true;
  detail::for_each_field(h, [&](const std::string &, float &v) {
    const nlohmann::json &e = o[c++];
    ok = ok && e.is_number();
    v = ok ? e.get<float>() : 0.f;
  });
  if (!ok)
    return false;
  const nlohmann::json &g = o[c];
  if (!g.is_array() || g.size() != static_cast<size_t>(factor::stat::kGroups))
    return false;
  for (int k = 0; k < factor::stat::kGroups; ++k) {
    const nlohmann::json &e = g[static_cast<size_t>(k)];
    if (!e.is_number())
      return false;
    h.grp[k] = e.get<float>();
  }
  h.seg = seg;
  dst = h;
  return true;
}

namespace detail {
// 一本流水的字段 (= define/Fee.hpp 字段表序, 与 flow_keys 同序)
template <class F, class Fn>
void for_each_flow(F &f, Fn &&fn) {
  for (auto &v : f.v)
    fn(v);
}
} // namespace detail

// 一个持有期的换手流水 (Table.hpp TurnStat; 因子文件 stat.turn[hold]): 只落整组 lv[0] (年换手 / 成本 / 期限结构净线; 尾部级只 Inspect 现算现用), 已实现的量 / 冲击和 (逐日 ÷ h̄, 记建仓日) 4 位有效
inline nlohmann::ordered_json turn_json(const TurnStat &t) {
  nlohmann::ordered_json o = nlohmann::ordered_json::array();
  for (const TurnFlow &f : t.lv[0].e)
    detail::for_each_flow(f, [&](double v) { o.push_back(sig4(v)); });
  return o;
}
inline bool load_turn(const nlohmann::json &o, TurnStat &dst) {
  if (!o.is_array() || o.size() != turn_cols().size())
    return false;
  TurnStat t;
  size_t i = 0;
  bool ok = true;
  for (TurnFlow &f : t.lv[0].e)
    detail::for_each_flow(f, [&](double &v) {
      const nlohmann::json &e = o[i++];
      ok = ok && e.is_number();
      v = ok ? e.get<double>() : 0.0;
    });
  if (!ok)
    return false;
  dst = t;
  return true;
}

// 一个持有期的调仓缓冲 (Table.hpp BufStat; 因子文件 stat.buf[hold]): 一行 = buf_cols() 列序, 已实现的量 4 位有效; 锚点型 (on = false) = null
inline nlohmann::ordered_json buf_json(const BufStat &b) {
  if (!b.on)
    return nullptr;
  nlohmann::ordered_json o = nlohmann::ordered_json::array();
  for (int r = 0; r < factor::stat::kBufRowN; ++r)
    for (int n = 0; n < factor::stat::kBufs; ++n) {
      o.push_back(sig4(b.ret[r][n]));
      detail::for_each_flow(b.flow[r][n], [&](double v) { o.push_back(sig4(v)); });
      o.push_back(sig4(b.hold[r][n]));
    }
  return o;
}
inline bool load_buf(const nlohmann::json &o, BufStat &dst) {
  if (o.is_null()) {
    dst = BufStat{};
    return true;
  }
  if (!o.is_array() || o.size() != buf_cols().size())
    return false;
  BufStat b;
  b.on = true;
  size_t i = 0;
  bool ok = true;
  const auto take = [&](double &v) {
    const nlohmann::json &e = o[i++];
    ok = ok && e.is_number();
    v = ok ? e.get<double>() : 0.0;
  };
  for (int r = 0; r < factor::stat::kBufRowN; ++r)
    for (int n = 0; n < factor::stat::kBufs; ++n) {
      take(b.ret[r][n]);
      detail::for_each_flow(b.flow[r][n], take);
      double h = 0.0;
      take(h);
      b.hold[r][n] = static_cast<float>(h);
    }
  if (!ok)
    return false;
  dst = b;
  return true;
}

// 因子表迷你 PDF ↔ JSON {lo, hi, y: [kMiniPdfPts]} (y 已归一到 [0, 1], 3 位小数够画)
inline nlohmann::ordered_json mini_pdf_json(const MiniPdf &p) {
  nlohmann::ordered_json o;
  o["lo"] = sig4(p.lo);
  o["hi"] = sig4(p.hi);
  nlohmann::ordered_json y = nlohmann::ordered_json::array();
  for (const float v : p.y)
    y.push_back(std::round(v * 1000.f) / 1000.0);
  o["y"] = y;
  return o;
}
inline bool load_mini_pdf(const nlohmann::json &o, MiniPdf &dst) {
  if (!o.is_object())
    return false;
  MiniPdf t;
  double lo = 0.0, hi = 0.0;
  if (!json_num(o, "lo", lo) || !json_num(o, "hi", hi))
    return false;
  t.lo = static_cast<float>(lo), t.hi = static_cast<float>(hi);
  const auto yit = o.find("y");
  if (yit == o.end() || !yit->is_array() || yit->size() != static_cast<size_t>(kMiniPdfPts))
    return false;
  for (int i = 0; i < kMiniPdfPts; ++i) {
    const nlohmann::json &v = (*yit)[static_cast<size_t>(i)];
    if (!v.is_number())
      return false;
    t.y[i] = v.get<float>();
  }
  dst = t;
  return true;
}

// 结果作用域头 ↔ 因子文件顶层 run (一轮评估内全部权重同一份; f = 根口径, ret = 收益口径): 只落文件行的读者要的 (作用域比对 / 评估期) 与 stat 的口径键
// (stat_ver / frame / ret / cost_top: 换了即旧 stat 不再对应); 形状 T / A、后端、评估时刻只 Inspect 现算现显
inline nlohmann::ordered_json scope_json(const StatScope &s, factor::stat::Frame f, factor::stat::Ret ret) {
  nlohmann::ordered_json j;
  j["stat_ver"] = factor::stat::kStatSemver;
  j["pool"] = s.pool;
  j["start_date"] = misc::dash(s.start_date);
  j["end_date"] = misc::dash(s.end_date);
  j["years"] = s.years;
  j["days"] = s.days;
  j["frame"] = factor::stat::frame_name(f);
  j["ret"] = factor::stat::ret_token(ret);
  j["cost_top"] = s.cost_top;
  return j;
}

// 一个根的评估结果 ↔ stats[i] (scope_json 之外的, 同样只落文件行的读者要的): 标量首段, holds / lob (可算的盘口段万元; 固定段恒可算) / turn / 小图 /
// 分年 (years[hold] = [[年, 窗数, rIC, 中位窗 mono, 年换手] …]; agent 分年) / 滚动窗 (roll[hold] = [窗数, 中位窗 mono]; 父行代表权重 / agent score) 各一段
inline nlohmann::ordered_json eval_json(const EvalStat &st) {
  nlohmann::ordered_json j;
  j["valid_pct"] = sig4(st.valid_pct);
  j["rank_pct"] = sig4(st.rank_pct);
  j["eval_ms"] = sig4(st.eval_ms);
  nlohmann::ordered_json holds = nlohmann::ordered_json::array(), ic = nlohmann::ordered_json::array();
  for (int k = 0; k < st.n_hold; ++k) {
    holds.push_back(hold_json(st.hold[k]));
    ic.push_back(mini_pdf_json(st.ic_pdf[k]));
  }
  j["holds"] = holds;
  nlohmann::ordered_json lob = nlohmann::ordered_json::array(), turn = nlohmann::ordered_json::array();
  for (int q = 0; q < kLobAmts; ++q)
    if (lob_has(st.lob, static_cast<LobAmt>(q)))
      lob.push_back(kLobWan[q]);
  nlohmann::ordered_json buf = nlohmann::ordered_json::array();
  for (int k = 0; k < st.n_hold; ++k) {
    turn.push_back(turn_json(st.turn[k]));
    buf.push_back(buf_json(st.buf[k]));
  }
  j["lob"] = lob;
  j["turn"] = turn;
  j["buf"] = buf;
  j["ic_pdf"] = ic;
  j["alpha_pdf"] = mini_pdf_json(st.alpha_pdf);
  nlohmann::ordered_json years = nlohmann::ordered_json::array();
  for (int k = 0; k < st.n_hold; ++k) {
    nlohmann::ordered_json ys = nlohmann::ordered_json::array();
    for (const YearStat &y : st.years[k])
      ys.push_back(nlohmann::ordered_json::array({y.year, y.wins, sig4(y.ric), sig4(y.med), sig4(y.turn)}));
    years.push_back(ys);
  }
  j["years"] = years;
  nlohmann::ordered_json roll = nlohmann::ordered_json::array();
  for (int k = 0; k < st.n_hold; ++k) {
    const factor::stat::Roll &r = st.roll[k];
    roll.push_back(nlohmann::ordered_json::array({r.n, sig4(r.med)}));
  }
  j["roll"] = roll;
  return j;
}

// scope_json + eval_json 的逆: run 口径与 f / ret 不符 / stat_ver ≠ kStatSemver / 任一处不合 → false (dst 不动)
inline bool load_eval(const nlohmann::json &run, const nlohmann::json &j, int seg, factor::stat::Frame f, factor::stat::Ret ret, EvalStat &dst) {
  if (!run.is_object() || !j.is_object() || !json_str_is(run, "frame", factor::stat::frame_name(f)) || !json_str_is(run, "ret", factor::stat::ret_token(ret)))
    return false;
  if (int ver = 0; !json_int(run, "stat_ver", ver) || ver != factor::stat::kStatSemver)
    return false;
  EvalStat t;
  const auto str = [](const nlohmann::json &o, const char *key, std::string &out) {
    const auto it = o.find(key);
    if (it == o.end() || !it->is_string())
      return false;
    out = it->get<std::string>();
    return true;
  };
  const auto ymd = [&](const nlohmann::json &o, const char *key, misc::Ymd &out) {
    std::string s;
    if (!str(o, key, s))
      return false;
    out = misc::parse_ymd(s);
    assert(out && "因子文件 run 日期非 YYYY-MM-DD");
    return true;
  };
  StatScope &sc = t.scope;
  if (!str(run, "pool", sc.pool) || !ymd(run, "start_date", sc.start_date) || !ymd(run, "end_date", sc.end_date))
    return false;
  if (!json_int(run, "years", sc.years) || sc.years < 0 || !json_int(run, "days", sc.days))
    return false;
  if (!json_num(run, "cost_top", sc.cost_top))
    return false;
  double v = 0;
  if (!json_num(j, "valid_pct", v))
    return false;
  t.valid_pct = static_cast<float>(v);
  if (!json_num(j, "rank_pct", v))
    return false;
  t.rank_pct = static_cast<float>(v);
  if (!json_num(j, "eval_ms", t.eval_ms))
    return false;
  const auto hit = j.find("holds");
  if (hit == j.end() || !hit->is_array() || hit->empty() || hit->size() > static_cast<size_t>(kHoldCount))
    return false;
  t.n_hold = static_cast<int>(hit->size());
  const size_t H = hit->size();
  for (size_t k = 0; k < H; ++k)
    if (!load_hold((*hit)[k], seg, t.hold[k]))
      return false;
  const auto mit = j.find("lob");
  if (mit == j.end() || !mit->is_array() || mit->size() > static_cast<size_t>(kLobAmts))
    return false;
  for (const nlohmann::json &w : *mit) {
    AmtId a = kAmtFixed;
    if (!w.is_number_integer() || !amt_of_wan(w.get<int>(), a) || !is_lob(a))
      return false;
    t.lob |= lob_bit(lob_of(a));
  }
  const auto tit = j.find("turn");
  if (tit == j.end() || !tit->is_array() || tit->size() != H)
    return false;
  for (size_t k = 0; k < H; ++k)
    if (!load_turn((*tit)[k], t.turn[k]))
      return false;
  const auto bit = j.find("buf");
  if (bit == j.end() || !bit->is_array() || bit->size() != H)
    return false;
  for (size_t k = 0; k < H; ++k)
    if (!load_buf((*bit)[k], t.buf[k]) || t.buf[k].on != hold_offset(t.hold[k].hold))
      return false;
  const auto pit = j.find("ic_pdf");
  if (pit == j.end() || !pit->is_array() || pit->size() != H)
    return false;
  for (size_t k = 0; k < H; ++k)
    if (!load_mini_pdf((*pit)[k], t.ic_pdf[k]))
      return false;
  const auto ait = j.find("alpha_pdf");
  if (ait == j.end() || !load_mini_pdf(*ait, t.alpha_pdf))
    return false;
  const auto yit = j.find("years");
  if (yit == j.end() || !yit->is_array() || yit->size() != H)
    return false;
  for (size_t k = 0; k < H; ++k) {
    const nlohmann::json &ys = (*yit)[k];
    if (!ys.is_array())
      return false;
    for (const nlohmann::json &y : ys) {
      if (!y.is_array() || y.size() != 5)
        return false;
      for (size_t i = 0; i < 5; ++i)
        if (i < 2 ? !y[i].is_number_integer() : !y[i].is_number())
          return false;
      t.years[k].push_back({.year = y[0].get<int>(), .wins = y[1].get<int>(), .ric = y[2].get<float>(), .med = y[3].get<float>(), .turn = y[4].get<float>()});
    }
  }
  const auto rit = j.find("roll");
  if (rit == j.end() || !rit->is_array() || rit->size() != H)
    return false;
  for (size_t k = 0; k < H; ++k) {
    const nlohmann::json &r = (*rit)[k];
    if (!r.is_array() || r.size() != 2 || !r[0].is_number_integer() || !r[1].is_number())
      return false;
    t.roll[k] = {.n = r[0].get<int>(), .med = r[1].get<double>()};
  }
  dst = std::move(t);
  return true;
}

} // namespace GUI::Engine