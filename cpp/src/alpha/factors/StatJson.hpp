// 评估结果 (EvalStat) 的 JSON 清单: io(Ar &, T &) 两向一份 (载体与入口见 lib/disk/Json.hpp: JsonOut ⇄ JsonIn, json_of ⇄ json_to; 浮点 4 位有效).
//   文件只落读文件行的地方 (因子表列 / 悬停表 / Inspect 期限结构 / agent 结果) 用得到的字段, 不多不少; 没落的字段载入后为 0, 文件行上不可读.
//   布局 = 清单: 权重文件顶层 run = 作用域 (StatScope, 首键 stat_ver) ⇄ holds[档].stat = 一个根的评估 (EvalStat):
//     标量 valid_pct / rank_pct / eval_ms + 逐持有期 [n_hold] 各段: holds (HoldStat 定序数组: 档 + 调仓时刻 + 4 计数 + detail::fields 序浮点 + group) / turn (整组多空本 TurnFlow 字段) /
//     buf (各本 持仓率行 × 缓冲率档 × (收益和 + TurnFlow 字段 + 日均持仓只数)) / ic_pdf ({lo, hi, y}) / tod ([点…], 无样本 null) / years ([年, 窗数, rIC, 中位窗 mono, 年换手] …) /
//     roll ([窗数, 中位窗 mono]) + alpha_pdf.
//   改了清单 (列序 / 列集) 或口径即升 kStatSemver: run.stat_ver 对不上 → 整份 stat 作废 (load_eval); 其余读向不合即抛 (disk::need), 由权重件的 disk::load 删件.
#pragma once

#include "alpha/factors/Table.hpp" // TurnStat / BufStat / MiniPdf / YearStat / EvalStat
#include "lib/disk/Json.hpp"
#include "lib/factor/stat/Contract.hpp"
#include "lib/factor/stat/Fold.hpp"

#include <array>
#include <string>
#include <vector>

namespace alpha::factors {

namespace detail {
// HoldStat 落文件的浮点字段 (定序) = 文件行的读者要的, 其余 (矩的 skew / kurt 等) 不落
inline auto fields(factor::stat::HoldStat &h) {
  return std::array{&h.ric.mean, &h.ric.sd, &h.ric.ir, &h.ric.t, &h.ric.pos, &h.rac.mean, &h.rac.sd, &h.ls.mean, &h.ls.sd, &h.ls.ir, &h.ls.t, &h.ls.pos, &h.beta, &h.mono,
                    &h.end_n, &h.cap, &h.ann, &h.sharpe};
}
} // namespace detail

// ---- 清单 (自底向上) ----
// 一个持有期的三级 (定序): 档 + 调仓时刻 + 4 计数 + 浮点字段 + group; seg 不落 (载入时由因子目录的层给)
template <class Ar>
void io(Ar &ar, factor::stat::HoldStat &h) {
  std::string tok = Ar::kLoad ? std::string() : std::string(hold_token(h.hold));
  ar(nullptr, tok);
  if constexpr (Ar::kLoad) {
    disk::need(hold_parse(tok, h.hold), "权重 stat: 持有期 token 不认识");
  }
  for (int *p : {&h.row, &h.n, &h.n_rac, &h.n_all, &h.n_trig})
    ar(nullptr, *p);
  for (float *p : detail::fields(h))
    ar(nullptr, *p);
  disk::fixed(ar, nullptr, factor::stat::kGroups, [&](size_t k) { ar(nullptr, h.group[k]); });
}
// 一本流水 (lib/rule/Fee.hpp 字段表序, 各金额段冲击齐备)
template <class Ar>
void io(Ar &ar, rule::TurnFlow &f) {
  for (double &v : f.v)
    ar(nullptr, v);
}
// 换手: 只落整组 lv[0] (年换手 / 成本 / 期限结构净线; 尾部级只 Inspect 现算现用)
template <class Ar>
void io(Ar &ar, TurnStat &t) {
  io(ar, t.lv[0]);
}
// 调仓缓冲: 各本 (持仓率行 × 缓冲率档) × (收益和 + 流水 + 日均持仓只数)
template <class Ar>
void io(Ar &ar, BufStat &b) {
  for (int r = 0; r < factor::stat::kBufRowN; ++r)
    for (int n = 0; n < factor::stat::kBufs; ++n) {
      ar(nullptr, b.ret[r][n]);
      io(ar, b.flow[r][n]);
      ar(nullptr, b.hold[r][n]);
    }
}
template <class Ar>
void io(Ar &ar, MiniPdf &p) {
  ar("lo", p.lo);
  ar("hi", p.hi);
  disk::fixed(ar, "y", kMiniPdfPts, [&](size_t i) { ar(nullptr, p.y[i]); });
}
// 日内 rIC 小图: 各点 (无样本 null)
template <class Ar>
void io(Ar &ar, MiniTod &t) {
  ar.arr(nullptr, t.n, [&](int i) {
    disk::need(i < kMiniTodPts, "权重 stat: 日内 rIC 小图点数超上限");
    ar(nullptr, t.y[i]);
  });
}
// 分年: 只落判稳定性的 [年, 窗数, rIC, 中位窗 mono, 年换手]
template <class Ar>
void io(Ar &ar, YearStat &y) {
  ar(nullptr, y.year);
  ar(nullptr, y.wins);
  ar(nullptr, y.ric);
  ar(nullptr, y.med);
  ar(nullptr, y.turn);
}
// 滚动窗: [窗数, 中位窗 mono] (父行代表权重 / agent score)
template <class Ar>
void io(Ar &ar, factor::stat::Roll &r) {
  ar(nullptr, r.n);
  ar(nullptr, r.med);
}
// 作用域 (文件顶层 run, 一轮评估内全部档同一份): 格式版本 + 作用域比对 / 评估期; 口径 (frame / ret) 由权重头的模板 / type 定, 形状 / 后端 / 评估时刻只 Inspect 现显
template <class Ar>
void io(Ar &ar, StatScope &s) {
  int ver = factor::stat::kStatSemver; // 读向已由 load_eval 先核
  ar("stat_ver", ver);
  ar("pool", s.pool);
  disk::ymd(ar, "start_date", s.start_date);
  disk::ymd(ar, "end_date", s.end_date);
  ar("years", s.years);
  ar("days", s.days);
  ar("cost_top", s.cost_top);
}
// 一个根的评估 (holds[档].stat; 作用域另在 run)
template <class Ar>
void io(Ar &ar, EvalStat &s) {
  ar("valid_pct", s.valid_pct);
  ar("rank_pct", s.rank_pct);
  ar("eval_ms", s.eval_ms);
  if constexpr (Ar::kLoad)
    s.by_hold.clear();
  size_t count = s.by_hold.size();
  ar.arr("holds", count, [&](size_t k) {
    disk::need(count <= rule::kHoldCount, "权重 stat: 持有期数超上限");
    if constexpr (Ar::kLoad)
      if (k == 0)
        s.by_hold.resize(count);
    ar.row(nullptr, [&] { io(ar, static_cast<factor::stat::HoldStat &>(s.by_hold[k])); });
  });
  const auto each = [&](const char *key, auto &&fn) { disk::fixed(ar, key, count, [&](size_t k) { fn(s.by_hold[k]); }); };
  each("turn", [&](HoldEval &h) { ar.row(nullptr, [&] { io(ar, h.turn); }); });
  each("buf", [&](HoldEval &h) { ar.row(nullptr, [&] { io(ar, h.buf); }); });
  each("ic_pdf", [&](HoldEval &h) { ar.obj(nullptr, [&] { io(ar, h.ic_pdf); }); });
  each("tod", [&](HoldEval &h) { io(ar, h.tod); });
  ar.obj("alpha_pdf", [&] { io(ar, s.alpha_pdf); });
  each("years", [&](HoldEval &h) {
    std::vector<YearStat> &ys = h.years;
    size_t n = ys.size();
    ar.arr(nullptr, n, [&](size_t i) {
      if constexpr (Ar::kLoad)
        if (i == 0)
          ys.resize(n);
      ar.row(nullptr, [&] { io(ar, ys[i]); });
    });
  });
  each("roll", [&](HoldEval &h) { ar.row(nullptr, [&] { io(ar, h.roll); }); });
}

// 一档的 stat 读回: run.stat_ver ≠ kStatSemver → false (整份 stat 作废, 下次 Run 覆盖); seg = 因子目录所在层
inline bool load_eval(const nlohmann::json &run, const nlohmann::json &j, int seg, EvalStat &dst) {
  if (run.value("stat_ver", 0) != factor::stat::kStatSemver)
    return false;
  disk::json_to(run, dst.scope);
  disk::json_to(j, dst);
  for (HoldEval &h : dst.by_hold)
    h.seg = seg;
  return true;
}

} // namespace alpha::factors
