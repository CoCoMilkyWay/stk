#include "agent/engine/base/Config.hpp"
#include "agent/engine/tools/view/Factor.hpp"
#include "lib/base/text/Str.hpp"

#include <algorithm>
#include <cmath>
#include <functional>
#include <numeric>
#include <utility>

namespace agent::view::detail {

using text::bp2;
using text::plain;

namespace {

// 累计对数的界: 近 0 写 0
std::string cum3(double x) { return std::fabs(x) < 5e-4 ? std::string("0") : text::fmt("%+.3f", x); }
// 金额段: 万元整亿写亿
std::string amount_text(int wan) { return wan >= 10000 && wan % 10000 == 0 ? std::to_string(wan / 10000) + " 亿" : base::thou(wan) + " 万"; }
// 缓冲本的写法: 持仓率 · N
std::string book_name(st::BufAt b) { return "前 " + text::fmt("%g%%", b.in() * 100) + " · N " + text::fmt("%g", st::buf_n(b.n)); }
constexpr size_t kEndCells = 100;
std::string held_n(double x) { return x < 1.0 ? text::fmt("%.1f", x) : text::fmt("%.0f", x); }

} // namespace

// ---- 总览: 覆盖 · 20 组 · LS 累计 · 成本按金额段 · 要点 + 逐行 rIC 的分布 ----
void FactorScan::overview(ViewRes &R) const {
  const st::HoldStat &H = *ev.H;
  const std::vector<double> &g = groups;
  R.groups = g;
  double mid = 0.0;
  for (int k = 5; k < 15; ++k)
    mid += g[static_cast<size_t>(k)] / 10.0;
  // LS 累计 (净, 对数): 日收益 − 日均成本 (与 Inspect 净线同: 毛 − 均摊换手成本)
  const double day_cost = ls.cost * ls.ppy / rule::kDaysPerYear;
  double lc = 0.0, peak = 0.0, dd = 0.0;
  int dd0 = 0, dd1 = 0, pk = 0;
  std::map<int, double> month_end;
  for (int d = 0; d < static_cast<int>(ev.ls.size()); ++d) {
    lc += std::log1p(static_cast<double>(ev.ls[static_cast<size_t>(d)]) - day_cost);
    R.ls.push_back(lc), R.ls_ticks.push_back(base::dash(ev.dates[static_cast<size_t>(d)]));
    month_end[ev.dates[static_cast<size_t>(d)] / 100] = lc;
    if (lc > peak)
      peak = lc, pk = d;
    if (lc - peak < dd)
      dd = lc - peak, dd0 = pk, dd1 = d;
  }
  std::vector<double> mcum;
  for (const auto &[m, v] : month_end)
    mcum.push_back(v);
  std::string costs;
  for (int a = 0; a < rule::kAmtCount; ++a) {
    const rule::AmountId id = static_cast<rule::AmountId>(a);
    const st::Pnl p = id == env.ctx->cost.amount ? ls : ev.H->ls_pnl(id, env.ctx->fee);
    costs += (costs.empty() ? "" : " · ") + amount_text(amount_wan(id)) + " " + text::ubp2(p.cost) + "bp → " + (costs.empty() ? "净多空 " : "") + bp2(p.net()) + "bp";
  }
  // 要点; 候选名已定向, 不随 (本段) mono 的号反判
  const char *lower = sg > 0 ? "低" : "高";
  std::vector<Item> notes;
  if (seg > 1 && !weak.empty())
    notes.emplace_back("时段: " + weak + ", 远" + lower + "于全期 " + text::f2(mono) + " (收益 · 时间)");
  std::vector<double> m_mono;
  for (const auto &[m, x] : months)
    if (x->ok())
      m_mono.push_back(x->mono());
  std::vector<double> m_sort = m_mono;
  const double m_mid = m_mono.empty() ? kNaN : math::median(m_sort);
  std::vector<std::pair<double, int>> bad_m;
  for (const auto &[m, x] : months)
    if (x->ok() && sg * (m_mid - x->mono()) > 0.3)
      bad_m.emplace_back(sg * x->mono(), m);
  std::sort(bad_m.begin(), bad_m.end());
  if (!bad_m.empty()) {
    std::vector<std::string> worst;
    for (size_t i = 0; i < std::min<size_t>(4, bad_m.size()); ++i)
      worst.push_back(base::dash_ym(bad_m[i].second) + " " + text::f2(sg * bad_m[i].first));
    notes.emplace_back("月份: " + std::to_string(bad_m.size()) + " / " + std::to_string(m_mono.size()) + " 个月 mono 比各月中位 " + text::f2(m_mid) + " " + lower + " 0.3 以上, 最差 " + base::str::join(worst, " · ") +
                       (bad_m.size() > 4 ? " …" : "") + " (收益 · 时间)");
  }
  if (sg * t3 < sg * t2)
    notes.emplace_back("尾部: 最极端一截毛多空 " + bp2(t3) + "bp 比上一截 " + bp2(t2) + "bp 回落 (收益 · 尾部)");
  for (size_t j = 0; j < names.size(); ++j) {
    if (ct.fric.n && std::fabs(ct.fric.mean()) >= kRicFloor && ct.sric[j].mean() / ct.fric.mean() < 0.7)
      notes.emplace_back("影子: " + names[j] + " 剥后 rIC " + text::r3(ct.fric.mean()) + " → " + text::r3(ct.sric[j].mean()) + ", 掉 " + text::pct(1.0 - ct.sric[j].mean() / ct.fric.mean()) + " (对照 · 参照)");
    if (split(j))
      notes.emplace_back("条件: " + names[j] + " 低 1/3 rIC " + text::r3(ct.third[j][0].mean()) + ", 高 1/3 " + text::r3(ct.third[j][2].mean()) + " (对照 · 参照)");
  }
  if (ls.gross > 0 && (ls.cost > 0.5 * ls.gross || ls.net() <= 0))
    notes.emplace_back("成本: 成本吃掉毛多空的 " + text::pct(ls.cost / ls.gross) + " (收益 · 期限)");
  if (notes.empty())
    notes.emplace_back("无");
  const std::string ric6 = stats6(ev.ric, text::r3);
  R.pg.h3("总览")
      .bullets({how_of({"每期 = 一行建的那批仓从开仓到平仓", "超额 = 减同一行的池内均值, 毛多空 = (G20 − G1) / 2", "有值 = 有值格 / 在池格, 可秩 = 可秩格 / 有值格 (并列不超一组)",
                        "触发 = 有仓行 / 可评行, 利用 = 每端只数 / 满仓只数", "要点只列过门槛的现象, 每条指向出处",
                        "门槛: 时段 mono 比全期低 0.3 · 月份 mono 比各月中位低 0.3 · 尾部最极端一截回落 · 只剥某参照 rIC 掉 30% · 三等分高 / 低 rIC 差 2 倍 · 成本占毛多空 50%",
                        "影子 / 条件只看 |rIC| ≥ " + text::num(kRicFloor) + " 的 (rIC ≈ 0 时比例无意义)", "非候选名 (按原样排序) 的 mono < 0 时各门槛按反向判: 更负 = 更强; 候选名已定向, 不反判"}),
                read_of({"中段偏离 0 = 只有两端有用", "逐行 rIC 的 median ≪ mean = 靠少数行撑着", "可秩 / 利用远低于 100% = 并列多或建不满仓, 分组不可信"}),
                "覆盖: 有值 " + text::pct(ev.est.valid_pct / 100.0) + " · 可秩 " + text::pct(ev.est.rank_pct / 100.0) + " · 触发 " + text::pct(st::trigger_of(H)) + " · 利用 " + text::pct(st::util_of(H)),
                "20 组每期超额 G1 → G20 " + text::bars(g) + " [G1 " + bp2(g.front()) + ", G20 " + bp2(g.back()) + "] · 中段 G6–G15 均值 " + bp2(mid) + "bp",
                "LS 累计 (净, 对数) " + base::dash_ym(ev.dates.front() / 100) + " → " + base::dash_ym(ev.dates.back() / 100) + " " + text::bars(mcum) + " [" + cum3(*std::ranges::min_element(mcum)) + ", " +
                    cum3(*std::ranges::max_element(mcum)) + "] · 最大回撤 " + text::fmt("%.1f%%", (std::exp(dd) - 1.0) * 100.0) +
                    (dd < 0 ? " (" + base::dash(ev.dates[static_cast<size_t>(dd0)]) + " ~ " + base::dash(ev.dates[static_cast<size_t>(dd1)]) + ")" : std::string()),
                "成本按金额段 (每期): " + costs, nest("要点", std::move(notes))})
      .table({{"分布", "min,-1std,mean,median,+1std,max", "dist(pdf)"}, {{"逐行 rIC", ric6, pdf(ev.ric, false)}}})
      .plot(0)
      .plot(1);
}

// ---- 收益: 期限 · 尾部 · 时间; 折叠 = 收益一行 + 弱处一行 ----
void FactorScan::returns(ViewRes &R) const {
  Page &pg = R.pg;
  const st::HoldStat &H = *ev.H;
  const std::vector<double> &g = groups;
  const std::string level = env.ctx->level;
  // 算不出统计的提醒: 有统计的行太少 / 每端只数太少 (因子本身的原因, 照给收益)
  pg.h3("收益");
  std::vector<Item> warn;
  if (const double okr = H.n_all ? static_cast<double>(H.n) / static_cast<double>(H.n_all) : 0.0; okr < kOkRows)
    warn.emplace_back("提醒: 有统计的行 " + base::thou(H.n) + " / 共 " + base::thou(H.n_all) + " 行 (截面上取值并列太多或有值格太少, 多数行分不出 20 组)");
  if (H.end_n < kEndMin && H.cap >= kEndMin)
    warn.emplace_back("提醒: 每端每行平均 " + held_n(H.end_n) + " 只 (满仓 " + text::fmt("%.0f", H.cap) + " 只, < " + std::to_string(kEndMin) + "), 并列多或建不满, 分组的数噪声大");
  if (!warn.empty())
    pg.bullets(std::move(warn));
  pg.h4("期限").bullets({how_of({"同一因子换持有期重算", "持有期: Nm = N 分钟后同价点平; close = 当日收盘撮合平; T+1开 = 次日开盘撮合平; T+N = N 日后同一行平",
                                 "close / T+1开 整开整平从不交接, 成本按两侧撮合价算", "因子层 (" + level + ") 上不成立的持有期 (短于或不整除行长) 不列; 统计不足 3 行的写 —",
                                 "中位 mono = 滚动窗 (评估期 / " + std::to_string(st::kRollParts) + ") mono 的中位, Search 打分用, 全期 mono 门槛用", "rAC = 因子秩隔一个持有期的截面自相关",
                                 "两条线: 多空 = ½ (G20 做多 − G1 做多), 两本各半资金; 缓冲多头 = 该持有期调仓缓冲 (持仓 · 调仓) 里净多头最高的一本 (日均持仓 ≥ " +
                                     text::num(alpha::factors::kBufMinHold) + " 只), 写成 持仓率 · N",
                                 "每期格 = 毛 − 成本 = 净 (bp, 成本金额段 " + amount_name(env.ctx->cost.amount) + "); 年化 = 每期净 × 每年期数; 年换手 = 单边倍数 (多空 = 两端均)", "SR = 多空日净值 Sharpe, β = 多空对市场",
                                 "每期数随持有期变长自然变大, 不同持有期按年化比", "本会话 = 会话作用域的持有期, 其余各节都按它算", "* = 该列年化最高"}),
                         read_of({"* 所在 = 收益到位的节奏", "* 不在本会话 = 信号节奏与持有期不配, 调表达式的平滑窗口", "短期限净为负 = 换手吃光", "长期限 mono 回落 = 信号衰减",
                                  "rAC 低 = 成员换得快, 换手高", "β 偏离 0 = 多空带了市场方向", "缓冲多头远好于多空 = 收益在头部, 或缓冲省下的成本多"})});
  const auto per = [](const st::Pnl &p) { return Cell(bp2(p.gross) + " − " + text::ubp2(p.cost) + " = " + bp2(p.net()), p.net()); };
  Tab tt{{"持有期", "mono", "中位 mono", "rIC", "rICIR", "rAC", "多空 每期 bp", "多空 年化", "多空 SR", "多空 β", "多空 年换手", "缓冲多头 本", "缓冲多头 每期 bp", "缓冲多头 年化",
          "缓冲多头 年换手"},
         {}};
  for (int h = 0; h < rule::kHoldCount; ++h) {
    const rule::HoldId id = static_cast<rule::HoldId>(h);
    const Horizon &m = ev.hs[static_cast<size_t>(h)];
    if (!hold_ok(id, factor::geo_of(seg)))
      continue;
    if (!m.x) {
      tt.rows.push_back({hold_name(id), "—", "—", "—", "—", "—", "—", "—", "—", "—", "—", "—", "—", "—", "—"});
      continue;
    }
    const alpha::factors::HoldEval &x = *m.x;
    std::string label = hold_cell(id, seg);
    if (id == env.ctx->hold)
      label.insert(label.size() - 1, ", 本会话");
    std::vector<Cell> row{label, Cell(text::r3(x.mono), x.mono), Cell(text::r3(x.roll.med), x.roll.med), Cell(text::r4(x.ric.mean), x.ric.mean), text::f2(x.ric.ir), text::f2(x.rac.mean),
                          per(m.ls), Cell((h == ev.best_h ? "*" : "") + text::chg1(m.ls.ann()), m.ls.ann()), Cell(text::fmt("%+.1f", x.sharpe), x.sharpe), text::fmt("%+.2f", x.beta),
                          base::thou(m.ls.turn())};
    if (!m.best.valid())
      row.insert(row.end(), {"— (没有日均持仓 ≥ " + text::num(alpha::factors::kBufMinHold) + " 只的本)", "—", "—", "—"});
    else
      row.insert(row.end(), {book_name(m.best), per(m.buf), Cell((h == ev.best_b ? "*" : "") + text::chg1(m.buf.ann()), m.buf.ann()), base::thou(m.buf.turn())});
    tt.rows.push_back(std::move(row));
  }
  pg.table(std::move(tt));
  // 尾部
  Tab tl{{"截取", "占截面", "每端每行只数", "G20 端每期超额 bp", "G1 端每期超额 bp", "毛多空 bp"},
         {{"整组", text::fmt("%g%%", 100.0 / kGroups), held_n(H.end_n), Cell(bp2(g.back()), g.back()), Cell(bp2(g.front()), g.front()), Cell(bp2(ls.gross), ls.gross)}}};
  for (const int j : tails) {
    const double fr = st::tail_frac(j), a0 = all.tail_of(0, j), a1 = all.tail_of(1, j);
    tl.rows.push_back({"组内最极端 " + text::fmt("%g%%", fr * 100), text::fmt("%g%%", fr * 100.0 / kGroups), held_n(all.tail_held(0, j)), Cell(bp2(a0), a0), Cell(bp2(a1), a1), Cell(bp2(tail_ls(j)), tail_ls(j))});
  }
  pg.h4("尾部").bullets({how_of({"两端组内按池内秩再截更极端的一截", "两端每行只数都与上一截相同的截不列 (落在同几只票上)"}), read_of({"越极端越强 = 信号在极值", "最极端一截回落 = 极值处是噪声", "随截取不单调 = 极值处不稳, 收益别指望尾部"})}).table(std::move(tl));
  // 时间
  std::vector<double> mm;
  std::vector<std::string> neg;
  for (const auto &[m, x] : months) {
    mm.push_back(x->mono());
    if (sg * x->mono() < 0)
      neg.push_back(base::dash_ym(m));
  }
  assert(!months.empty() && "有统计即有行");
  std::vector<double> mm_s = mm;
  const std::string rev = sg > 0 ? "mono < 0" : "mono > 0 (与全期反号)";
  std::vector<Item> how{seg > 1 ? "日内按时段 (行的覆盖段; 每段 " + std::to_string(part_rows(seg, env.ctx->open)) + " 行, 竞价 " + std::to_string(env.ctx->open) + " 行; 日数见评估张量), 跨日按月"
                                : std::string("日层只按月, 不切日内时段"),
                        "各月每月一字; 交易日不足 " + std::to_string(kMonthDays) + " 日的月 (首尾残月) 不计"};
  if (factor.frame == st::Frame::Ts)
    how.emplace_back("端组占用 = G20 / G1 各自每行平均只数占全池之比, 均匀 = " + text::pct(1.0 / kGroups) + (seg > 1 ? " (时段表一列)" : ""));
  std::vector<Item> tb{how_of(std::move(how)), read_of({"某时段 mono 低 = 该段失效", "与因子方向反号的月份 (下面列出) 连成片 = 只在部分行情成立"}),
                       "各月 mono " + base::dash_ym(months.front().first) + " → " + base::dash_ym(months.back().first) + " " + text::bars(mm, mm.size()) + " · 各月 mono 的中位 " + text::r3(math::median(mm_s)) + " · " + rev +
                           " 的月份 " + std::to_string(neg.size()) + " 个" + (neg.empty() ? "" : " (" + base::str::join(neg, " · ") + ")")};
  const auto occupy = [](const st::Sum &x) {
    if (!x.ok() || x.h.cap <= 0)
      return std::string("—");
    const double pool = x.h.cap / x.ok() * kGroups;
    return text::pct(x.held(kG20) / pool) + " / " + text::pct(x.held(kG1) / pool);
  };
  if (seg == 1 && factor.frame == st::Frame::Ts)
    tb.emplace_back("端组占用 G20 / G1: " + occupy(all));
  pg.h4("时间").bullets(std::move(tb));
  if (seg > 1) {
    Tab tp{{"时段", "mono", "毛多空 bp", "rIC", "20 组 G1 → G20"}, {}};
    if (factor.frame == st::Frame::Ts)
      tp.head.push_back("端组占用 G20 / G1");
    for (size_t i = 0; i < ps.size(); ++i) {
      const st::Sum &x = by_tod[i];
      std::vector<Cell> row{ps[i].name, Cell(text::r3(x.mono()), x.mono()), Cell(bp2(x.ls_of()), x.ls_of()), Cell(text::r4(x.ric_mean()), x.ric_mean()), x.ok() ? text::bars(groups_of(x)) : "—"};
      if (factor.frame == st::Frame::Ts)
        row.emplace_back(occupy(x));
      tp.rows.push_back(std::move(row));
    }
    pg.table(std::move(tp));
  }
  // 折叠
  const double tf = st::tail_frac(tails.back());
  std::vector<double> chain{ls.gross}; // 整组 → 各截 的毛多空
  for (const int j : tails)
    chain.push_back(tail_ls(j));
  const bool stronger = sg > 0 ? std::ranges::is_sorted(chain) : std::ranges::is_sorted(chain, std::ranges::greater{});
  const char *tail_kind = stronger ? "越极端越强" : sg * t3 < sg * t2 ? "最极端一截回落"
                                                                      : "随截取不单调";
  R.keys.push_back("收益: 全期 mono " + text::r3(mono) + " · 中位 mono " + text::r3(med) + " · rIC " + text::r4(ric) + " · rAC " + text::f2(H.rac.mean) + " · 每期毛多空 " + bp2(ls.gross) + "bp · 净多空 " +
                   bp2(ls.net()) + "bp" +
                   (ev.best_h >= 0 ? " (年化最高: 多空 " + hold_name(static_cast<rule::HoldId>(ev.best_h)) + (ev.best_b >= 0 ? " · 缓冲多头 " + hold_name(static_cast<rule::HoldId>(ev.best_b)) : std::string()) + "; 本会话 " + hold_name(env.ctx->hold) + ")"
                                   : std::string()) +
                   "; 尾部" + tail_kind + " (整组 " + bp2(ls.gross) + "bp → 最极端 " + text::fmt("%g%%", tf * 100) + " 毛多空 " + bp2(t3) + "bp)");
  std::vector<std::string> w2;
  if (!weak.empty())
    w2.push_back(weak);
  if (!neg.empty())
    w2.push_back(base::str::join(neg, " / ") + " " + rev);
  for (size_t j = 0; j < names.size(); ++j)
    if (split(j))
      w2.push_back(plain(names[j]) + " 高 1/3 rIC " + text::r3(ct.third[j][2].mean()) + " (低 1/3 " + text::r3(ct.third[j][0].mean()) + ")");
  if (!w2.empty())
    R.keys.push_back("弱处: " + base::str::join(w2, " · "));
}

// ---- 对照: 参照; 折叠 = 影子一行 ----
void FactorScan::contrast(ViewRes &R) const {
  const size_t M = names.size();
  R.pg.h3("对照").h4("参照").bullets({how_of({"参照 = 内置 (" + base::str::join(b_names, " / ") + ") + exprs", "ρ 按因子方向", "下表与剥后分层在同一组抽样行上算",
                                              nest("剥后 rIC", {"因子秩对它的秩逐行截面回归, 残差与收益秩的协方差按因子秩 σ 归一 (= rIC 里它解释不掉的那份; 同一份信息 → 0)", "末行全部一起扣"}),
                                              nest("三等分 rIC", {"按它的值逐行分低 / 中 / 高三段"}),
                                              nest("三等分两端", {"同一三段里, 真持有于因子 G20 / G1 的格每期超额 (与 20 组同一份持仓, 计可成交); 落进的格不足 " + std::to_string(kEndCells) + " 个写 —"}),
                                              nest("全部一起剥后分层", {"全部参照一起扣掉后的残差重排秩, 再分 20 组"})}),
                                      read_of({"剥后 rIC 掉得多 = 它的影子", "三等分 rIC 差得多 = 只在某段成立", "三等分两端某段 G20 为负 / G1 为正 = 该端在这类票上判反, 端弱就看它被哪个参照的哪一段拖累",
                                               "全部一起剥后仍分层 = 有新信息, 塌了 = 参照的影子; R² 近 1 时残差只剩很小的差异被重排放大, 以剥后 rIC 为准"}),
                                      "因子 rIC " + text::r4(ric) + (cut.empty() ? " (全期)" : " (本段)") + "; 同抽 " + base::thou(static_cast<double>(ct.fric.n)) + " 行, 同抽的因子 rIC " + text::r4(ct.fric.mean()) +
                                          "; 全部一起扣 R² " + text::f2(ct.r2.mean()),
                                      "全部一起剥后分层: mono " + text::f2(ct.orig.mono()) + " → " + text::f2(ct.rest.mono()) + " · 毛多空 " + bp(ct.orig.ls_of()) + " → " + bp(ct.rest.ls_of()) + "bp"});
  Tab rt{{"参照", "与因子 ρ", "自身 rIC", "剥后 rIC", "低 1/3 rIC", "中 1/3 rIC", "高 1/3 rIC", "G20 低 / 中 / 高 bp", "G1 低 / 中 / 高 bp"}, {}};
  const auto end1 = [](const math::MeanSd &x) { return x.n >= kEndCells ? bp2(x.mean()) : std::string("—"); };
  const auto ends3 = [&](const std::array<math::MeanSd, 3> &v) { return end1(v[0]) + " / " + end1(v[1]) + " / " + end1(v[2]); };
  for (size_t j = 0; j < M; ++j)
    rt.rows.push_back({names[j], Cell(text::f2(ct.corr[j].mean()), ct.corr[j].mean()), text::r3(ct.bric[j].mean()), text::r3(ct.sric[j].mean()), text::r3(ct.third[j][0].mean()), text::r3(ct.third[j][1].mean()),
                       text::r3(ct.third[j][2].mean()), ends3(ct.top3[j]), ends3(ct.bot3[j])});
  rt.rows.push_back({"全部一起剥", "—", "—", text::r3(ct.rric.mean()), "—", "—", "—", "—", "—"});
  R.pg.table(std::move(rt));
  if (!ct.fric.n)
    return;
  std::vector<size_t> order(M);
  std::iota(order.begin(), order.end(), size_t{0});
  std::ranges::sort(order, [&](size_t x, size_t y) { return ct.sric[x].mean() < ct.sric[y].mean(); });
  std::string eat;
  for (size_t k = 0; k < std::min<size_t>(2, M); ++k)
    eat += (k ? " 与 " : "") + plain(names[order[k]]) + " (剩 " + text::r4(ct.sric[order[k]].mean()) + ")";
  R.keys.push_back("影子: 剥全部参照 rIC " + text::r4(ct.fric.mean()) + " → " + text::r4(ct.rric.mean()) + (eat.empty() ? std::string() : "; 单剥吃得最多的是 " + eat));
}

// ---- 持仓: 总体 · 盘面标签 · 开仓前后 · 调仓 · 例图; 折叠 = 持仓一行 ----
void FactorScan::holdings(ViewRes &R) const {
  Page &pg = R.pg;
  const st::HoldStat &H = *ev.H;
  Tab ot{{"端", "段超额 均值 / 中位 bp", "段超额 p10 / p90 bp", "段判对率", "最低 10% 段占负超额", "最高 10% 段占正超额"}, {}};
  for (size_t e = 0; e < ends.size(); ++e) {
    const EndStats &x = ends[e];
    const char *nm = e == 0 ? "G20" : "G1";
    if (!x.count) {
      ot.rows.push_back({nm, "本端没有真持有过的格 (本端从未分出组: 截面上取值并列太多或有值格太少, 建不了仓)", "—", "—", "—", "—"});
      continue;
    }
    ot.rows.push_back({nm, bp2(x.mean) + " / " + bp2(x.median), bp(x.p10) + " / " + bp(x.p90), text::pct(x.right),
                       std::isfinite(x.worst) ? text::pct(x.worst) : "—", std::isfinite(x.best) ? text::pct(x.best) : "—"});
  }
  pg.h3("持仓").h4("总体").bullets({how_of({"同一资产同日相邻行连成一段", "两端各算: G20 超额为正 = 判对, G1 超额为负 = 判对"}), read_of({"两端判对率 / 超额差得多 = 机制不对称", "前 10% 的段占比高 = 靠少数大段"})}).table(std::move(ot));
  Tab gt{{"标签", "池内格占比", "G20 提升", "G20 带 / 不带 bp", "G1 提升", "G1 带 / 不带 bp"}, {}};
  std::array<std::pair<const char *, double>, 2> fav{{{nullptr, 1.0}, {nullptr, 1.0}}}; // 各端提升最高 (> 1) 的标签
  std::vector<std::string> tag_defs;
  for (const Tag tg : kShowTags) {
    const int j = static_cast<int>(tg);
    if (!(tg == Tag::Surge && seg == 1))
      tag_defs.emplace_back(kTags[j].cn);
    if (tg == Tag::Surge && seg == 1) {
      gt.rows.push_back({kTags[j].brief, "— (日层不适用)", "—", "—", "—", "—"});
      continue;
    }
    const double fb = nb ? static_cast<double>(base_tags[static_cast<size_t>(j)]) / static_cast<double>(nb) : kNaN;
    std::vector<Cell> row{kTags[j].brief, text::fmt("%.1f%%", fb * 100)};
    for (size_t e = 0; e < ends.size(); ++e) {
      const auto &tag = ends[e].tags[static_cast<size_t>(j)];
      const double lift = fb > 0 ? tag.share / fb : kNaN;
      row.emplace_back(std::isfinite(lift) ? text::f2(lift) : "—");
      if (lift > fav[e].second)
        fav[e] = {kTags[j].brief, lift};
      row.emplace_back(bp2(tag.with) + " / " + bp2(tag.without));
    }
    gt.rows.push_back(std::move(row));
  }
  pg.h4("盘面标签")
      .bullets({how_of({"本端真持有格 vs 池内全部格", "标签: " + base::str::join(tag_defs, " · "), "提升 = 本端格占比 ÷ 池内格占比", "带 / 不带 = 带该标签的格与其余格的超额"}), read_of({"提升 > 1 = 偏爱这类格", "带 / 不带差得多 = 收益来源", "两端偏爱相反 = 对称的反转 / 动量"})})
      .table(std::move(gt));
  Tab rp{{"时点", "G20 累计超额 bp ± 标准误", "G1 累计超额 bp ± 标准误"}, {}};
  std::array<std::pair<double, double>, 2> path{{{kNaN, kNaN}, {kNaN, kNaN}}}; // 各端最早的开仓前点 / 持有期末
  for (size_t e = 0; e < ends.size(); ++e)
    if (!ends[e].path.empty())
      path[e] = {ends[e].path.front().mean, ends[e].path.back().mean};
  for (size_t j = 0; j < pts.size(); ++j) {
    const auto at = [&](size_t e) {
      const auto &x = ends[e].path[j];
      return pts[j].second == 0 ? std::string("0") : std::isfinite(x.mean) ? text::fmt("%+.1f", x.mean * 1e4) + " ± " + text::fmt("%.1f", x.se * 1e4)
                                                                           : "—";
    };
    rp.rows.push_back({pts[j].first, at(0), at(1)});
  }
  pg.h4("开仓前后")
      .bullets({how_of({"全池平均, 零点 = 开仓行收盘价", "两端各等距抽 " + base::thou(static_cast<double>(kEvents)) + " 段", "开仓前的点 = 该点到开仓的累计超额, 开仓后的点 = 开仓到该点的累计超额"}),
                read_of({"前逆后顺 = 反转", "前后同向 = 动量", "期末前走平 = 持有期偏长"})})
      .table(std::move(rp));
  pg.h4("调仓");
  Tab bt{{"持仓率 \\ 每期 bp"}, {}};
  for (int n = 0; n < st::kBufs; ++n)
    bt.head.push_back("N " + text::fmt("%g", st::buf_n(n)));
  const double inpool = static_cast<double>(H.cap) * kGroups;
  for (int r = 0; r < st::kBufRowN; ++r) {
    std::vector<Cell> row{"前 " + text::fmt("%g%%", st::kBufRatios[r] * 100) + " (满仓 " + base::thou(st::kBufRatios[r] * inpool) + " 只)"};
    for (int n = 0; n < st::kBufs; ++n) {
      const st::BufAt b{r, n};
      const st::Pnl &p = ev.grid.at(b).pnl;
      row.emplace_back(std::string(b == me.best ? "*" : "") + bp(p.gross) + " − " + text::fmt("%.1f", p.cost * 1e4) + " = " + bp(p.net()) + " (" + base::thou(p.turn()) + ")", p.net());
    }
    bt.rows.push_back(std::move(row));
  }
  pg.bullets({how_of({"只做多", "满仓 = M × 池内只数; 已持有的跌出留仓线 (秩分位 < (1 − M)(1 − N/2)) 才卖, 留仓优先占位, 空位按秩补秩分位进前 M 的票, 过线的不足即部分空仓",
                      "N 越大缓冲越宽, 只降换手不拉宽持仓", "锚点型持有期 (close / T+1开) 每批整建整平从不交接, 各 N 同一份", "格 = 每期毛 − 成本 = 净, 括号内年换手倍数",
                      "* = 日均持仓 ≥ " + text::num(alpha::factors::kBufMinHold) + " 只的本里净最高 (= 期限表本会话行的缓冲多头)",
                      "前 5% · N 0 = 不缓冲的 G20"}),
              read_of({"矩阵应平滑 (沿行 / 列单调或单峰), 格间忽高忽低或孤峰 = 因子没做干净 (噪声大 / 靠少数票)", "往上净涨 = 信号在头部", "往右成本降而毛不降 = 缓冲白赚", "毛随 N 明显降 = 信号衰减快, 不宜久留"})})
      .table(std::move(bt));
  // 例图: 两端各按权重随机留的持仓段, 按时间排; 代码 / 开平时点照抄进 view_stock / view_book
  pg.h4("例图").bullets(
      {how_of({"两端各按权重随机抽 " + std::to_string(kCharts / 2) + " 段持仓 (同一因子恒抽同一批, 换了因子换一批), 按时间排; 只供对着盘面看机制, 不代表整体",
               "持仓 = 本会话持有期的缓冲多头 (调仓的 * 格; 没有有效本取 前 5% · N 0 = G20), 逐票逐行滞回 (不计满仓与封板): 秩分位进前 M 开, 跌破留仓线 (1 − M)(1 − N/2) 平; G1 端按反秩镜像",
               "入选: 段内秩分位到过最极端的 " + text::pct(kChartTail) + "; 权重 = exp(−½ (ln(段长 / 目标段长) / " + text::num(kChartSigma) + ")²), 目标段长 = 一年行数 ÷ 该本年换手, 段长超 2 倍目标的不入选",
               "窗口 = 持仓段前后各 max(段长, (" + std::to_string(kChartCols) + " − 段长) / 2) 行 (段短时一行一列); 至多 " + std::to_string(kChartCols) +
                   " 列, 宽了每列并几行 (价取列末, 成交额求和, 分位 / 表达式取列内均值, 持仓过半记)",
               "头行: 开 = 秩进线的行 (收盘建仓), 平 = 跌出的行; 收益 = 开 → 平的后复权涨跌, 超额 = 同段减池内均值",
               price_rule("开仓行"),
               "细线一列一字: 持仓 + / − = 该列在 G20 / G1 端的本里 (按上一行的秩) · 成交额 ▁ → █ = 窗口内秩 · 因子分位 ▁ → █ = 0 ~ 1 · exprs ▁ → █ = 窗口内 min ~ max (写在右侧)",
               seg > 1 ? "代码 / 开平时刻交 view_stock {code, date, rows} (至多 " + std::to_string(kStockRows) + " 行) 或 view_book {code, date, time}" : std::string("代码 / 开平日期交 view_stock {code, from, to}")}),
       read_of({"开仓前已大涨 / 大跌 = 追涨 / 抄底", "持仓段内先逆后顺 = 开早了", "平仓后接着同向走 = 平早了", "成交额在开仓处放大 = 信号伴随放量", "两端形态互为镜像 = 同一机制的两面"}),
       "本 " + book_name(chart_book) + (me.best.valid() ? "" : " (本会话没有有效的缓冲多头)") + " · 年换手 " + base::thou(cturn) + " → 目标段长 " + base::thou(hb.target) + " 行 (上限 " + base::thou(hb.cap) + " 行); 入选 G20 " +
           base::thou(static_cast<double>(n_seg[0])) + " 段 · G1 " + base::thou(static_cast<double>(n_seg[1])) + " 段"});
  for (int e2 = 0; e2 < 2; ++e2) {
    const char *nm = e2 == 0 ? "G20" : "G1";
    const std::vector<Chart> cs = picks[static_cast<size_t>(e2)].by_time();
    if (cs.empty())
      pg.line(std::string(nm) + ": 没有入选的持仓段 (段内秩分位没到过最极端的一截, 或段都超长 / 窗口出了评估期)");
    for (size_t k = 0; k < cs.size(); ++k) {
      std::vector<std::string> v{std::string(nm) + " #" + std::to_string(k + 1) + " " + cs[k].head};
      v.insert(v.end(), cs[k].lines.begin(), cs[k].lines.end());
      pg.lines(std::move(v));
    }
  }
  // 折叠: 两端开仓前 → 期末 (前逆后顺 = 反转) · 各端偏爱的标签 · 缓冲最优格
  std::vector<std::string> hold;
  const auto turn = [&](size_t e) { return path[e].first * path[e].second < 0; };
  if (std::isfinite(path[0].first) && std::isfinite(path[1].first)) {
    const std::string kind = turn(0) && turn(1) ? "两端对称反转" : !turn(0) && !turn(1) ? "两端动量"
                                                               : turn(0)                ? "G20 反转 / G1 动量"
                                                                                        : "G20 动量 / G1 反转";
    hold.push_back(kind + " (G20 " + pts.front().first.substr(0, pts.front().first.find(" (")) + " " + bp(path[0].first) + "bp → 期末 " + bp(path[0].second) + "bp; G1 " + bp(path[1].first) + "bp → " +
                   bp(path[1].second) + "bp)");
  }
  std::string likes;
  for (size_t e = 0; e < 2; ++e)
    if (fav[e].first)
      likes += (likes.empty() ? "" : ", ") + std::string(e == 0 ? "G20" : "G1") + " 偏向" + fav[e].first + " (" + (likes.empty() ? "提升 " : "") + text::f2(fav[e].second) + ")";
  if (!likes.empty())
    hold.push_back(likes);
  hold.push_back(me.best.valid() ? "缓冲多头最优 " + book_name(me.best) + " 每期净 " + bp(me.buf.net()) + "bp" : "缓冲多头没有日均持仓 ≥ " + text::num(alpha::factors::kBufMinHold) + " 只的本");
  R.keys.push_back("持仓: " + base::str::join(hold, " · "));
}

} // namespace agent::view::detail
