// OperatorsService — 本 TU include 三后端头 (Stream / Cpu; GPU 经 GpuRun.hpp),
// 依赖受控浮点: CMake 里已列入 MATH_PRECISE 源 (-fno-fast-math), 与 op_check 同待遇.
#include "alpha/app/service/OperatorsService.hpp"

#include "lib/base/text/Format.hpp"
#include "lib/disk/Json.hpp" // sig4 / json_*: 快照的写 ⇄ 宽松读
#include "lib/factor/check/Stat.hpp"
#include "lib/factor/contract/OpTable.hpp"
#include "lib/factor/cs/Cpu.hpp"
#include "lib/factor/cs/Stream.hpp"
#include "lib/factor/eval/GpuRun.hpp"
#include "lib/factor/expr/Expr.hpp" // kOps / operand_tex (签名 LaTeX 由表列生成)
#include "lib/factor/stat/Roll.hpp"
#include "lib/factor/ts/Cpu.hpp"
#include "lib/factor/ts/Stream.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstdarg>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <random>
#include <span>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

namespace alpha::app {

// 一轮的常驻件 (worker 栈上, 轮末析构释放):
//   输入  按 (输入槽位, Gen) 懒造一次 (并行 fill, 主 rng 派生) + 上传显存一次, 全表复用; 最多 9 张 ≈ 1.1GB 宿主
//   输出  cpu 参考 / stream / gpu 三块, 开轮 resize 预触页, 跨算子只 ensure 不清 (契约: 后端写满每格)
//   GPU   常驻 Session (输出平面 / 工作区在里面), gpu 输出宿主缓冲 pin 住走 DMA
// 算子之间除一张输出的 D2H 与 compare 外不留 overhead, cpu_ms / stream_ms 里也不混首次触页
struct RoundCtx {
  static constexpr int kSlots = factor::check::kNaryIn + 1, kGens = 4; // 槽位盖住 N 元的输入数; Gen: Norm / Pos / Small / Group
  const OperatorsRequest &rq;
  std::mt19937 rng;
  size_t n;
  factor::HostPlane host[kSlots][kGens];
  factor::eval::gpu::DevPlane *dev[kSlots][kGens] = {};
  factor::eval::gpu::Session *gpu = nullptr;
  factor::HostPlane ref, got, g;
  factor::HostPlane gate; // 截面池掩码 (CS 算子; fill_gate, 首次用到才造 + 上传)
  const factor::eval::gpu::DevPlane *dgate = nullptr;

  RoundCtx(const OperatorsRequest &r, bool use_gpu) : rq(r), rng(r.seed), n(static_cast<size_t>(r.times) * r.A) {
    ref.resize(n), got.resize(n), g.resize(n);
    if (use_gpu) {
      gpu = factor::eval::gpu::session_open(n);
      factor::eval::gpu::pin(g.v.data(), n * sizeof(float));
      factor::eval::gpu::pin(g.m.data(), n);
    }
  }
  ~RoundCtx() {
    if (gpu) {
      factor::eval::gpu::unpin(g.v.data());
      factor::eval::gpu::unpin(g.m.data());
      factor::eval::gpu::session_close(gpu); // 上传过的输入平面随会话释放
    }
  }
  RoundCtx(const RoundCtx &) = delete;
  RoundCtx &operator=(const RoundCtx &) = delete;

  // 槽位 slot 的 Gen 平面: 首次用到才造 (+ 上传), 之后整轮复用. Plain profile (与 op_check 的 GUI 口径同)
  const factor::HostPlane &plane(int slot, factor::check::Gen gen) {
    assert(slot >= 0 && slot < kSlots);
    factor::HostPlane &p = host[slot][static_cast<int>(gen)];
    if (p.v.empty()) {
      factor::check::fill(p, gen, factor::check::Profile::Plain, rq.times, rq.A, factor::kSegMax, rng);
      if (gpu)
        dev[slot][static_cast<int>(gen)] = factor::eval::gpu::upload(gpu, p.v.data(), p.m.data());
    }
    return p;
  }
  const factor::eval::gpu::DevPlane *dplane(int slot, factor::check::Gen gen) {
    plane(slot, gen);
    return dev[slot][static_cast<int>(gen)];
  }
  const factor::HostPlane &gate_plane() {
    if (gate.v.empty()) {
      factor::check::fill_gate(gate, factor::check::Profile::Plain, rq.times, rq.A, factor::kSegMax, rng);
      if (gpu)
        dgate = factor::eval::gpu::upload_mask(gpu, gate.m.data());
    }
    return gate;
  }
};

namespace {

using Clock = std::chrono::steady_clock;
double ms_since(Clock::time_point t0) {
  return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

// 一个后端的耗时: 至多 kReps 次取最小 (累计过 kRepBudgetMs 即停, 慢后端不翻倍拖长整轮), 压掉单次的调度 / 频率噪声.
// run() 返回本次 ms; 契约是后端写满每格, 重跑覆盖同一输出
constexpr int kReps = 3;
constexpr double kRepBudgetMs = 300.0;
template <class F>
double best_ms(F &&run) {
  double best = run(), sum = best;
  for (int i = 1; i < kReps && sum < kRepBudgetMs; ++i) {
    const double ms = run();
    best = std::min(best, ms), sum += ms;
  }
  return best;
}

// 本轮实际参数: 参数列含 d 才吃默认窗长表 (否则与 op_check 同给 1); k/k2 按 check/Op.hpp kKParams; h (N 元回归) = T+1 收盘;
// w (N 元定权) 按 check/Op.hpp kWParams
factor::Param param_of(const OperatorRow &row) {
  factor::Param p;
  p.d = std::strchr(row.params, 'd') != nullptr ? factor::check::default_d(row.e_name) : 1;
  factor::check::set_k(row.e_name, p, factor::kSegMax);
  if (factor::expr::declares(row.params, "h"))
    p.h = rule::kHoldT1;
  if (factor::expr::declares(row.params, "w"))
    factor::check::set_w(p);
  return p;
}

// 一个算子: 从 RoundCtx 取输入 (配方按 in 域, 输入数不到的槽位空) → cpu / stream / gpu 各计时 → 对拍
template <class S, class C, bool IS_CS>
void run_op(RoundCtx &R, OperatorRow &row) {
  using namespace factor::check;
  const std::string nm = row.e_name;
  const int op = factor::expr::op_index(nm);
  assert(op >= 0);
  const factor::expr::OpInfo &o = factor::expr::kOps[op];
  const int NI = n_in_of(o.t, o.arity);
  assert(NI <= RoundCtx::kSlots);
  Data d;
  d.T = R.rq.times, d.A = R.rq.A, d.n = NI;
  const factor::eval::gpu::DevPlane *dp[factor::kMaxIn] = {};
  for (int s = 0; s < NI; ++s) {
    const Gen gen = gen_at(o.in, o.arity, s);
    d.in[s] = &R.plane(s, gen);
    dp[s] = R.gpu ? R.dplane(s, gen) : nullptr;
  }
  if (IS_CS)
    d.g = &R.gate_plane();

  const factor::Param &p = row.param;  // 复位阶段已按请求填好 (见 param_of)
  constexpr int seg = factor::kSegMax; // GUI 表在 L_1min 层

  row.cpu_ms = best_ms([&] {
    const Clock::time_point t0 = Clock::now();
    if constexpr (IS_CS)
      run_cpu_cs<C>(d, p, seg, R.ref);
    else
      run_cpu_ts<C>(d, p, seg, R.ref);
    return ms_since(t0);
  });

  row.stream_ms = best_ms([&] {
    const Clock::time_point t0 = Clock::now();
    if constexpr (IS_CS)
      run_stream_cs<S>(d, p, seg, R.got);
    else
      run_stream_ts<S>(d, p, seg, R.got);
    return ms_since(t0);
  });
  row.cpu_chk = compare(R.ref, R.got, tol_of(nm, false, Profile::Plain));

  if (R.gpu) {
    row.gpu_ms = best_ms([&] { // 纯 kernel (cudaEvent); 输入已常驻, 这里只剩 kernel + 一张输出 D2H
      double kms = -1;
      factor::eval::gpu::run(R.gpu, op, dp, NI, IS_CS ? R.dgate : nullptr, R.g.v.data(), R.g.m.data(), d.T, d.A, seg, p, &kms);
      return kms;
    });
    row.gpu_chk = compare(R.ref, R.g, tol_of(nm, true, Profile::Plain));
  }
}

// ---- 评估算子跑手共用件 ----

// 多项对拍并进一个表格 Diff (计数相加, worst 取大, worst_at 取首个坏项)
void merge_diff(factor::check::Diff &into, const factor::check::Diff &d) {
  into.mask_bad += d.mask_bad;
  into.val_bad += d.val_bad;
  into.compared += d.compared;
  if (d.worst > into.worst)
    into.worst = d.worst;
  if (into.worst_at < 0)
    into.worst_at = d.worst_at;
}

// detail 文本按行追加 (printf 风格)
__attribute__((format(printf, 2, 3))) void detail_line(std::string &s, const char *fmt, ...) {
  va_list ap;
  va_start(ap, fmt);
  if (!s.empty())
    s += '\n';
  s += base::vstrf(fmt, ap);
  va_end(ap);
}
void detail_prep(std::string &s, double cpu_ms, double gpu_ms) {
  if (gpu_ms >= 0)
    detail_line(s, "prep (标签 rank 预处理, 常驻期一次, 不进耗时列): cpu %.3f ms, gpu %.3f ms", cpu_ms, gpu_ms);
  else
    detail_line(s, "prep (标签 rank 预处理, 常驻期一次, 不进耗时列): cpu %.3f ms", cpu_ms);
}
constexpr factor::stat::Frame kFrames[2] = {factor::stat::Frame::Cs, factor::stat::Frame::Ts};

// Stat 评估算子: 两口径 (CS / TS) 各造数 (Plain, 与 op_check 同口径) → cpu (全核) / gpu 各计时 → gpu 对 cpu 一级 + 二级对拍.
// cpu 即 golden; cpu_chk = 账集 ↔ 行核 (compare_book). 表列耗时 = 两口径 eval 之和; detail = prep 耗时 (CS 那轮) + 两口径每持有期的 cpu 侧二级汇总
void run_stat(RoundCtx &R, OperatorRow &row) {
  using namespace factor::stat::check;
  const bool has_gpu = factor::eval::gpu::available();
  row.gpu_ms = has_gpu ? 0 : -1;
  double prep_cpu = 0, prep_gpu = -1;
  std::string holds;
  for (const factor::stat::Frame fr : kFrames) {
    std::mt19937 rng(R.rq.seed);
    Data d;
    make(d, {.f = fr}, Profile::Plain, R.rq.times, R.rq.A, factor::kSegMax, rng);
    Result cpu;
    run_cpu(d, cpu, base::exec::hw());
    row.cpu_ms += cpu.eval_ms;
    if (fr == factor::stat::Frame::Cs)
      prep_cpu = cpu.prep_ms;
    merge_diff(row.cpu_chk, compare_book(d, cpu, tol_of(Profile::Plain)));
    detail_line(holds, "%s", factor::stat::frame_name(fr));
    for (int i = 0; i < d.hd.n; ++i) {
      const factor::stat::HoldStat &h = cpu.stat[static_cast<size_t>(i)];
      detail_line(holds,
                  "  h=%-5s n=%d/%d  rIC %+.4f sd %.4f IR %+.3f t %+.2f pos %.2f skew %+.2f kurt %+.2f | LS %+.5f t %+.2f pos %.2f "
                  "SR %+.2f β %+.3f | mono %+.3f | rAC %+.3f sd %.4f IR %+.3f t %+.2f pos %.2f skew %+.2f kurt %+.2f",
                  hold_name(h.hold).c_str(), h.n, h.n_rac, h.ric.mean, h.ric.sd, h.ric.ir, h.ric.t, h.ric.pos, h.ric.skew, h.ric.kurt, h.ls.mean, h.ls.t,
                  h.ls.pos, h.sharpe, h.beta, h.mono, h.rac.mean, h.rac.sd, h.rac.ir, h.rac.t, h.rac.pos, h.rac.skew, h.rac.kurt);
    }
    if (!has_gpu)
      continue;
    Result gpu;
    run_gpu(d, gpu);
    const Tol tol = tol_of(Profile::Plain);
    row.gpu_ms += gpu.eval_ms;
    if (fr == factor::stat::Frame::Cs)
      prep_gpu = gpu.prep_ms;
    merge_diff(row.gpu_chk, compare_rows(cpu.rows.data(), gpu.rows.data(), cpu.rows.size(), tol));
    merge_diff(row.gpu_chk, compare_days(cpu.day.data(), gpu.day.data(), cpu.day.size(), tol));
    merge_diff(row.gpu_chk, compare_stat(cpu.stat.data(), gpu.stat.data(), d.hd.n, tol));
  }
  detail_prep(row.detail, prep_cpu, prep_gpu);
  row.detail += '\n' + holds;
}

// Stat 批 (参数搜索; 与 op_check check_batch 同口径): 两口径各造数 (kCands 张派生候选); golden = 单候选 CPU 每候选的三级与逐日.
// cpu / gpu 各算 整块 + 两块 (带前后带): 整块 vs golden (三级 + 逐日) + 两块 merge vs 整块 + 两块逐日 vs golden. 表列耗时 = 两口径整块之和;
// detail = 两口径每候选每持有期的 cpu 侧 rIC 均值 / 全期 mono / 中位窗目标 (整块逐日走 roll_of)
void run_search(RoundCtx &R, OperatorRow &row) {
  namespace sc = factor::stat::check;
  const bool has_gpu = factor::eval::gpu::available();
  const int threads = base::exec::hw();
  row.gpu_ms = has_gpu ? 0 : -1;
  std::string scores;
  for (const factor::stat::Frame fr : kFrames) {
    std::mt19937 rng(R.rq.seed);
    sc::Data d;
    sc::make(d, {.f = fr}, sc::Profile::Plain, R.rq.times, R.rq.A, factor::kSegMax, rng);
    const int H = d.hd.n, days = d.T / factor::kSegMax;
    const sc::Tol tol = sc::tol_of(sc::Profile::Plain);
    sc::Result ref[sc::kCands];
    for (int c = 0; c < sc::kCands; ++c)
      sc::reference(d, c, threads, ref[c]);
    const auto judge = [&](factor::check::Diff &into, const sc::Block &full, const sc::Block &c1, const sc::Block &c2) {
      merge_diff(into, sc::compare_block(d, ref, full, tol, true));
      merge_diff(into, sc::compare_merge(d, full, c1, c2, tol));
      merge_diff(into, sc::compare_block(d, ref, c1, tol, false));
      merge_diff(into, sc::compare_block(d, ref, c2, tol, false));
    };
    sc::Block full, c1, c2;
    sc::split_of(d, full, c1, c2);
    {
      double ms = 0;
      sc::run_batch_cpu(d, threads, full, &ms);
      row.cpu_ms += ms;
      sc::run_batch_cpu(d, threads, c1);
      sc::run_batch_cpu(d, threads, c2);
      judge(row.cpu_chk, full, c1, c2);
    }
    detail_line(scores, "%s", factor::stat::frame_name(fr));
    for (int c = 0; c < sc::kCands; ++c)
      for (int hi = 0; hi < H; ++hi) {
        const std::span<const factor::stat::Sum> ds(full.day.data() + (static_cast<size_t>(c) * H + hi) * days, static_cast<size_t>(days));
        const rule::Hold hd = hold_on(d.hd.k[hi], factor::geo_of(factor::kSegMax));
        const factor::stat::Roll rl = factor::stat::roll_of(ds, hd);
        const factor::stat::HoldStat h = factor::stat::stat_of(ds, hd);
        detail_line(scores, "  c%d  h=%-5s rIC %+.4f  mono %+.3f  中位 %s %+.4f (%d 日窗 × %d)", c, hold_name(d.hd.k[hi]).c_str(), h.ric.mean, h.mono,
                    factor::stat::kTargetName, rl.med, rl.win, rl.n);
      }
    if (!has_gpu)
      continue;
    double ms = 0;
    sc::run_batch_gpu(d, full, &ms);
    row.gpu_ms += ms;
    sc::run_batch_gpu(d, c1);
    sc::run_batch_gpu(d, c2);
    judge(row.gpu_chk, full, c1, c2);
  }
  row.detail += '\n' + scores;
}

// OpTable 行的跑手 (下标 = 全局 idx): 两后端 (流式 / 批算) 的算子类型表按下标取 (OpTable.hpp op_at: SELF → ts, ALL / GROUP → cs; 缺同名 struct → 编译错)
template <int... K>
constexpr std::array<void (*)(RoundCtx &, OperatorRow &), sizeof...(K)> op_runners(std::integer_sequence<int, K...>) {
  return {&run_op<factor::op_at<factor::ts::stream::Ops, factor::cs::stream::Ops, K>, factor::op_at<factor::ts::cpu::Ops, factor::cs::cpu::Ops, K>, factor::op_cs<factor::ts::cpu::Ops, K>>...};
}

} // namespace

OperatorsService::OperatorsService() {
  // 行序 = 全局 idx (UI 默认序 / operators.json 的 idx 都按它): 评估算子 Stat, Search 在前 (挖掘的第一道闸, 每轮先验; Search 的
  // golden 是 Stat, 跟在后), 之后 = OpTable 表序. 评估算子不在 OpTable: T / A / Kernel 空, 无 stream 后端.
  // operand / operator 与 OpTable 同规格 (单行, 不比表内最长的长, 否则整表撑宽): 持有期集合等细节只进 doc
  {
    OperatorRow s; // 二元 = 因子 x + 每持有期一组标签 y_h; 输出 = 每持有期一组实数汇总
    s.e_name = "Stat";
    s.c_name = "评估";
    s.arity = 2;
    s.params = "";
    s.operand = R"tex(x, y_h \in \mathbb{R})tex";
    s.out = factor::Dom::REAL;
    s.op = R"tex(\mathrm{rIC},\,\mathrm{IR},\,G_{20},\,\mathrm{LS},\,\mathrm{SR},\,\beta,\,\mathrm{mono},\,\mathrm{rAC})tex";
    s.note = "因子评估: 每 (h, t) 的 rIC / 20 组均值 / 多空 / rAC, 再沿 t 汇总; 挖掘的第一道闸, 每轮先跑";
    s.doc = "因子评估算子 (lib/factor/stat)\n"
            "• 流程: 因子 x + 每持有期 h 一组 fp16 标签 y_h\n"
            "    ◦ → 每 (h, t) 的 rIC / 20 组和 / LS / rAC\n"
            "    ◦ → 沿 t 汇总 (组沿 t 池化)\n"
            "• 持有期集合 = check/Stat.hpp kHolds (分钟型 / close / T+N)\n"
            "• 标签统一超额 (减截面均值)\n"
            "• 两口径\n"
            "    ◦ CS: 每 t 截面 rank x, 任一组空行无效\n"
            "    ◦ TS: x 已是自身 5 日分位, 直接量化, 组可空\n"
            "• 对拍\n"
            "    ◦ 无流式后端, cpu 即 golden (CPU 列不对拍)\n"
            "    ◦ GPU 列 Diff = 两口径 × (一级 rows + 二级 stat) gpu ↔ cpu 合并\n"
            "• 表列耗时 = 两口径 eval 之和\n"
            "    ◦ 每因子一次: rank/量化 + 逐持有期一遍 A 轴\n"
            "    ◦ 不含 prep (标签 rank 预处理, 见下)\n"
            "• 造数: long = 0.3·z + 噪声 (rIC ≈ 0.3; TS 的 x = Φ(z))\n"
            "• 统计口径\n"
            "    ◦ rIC / rAC / LS 的 t 按 n/h 折算 (相邻 h 行重叠)\n"
            "    ◦ Sharpe 以持有期为一期年化\n"
            "    ◦ rAC 的 lag = h\n"
            "    ◦ 段末 h+3 行 (持有到收盘) 不计标签统计";
    s.classified = false;
    rows.push_back(s);
    runners_.push_back(&run_stat);
  }
  {
    OperatorRow s; // 二元 = 一批候选 x_c + 每持有期一组标签 y_h (共用); 输出 = 每候选每持有期的实数累加
    s.e_name = "Search";
    s.c_name = "批评估";
    s.arity = 2;
    s.params = "";
    s.operand = R"tex(x_c, y_h \in \mathbb{R})tex";
    s.out = factor::Dom::REAL;
    s.op = R"tex(\Sigma_t\,\mathrm{row}_t(x_c, y_h))tex";
    s.note = "挖掘批评估: 每候选每持有期沿 t 累加 (分块带前后带可合并) + 逐行 rIC / 多空; golden = Stat";
    s.doc = "挖掘批评估算子 (lib/factor/stat 的批: 一 warp 一候选)\n"
            "• 一批候选平面 x_c (c < C) 共用标签 y_h\n"
            "    ◦ 每候选每持有期逐日一份 Sum (= Row 的可合并和), 宿主按日序合成三级 / 中位窗 mono (Search 的目标, stat/Roll.hpp)\n"
            "    ◦ 不落 Row\n"
            "• 持有期集合同 Stat (Search 服务只传一个)\n"
            "• 分块流式\n"
            "    ◦ 块带前带 (≥ 最长持有期 + 交接链 8 日) / 后带 (≥ 最长持有期), 统计 [t_lo, T − t_back)\n"
            "    ◦ 各块逐日拼回 ≡ 整块一次算\n"
            "• 对拍: golden = Stat CPU 对每张候选的 HoldStat 与 Row 折成的 Tick (Stat 自身已 gpu ↔ cpu 对拍过)\n"
            "    ◦ CPU 列 Diff = cpu 整块 vs golden (二级 + Tick) + 两块 merge vs 整块\n"
            "    ◦ GPU 列 Diff = gpu 整块 vs cpu 整块 + gpu 整块 Tick vs golden + 两块 merge vs 整块\n"
            "    ◦ 两口径 × 候选合并\n"
            "• 造数沿用 Stat (候选 = CS {x, −x, x²} / TS {x, 1−x, x²})\n"
            "• 表列耗时 = 两口径整块 eval 之和\n"
            "    ◦ 全部候选一批; 分块两趟只对拍不计时\n"
            "    ◦ 不含 prep";
    s.classified = false;
    rows.push_back(s);
    runners_.push_back(&run_search);
  }
  // 静态列直接抄 OpTable 三维分类列; 跑手按下标取 (op_runners)
#define ROW(Name, c_name, ar, t, a, kern, kdom, in, out, op, note)                                       \
  rows.push_back({#Name, c_name, ar, factor::T::t, factor::A::a, factor::Kern::kern, factor::KDom::kdom, \
                  factor::params_str(factor::T::t, factor::KDom::kdom, ar), std::string{}, in, factor::Dom::out, op, note});
  OP_ALL(ROW)
#undef ROW
  for (const RunFn f : op_runners(std::make_integer_sequence<int, factor::expr::kOpCount>{}))
    runners_.push_back(f);
  assert(rows.size() == runners_.size());
  // OpTable 行的签名 LaTeX 由表列生成 (与 Expr 的 kOps 同序: rows[i] ↔ kOps[i - n_eval], n_eval = 前置评估算子行数)
  const size_t n_eval = static_cast<size_t>(std::count_if(rows.begin(), rows.end(), [](const OperatorRow &r) { return !r.classified; }));
  assert(rows.size() == static_cast<size_t>(factor::expr::kOpCount) + n_eval);
  for (size_t i = n_eval; i < rows.size(); ++i) {
    assert(rows[i].classified);
    assert(std::strcmp(rows[i].e_name, factor::expr::kOps[i - n_eval].name) == 0);
    rows[i].operand = factor::expr::operand_tex(factor::expr::kOps[i - n_eval]);
  }
  // 未跑之前也显示每算子默认参数, 表一打开 Operands 列就有实际值
  for (OperatorRow &r : rows)
    r.param = param_of(r);
  start();
  if (!load())
    request(OperatorsRequest{});
}

void OperatorsService::request(OperatorsRequest req) {
  assert(req.times >= 2 * factor::kSegMax && req.times % factor::kSegMax == 0 && req.A >= 2);
  // 时间戳做种子: 不做复现, 同一轮内所有算子共享同一张量 (run_op 都从 req.seed 造数)
  req.seed = static_cast<unsigned>(std::chrono::system_clock::now().time_since_epoch().count());
  Service::request(std::move(req));
}

bool OperatorsService::run(OperatorsRequest &req) {
  // GPU 探测 + 首次热身 (CUDA 上下文初始化几百 ms, 不能算进首个算子的 gpu_ms)
  if (factor::eval::gpu::available() && !gpu_warmed_) {
    factor::HostPlane x, o;
    x.resize(factor::kSegMax), o.resize(factor::kSegMax);
    factor::Param p;
    const float *xv = x.v.data();
    const uint8_t *xm = x.m.data();
    factor::eval::gpu::run(factor::expr::op_index("TsAbs"), 1, &xv, &xm, nullptr, o.v.data(), o.m.data(), factor::kSegMax, 1, factor::kSegMax, p);
    gpu_warmed_ = true;
  }

  // 全行复位 → Running
  {
    std::lock_guard<std::mutex> lock(mutex);
    cur = req;
    from_json = false; // 这一轮是本进程算的
    for (OperatorRow &r : rows) {
      r.param = param_of(r);
      r.status = RowState::Pending;
      r.cpu_chk = {}, r.gpu_chk = {};
      r.cpu_ms = 0, r.stream_ms = -1, r.gpu_ms = -1;
      r.detail.clear();
    }
  }
  failed_.store(0, std::memory_order_relaxed);
  begin(base::Phase::Running, rows.size());

  // 执行序 = 行序 (评估算子在前, 然后 OpTable 表序), 每行一个跑手, 不分种类.
  // 一轮的输入缓存 / 输出缓冲 / GPU 会话都在 R 里, 轮末 (含取消) 析构释放
  RoundCtx R(req, factor::eval::gpu::available());
  bool ok = true;
  for (size_t i = 0; i < rows.size(); ++i) {
    if (cancel_.load(std::memory_order_relaxed)) {
      ok = false;
      break;
    }
    edit([&] { rows[i].status = RowState::Running; });

    OperatorRow r = rows[i]; // 静态列 + Running + 已复位的动态列; 只有本线程写 rows, 无锁读安全
    runners_[i](R, r);
    r.status = RowState::Done;
    if (!r.cpu_chk.ok() || (r.gpu_ms >= 0 && !r.gpu_chk.ok()))
      failed_.fetch_add(1, std::memory_order_relaxed);
    edit([&] { rows[i] = r; }, 1);
  }
  save(ok); // 取消也落: 已跑完的行不白算
  return ok;
}

// ============================================================================
// 快照 operators.json: 手写外层, 一行一算子, ordered_json 保键序 = 列序
// ============================================================================

namespace {

const char *row_status_name(RowState st) {
  constexpr const char *kNames[] = {"pending", "running", "done"};
  return kNames[static_cast<int>(st)];
}

nlohmann::ordered_json diff_json(const factor::check::Diff &d) {
  return {{"ok", d.ok()}, {"worst", disk::sig4(d.worst)}, {"mask_bad", d.mask_bad}, {"val_bad", d.val_bad}, {"compared", d.compared}};
}

// 文件是上次运行留下的 (可能格式不符 / 半截崩的), 故取值全走 find + 类型判定 (lib/disk/Json.hpp json_*): 任一环节不合就整份判废, 不做部分接受
bool load_diff(const nlohmann::json &j, factor::check::Diff &out) {
  if (!j.is_object())
    return false;
  factor::check::Diff d;
  if (!disk::json_int(j, "mask_bad", d.mask_bad) || !disk::json_int(j, "val_bad", d.val_bad) || !disk::json_int(j, "compared", d.compared) ||
      !disk::json_num(j, "worst", d.worst))
    return false;
  d.worst_at = -1; // 落盘不记下标 (只 op_check 的 CLI 用), ok() 由 mask_bad / val_bad 现推
  out = d;
  return true;
}

// 一行: 静态列逐个对当前 OpTable, 对上了才把动态列灌进 dst (dst 进来时是 rows[i] 的拷贝).
// 参数比实际值不只比键名: kDParams / kKParams 改过 → 旧耗时作废. operand / operator 比 (语义列, 改了即算子含义变); c_name / note 不比 (纯文字)
bool load_row(const nlohmann::json &j, OperatorRow &dst) {
  if (!j.is_object())
    return false;
  if (!disk::json_str_is(j, "e_name", dst.e_name) || !disk::json_str_is(j, "T", dst.cls_t()) || !disk::json_str_is(j, "A", dst.cls_a()) ||
      !disk::json_str_is(j, "kernel", dst.cls_kern()) || !disk::json_str_is(j, "operand", dst.operand.c_str()) || !disk::json_str_is(j, "out", factor::dom_name(dst.out)) ||
      !disk::json_str_is(j, "operator", dst.op))
    return false;
  int arity = -1;
  if (!disk::json_int(j, "arity", arity) || arity != dst.arity)
    return false;
  const auto pit = j.find("params");
  if (pit == j.end() || !pit->is_object())
    return false;
  size_t np = 0;
  bool param_ok = true;
  dst.each_param([&](const char *name, double v) { // dst.param = 构造期填的当轮默认
    double got = 0;
    param_ok = param_ok && disk::json_num(*pit, name, got) && got == v;
    np++;
  });
  if (!param_ok || pit->size() != np)
    return false;
  // 动态列: 只认跑完的行 (取消 / 半截留下的 pending 行 → 整份判废)
  if (!disk::json_str_is(j, "status", "done"))
    return false;
  if (!disk::json_num(j, "cpu_ms", dst.cpu_ms))
    return false;
  const auto cit = j.find("cpu_chk"); // 每行必有 (Stat 落的是空 Diff)
  if (cit == j.end() || !load_diff(*cit, dst.cpu_chk))
    return false;
  // stream 后端是静态的: 分类内的行必有, 评估算子行必无
  if (dst.classified) {
    if (!disk::json_num(j, "stream_ms", dst.stream_ms) || dst.stream_ms < 0)
      return false;
  } else {
    if (j.find("stream_ms") != j.end())
      return false;
    dst.stream_ms = -1;
  }
  const auto git = j.find("gpu_chk"); // 落盘那轮没 GPU 后端 → 无 gpu_* 键, 载入后 GPU 列显示 n/a
  if (git == j.end()) {
    if (j.find("gpu_ms") != j.end())
      return false;
    dst.gpu_chk = {}, dst.gpu_ms = -1;
  } else if (!load_diff(*git, dst.gpu_chk) || !disk::json_num(j, "gpu_ms", dst.gpu_ms) || dst.gpu_ms < 0) {
    return false;
  }
  const auto dit = j.find("detail"); // 跑手的附带文本, 可无
  if (dit == j.end()) {
    dst.detail.clear();
  } else if (!dit->is_string()) {
    return false;
  } else {
    dst.detail = dit->get<std::string>();
  }
  dst.status = RowState::Done;
  return true;
}

} // namespace

// 表头 = 本轮张量参数 + 总体状态; 行 = 静态列 + 对拍 / 耗时 (未跑完的行只落静态列 + status), 按 OpTable 表序
void OperatorsService::save(bool ok) {
  using json = nlohmann::json;
  std::ostringstream file;
  {
    std::lock_guard<std::mutex> lock(mutex);
    const char *gname = factor::eval::gpu::device_name();
    file << "{\n";
    file << " \"tensor\": {\"times\": " << cur.times << ", \"assets\": " << cur.A << "},\n";
    file << " \"gpu\": " << (gname ? json(gname).dump() : "false") << ",\n";
    file << " \"status\": " << json(base::phase_name(ok ? base::Phase::Done : base::Phase::Cancelled)).dump() << ", \"done\": " << done.load()
         << ", \"total\": " << total.load() << ", \"failed\": " << failed() << ",\n";
    file << " \"tol\": {\"cpu_chk\": \"cpu 对 golden (OpTable 行 = stream; Search = Stat CPU + 分块 ≡ 整块; Stat 无): |Δ| ≤ 1e-5 + 1e-4·max(|a|,|b|), mask / 计数逐位相等\","
            " \"gpu_chk\": \"gpu 对 cpu: OpTable 行 |Δ| ≤ 1e-3 + 1e-3·max (CsNormRank / 三四阶矩单独放宽); 评估算子 |Δ| ≤ 1e-5 + 1e-4·max\"},\n";
    file << " \"rows\": [\n";
    for (size_t i = 0; i < rows.size(); ++i) {
      const OperatorRow &r = rows[i];
      // 键序 = 表格列序 (operand 落原始模板, 占位符 ⟨d⟩⟨k⟩⟨k2⟩⟨h⟩⟨w⟩; 实际值在 params 键, w 拆成 w1..)
      nlohmann::ordered_json j;
      j["idx"] = i;
      j["e_name"] = r.e_name;
      j["c_name"] = r.c_name;
      j["arity"] = r.arity;
      j["T"] = r.cls_t();
      j["A"] = r.cls_a();
      j["kernel"] = r.cls_kern();
      j["operand"] = r.operand;
      nlohmann::ordered_json params = nlohmann::ordered_json::object();
      r.each_param([&](const char *name, double v) { params[name] = v; });
      j["params"] = params;
      j["out"] = factor::dom_name(r.out);
      j["operator"] = r.op;
      j["note"] = r.note;
      j["status"] = row_status_name(r.status);
      // 动态列只落跑完的行; 没有的后端 (ms < 0) 不落其耗时 / 对拍键; detail 非空才落
      if (r.status == RowState::Done) {
        const bool has_stream = r.stream_ms >= 0, has_gpu = r.gpu_ms >= 0;
        j["cpu_chk"] = diff_json(r.cpu_chk);
        if (has_gpu)
          j["gpu_chk"] = diff_json(r.gpu_chk);
        j["cpu_ms"] = disk::sig4(r.cpu_ms);
        if (has_stream)
          j["stream_ms"] = disk::sig4(r.stream_ms);
        if (has_gpu) {
          j["gpu_ms"] = disk::sig4(r.gpu_ms);
          if (has_stream && r.gpu_ms > 0)
            j["stream_over_gpu"] = disk::sig4(r.stream_ms / r.gpu_ms);
        }
        if (!r.detail.empty())
          j["detail"] = r.detail;
      }
      file << "  " << j.dump() << (i + 1 < rows.size() ? ",\n" : "\n");
    }
    file << " ]\n";
    file << "}\n";
  }
  disk::write(disk::RunOperators, {}, file.str());
}

// 只吃整轮跑完 + 静态列对得上当前 OpTable 的快照; 读回即一轮瞬间跑完 (不算不落盘)
bool OperatorsService::load() {
  assert(phase.load() == base::Phase::Idle && "载入只在一轮都没跑过时做");
  OperatorsRequest req;
  std::vector<OperatorRow> snap;
  int failed = 0;
  const bool got = disk::load(disk::RunOperators, {}, [&](const std::string &file) {
    const nlohmann::json j = nlohmann::json::parse(file);
    if (!j.is_object())
      return false;
    if (!disk::json_str_is(j, "status", "done")) // cancelled / running 的半截快照不吃
      return false;
    int n_total = 0, n_done = 0;
    if (!disk::json_int(j, "total", n_total) || !disk::json_int(j, "done", n_done) || n_total != static_cast<int>(rows.size()) || n_done != n_total)
      return false;
    const auto tit = j.find("tensor");
    if (tit == j.end() || !tit->is_object() || !disk::json_int(*tit, "times", req.times) || !disk::json_int(*tit, "assets", req.A))
      return false;
    if (req.times < 2 * factor::kSegMax || req.times % factor::kSegMax != 0 || req.A < 2) // request 的前置条件
      return false;
    const auto rit = j.find("rows");
    if (rit == j.end() || !rit->is_array() || rit->size() != rows.size())
      return false;
    snap = rows; // 静态列 + 构造期默认参数原样带过去, load_row 只改动态列
    for (size_t i = 0; i < snap.size(); ++i)
      if (!load_row((*rit)[i], snap[i]))
        return false;
    for (const OperatorRow &r : snap) // 表头的 failed 不信, 按行现算
      if (!r.cpu_chk.ok() || (r.gpu_ms >= 0 && !r.gpu_chk.ok()))
        failed++;
    return true;
  });
  if (!got)
    return false;
  {
    std::lock_guard<std::mutex> lock(mutex);
    rows = std::move(snap);
    cur = req;
    from_json = true;
  }
  failed_.store(failed, std::memory_order_relaxed);
  begin(base::Phase::Running, rows.size());
  publish(rows.size());
  end(true);
  return true;
}

} // namespace alpha::app