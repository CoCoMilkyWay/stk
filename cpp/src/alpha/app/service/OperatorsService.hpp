// OperatorsService — Alpha→Operators 表的单 worker: 一张合成张量喂给 OpTable 全部算子,
// 逐算子跑 cpu (挖掘向量) / stream (实盘流式) / gpu (CUDA, 编了才有), 对拍 + 计时, 算完一行发布一行.
//
// 线程模型 (lib/base/thread/Service.hpp, 随对象):
//   - GUI 线程: request(req) 覆盖挂起请求 + 取消在跑; request_cancel 只中断
//   - worker:   run = 全行复位 Pending → 逐算子 Running → 算 → 持锁写回 Done, publish(1)
//   - UI:       持 mutex 读 rows 快照; 进度走原子, 免锁
//
// 快照 output/run/alpha/operators.json (给人看, 一行一算子; 与池 / 日期区间无关, 全局一份): 构造即载入 (只吃整轮跑完且静态列逐行
// 对得上当前 OpTable 的, 不过就删文件), 命中直接摆成 Done, worker 空等; 没有有效快照才起算一轮. 每轮结束 (跑完 / 取消) worker 落盘覆盖.
//
// 对拍口径与 op_check 完全一致 (同一份 lib/factor/check/Op.hpp, check/Stat.hpp): Plain profile, 配方按算子,
// d/k 按每算子默认表 (kDParams / kKParams), 容差 tol_of(name, gpu, Plain). 差别只在
// op_check 全扫 profile × d, 这里每算子只跑一组默认参数.
// 计时: cpu / stream = 整段 wall time (steady_clock); gpu = 纯 kernel (cudaEvent, 不含
// cudaMalloc + H2D/D2H —— 搬运是 GpuRun 对拍接口的成本, 不是算子的), 首次调用前做一次热身.
// OpTable 行每后端至多跑 3 次取最小 (累计过 300 ms 即停); 评估算子 (Stat / Search) 只计评估, 不含标签 prep 与会话开关.
// 计时之外不留 overhead: 输入张量一轮按 (槽位, Gen) 造一次 (并行 fill) 并上传显存一次, 输出缓冲
// 预触页后跨算子复用, GPU 走常驻 Session; 算子之间只剩一张输出的 D2H (宿主 pin 过, DMA) 与 compare.
#pragma once

#include "lib/base/thread/Service.hpp"
#include "lib/factor/check/Diff.hpp"
#include "lib/factor/contract/Domain.hpp"
#include "lib/factor/contract/Param.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <string>
#include <string_view>
#include <vector>

namespace alpha::app {

enum class RowState : uint8_t { Pending,
                                Running,
                                Done };

struct RoundCtx; // 一轮的常驻件 (输入缓存 / 输出缓冲 / GPU 会话), 定义在 .cpp

// 页面参数: 张量形状 [times × A]. times = 时间轴长度 (期 = 分钟), 必须整段
// (段 = 交易日 = kSegMax 分钟 (L_1min 层), 段界对齐是 EXPAND 的前提, UI 负责取整).
// 默认 2550 (= 10 段) × 500.
// d/k 每算子自带默认 (check/Op.hpp kDParams / kKParams); seed 由 request() 取时间戳
// (不做复现, 同一轮内所有算子共享同一张量).
struct OperatorsRequest {
  int times = 10 * factor::kSegMax;
  int A = 500;
  unsigned seed = 1; // request() 时间戳填充, UI 不编辑
};

// 一行 = 一个算子: 静态列 + 一个跑手 (RunFn) + 跑手发布的动态列. 所有行同一套: OpTable 算子由宏实例化跑手,
// 评估算子 Stat / Search (lib/factor/stat, lib/factor/search; 不在 OpTable, 前两行) 各自一个手写跑手, worker 一视同仁.
// 字段名 = JSON 键 = UI 表头 (全库统一叫法); 唯一例外: operator 是 C++ 保留字, 字段退而叫 op
// 对拍统一两格, 各挂在自己的时间列上:
//   cpu_chk = cpu 对该行的 golden: OpTable 行 = stream (实盘路径); Search = Stat CPU 参考 (+ 分块 ≡ 整块); Stat 的 cpu 即 golden, cpu_chk = 账集 ↔ 行核 (compare_book)
//   gpu_chk = gpu 对 cpu (Search 另加 分块 ≡ 整块); gpu_ms < 0 (无后端) 时无意义
// 没有的后端耗时 = -1 (stream: 评估算子无; gpu: 没编 / 没卡); classified = false → T / A / Kernel / out 列空着.
struct OperatorRow {
  // 静态
  const char *e_name = nullptr; // 英文名 (OpTable 行名, 域_核_窗)
  const char *c_name = nullptr; // 中文名: 域 (时/截/组) + 窗 (累/滚/指) + 核, 与 e_name 逐段对应
  int arity = 0;
  factor::T T = factor::T::POINT;         // T 窗 (CS 组恒 POINT)
  factor::A A = factor::A::SELF;          // A 域
  factor::Kern kern = factor::Kern::MAP;  // 核类
  factor::KDom kdom = factor::KDom::NONE; // k 域 (OpTable k域 列)
  const char *params = "";                // 本算子读取的 Param 字段名, 如 "d,k" (= params_str(T, kdom, arity), 由表推出)
  std::string operand;                    // 签名 LaTeX (Expr.hpp operand_tex 从 in / T / kdom 生成; 占位符 ⟨d⟩⟨k⟩⟨k2⟩ 由 UI 换成本轮实际值)
  factor::Dom in[3] = {};                 // 逐元自变量值域 (OpTable in 列)
  factor::Dom out = factor::Dom::REAL;    // 因变量值域 (OpTable out 列; 评估算子 = REAL, 所有行都显示)
  const char *op = nullptr;               // 算子定义 (LaTeX; JSON / UI 键叫 operator)
  const char *note = nullptr;             // 用途与选型 (一句话: 量什么; 怎么用 / 配什么)
  const char *doc = "";                   // 悬停 e_name 的详述 (口径 / 对拍方式); 空 = 不弹
  bool classified = true;                 // false = 不在 OpTable 三维分类里 (Stat / Search), T / A / Kernel 列空着
  // 动态 (跑手写满每项; 复位时清)
  factor::Param param; // 本轮实际喂的参数 (d/k/k2 来自 check/Op.hpp 每算子默认表); 复位时就填, 不等跑到
  RowState status = RowState::Pending;
  factor::check::Diff cpu_chk, gpu_chk;           // 见上
  double cpu_ms = 0, stream_ms = -1, gpu_ms = -1; // wall / wall / 纯 kernel; < 0 = 无该后端
  std::string detail;                             // 跑手的附带文本 (表列放不下的: prep 耗时 / 二级汇总 / 候选得分), 悬停 e_name 看, 落盘 detail 键

  // 三维分类列的文本: 不在分类里的行 (Stat / Search) 空着
  const char *cls_t() const { return classified ? factor::t_name(T) : ""; }
  const char *cls_a() const { return classified ? factor::a_name(A) : ""; }
  const char *cls_kern() const { return classified ? factor::kern_name(kern) : ""; }
  // 逐个走参数列 ("d,k" 等) 的字段, 取本轮实际值: fn(name, value). 只允许 d / k / k2 / h / w (h = 持有期键; w 按对拍的 kNaryIn 个特征元拆成 w1.. 逐个给)
  template <class Fn>
  void each_param(Fn &&fn) const;
};

template <class Fn>
void OperatorRow::each_param(Fn &&fn) const {
  static_assert(factor::check::kNaryIn <= 9, "w 的键名 w1..w9 一位数");
  for (std::string_view ps = params; !ps.empty();) {
    const std::string_view p = ps.substr(0, std::min(ps.find(','), ps.size()));
    ps.remove_prefix(std::min(p.size() + 1, ps.size()));
    if (p == "d")
      fn("d", static_cast<double>(param.d));
    else if (p == "k")
      fn("k", static_cast<double>(param.k));
    else if (p == "k2")
      fn("k2", static_cast<double>(param.k2));
    else if (p == "h")
      fn("h", static_cast<double>(param.h));
    else if (p == "w")
      for (int i = 0; i < factor::check::kNaryIn; ++i) {
        const char name[] = {'w', static_cast<char>('1' + i), '\0'};
        fn(name, static_cast<double>(param.w[i]));
      }
    else
      assert(false && "OpTable 参数列只允许 d / k / k2 / h / w");
  }
}

// 进度面 = 自身 (Published): done/total = 行
class OperatorsService : public base::Service<OperatorsService, OperatorsRequest>, public base::Published {
  friend base::Service<OperatorsService, OperatorsRequest>;

public:
  static constexpr const char *kName = "OperatorsWorker";
  OperatorsService(); // 由 OpTable 展开静态行 (顺序 = 表序: TS 逐点 / TS 有窗 / CS), start, 载入快照 (没有有效的即起算一轮)
  ~OperatorsService() { stop(); }

  // GUI 线程: 填时间戳种子后转 Service::request
  void request(OperatorsRequest req);

  int failed() const { return failed_.load(std::memory_order_relaxed); }

  // UI 持 mutex 读; cur = 正在跑 / 上次跑完的参数快照
  std::vector<OperatorRow> rows;
  OperatorsRequest cur;
  bool from_json = false; // 表内容来自本地 operators.json 载入 (非本进程算的), UI 标注用

private:
  static constexpr base::Phase kStart = base::Phase::Running;
  bool run(OperatorsRequest &req);
  // 快照: 落盘 (worker 轮末; ok = 跑完 ⇄ 取消) ⇄ 载入 (构造时; 无件 / 读不回 (已删) → false, 读回即摆成 Done)
  void save(bool ok);
  bool load();

  // 每行一个跑手 (rows[i] ↔ runners_[i]): 只算动态列 (静态列 worker 不碰). OpTable 行 = 宏实例化的模板, 输入 / 输出缓冲 /
  // GPU 会话全从 RoundCtx 取 (一轮一份), 跑手内部不分配不造数: 计时外零 overhead; 评估算子行 = run_stat / run_search (自带造数, 只取 R.rq)
  using RunFn = void (*)(RoundCtx &, OperatorRow &);
  std::vector<RunFn> runners_;

  std::atomic<int> failed_{0};
  bool gpu_warmed_ = false; // 仅 worker 线程读写
};

} // namespace alpha::app