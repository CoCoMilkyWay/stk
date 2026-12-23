// GPU 后端的宿主接口 (POD 边界: 把 nvcc 编译单元与 clang 宿主代码隔开)
//   宿主侧纯 C++ 编译, GpuRun.cu 由 nvcc 编译; 两边只经本头声明相见 (引擎与 op_check 同一入口).
//   未开 CUDA 时链接 GpuRunStub.cpp, available() = false.
#pragma once

#include "lib/rule/Label.hpp"

#include <cstddef>
#include <cstdint>

namespace factor {
struct Fuse;
struct Param;
} // namespace factor
namespace factor::stat {
struct Span;
struct Labels;
struct Mode;
struct Batch;
struct StatOut;
} // namespace factor::stat

namespace factor::eval::gpu {

bool available();

// 0 号设备型号 (UI 显示用, 首次调用探测后缓存); 未编译 CUDA 或无设备 → nullptr
const char *device_name();

// 0 号设备显存 (空闲, 总量) 字节, 此刻 (cudaMemGetInfo); 引擎按它定显存预算 (块大小) / 驱逐常驻叶. 未编译 CUDA → 断言死
void mem_info(size_t *free_bytes, size_t *total_bytes);

// ---- 常驻会话: 形状 n = T·A 开会话时定死, 持有按需增长的算子工作区 / 计时事件 / (对拍用) 输出平面 ----
//   pin / unpin: 宿主缓冲注册成页锁定 (cudaHostRegister), D2H 走 DMA.
struct Session;
struct DevPlane; // 显存里一对 (值, 掩码) 平面
Session *session_open(size_t n);
void session_close(Session *s);
size_t session_bytes(const Session *s);
DevPlane *upload(Session *s, const float *v, const uint8_t *m); // 归会话释放 (对拍用)
DevPlane *upload_mask(Session *s, const uint8_t *m);            // 归会话释放 (只有掩码)
void pin(void *host, size_t bytes);
void unpin(void *host);

// op = OpTable 行序下标 (= expr::kOps 下标). in[0..n_in) = 输入表 (Contract Call::xs; N 元回归末元 = 目标标签).
// g = 截面池掩码 (只用 g->m; 契约【截面池 g】): CS 算子 (A 域 ALL / GROUP) 必填, TS 算子必须为空.
// seg = 段长 (Contract【层几何】, T 须为整段数).
// kernel_ms 非空 → 回填纯 kernel 耗时 (cudaEvent), 不含工作区分配 / D2H
void run(Session *s, int op, const DevPlane *const *in, int n_in, const DevPlane *g, float *ov, uint8_t *om, int T, int A, int seg,
         const Param &p, double *kernel_ms = nullptr);

// ---- 设备常驻平面 (因子引擎: 输入 / 中间量常驻显存, 见 lib/factor/eval/Gpu.hpp) ----
//   plane_new / mask_new / plane_del  会话形状的空平面 (值+掩码 / 仅掩码, 不清零), 归调用方释放
//   upload_to ⇄ download              宿主 ↔ 设备平面 (v / m 任一可空 = 只传另一侧)
//   run_dev / run_fused               算子 / 逐点融合链输出写进设备平面 out (不拷回)
DevPlane *plane_new(Session *s);
DevPlane *mask_new(Session *s);
void plane_del(Session *s, DevPlane *p);
void upload_to(Session *s, DevPlane *p, const float *v, const uint8_t *m);
void download(Session *s, const DevPlane *p, float *v, uint8_t *m);
void run_dev(Session *s, int op, const DevPlane *const *in, int n_in, const DevPlane *g, DevPlane *out, int T, int A, int seg,
             const Param &p, double *kernel_ms = nullptr);
void run_fused(Session *s, const Fuse &f, const DevPlane *const *in, int n_in, DevPlane *out, int T, int A, int seg,
               double *kernel_ms = nullptr);

// 一次性版本 (op_check 用): 宿主指针进出 (v[i] / m[i], i < n_in), 内部开临时会话 (上传 → 跑 → 关); gm 同 g; kernel_ms 口径同上
void run(int op, int n_in, const float *const *v, const uint8_t *const *m, const uint8_t *gm, float *ov, uint8_t *om, int T, int A,
         int seg, const Param &p, double *kernel_ms = nullptr);

// Stat 评估算子 (lib/factor/stat/reduce/Gpu.cuh; 契约 lib/factor/stat/model/Mode.hpp): 一个常驻会话 = 一块 (chunk) 的形状 (Span 的 T / A / g) + 候选上限 Cmax + 持有期,
//   open → 每块 load 标签 (hd 空 = 只秩化, 跳过 load) → 每根 eval → close。StatOut 指向宿主, 设备出口按需分配复用。
//   run_stat 一次性版 (op_check): 与 cpu::run_batch 同一份 Batch → StatOut; prep_ms / eval_ms 只计 kernel。
struct StatSession;
StatSession *stat_open(const factor::stat::Span &s, int Cmax, const rule::Holds &hd);
void stat_load(StatSession *s, const factor::stat::Labels &lab, double *prep_ms = nullptr);
void stat_eval(StatSession *ss, const DevPlane *x, const DevPlane *g, const factor::stat::Mode &m, const factor::stat::Span &s, factor::stat::StatOut out);
void stat_batch(StatSession *ss, const DevPlane *const *x, int count, const DevPlane *g, const factor::stat::Mode &m, const factor::stat::Span &s, factor::stat::StatOut out);
void stat_close(StatSession *s);
size_t stat_bytes(const StatSession *s);
void run_stat(const factor::stat::Batch &x, const uint8_t *g, const factor::stat::Mode &m, const factor::stat::Span &s,
              const factor::stat::Labels &lab, factor::stat::StatOut out, double *prep_ms = nullptr, double *eval_ms = nullptr);

} // namespace factor::eval::gpu
