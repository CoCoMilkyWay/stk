// ============================================================================
// GpuRun 的空实现 (GPU_BACKEND=Stub 时链接这份)
// ============================================================================

#include "lib/factor/eval/GpuRun.hpp"
#include "lib/factor/stat/reduce/Fold.hpp"

#include <cassert>

namespace factor::eval::gpu {

bool available() { return false; }
const char *device_name() { return nullptr; }
void mem_info(size_t *, size_t *) { assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)"); }

Session *session_open(size_t) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
  return nullptr;
}
void session_close(Session *) { assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)"); }
size_t session_bytes(const Session *) { return 0; }
DevPlane *upload(Session *, const float *, const uint8_t *) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
  return nullptr;
}
DevPlane *upload_mask(Session *, const uint8_t *) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
  return nullptr;
}
void pin(void *, size_t) { assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)"); }
void unpin(void *) { assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)"); }

void run(Session *, int, const DevPlane *const *, int, const DevPlane *, float *, uint8_t *, int, int, int, const Param &, double *) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
}
void run(int, int, const float *const *, const uint8_t *const *, const uint8_t *, float *, uint8_t *, int, int, int, const Param &, double *) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
}
DevPlane *plane_new(Session *) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
  return nullptr;
}
DevPlane *mask_new(Session *) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
  return nullptr;
}
void plane_del(Session *, DevPlane *) { assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)"); }
void upload_to(Session *, DevPlane *, const float *, const uint8_t *) { assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)"); }
void download(Session *, const DevPlane *, float *, uint8_t *) { assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)"); }
void run_dev(Session *, int, const DevPlane *const *, int, const DevPlane *, DevPlane *, int, int, int, const Param &, double *) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
}
void run_fused(Session *, const Fuse &, const DevPlane *const *, int, DevPlane *, int, int, int, double *) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
}

StatSession *stat_open(const factor::stat::Span &, int, const rule::Holds &) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
  return nullptr;
}
void stat_load(StatSession *, const factor::stat::Labels &, double *) { assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)"); }
void stat_eval(StatSession *, const DevPlane *, const DevPlane *, const factor::stat::Mode &, const factor::stat::Span &, factor::stat::StatOut) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
}
void stat_batch(StatSession *, const DevPlane *const *, int, const DevPlane *, const factor::stat::Mode &, const factor::stat::Span &, factor::stat::StatOut) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
}
void stat_close(StatSession *) { assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)"); }
size_t stat_bytes(const StatSession *) { return 0; }
void run_stat(const factor::stat::Batch &, const uint8_t *, const factor::stat::Mode &, const factor::stat::Span &,
              const factor::stat::Labels &, factor::stat::StatOut, double *, double *) {
  assert(false && "GPU 后端未编译 (cmake -DGPU_BACKEND=CUDA)");
}

} // namespace factor::eval::gpu
