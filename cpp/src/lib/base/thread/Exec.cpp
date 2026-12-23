#include "lib/base/thread/Exec.hpp"

namespace base::exec {

ForkJoin::ForkJoin(int threads) : n_(std::max(1, threads)) {
  th_.reserve(static_cast<size_t>(n_ - 1));
  for (int tid = 1; tid < n_; ++tid)
    th_.emplace_back([this, tid] { worker(tid); });
}

ForkJoin::~ForkJoin() {
  {
    std::lock_guard<std::mutex> lock(mu_);
    stop_ = true;
    ++gen_;
  }
  cv_.notify_all();
  for (std::thread &t : th_)
    t.join();
}

void ForkJoin::worker(int tid) {
  uint64_t seen = 0;
  while (true) {
    void (*call)(void *, int);
    void *ctx;
    {
      std::unique_lock<std::mutex> lock(mu_);
      cv_.wait(lock, [&] { return stop_ || gen_ != seen; });
      if (stop_)
        return;
      seen = gen_;
      call = call_, ctx = ctx_;
    }
    call(ctx, tid);
    pending_.fetch_sub(1, std::memory_order_acq_rel);
  }
}

ForkJoin &ensure(std::unique_ptr<ForkJoin> &ex, int threads) {
  if (!ex || ex->threads() != std::max(1, threads))
    ex = std::make_unique<ForkJoin>(threads);
  return *ex;
}

} // namespace base::exec
