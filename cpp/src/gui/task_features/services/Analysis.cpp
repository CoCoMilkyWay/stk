#include "gui/task_features/services/Analysis.hpp"

namespace analysis {

void Sketches::prepare(size_t n, size_t capacity, size_t resolution) {
  if (kll.size() == n) {
    clear();
    return;
  }
  kll.clear();
  kll.reserve(n);
  for (size_t i = 0; i < n; ++i)
    kll.emplace_back(capacity, resolution);
}

void Sketches::merge_from(const Sketches &o) {
  assert(kll.size() == o.kll.size());
  for (size_t i = 0; i < kll.size(); ++i)
    kll[i].mergeWith(o.kll[i]);
}

void Sketches::clear() {
  for (KLLcache &k : kll)
    k.clear();
}

size_t threads_for(size_t max_tasks) { return static_cast<size_t>(misc::exec::fit(max_tasks)); }

} // namespace analysis
