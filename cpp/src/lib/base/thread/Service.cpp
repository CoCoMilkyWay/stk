#include "lib/base/thread/Service.hpp"
#include "lib/base/log/Profiler.hpp"

namespace base {

void name_worker([[maybe_unused]] const char *name) { TRACE_THREAD(name); }

} // namespace base
