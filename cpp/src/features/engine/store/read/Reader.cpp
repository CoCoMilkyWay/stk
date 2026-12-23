#include "features/engine/store/read/Reader.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/thread/Epoch.hpp"
#include "lib/disk/Disk.hpp"
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <set>

namespace features::store {

Reader::Reader(const Lib &lib, std::atomic<bool> *abort)
    : lib_(lib.id), tier_(lib.tier()), axis_A_(lib.axis.size()), axis_hash_(lib.axis.hash), abort_(abort) {
  assert(axis_A_ > 0 && "期望池轴为空 (库未建: 先 lib.ready())");
}

namespace {
struct StaleRegistry {
  std::mutex mutex;
  std::set<LibId> libs;
};
StaleRegistry &stale_registry() { // 每进程代一份 (库号随池表)
  static base::Epochal<StaleRegistry> r;
  return r.get();
}
} // namespace

bool Reader::stall(const char *why) const {
  if (stale_.exchange(true, std::memory_order_relaxed))
    return false;
  // 不用 Logger: 它未 init 时 std::exit(1), 而这里正是"进 Features 页" (compute 还没跑过) 的路径
  std::cout << "[features] " << why << " → 本次读取作废: " << lib_dir(lib_) << std::endl;
  if (abort_)
    abort_->store(true, std::memory_order_relaxed); // 复用取消信号: 构建循环的既有检查点即刻收工
  return true;
}

void Reader::broken(base::Ymd date, size_t level, const char *why) const {
  if (!stall(why))
    return;
  disk::bad(disk::LibDayFile, lib_day_key(lib_, date, level), why);
  set_lib_stale(lib_, true);
}

void Reader::set_lib_stale(LibId lib, bool stale) {
  auto &r = stale_registry();
  std::lock_guard<std::mutex> lock(r.mutex);
  if (stale)
    r.libs.insert(lib);
  else
    r.libs.erase(lib);
}

bool Reader::lib_stale(LibId lib) {
  auto &r = stale_registry();
  std::lock_guard<std::mutex> lock(r.mutex);
  return r.libs.count(lib) != 0;
}

void Reader::sweep_stale() {
  for (const LibId l : lib_ids()) {
    const Lib lib = load_lib(l);
    if (!lib.ready())
      continue;
    const auto d = std::find_if(lib.dates.rbegin(), lib.dates.rend(), [&](base::Ymd x) { return has_date(l, x); });
    if (d == lib.dates.rend())
      continue;
    for (size_t level = 0; level < kLevelCount; ++level) {
      if (!has_level(lib.tier(), level))
        continue;
      const DayFile::Status st = DayFile::probe(lib_day_file(l, *d, level), level_info(lib.tier(), level));
      if (st == DayFile::Status::Short || st == DayFile::Status::Format || st == DayFile::Status::Fields) {
        Reader(lib).broken(*d, level, DayFile::why(st));
        break;
      }
    }
  }
}

void Reader::read(base::Ymd date, DayColumns &out) const {
  TRACE;
  assert(date > 0);
  assert(out.A > 0 && "须先 preallocate() / bind()");
  assert(out.A == axis_A_ && "调用方 A 与 reader 期望池轴不一致 (同一库清单, 不该发生)");
  assert(has_level(tier_, out.level) && "该档没有这一层");
  assert(!out.fields.empty() && out.fields.size() <= out.max_features);
  out.date = date;
  if (stale_.load(std::memory_order_relaxed))
    return;
  const DayFile::Status st = DayFile::read(lib_day_file(lib_, date, out.level), level_info(tier_, out.level),
                                           out.fields.data(), out.fields.size(), out.data.data(), out.A, axis_hash_, out.scratch);
  // 文件缺失 = 库被外部清除: 另一 reader 判废删库, 或 ComputeService 重算
  // 前显式清库 (与读端并发; store 随即重建目录, 故库目录是否存在不可
  // 作判据). 落盘侧 .tmp+rename 原子发布 + 末层 commit 标记 (has_date) 保证
  // 正常池不会"目录在文件缺" → 一律判废空转收工, 重扫/重算后 revive. 池轴不符 = 清单过期, 同样不删库.
  if (st == DayFile::Status::Missing || st == DayFile::Status::AxisSize || st == DayFile::Status::AxisHash)
    stall(DayFile::why(st));
  else if (st != DayFile::Status::Ok)
    broken(date, out.level, DayFile::why(st));
}

void Reader::prefetch(base::Ymd date, const DayColumns &c, DayFile::Scratch &s) const {
  assert(date > 0 && has_level(tier_, c.level) && !c.fields.empty());
  if (!stale_.load(std::memory_order_relaxed))
    DayFile::prefetch(lib_day_file(lib_, date, c.level), level_info(tier_, c.level), c.fields.data(), c.fields.size(), axis_A_, axis_hash_, s);
}

bool Reader::has_date(LibId lib, base::Ymd date) {
  assert(date > 0);
  return std::filesystem::exists(lib_day_file(lib, date, last_level(lib_tier(lib))));
}

} // namespace features::store
