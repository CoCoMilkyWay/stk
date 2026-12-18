#pragma once

#include <cassert>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include <pthread.h>
#include <sched.h>

namespace misc {

// 当前线程名 (Linux comm, ≤ 15 字节): perf / top / gdb 按它区分线程
inline void name_thread(const std::string &name) {
  assert(name.size() <= 15 && "线程名超过 comm 上限 15 字节");
  [[maybe_unused]] const int rc = pthread_setname_np(pthread_self(), name.c_str());
  assert(rc == 0 && "pthread_setname_np 失败");
}

class Affinity {
public:
  // Set current thread to single core
  static bool pin_to_core(unsigned int core_id) {
    return pin_to_cores({core_id});
  }

  // Set current thread to multiple cores
  static bool pin_to_cores(const std::vector<unsigned int> &cores) {
    if (!validate_cores(cores))
      return false;
    const cpu_set_t set = make_cpuset(cores);
    return pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &set) == 0;
  }

  // Set specific thread to single core
  static bool pin_thread(std::thread::native_handle_type thread, unsigned int core_id) {
    return pin_thread_cores(thread, {core_id});
  }

  // Set specific thread to multiple cores
  static bool pin_thread_cores(std::thread::native_handle_type thread, const std::vector<unsigned int> &cores) {
    if (!validate_cores(cores))
      return false;
    const cpu_set_t set = make_cpuset(cores);
    return pthread_setaffinity_np(thread, sizeof(cpu_set_t), &set) == 0;
  }

  // Get number of CPU cores
  static unsigned int core_count() {
    unsigned int count = std::thread::hardware_concurrency();
    return count > 0 ? count : 1;
  }

  // 物理核拓扑: [物理核][该核上的逻辑 CPU 号 (升序)], 物理核按首个逻辑号升序; 进程内只扫一次.
  // 读 sysfs thread_siblings_list.
  static const std::vector<std::vector<unsigned int>> &physical_cores() {
    static const std::vector<std::vector<unsigned int>> cores = scan_physical_cores();
    return cores;
  }

private:
  static bool validate_cores(const std::vector<unsigned int> &cores) {
    if (cores.empty())
      return false;
    unsigned int max_cores = core_count();
    for (unsigned int core : cores) {
      if (core >= max_cores)
        return false;
    }
    return true;
  }

  // 按值返回: 各 worker 启动时并发 pin, 共享的 static cpuset 会互相覆盖
  static cpu_set_t make_cpuset(const std::vector<unsigned int> &cores) {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    for (unsigned int core : cores) {
      CPU_SET(core, &cpuset);
    }
    return cpuset;
  }

  static std::vector<std::vector<unsigned int>> scan_physical_cores() {
    const unsigned int n = core_count();
    std::vector<std::vector<unsigned int>> cores;
    for (unsigned int cpu = 0; cpu < n; ++cpu) {
      std::vector<unsigned int> siblings;
      // 格式 "34,70" / "0-1" (升序区间列表)
      std::ifstream f("/sys/devices/system/cpu/cpu" + std::to_string(cpu) + "/topology/thread_siblings_list");
      assert(f && "读不到 CPU 拓扑 (sysfs thread_siblings_list)");
      unsigned int lo = 0, hi = 0;
      while (f >> lo) {
        hi = lo;
        if (f.peek() == '-') {
          f.get();
          f >> hi;
        }
        for (unsigned int c = lo; c <= hi; ++c)
          siblings.push_back(c);
        if (f.peek() == ',')
          f.get();
      }
      assert(!siblings.empty() && siblings.front() <= cpu && siblings.back() < n && "CPU 拓扑与在线逻辑 CPU 数不符");
      if (siblings.front() == cpu)
        cores.push_back(std::move(siblings));
    }
    return cores;
  }
};

} // namespace misc