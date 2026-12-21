#pragma once

#include "features/store/Day.hpp" // 稳定层: level_info / 日文件格式 (不依赖字段表, 增删特征不重编读端)
#include "features/store/Lib.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/thread/Epoch.hpp"
#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <set>
#include <utility>
#include <vector>

namespace features::store {

// ============================================================================
// FEATURE READER — 特征库 (目录 + 池轴期望 + 判废), 单日读委托 store::DayFile::read
// ============================================================================
// 时间轴: 落盘形状恒为满 (rows / n_fields), 消费端时间轴一律 level_valid_rows(level).
// A / axis_hash = 池 A 轴大小 / 指纹 (PoolAxis, 来自库清单, 见 store/Lib.hpp):
//   读端构造时带期望池轴 (A + hash), 逐文件精确比对, 不做兼容展宽.
// 头不符分两类:
//   截断 / 格式版本 / 字段表指纹 = 旧库或坏库, 已无法解释 → 日文件读不回, 按布局表处置 (disk::bad, Cache 单元: 删整库) + 置 stale() + 拉起构建的取消旗
//     (构造时可传), 在跑的构建在既有取消检查点收工, 等用户点 compute 重算. 不断言: 改字段表是常规操作, 不该闪退.
//   池轴 A / 指纹 = 本 reader 持的清单过期 (池已按新清单重算, 文件与新清单一致) → 只置 stale 空转, 不删库;
//     请求方重读清单 (新请求 / 重建服务) 即自愈.
//
// API: 单日选列 [n][T][A], 只读 n 列的载荷 (缓冲挂在 DayColumns 里复用, 与写端 IO worker 的 store::DayFile::Scratch 对仗, 稳态零分配); 两种用法:
//        读计划 (FeaturePlane Source: 每次读的列是值列的一段) = preallocate(A, 层, 列数上限) → load_day_columns(date, cols, ·)
//        直读 (列集定死: 选池原料带 / 价格库 / Inspect K 线 / 成本模型)  = bind(A, 层, 列集)           → read(date, ·)
//      prefetch(date, ·, s) — 缓冲所绑列集的载荷先交内核预读 (读在后头的批, 读盘与合成重叠)
// ============================================================================

class Reader {
private:
  // 本次读取作废: 置 stale + 拉起取消旗. 幂等 (多 IO 线程共用一个 reader); 返回 = 本次才作废
  bool stall(const char *why) const {
    if (stale_.exchange(true, std::memory_order_relaxed))
      return false;
    // 不用 Logger: 它未 init 时 std::exit(1), 而这里正是"进 Features 页" (compute 还没跑过) 的路径
    std::cout << "[features] " << why << " → 本次读取作废: " << lib_dir(lib_) << std::endl;
    if (abort_)
      abort_->store(true, std::memory_order_relaxed); // 复用取消信号: 构建循环的既有检查点即刻收工
    return true;
  }
  // 日文件读不回: 作废 + 按布局表处置 (Cache 单元: 删整库; 可能与 ComputeService 清库 / 别的 reader 判废并发) + 登记判废
  void broken(base::Ymd date, size_t level, const char *why) const {
    if (!stall(why))
      return;
    disk::bad(disk::LibDayFile, lib_day_key(lib_, date, level), why);
    set_lib_stale(lib_, true);
  }

public:
  // lib = 特征库 (档 / 期望 A 轴 / 目录, 与写端同一清单; 须已建库)
  // abort = 可选, 构建的取消旗 (StreamService::cancel_): 库判废时一并拉起, 在跑的构建就地收工
  explicit Reader(const Lib &lib, std::atomic<bool> *abort = nullptr)
      : lib_(lib.id), tier_(lib.tier()), axis_A_(lib.axis.size()), axis_hash_(lib.axis.hash), abort_(abort) {
    assert(axis_A_ > 0 && "期望池轴为空 (库未建: 先 lib.ready())");
  }

  // 进程级判废登记 (按库): reader 头不符删库时登记, ComputeService 开始重算时撤销;
  // GUI 左栏 Compute 行据此提示 stale. reader 各自的 stale_ 随请求生灭, 不能给 UI 用.
  static void set_lib_stale(LibId lib, bool stale) {
    auto &r = stale_registry();
    std::lock_guard<std::mutex> lock(r.mutex);
    if (stale)
      r.libs.insert(lib);
    else
      r.libs.erase(lib);
  }
  static bool lib_stale(LibId lib) {
    auto &r = stale_registry();
    std::lock_guard<std::mutex> lock(r.mutex);
    return r.libs.count(lib) != 0;
  }

  // 启动自检: 各已建库取末个落盘日逐层核头 (store::DayFile::probe), 头不全 / 格式版本 / 字段表指纹不符即判废删库 ——
  // 皆不依赖池轴, 不必等 asset::Info 就绪后首个读者撞上
  static void sweep_stale() {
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

  // 本次读取作废 (日文件读不回: 库已按布局表删) → 本次构建产出无效 (调用方重算)
  bool stale() const { return stale_.load(std::memory_order_relaxed); }

  // 复活: 常驻 reader (OrderFlow) 在重算完成后重扫时调用 —— 新库已落地, 判废解除
  void revive() { stale_.store(false, std::memory_order_relaxed); }

  // ==========================================================================
  // Single Day Selected Columns (GUI 单列 overlay / Transform / Distribution / 因子装载)
  // ==========================================================================

  // 单日选列张量 [n][T][A] (列主序 = 落盘单位: 每列解码直写进自己的 [T][A], 无交织)
  struct DayColumns {
    base::Ymd date = 0;
    size_t level = 0;
    size_t T = 0; // = level_rows(level) (含末尾哨兵行)
    size_t A = 0;
    size_t max_features = 0;
    std::vector<size_t> fields;     // [n] 字段下标
    std::vector<FeatureFloat> data; // [n × T × A]
    DayFile::Scratch scratch;

    // 第 i 列 [T][A]; 时刻 t 的全资产段 = col(i) + t * A
    const FeatureFloat *col(size_t i) const {
      assert(i < fields.size());
      return data.data() + i * T * A;
    }

    inline FeatureFloat get(size_t t, size_t i, size_t a) const {
      assert(t < T && i < fields.size() && a < A);
      return data[(i * T + t) * A + a];
    }
    // 原值 (落盘值的 float; 落盘变换由读者按列的 tf 解)
    inline float at(size_t t, size_t i, size_t a) const { return static_cast<float>(get(t, i, a)); }

    void preallocate(size_t A_, size_t level_, size_t max_features_) {
      A = A_;
      level = level_;
      T = level_rows(level);
      max_features = max_features_;
      data.resize(max_features * T * A);
    }
    // 直读: 定形并绑定列集 (此后 read 恒读这组列)
    void bind(size_t A_, size_t level_, std::vector<size_t> cols) {
      preallocate(A_, level_, cols.size());
      fields = std::move(cols);
    }
  };

  // 库已判废时空转 (out.data 保持原样): 在跑的构建靠取消旗收工, 中途读到的内容一律丢弃.
  void load_day_columns(base::Ymd date, const std::vector<size_t> &feature_indices, DayColumns &out) const {
    out.fields = feature_indices;
    read(date, out);
  }
  // 直读: 日 date 的 out 所绑列集
  void read(base::Ymd date, DayColumns &out) const {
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

  // 预读: 日 date 上 c 所绑列集的载荷交内核读进页缓存, 稍后的 read 不再等盘 (s 只用其目录; 头不符 / 已判废 → 不发)
  void prefetch(base::Ymd date, const DayColumns &c, DayFile::Scratch &s) const {
    assert(date > 0 && has_level(tier_, c.level) && !c.fields.empty());
    if (!stale_.load(std::memory_order_relaxed))
      DayFile::prefetch(lib_day_file(lib_, date, c.level), level_info(tier_, c.level), c.fields.data(), c.fields.size(), axis_A_, axis_hash_, s);
  }

  // ==========================================================================
  // Utility Functions
  // ==========================================================================

  // 该日是否有特征文件 (以档内最后一层的日文件为准: IO worker 按层序落盘, 它在则全在)
  static bool has_date(LibId lib, base::Ymd date) {
    assert(date > 0);
    return std::filesystem::exists(lib_day_file(lib, date, last_level(lib_tier(lib))));
  }
  bool has_date(base::Ymd date) const { return has_date(lib_, date); }
  TierId tier() const { return tier_; }

  struct StaleRegistry {
    std::mutex mutex;
    std::set<LibId> libs;
  };
  static StaleRegistry &stale_registry() { // 每进程代一份 (库号随池表)
    static base::Epochal<StaleRegistry> r;
    return r.get();
  }

  LibId lib_;
  TierId tier_;
  size_t axis_A_;
  std::uint64_t axis_hash_;
  std::atomic<bool> *abort_ = nullptr;     // 可选取消旗 (不持有)
  mutable std::atomic<bool> stale_{false}; // 库判废 (多 IO 线程共用一个 reader, 故原子)
};

} // namespace features::store
