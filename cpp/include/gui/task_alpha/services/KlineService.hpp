// KlineService — Alpha→Inspect 右上图的单 worker: 对选中的一个资产, 沿 Inspect 结果的交易日逐日流式读因子层 OHLC + 门控 + L_1day 前收 (选列读,
// 每日只碰几个小文件) → 追加 + 单调前缀发布, GUI 画已发布前缀 (发布协议 = shared/Progress.hpp PrefixPub, 与 gui/task_features/services/OrderFlow.hpp 的 Min 同一份).
// 一趟三样 (读的列本是全池轴整列, 指数只多一列门控 + 一个日文件; 列 = 字段表 K 线叶 Engine::BCols, 参考价 = 参考价链 define/Bench.hpp RefPx):
//   · 选中资产的蜡烛, 后复权 (首日 = 原价): 日 d 的乘子 adj[d] = adj[d−1] · 参考价 / 前收 (参考价 = 前日末根 close, 前收 = 前一交易日 L_1day 的
//     pre_close, 已除权); GUI 除以末个已发布日的 adj 即前复权 (末日 = 原价), 原价 = 价 / adj[该日]
//   · 池等权逐行指数 (与选中资产无关): 逐行对池内 (cs_valid) 有成交 (ts_valid) 的资产取 close / 参考价 − 1 的等权均值, 复利成点位 (起点前 = 1);
//     参考价 = 该资产上一根有成交的 close (池外也跟踪, 进池首行即有收益), 日首换成前收: 隔夜收益在日首有成交行, 不含除权缺口; 首日之前无前收, 首日各资产首根不计
//     (与 features/Panel/PoolSelect.hpp 的日收益 close / 前收 − 1 同口径, 细到行)
// 每天之间查 cancel_: 拖资产随时打断, 新代从头流.
// 请求 = (gen, 特征库作用域 (目录 + 池轴), 日期表, A 轴资产下标, 列号). gen 由 GUI 递增自持, 与发布面配对; 新请求覆盖旧的.
// 线程模型 (gui/util/Service.hpp, 随对象). worker 只在 "GUI 请求代 ≠ 发布代" 时重建数组 (此刻 GUI 不读前缀), 免锁.
#pragma once

#include "gui/util/Service.hpp"
#include "shared/Progress.hpp"    // PrefixPub
#include "shared/ReadRequest.hpp" // ReadScope

#include <cstdint>
#include <memory>
#include <vector>

namespace GUI::Alpha {

// 因子层读的列 (KlineRequest::col 的下标)
enum KlineCol : size_t { kKlOpen,
                         kKlHigh,
                         kKlLow,
                         kKlClose,
                         kKlTs,
                         kKlCs,
                         kKlCols };

struct KlineRequest {
  uint32_t gen = 0;
  reader::ReadScope scope;      // = InspectResult::read_scope: 读主池 (标签库: 目录 + 池轴, reader 的期望)
  std::vector<misc::Ymd> dates; // = InspectResult::dates; x = 日下标 × VR + 行 (VR = 该层每日有效行数)
  int sub = -1;                 // A 轴资产下标 (scope.to[main] 映射到主池轴)
  size_t level = 0;             // 特征库层 (因子层)
  uint32_t col[kKlCols] = {};   // 该层列号 (KlineCol 序, FeatureTable 解析)
  uint32_t pre = 0;             // L_1day pre_close 列号
};

// worker 写 / GUI 前缀读 (免锁 SPSC); 进度 done/total = 天
struct KlineStream : Progress, PrefixPub {
  std::vector<double> x, open, high, low, close; // 选中资产的有效行 (ts_valid), x = day · VR + t; 价 = 后复权
  std::vector<double> adj;                       // [已发布日] 后复权乘子
  std::vector<double> index;                     // [已发布日 · VR] 池等权逐行指数点位
};

class KlineService : public Service<KlineService, KlineRequest> {
  friend Service<KlineService, KlineRequest>;

public:
  static constexpr const char *kName = "KlineLane";
  KlineService(); // 两者都在 .cpp: Impl 不完整
  ~KlineService();

  void Request(KlineRequest req); // GUI 线程: 断言后转 Service::Request

  const KlineStream &stream() const { return s_; }

private:
  struct Impl; // worker 私有: reader + 选列缓冲 + 逐资产参考价
  static constexpr Phase kStart = Phase::Running;
  Progress &board() { return s_; }
  bool run(KlineRequest &req);
  void reset(KlineRequest &&req);
  bool step(size_t d); // 装一天并发布; false = 库判废

  KlineStream s_;
  // ---- worker 私有 ----
  std::unique_ptr<Impl> impl_;
  KlineRequest cur_;
};

} // namespace GUI::Alpha
