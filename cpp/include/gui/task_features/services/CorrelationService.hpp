// CorrelationServiceOf<K> — 相关三目标 (矩阵 / lag 矩阵 / 单对) 的单 worker 线程编排
// (骨架见 StreamService.hpp; 口径与抽样见 gui/task_features/services/Correlation.hpp)
//
// 一种一个 service: 矩阵重 (F² × 样本数), 单对 lead-lag 轻 (只读两列, 悬停即算), lag 矩阵更重
// (只在勾选时算) —— 分开才互不打断. 三者同一个 Spec (CorrelationSpec), 同一个引擎.
//
// 矩阵 / lag 请求: 列集 (UI 给的 ColRef: 跨池跨层选中 ≥ 2 列时 = 选中, 否则 = 当前过滤后的行集; 去 META, 升序去重)
//   网格 = 列集里最细的层 (粗层列 as-of 投影); 主库 = 列所在库里池轴最短者 (reader::read_request), 单对随矩阵主库.
// 触发: 进 Correlation tab / 列集变了 / 池 / 日期区间变了.
#pragma once

#include "gui/task_features/services/Correlation.hpp"
#include "gui/task_features/services/StreamService.hpp"

#include <vector>

struct SharedData;

namespace GUI::Features {

using CorrelationRequest = reader::Request<CorrelationSpec>;

// GUI 线程: 由列集 (任意序) 解析出矩阵 / lag 请求 (去 META, 升序去重, 网格 = 最细层, 读取范围).
// 非 META 列不足 2 或区间为空 → false (不提交)
bool MakeCorrelationRequest(SharedData &data, const std::vector<ColRef> &cols, CorrelationRequest &req);
// GUI 线程: 单对请求 (a ≠ b, 按序: a 在前 = lag > 0 为 a 领先; 主库 / 网格 = 矩阵的, 与矩阵同口径)
bool MakePairRequest(SharedData &data, LibId main, size_t level, const ColRef &a, const ColRef &b, CorrelationRequest &req);

template <CorrKind K>
class CorrelationServiceOf : public StreamService<CorrelationServiceOf<K>, CorrelationOf<K>> {
public:
  // GUI 线程: 参数快照 + 取消在跑. 矩阵 / lag: cols = 列集 (任意序)
  void RequestCompute(SharedData &data, const std::vector<ColRef> &cols)
    requires(K != CorrKind::Pair)
  {
    if (CorrelationRequest req; MakeCorrelationRequest(data, cols, req))
      this->Request(std::move(req));
  }
  // 单对: 点热图格子触发
  void RequestCompute(SharedData &data, LibId main, size_t level, const ColRef &a, const ColRef &b)
    requires(K == CorrKind::Pair)
  {
    if (CorrelationRequest req; MakePairRequest(data, main, level, a, b, req))
      this->Request(std::move(req));
  }

  static constexpr const char *kName = K == CorrKind::Matrix ? "CorrelationWorker"
                                       : K == CorrKind::Lag  ? "CorrelationLagWorker"
                                                             : "CorrelationPairWorker";
};

using CorrelationService = CorrelationServiceOf<CorrKind::Matrix>;
using CorrelationLagService = CorrelationServiceOf<CorrKind::Lag>;
using CorrelationPairService = CorrelationServiceOf<CorrKind::Pair>;

} // namespace GUI::Features
