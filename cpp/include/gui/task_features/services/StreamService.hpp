// StreamService<Target> — Features 页流式分析目标的单 worker 编排 (目标即全部配置, 不派生)
//
// 线程模型 (骨架见 gui/util/Service.hpp; 目标形状与发布协议见 gui/task_features/services/Analysis.hpp):
//   - GUI 线程: RequestCompute(args...) = Target::request(data, args...) 解析参数快照成 Req = reader::Request<Target::Spec>
//     (ReadScope: 月份表 + 池轴 + 库目录, worker 不碰 config; Spec: 目标自己的输入) → 覆盖挂起请求 + 取消在跑
//   - worker 线程: 库集各库 FeatureRead (常驻; 清单没变复用) → target.run(req, readers)
//     (run 内部用 Runtime 常驻 ForkJoin 分批流式, 批末发布; 新请求 / Cancel 置 cancel_, 每个任务开头检查后放弃)
//   - 目标 (Published 派生) 由服务自持, UI 经 service.target 持 target.mutex 读快照; 进度走原子, 免锁
//
// 生命周期 (随任务): 进 Features 任务输入就绪即 Start(); 切走 tab 只 RequestCancel
//   (内存与 worker 保留, 切回自动重算); 切出 Features 任务 Shutdown() = Stop + 目标 / 读端整体释放.
//   挂起的请求跨 Stop/Start 存活, 重进自动续算.
#pragma once

#include "gui/task_features/services/Correlation.hpp"
#include "gui/task_features/services/Distribution.hpp"
#include "gui/task_features/services/Preview.hpp"
#include "gui/task_features/services/Transform.hpp"
#include "gui/util/Service.hpp"

#include <cassert>
#include <optional>
#include <utility>

namespace GUI::Features {

template <class Target>
class StreamService : public Service<StreamService<Target>, typename Target::Req> {
  using Req = typename Target::Req;
  using Base = Service<StreamService, Req>;
  friend Base;

public:
  static constexpr const char *kName = Target::kName;

  ~StreamService() { this->Stop(); }

  // 任务级回收: 停 worker + 释放全部构建内存与读端 (切出 Features 任务时调; 切 tab 不回收)
  void Shutdown() {
    this->Stop(); // join 之后无竞争
    target.clear();
    readers_.reset();
  }

  // GUI 线程: 参数快照 + 取消在跑 (Target::request 判空 = 库集未建 / 输入不足, 不提交)
  template <class... Args>
  void RequestCompute(Args &&...args) {
    std::optional<Req> req = Target::request(std::forward<Args>(args)...);
    if (!req)
      return;
    assert(!req->scope.months.empty() && "Target::request 过滤空区间");
    Base::Request(std::move(*req));
  }

  Target target; // GUI 线程持 target.mutex 读快照, worker 批末发布

private:
  static constexpr Phase kStart = Phase::Running;
  Progress &board() { return target; }
  bool run(Req &req) {
    // 库集各库一个 reader, 拿到 cancel_: 读到旧字段表写的特征文件时它删库判废并拉起取消, 构建就地收工 (不闪退)
    if (!readers_)
      readers_.emplace();
    readers_->open(req.scope.libs, &this->cancel_);
    return target.run(std::move(req), readers_->ptr, this->cancel_) && !readers_->stale();
  }

  std::optional<LibReaders> readers_; // worker 私有常驻读端
};

using DistributionService = StreamService<Distribution>;
using TransformService = StreamService<Transform>;
using PreviewService = StreamService<Preview>;
using CorrelationService = StreamService<Correlation>;
using CorrelationLagService = StreamService<CorrelationLag>;
using CorrelationPairService = StreamService<CorrelationPair>;

} // namespace GUI::Features
