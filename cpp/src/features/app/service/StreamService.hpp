// StreamService<Target> — Features 页流式分析目标的单 worker 编排 (目标即全部配置, 不派生)
//
// 线程模型 (骨架见 lib/base/thread/Service.hpp; 目标形状与发布协议见 features/app/analysis/Analysis.hpp):
//   - GUI 线程: request_compute(args...) = Target::request(data, args...) 解析参数快照成 Req = store::Request<Target::Spec>
//     (ReadScope: 月份表 + 池轴 + 库目录, worker 不碰 config; Spec: 目标自己的输入) → 覆盖挂起请求 + 取消在跑
//   - worker 线程: 库集各库 store::Reader (常驻; 清单没变复用) → target.run(req, readers)
//     (run 内部用 Runtime 常驻 ForkJoin 分批流式, 批末发布; 新请求 / Cancel 置 cancel_, 每个任务开头检查后放弃)
//   - 目标 (Published 派生) 由服务自持, UI 经 service.target 持 target.mutex 读快照; 进度走原子, 免锁
//
// 生命周期 (随任务): 进 Features 任务输入就绪即 start(); 切走 tab 只 request_cancel
//   (内存与 worker 保留, 切回自动重算); 切出 Features 任务 shutdown() = stop + 目标 / 读端整体释放.
//   挂起的请求跨 stop / start 存活, 重进自动续算.
#pragma once

#include "features/app/analysis/Correlation.hpp"
#include "features/app/analysis/Distribution.hpp"
#include "features/app/analysis/Preview.hpp"
#include "features/app/analysis/Transform.hpp"
#include "features/engine/store/read/Load.hpp"
#include "lib/base/thread/Service.hpp"

#include <cassert>
#include <optional>
#include <utility>

namespace features::app {

template <class Target>
class StreamService : public base::Service<StreamService<Target>, typename Target::Req> {
  using Req = typename Target::Req;
  using Base = base::Service<StreamService, Req>;
  friend Base;

public:
  static constexpr const char *kName = Target::kName;

  ~StreamService() { this->stop(); }

  // 任务级回收: 停 worker + 释放全部构建内存与读端 (切出 Features 任务时调; 切 tab 不回收)
  void shutdown() {
    this->stop(); // join 之后无竞争
    target.clear();
    readers_.reset();
  }

  // GUI 线程: 参数快照 + 取消在跑 (Target::request 判空 = 库集未建 / 输入不足, 不提交)
  template <class... Args>
  void request_compute(Args &&...args) {
    std::optional<Req> req = Target::request(std::forward<Args>(args)...);
    if (!req)
      return;
    assert(!req->scope.months.empty() && "Target::request 过滤空区间");
    Base::request(std::move(*req));
  }

  Target target; // GUI 线程持 target.mutex 读快照, worker 批末发布

private:
  static constexpr base::Phase kStart = base::Phase::Running;
  base::Progress &board() { return target; }
  bool run(Req &req) {
    // 库集各库一个 reader, 拿到 cancel_: 读到旧字段表写的特征文件时它删库判废并拉起取消, 构建就地收工 (不闪退)
    if (!readers_)
      readers_.emplace();
    readers_->open(req.scope.libs, &this->cancel_);
    return target.run(std::move(req), readers_->ptr, this->cancel_) && !readers_->stale();
  }

  std::optional<store::LibReaders> readers_; // worker 私有常驻读端
};

using DistributionService = StreamService<Distribution>;
using TransformService = StreamService<Transform>;
using PreviewService = StreamService<Preview>;
using CorrelationService = StreamService<Correlation>;
using CorrelationLagService = StreamService<CorrelationLag>;
using CorrelationPairService = StreamService<CorrelationPair>;

} // namespace features::app
