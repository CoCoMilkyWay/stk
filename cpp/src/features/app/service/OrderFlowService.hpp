// OrderFlowService — OrderFlow 三路请求的编排外观: Min / Sec / Pick 各一条 lane (后台线程) (lib/base/thread/Service.hpp), 三路并行
//
// 线程模型 (发布物形状见 features/app/analysis/OrderFlow.hpp):
//   - GUI 线程: 每帧把期望态键 (OrderFlow::MinKey / SecKey / PickKey) 交给 request (三路同形重载);
//     变化检测与 gen 递增在 GUI 侧 (Want), 服务侧只管"照单执行最新一代" (新请求覆盖旧的, 在跑的被打断)
//     request 在 GUI 线程解析读取范围 + 读计划 (与 StreamService::request_compute 同一个 store::read_req, 尾部行), worker 不碰 config
//   - 三个 worker 线程, 私有常驻读端 (库集 reader 清单没变复用 / 双缓冲 RowPlane 预读), 三路同一请求 RowReq, 三路各自构建各自的发布物:
//       Min  流式: 分批 (与 Distribution / Transform / Correlation 同一个 Stream::run, 算本批同时预读下一批) → 追加 + 单调前缀发布;
//         批与批之间可被新代打断; 库集变了 (与上次扫日轴时不同) 先重扫日轴
//       Sec  重放: decode 帧 → 订单簿逐笔重放 → 秒序列 + 热力图 → overlay → 整件发布
//       Pick 逐日状态: 锚点日承接的状态列 → 主库全资产 PIT 状态 (ST / 在市 / 行业) → 整件发布 (供 GUI 资产筛选)
//   日轴 = 库集各库落盘日的并集 (store::DayAxis::Union: Min = all + overlay 各库, 不受回测区间限; 每天带各库落盘位);
//     Sec / Pick 只取锚点日 (store::plan_day). Min 底图 = all Bar 库日 K (all 缺的日不画), overlay 各画各的
//   读计划 = 固定列 [0, k0) (路表定, 按字段表 code 定列) + overlay [k0, n) (选中 ColRef + 路表尾挂列, 任意库任意层), 同一条读路径:
//     尾部行 (各列按自己的层画, 行末对齐到网格行; 网格: Min = L_1min / Sec = L_sec, 细于网格的列不进 Min),
//     资产不在列所在库 / 该库缺这天 = 无点.
//
// 生命周期: 进 OrderFlow tab start (幂等, 建三个 worker); 切 tab 不停 (流式继续, 回来即全);
//           任务析构 → stop (析构 join). 库一变即进程内重启, 随任务按新库重建;
//           target (发布面 + GUI 态) 随服务对象常驻, 不随 worker 重建
// 主库 (图1 VWAP / 候选轴) 随请求: GUI 按选中列定 (无选中 = all Bar, 单库 = 该库); 主库未建 → 退回 all Bar 并丢 overlay (三路同一条)
//   (逐笔重放按 orders 日文件, 与主库无关; 退回后无 VWAP / overlay)
#pragma once

#include "features/app/analysis/OrderFlow.hpp" // MinKey / SecKey / PickKey

#include <cstdint>
#include <memory>

namespace state {
struct SharedData;
}

namespace features::app {

class OrderFlowService {
public:
  OrderFlowService();
  ~OrderFlowService();

  // Lifecycle (幂等)
  void start(state::SharedData &data);
  void stop();

  // GUI 线程: 期望态键 (最新覆盖旧请求; gen 调用方 Want 自持, 与发布面配对). 库集未建 → 不提交 (算完库后服务重起再来)
  //   Min:  key.features 只收 ≥ L_1min 的列
  //   Sec:  key.main = 主库 (VWAP 尾挂)
  //   Pick: key.main = 主库 (候选轴)
  void request(const state::SharedData &data, uint32_t gen, const OrderFlow::MinKey &key);
  void request(const state::SharedData &data, uint32_t gen, const OrderFlow::SecKey &key);
  void request(const state::SharedData &data, uint32_t gen, const OrderFlow::PickKey &key);

  bool is_running() const { return min_ != nullptr; }

  OrderFlow target; // 三路发布面 (worker 写) + GUI 态; 先于 lane 声明 = 后于 lane 析构

private:
  class MinLane;  // 逐日流式 + 前缀发布
  class SecLane;  // 重放 + 构建 + 整件发布
  class PickLane; // 承接日状态列 → 全资产状态 + 整件发布

  std::unique_ptr<MinLane> min_;
  std::unique_ptr<SecLane> sec_;
  std::unique_ptr<PickLane> pick_;
};

} // namespace features::app
