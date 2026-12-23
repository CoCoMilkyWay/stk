#pragma once

namespace features::compute {

// 档只写它的源 TierFeed<T> (档 TU 特化), 再定义档入口表 const TierOps <ns>_ops = tier_ops_of<ns::Tier>() (取址即实例化):
//   using Core                          per-asset 跨日状态 (lob::Core / bar::Core), 构造 Core(fund, members, sub)
//   kHardFeed                           TS 是否等预取 (硬源: 预取解码进源格, TS 读格; 软源: 预取只暖 page cache)
//   kUnit                               时序工作量单位 (仪表盘)
//   kGroup                              组宽上限 (组 = 相邻 sub 的一段, 组内同日推进; 实际组宽见 TsSchedule::group; 1 = 逐资产)
//   static src_dates(const SourceCtx &)                  源日历 (库表规划, 见 ComputeService.hpp)
//   static cell_bytes(n_assets)       一个源格的字节 (日环内存预算; 软源 0)
//   TierFeed(const PipelineArgs &)      全管线一份 (帧目录 / 源格 / 名单 ...)
//   void bind(const store::Ring &)        日环建好后接上 (硬源经源格环给日 d 定址源格, 见 store::Ring::feed_cell)
//   size_t weight(sub, d) const         (资产, 日) 的负载 —— 初始分配 / 领养择重的单位
//   size_t prefetch(d)                  预取线程备日 d 的源, 返回字节 (多预取核对不同 d 并发调用)
//   cell(sub, d) const                  (资产, 日) 的源格 (Lob: 帧引用; Bar: 255 根 bar1m), 空 = 缺源
//   Runner(TierFeed &, worker_id)       每 TS worker 一份的工作区 (Lob: 订单簿 + decoder + reader)
//     size_t feed(cores, subs, d)       一组 (≤ kGroup) 资产的源单位进各自 core (begin_day 与 end_day 之间), 返回源条数; 缺源 = 不喂 (零事件日)
//                                       组内推进次序由档定 (Bar: 逐分钟轮流, 同一缓存行在 L1 里被组内写满); 各资产的值与次序无关
//     void release()                    组内 core 收盘之后归还工作区
//     std::string day_log()             自上次取走以来 (含领养回填) 的源诊断, 接在本日日志行尾 (无 = 空); 取走即清
// 一个组日 (骨架唯一一份): 各 core.begin_day → runner.feed → 各 core.end_day → runner.release.
//   与实盘同一路径 (TS → CS 同趟), 回测才能与实盘逐位一致 (见 store/file/Lib.hpp 文件头).
// 截面 / 落盘档无关 (cs_loop / io_loop, 各自 TU).
template <class T>
struct TierFeed;

template <class T>
using CoreOf = typename TierFeed<T>::Core;

} // namespace features::compute
