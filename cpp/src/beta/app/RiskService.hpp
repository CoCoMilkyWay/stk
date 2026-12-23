// RiskService — Beta→Risk 页的单 worker: 公告风控的事件研究 (引擎 beta/risk)
//   原料 = 原料带 + 选股表 (pool::picks, 与 Style 共用; 无子池只取原料带) + 收盘带 / 暴跌段 (原料带换了重读) + 公告事件 (标题条件 ⊕ 数据条件; 源指纹不变即沿用)
//     + 事件窗 (原料带或事件换了才重读)
//   请求 = 过滤 (池 / 费率) + 个股历史事件的快照 (数据条件的源); 只改过滤 = 原料全在, 只重算统计 (基准 = 各基准行分波动档的成员收益中位, 按池留存, 随事件窗换代清空)
//   统计发布后接着写实验报告 (beta/risk/Report.hpp; 事件窗或费率换了才重写, 新请求即取消), 报告顺带的风控标志模型落盘并另路发布 (model; RiskHub 换上)
//   进度: Loading = 原料带行 / 收盘带行 / 公告月件 / 窗覆盖的行 (stage 指明哪一段), Running = 统计 / 报告各步
// 线程模型 (lib/base/thread/Service.hpp, 随对象): 整件发布 Latest<RiskResult> (UI 经 latest)
#pragma once

#include "beta/risk/Crash.hpp"
#include "beta/risk/Marks.hpp"
#include "lib/base/thread/Progress.hpp"
#include "lib/base/thread/Service.hpp"

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <string>

namespace beta::app {

struct RiskRequest {
  uint32_t gen = 0;
  risk::Filter filter;
  std::shared_ptr<const risk::Facts> facts; // 空 = 资产元数据未就绪
  bool operator==(const RiskRequest &) const = default;
};

struct RiskResult {
  uint32_t gen = 0; // = 请求的
  risk::Filter filter;
  std::string lack;                         // 算不了的原因 (空 = 有结果)
  std::shared_ptr<const risk::Windows> win; // 事件 / 原料带 / 窗
  risk::Study study;
};

enum class RiskStage : uint8_t { Strip,  // 原料带 / 选股表
                                 Tape,   // 收盘带 / 暴跌段
                                 Scan,   // 公告月件 + 数据条件
                                 Win,    // 事件窗
                                 Study,  // 统计
                                 Report, // 实验报告
};

class RiskService : public base::Service<RiskService, RiskRequest>, public base::Latest<RiskResult> {
  friend base::Service<RiskService, RiskRequest>;

public:
  static constexpr const char *kName = "RiskWorker";
  RiskService() { start(); }
  ~RiskService() { stop(); }

  std::atomic<RiskStage> stage{RiskStage::Strip};
  std::atomic<uint32_t> reported{0};   // 报告已按这一代请求写好 (0 = 未写)
  base::Latest<risk::MarkModel> model; // 风控标志的模型 (随报告; 已落盘)

private:
  static constexpr base::Phase kStart = base::Phase::Loading;
  Progress &board() { return *this; }
  bool run(RiskRequest &req);
  bool reply(const RiskRequest &req, std::string lack); // 盖上请求的身份 + 原因 → post

  std::shared_ptr<const risk::Tape> tape_;          // 收盘带 (原料带换了重读)
  std::shared_ptr<const risk::Crashes> crashes_;    // 暴跌段 (随收盘带)
  std::shared_ptr<const risk::Events> events_;      // 上次扫的事件 (源指纹不变即沿用)
  std::shared_ptr<const risk::Windows> win_;        // 上次读的事件窗 (事件 / 原料带换了重读)
  std::map<features::PoolId, risk::Bench> benches_; // [池] 基准 (随 win_ 换代清空)
  std::weak_ptr<const risk::Windows> report_win_;   // 上次写报告的事件窗 + 费率
  rule::Fee report_fee_;
};

} // namespace beta::app
