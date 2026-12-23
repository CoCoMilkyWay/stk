// RiskService — Beta→Risk 页的单 worker: 公告风控的事件研究 (引擎 beta/engine/risk) + 风控模型的训练 (beta/engine/risk/Fit.hpp)
//   原料 = 原料带 + 选股表 (pool::picks, 与 Style 共用; 无子池只取原料带) + 收盘带 (原料带换了重读; 暴跌段只在训练时求) + 公告事件 (标题条件 ⊕ 数据条件; 源指纹不变即沿用)
//     + 事件窗 (原料带或事件换了才重读)
//   请求 = 过滤 (池 / 费率) + 个股历史事件的快照 (数据条件的源) + 训练次数; 只改过滤 = 原料全在, 只重算统计 (基准 = 各基准行分波动档的成员收益中位, 按池留存, 随事件窗换代清空)
//   训练: 请求的训练次数 ≠ 已训练完的 (trained) → 统计发布后接着训练 (各池全期统计 → 标定 + 实验报告; 原料 / 基准与页面共用), 落盘 output/beta/risk.json (读者经 risk::cur 换上);
//     新请求即取消, 次数没拨回就在新请求的统计后重训 (停 = 次数拨回 trained)
//   进度: Loading = 原料带行 / 收盘带行 / 公告月件 / 窗覆盖的行 (stage 指明哪一段), Running = 统计 / 训练各步
// 线程模型 (lib/base/thread/Service.hpp, 随对象): 整件发布 Latest<RiskResult> (UI 经 latest)
#pragma once

#include "beta/engine/risk/Crash.hpp"
#include "lib/base/thread/Progress.hpp"
#include "lib/base/thread/Service.hpp"

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>

namespace beta::app {

struct RiskRequest {
  uint32_t gen = 0;
  risk::Filter filter;
  std::shared_ptr<const risk::Facts> facts; // 空 = 资产元数据未就绪
  uint32_t train = 0;                       // 训练次数 (≠ trained = 要训练)
  bool operator==(const RiskRequest &) const = default;
};

struct RiskResult : base::Reply<RiskRequest> {
  std::shared_ptr<const risk::Windows> win; // 事件 / 原料带 / 窗
  risk::Study study;
};

enum class RiskStage : uint8_t { Strip, // 原料带 / 选股表
                                 Tape,  // 收盘带 / 暴跌段
                                 Scan,  // 公告月件 + 数据条件
                                 Win,   // 事件窗
                                 Study, // 统计
                                 Fit,   // 训练
};

class RiskService : public base::Service<RiskService, RiskRequest>, public base::Latest<RiskResult> {
  friend base::Service<RiskService, RiskRequest>;

public:
  static constexpr const char *kName = "RiskWorker";
  RiskService() { start(); }
  ~RiskService() { stop(); }

  std::atomic<RiskStage> stage{RiskStage::Strip};
  std::atomic<uint32_t> trained{0}; // 已训练完的次数

private:
  static constexpr base::Phase kStart = base::Phase::Loading;
  bool run(RiskRequest &req);

  std::shared_ptr<const risk::Tape> tape_;          // 收盘带 (原料带换了重读)
  std::shared_ptr<const risk::Crashes> crashes_;    // 暴跌段 (随收盘带)
  std::shared_ptr<const risk::Events> events_;      // 上次扫的事件 (源指纹不变即沿用)
  std::shared_ptr<const risk::Windows> win_;        // 上次读的事件窗 (事件 / 原料带换了重读)
  std::map<features::PoolId, risk::Bench> benches_; // [成员池] 基准 (随 win_ 换代清空)
  std::unique_ptr<base::exec::ForkJoin> exec_;      // 页面 / 训练各池共用
};

} // namespace beta::app
