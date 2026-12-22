// RiskService — Beta→Risk 页的单 worker: 公告风控的事件研究 (引擎 beta/risk)
//   原料 = 原料带 (pool::strip, 与 Style / 选股表共用; 选了池另取选股表 pool::picks) + 公告事件 (源指纹不变即沿用) + 事件窗 (原料带或事件换了才重读)
//   请求 = 过滤 (池 / 样本区间 / 板块 / 对齐偏移 / 费率); 只改过滤 = 原料全在, 只重算统计 (基准指数按池留存, 随事件窗换代清空)
//   进度: Loading = 原料带行 / 公告分片 / 窗覆盖的行 (stage 指明哪一段), Running = 统计
// 线程模型 (lib/base/thread/Service.hpp, 随对象): 整件发布 Latest<RiskResult> (UI 经 latest)
#pragma once

#include "beta/risk/Study.hpp"
#include "lib/base/thread/Progress.hpp"
#include "lib/base/thread/Service.hpp"

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace beta::app {

struct RiskRequest {
  uint32_t gen = 0;
  risk::Filter filter;
  bool operator==(const RiskRequest &) const = default;
};

struct RiskResult {
  uint32_t gen = 0; // = 请求的
  risk::Filter filter;
  std::string lack;                         // 算不了的原因 (空 = 有结果)
  std::shared_ptr<const risk::Windows> win; // 事件 / 原料带 / 窗
  risk::Study study;
};

enum class RiskStage : uint8_t { Strip, // 原料带 / 选股表
                                 Scan,  // 公告分片
                                 Win,   // 事件窗
                                 Study };

class RiskService : public base::Service<RiskService, RiskRequest>, public base::Latest<RiskResult> {
  friend base::Service<RiskService, RiskRequest>;

public:
  static constexpr const char *kName = "RiskWorker";
  RiskService() { start(); }
  ~RiskService() { stop(); }

  std::atomic<RiskStage> stage{RiskStage::Strip};

private:
  static constexpr base::Phase kStart = base::Phase::Loading;
  Progress &board() { return *this; }
  bool run(RiskRequest &req);
  bool reply(const RiskRequest &req, std::string lack); // 盖上请求的身份 + 原因 → post

  std::shared_ptr<const risk::Events> events_;              // 上次扫的事件 (源指纹不变即沿用)
  std::shared_ptr<const risk::Windows> win_;                // 上次读的事件窗 (事件 / 原料带换了重读)
  std::map<features::PoolId, std::vector<double>> benches_; // [池] 基准指数 (随 win_ 换代清空)
};

} // namespace beta::app
