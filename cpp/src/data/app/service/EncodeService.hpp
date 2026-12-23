// EncodeService — CSV 归档 → orders 日文件 (按天流水: producer 列举 → worker 并行解码)
// 线程模型 (lib/base/thread/Service.hpp, 随对象): 进度面 = 自身 (done/total = 回测交易日);
//   收尾 handoff.post 请求代, DataHub 收到即重扫
// 编码期间读 data_.asset (回测日历 / 资产表): DataHub 只在无扫描 / 同步在飞时发请求, 编码在飞时不发扫描
#pragma once

#include "lib/base/thread/Mailbox.hpp"
#include "lib/base/thread/Service.hpp"

#include <cstdint>

namespace state {
struct SharedData;
}

namespace data::app {

struct EncodeRequest {
  uint64_t seq = 0; // 请求代 (DataHub 发), 交接原样带回
  int workers = 0;
  bool skip_existing = true;
};

class EncodeService : public base::Service<EncodeService, EncodeRequest>, public base::Progress {
  friend base::Service<EncodeService, EncodeRequest>;

public:
  static constexpr const char *kName = "EncodeWorker";
  explicit EncodeService(state::SharedData &data); // 末尾 start
  ~EncodeService() { stop(); }

  bool cancelling() const { return busy() && cancel_.load(std::memory_order_relaxed); }

  base::Mailbox<uint64_t> handoff;

private:
  static constexpr base::Phase kStart = base::Phase::Running;
  bool run(EncodeRequest &req);

  state::SharedData &data_;
};

} // namespace data::app
