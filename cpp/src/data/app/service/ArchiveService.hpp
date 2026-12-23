// ArchiveService — 归档核查 / 修复 (顺序逐个, 单盘). 请求两种 (ArchiveOp), 同一 worker 串行:
//   Check  : 核查 (data/engine/archive/Check.hpp), 进度阶段 Scanning
//   Repair : 修复请求里那份核查的可修项 (data/engine/archive/Repair.hpp, 暂存 output/run/data/repair/), 进度阶段 Running; 修完即 Check
// 不可取消 (unrar / rar 逐个跑完). 每轮收尾 handoff.post 核查结论, Encode 页帧首收
// 线程模型 (lib/base/thread/Service.hpp, 随对象): 进度面 = 自身 (done/total = 归档数)
#pragma once

#include "data/engine/archive/Check.hpp"
#include "lib/base/thread/Mailbox.hpp"
#include "lib/base/thread/Service.hpp"

#include <string>
#include <vector>

namespace data::app {

enum class ArchiveOp { Check,
                       Repair };

struct ArchiveRequest {
  ArchiveOp op = ArchiveOp::Check;
  std::string archive_dir;
  std::vector<archive::check::Finding> findings; // Repair: 要修的核查结论
};

class ArchiveService : public base::Service<ArchiveService, ArchiveRequest>, public base::Progress {
  friend base::Service<ArchiveService, ArchiveRequest>;

public:
  static constexpr const char *kName = "ArchiveWorker";
  ArchiveService() { start(); }
  ~ArchiveService() { stop(); }

  bool repairing() const { return phase.load(std::memory_order_acquire) == base::Phase::Running; }

  base::Mailbox<archive::check::Result> handoff;

private:
  static constexpr base::Phase kStart = base::Phase::Scanning;
  bool run(ArchiveRequest &req);
  void check(const std::string &archive_dir);
  void repair(const std::vector<archive::check::Finding> &findings);
};

} // namespace data::app
