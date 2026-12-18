// FileCheckService - 归档核查 / 修复 (顺序逐个, 单盘). 请求两种 (FileCheckOp), 同一 worker 串行:
//   Check  : 核查 (data/archive/FileCheck.hpp), 进度阶段 Scanning
//   Repair : 修复请求里那份核查的可修项 (data/archive/FileRepair.hpp, 暂存 output/run/data/repair/), 进度阶段 Running; 修完即 Check
// 不可取消 (unrar / rar 逐个跑完). 每轮收尾 handoff.post 核查结论, Encode 页帧首收
// 线程模型 (base/Service.hpp, 随对象): 进度面 = 自身 (done/total = 归档数)
#pragma once

#include "base/Service.hpp"
#include "data/archive/FileCheck.hpp"

#include <string>
#include <vector>

namespace data::app {

enum class FileCheckOp { Check,
                         Repair };

struct FileCheckRequest {
  FileCheckOp op = FileCheckOp::Check;
  std::string archive_dir;
  std::vector<archive::check::Finding> findings; // Repair: 要修的核查结论
};

class FileCheckService : public base::Service<FileCheckService, FileCheckRequest>, public base::Progress {
  friend base::Service<FileCheckService, FileCheckRequest>;

public:
  static constexpr const char *kName = "FileCheckWorker";
  FileCheckService() { Start(); }
  ~FileCheckService() { Stop(); }

  bool repairing() const { return phase.load(std::memory_order_acquire) == base::Phase::Running; }

  base::Mailbox<archive::check::FileCheckResult> handoff;

private:
  static constexpr base::Phase kStart = base::Phase::Scanning;
  Progress &board() { return *this; }
  bool run(FileCheckRequest &req);
  void check(const std::string &archive_dir);
  void repair(const std::vector<archive::check::Finding> &findings);
};

} // namespace data::app
