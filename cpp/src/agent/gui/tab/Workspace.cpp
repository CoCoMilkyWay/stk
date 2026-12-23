#include "agent/gui/tab/Workspace.hpp"
#include "agent/app/Catalog.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <vector>

namespace agent::gui {

// ---- 模型嗅探 ----
bool Sniffer::any() const {
  return std::any_of(jobs.begin(), jobs.end(), [](const auto &job) { return job.valid(); });
}

void Sniffer::start(Backend b, const agent::llm::Net &net) {
  assert(!busy(b));
  got[b] = {};
  if (!has_key(b))
    return;
  if (net.proxy && net.host.empty()) {
    got[b].error = "代理地址为空";
    return;
  }
  jobs[b] = std::async(std::launch::async, [this, b, net] { return agent::llm::models(b, net, cancel); });
}

bool Sniffer::poll(Backend b) {
  if (!busy(b) || jobs[b].wait_for(std::chrono::seconds(0)) != std::future_status::ready)
    return false;
  got[b] = jobs[b].get();
  return true;
}

void Sniffer::quit() {
  cancel.store(true, std::memory_order_relaxed);
  for (auto &job : jobs)
    job = {}; // 释放即 join
}

std::string first_model(const Workspace &s, Backend b) { return s.sniff.got[b].list.empty() ? std::string() : s.sniff.got[b].list.front().id; }
void sniff(Workspace &s, Backend b) { s.sniff.start(b, net_of(s.opt, b)); }

// 只用当前后端成功返回的列表校正所选模型。失败保留选择, 重嗅成功再核。
void poll_sniff(Workspace &s) {
  for (const Backend b : agent::kVals<Backend>) {
    if (!s.sniff.poll(b) || b != s.opt.backend || !s.sniff.got[b].error.empty())
      continue;
    const auto &models = s.sniff.got[b].list;
    if (std::none_of(models.begin(), models.end(), [&](const agent::llm::Model &model) { return model.id == s.opt.model; }))
      s.opt.model = first_model(s, b);
  }
}

bool model_ok(const Workspace &s) {
  const Backend b = s.opt.backend;
  return !s.sniff.busy(b) && s.sniff.got[b].error.empty() && !s.opt.model.empty(); // 按当前连接方式嗅探成功且已选
}

// 回测上 GPU: 本机有且 Config 页选了
bool use_gpu(const Workspace &s) { return app::catalog::gpu() && s.opt.gpu; }
// 工作台与输出样例共用会话互斥条件。样例可在绘制中启动, 需现查。
bool tools_busy(const Workspace &s, bool running) { return running || (s.output && s.output->busy()); }

} // namespace agent::gui
