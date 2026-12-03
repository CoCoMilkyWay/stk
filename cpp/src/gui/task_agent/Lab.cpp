// Lab — 见头文件
#include "gui/task_agent/Lab.hpp"

#include "factor/Expr.hpp"
#include "gui/engine/Load.hpp"
#include "shared/Progress.hpp"

#include <algorithm>
#include <string_view>

namespace GUI::Agent {

namespace fx = factor::expr;

// =============================================================================
// Opened: 作用域在该层开放的叶与算子
// =============================================================================
Opened Opened::of(const Engine::FeatureTable &ft, const Scope &sc, bool has_lob) {
  Opened o{.lob_open = sc.lob, .has_lob = has_lob};
  const Open &pick = sc.leaves_of(Engine::factor_level(ft.lv).name);
  o.leaves.assign(ft.x.leaves.size(), 0);
  for (size_t i = 0; i < ft.x.leaves.size(); ++i) {
    const Engine::FeatCol &l = ft.x.leaves[i];
    if (l.allowed && sc.has(src_of(l)) && (src_of(l) != Src::Lob || has_lob) && pick.has(l.code))
      o.leaves[i] = 1;
  }
  o.ops.assign(std::size(fx::kOps), 0);
  for (size_t i = 0; i < std::size(fx::kOps); ++i)
    o.ops[i] = sc.ops.has(fx::kOps[i].name) && !fx::layer_ok(fx::kOps[i], ft.seg); // 本层退化的算子不开放
  return o;
}

std::string Opened::closed_err(const Engine::FeatureTable &ft, const fx::Expr &e) const {
  std::vector<std::string_view> seen;
  std::string ls, os;
  for (const fx::Node &x : e.nodes) {
    if (has(ft, x))
      continue;
    const std::string_view name = x.op >= 0 ? std::string_view(fx::kOps[x.op].name) : std::string_view(x.feat);
    if (std::ranges::contains(seen, name))
      continue;
    seen.push_back(name);
    if (x.op >= 0) {
      os += (os.empty() ? "" : ", ") + std::string(name);
    } else {
      const Src s = src_of(*ft.x.find(name));
      const char *why = s != Src::Lob ? "" : !has_lob ? " (lob 特征库在本层未建或无落盘)"
                                         : !lob_open  ? " (lob 来源未开放)"
                                                      : "";
      ls += (ls.empty() ? "" : ", ") + std::string(name) + why;
    }
  }
  if (ls.empty() && os.empty())
    return {};
  return "用了本会话未开放的" + (ls.empty() ? "" : " 叶: " + ls + ";") + (os.empty() ? "" : " 算子: " + os + ";") + " 只能用系统提示特征表与算子表里列的";
}

// =============================================================================
// Lab: 单线程 Async worker (与左翼 Chat 同形; 进度面与 worker 同持, 同 Chat 的流面)
// =============================================================================
Lab::Lab() : Lab(std::make_shared<Progress>()) {}

Lab::Lab(std::shared_ptr<Progress> prog)
    : Async([prog](LabReq &r, const Pipe &pipe) -> Commit {
        prog->begin(Phase::Loading, 0);
        Engine::FactorFlow flow(pipe.cancel, *prog, r.batch ? Engine::Prio::Batch : Engine::Prio::Interactive);
        const std::function<void(LabStep)> step = [&](LabStep s) { pipe.step(s); };
        static const ViewEnv kNoEnv;
        Bay bay{r.env ? *r.env : kNoEnv, flow, pipe.cancel, step};
        Commit done = r.task(bay);
        return bay.cancelled() ? Commit{} : done;
      }),
      prog_(std::move(prog)) {}

void Lab::live(LabLive &dst) const {
  const size_t tot = prog_->total.load(std::memory_order_relaxed);
  const size_t dn = prog_->done.load(std::memory_order_relaxed);
  dst.frac = tot > 0 ? std::clamp(static_cast<double>(dn) / static_cast<double>(tot), 0.0, 1.0) : 0.0;
}

} // namespace GUI::Agent
