#pragma once

#include "agent/engine/base/Enum.hpp"
#include <cstdint>

namespace agent {

enum class LabStep : uint8_t { Search, // eval_factor 的两段 (其余后台工具只有 End)
                               Run,
                               End };
struct LabStepDef {
  const char *id, *name;
};
inline constexpr LabStepDef kLabSteps[] = {{"search", "Search"}, {"run", "Run"}, {"end", "End"}};
AGENT_ROWS(LabStep, kLabSteps, End);

enum class Verdict : uint8_t { Unstaged,
                               Broken,
                               Weights,
                               Null,
                               Pending };
struct VerdictDef {
  const char *id, *cn;
  const char *out; // 结局一词 (候选列表): 有权重 / 无权重 / 未评完 / 没做成
};
inline constexpr VerdictDef kVerdicts[] = {{"unstaged", "未落文件", "没做成"}, {"broken", "出错", "没做成"}, {"weights", "有权重", "有权重"}, {"null", "无权重", "无权重"}, {"pending", "未评完", "未评完"}};
AGENT_ROWS(Verdict, kVerdicts, Pending);

} // namespace agent
