#pragma once

#include "beta/risk/Fit.hpp"

#include <string>

namespace beta::risk::detail {

std::string report_head(const FitIn &in);
void report_pool(std::string &md, const char *name, const Studies &st, const CrashReport &cr, const std::vector<bool> &pick);
void report_spread(std::string &md, const std::vector<CondStat> &conds);
void discover(std::string &md, const FitIn &in, const CrashStat &all, const std::atomic<bool> &cancel, base::Progress &prog);

} // namespace beta::risk::detail
