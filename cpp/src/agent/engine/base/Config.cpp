#include "agent/engine/base/Config.hpp"
#include "lib/base/os/Sys.hpp"
#include "lib/disk/Disk.hpp"
#include "lib/factor/stat/model/Roll.hpp"

namespace agent {

constexpr ConstDef kConsts[] = {{"out_chars", kOutChars}, {"stock_days", kStockDays}, {"stock_rows", kStockRows}, {"book_mins", kBookMins}, {"max_retries", kMaxRetries}, {"remote_wait", kRemoteWait}, {"target", 0, factor::stat::kTargetName}, {"gate_name", 0, kGateName}};
const ConstDef *const_of(std::string_view key) {
  for (const ConstDef &c : kConsts)
    if (key == c.key)
      return &c;
  return nullptr;
}

std::filesystem::path text_path(std::string_view rel) { return disk::root() / "cpp/src/agent" / rel; } // cpp/src/agent/<rel>
std::string load_text(std::string_view rel) { return base::file_text(text_path(rel).c_str()); }        // 须存在

} // namespace agent
