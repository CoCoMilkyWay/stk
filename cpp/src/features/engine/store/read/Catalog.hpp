#pragma once

#include "features/engine/schema/Identity.hpp"
#include "lib/base/time/Date.hpp"

#include <memory>
#include <vector>

namespace features::store {

struct Lib;

// 一份读请求的库集。清单在发请求时固定，整轴落盘日到 worker 真要用时才枚举。
// 同一请求的子域只共享所选库；写端和单日旁读不构造整轴。
class Catalog {
public:
  const Lib &load(LibId id);
  const Lib &operator[](LibId id) const;
  const std::vector<base::Ymd> &dates(LibId id) const;
  Catalog select(LibMask mask) const;

private:
  struct Entry;
  PerLib<std::shared_ptr<const Entry>> entries_;
};
std::vector<base::Ymd> landed_dates(const Lib &lib);

} // namespace features::store
