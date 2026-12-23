#include "features/engine/store/read/Catalog.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "features/engine/store/read/Reader.hpp"
#include <cassert>
#include <mutex>

namespace features::store {

std::vector<base::Ymd> landed_dates(const Lib &lib) {
  std::vector<base::Ymd> out;
  out.reserve(lib.dates.size());
  for (base::Ymd d : lib.dates)
    if (Reader::has_date(lib.id, d))
      out.push_back(d);
  return out;
}

struct Catalog::Entry {
  explicit Entry(LibId id) : lib(load_lib(id)) {}
  Lib lib;
  mutable std::once_flag once;
  mutable std::vector<base::Ymd> dates;
};

const Lib &Catalog::load(LibId id) {
  auto &entry = entries_[id];
  if (!entry)
    entry = std::make_shared<Entry>(id);
  return entry->lib;
}

const Lib &Catalog::operator[](LibId id) const {
  static const Lib empty;
  return entries_[id] ? entries_[id]->lib : empty;
}

const std::vector<base::Ymd> &Catalog::dates(LibId id) const {
  assert(entries_[id] && entries_[id]->lib.ready());
  const Entry &e = *entries_[id];
  std::call_once(e.once, [&] { e.dates = landed_dates(e.lib); });
  return e.dates;
}

Catalog Catalog::select(LibMask mask) const {
  Catalog out;
  for (LibId l : lib_ids())
    if (mask & lib_bit(l)) {
      assert(entries_[l]);
      out.entries_[l] = entries_[l];
    }
  return out;
}

} // namespace features::store
