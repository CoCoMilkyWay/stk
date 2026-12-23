#include "features/engine/compute/batch/NodeTime.hpp"

#include "features/engine/store/file/Lib.hpp" // lib_key
#include "lib/disk/Json.hpp"

namespace features::compute {

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(NodeTime::Node, node, file, cycles)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(NodeTime::Col, level, code, cycles)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(NodeTime::Ts, samples, total, label, write, nodes)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(NodeTime::Cs, days, total, cols)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(NodeTime, ts, cs)

void write_node_time(LibId lib, const NodeTime &o) { disk::write_json(disk::RunLibNodeTime, store::lib_key(lib), o); }

bool read_node_time(LibId lib, NodeTime &o) { return disk::load_json(disk::RunLibNodeTime, store::lib_key(lib), o); }

} // namespace features::compute
