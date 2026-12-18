#pragma once

// 节点用时件 output/run/features/<池>/<档>/node_time.json (本轮, 覆盖上一轮): 管线 write_node_time 写 ⇄ Features → Node Time 读, 同一份成员清单
//   时序 / 截面两段各自成 100% (不同 worker, 不互比):
//   ts = 抽样 asset-day 的 samples / total / label / write + 逐节点 {node, file, cycles}
//   cs = 全部截面日的 days / total + 本档各层 CS 列 {level, code, cycles}
#include "nlohmann/json.hpp"

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

struct NodeTime {
  struct Node {
    std::string node, file;
    uint64_t cycles = 0;
  };
  struct Col {
    size_t level = 0;
    std::string code;
    uint64_t cycles = 0;
  };
  struct Ts {
    uint64_t samples = 0, total = 0, label = 0, write = 0;
    std::vector<Node> nodes;
  };
  struct Cs {
    uint64_t days = 0, total = 0;
    std::vector<Col> cols;
  };
  Ts ts;
  Cs cs;
};
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(NodeTime::Node, node, file, cycles)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(NodeTime::Col, level, code, cycles)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(NodeTime::Ts, samples, total, label, write, nodes)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(NodeTime::Cs, days, total, cols)
NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(NodeTime, ts, cs)
