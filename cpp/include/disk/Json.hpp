#pragma once

// 程序记的 JSON 件 (各任务 ui.json / 实盘认领 attrib.json): 一个结构体 + 一份 NLOHMANN_DEFINE_TYPE_* 成员清单 (读写同一份), 读写各一处
//   本机配置件 (config/ 下): load_json ⇄ save_json
//     load_json  件在 ∧ 形状合 ∧ ok → v = 件, true; 无件 → false; 读不回 → 删件, false (disk::load_config)
//     save_json  原子替换; last = 上次读写的那份, 与之相同即不写 (每帧调也只在改了时落盘)
//   程序自产件: read_json ⇄ write_json (须在, 读不回即终止 / 原子替换)
#include "disk/Disk.hpp"

#include "nlohmann/json.hpp"

#include <optional>
#include <string>
#include <utility>

namespace disk {

template <class T, class Ok>
bool load_json(Node n, T &v, Ok &&ok) {
  return load_config(n, [&](const std::string &text) {
    T x = nlohmann::json::parse(text).get<T>();
    if (!ok(x))
      return false;
    v = std::move(x);
    return true;
  });
}
template <class T>
bool load_json(Node n, T &v) {
  return load_json(n, v, [](const T &) { return true; });
}

template <class T>
void save_json(Node n, const T &v, std::optional<T> &last) {
  if (last && *last == v)
    return;
  write(n, {}, nlohmann::ordered_json(v).dump(2) + "\n");
  last = v;
}

template <class T>
T read_json(Node n, const Key &k = {}) {
  return nlohmann::json::parse(read(n, k)).get<T>();
}
template <class T>
void write_json(Node n, const Key &k, const T &v) {
  write(n, k, nlohmann::ordered_json(v).dump(2) + "\n");
}

} // namespace disk
