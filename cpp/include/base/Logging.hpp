// 按名分件的文本日志 (运行产物, 一名一个 <名>.log): init(目录) 起一轮 (清旧件) ⇄ close 收尾; 件在首次写时建, 各件一把锁 (线程安全);
//   未 init 就写即终止. 例: base::log::log("encoding", "CSV 解析失败: " + path)

#pragma once

#include <string>

namespace base::log {

// 起一轮: 日志目录 (清掉其中旧的 .log)
void init(const std::string &temp_base_path);

// 收尾: 关全部件
void close();

// 预先建名为 log_name 的件 (线程安全)
void reg(const std::string &log_name);

// 写一行 (带时刻; 线程安全, 件不在即建)
void log(const std::string &log_name, const std::string &message);

// 是否已 init
bool is_initialized();

} // namespace base::log
