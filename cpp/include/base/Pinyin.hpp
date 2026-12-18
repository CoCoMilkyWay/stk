// 拼音首字母搜索 (Market → ASSET 搜索框): 宁德时代 ← ndsd / dsd
#pragma once

#include <string_view>

namespace base::pinyin {

// name 的首字母串含 query 为连续子串. 汉字取各读音的首字母 (多音字任一读音都算: 银行 ← yh / yx),
// ASCII 字母数字照比 (不分大小写), 其余字符 (* 空格 …) 跳过; query 含字母数字以外的字符 = 不命中
bool initials_match(std::string_view name, std::string_view query);

} // namespace base::pinyin
