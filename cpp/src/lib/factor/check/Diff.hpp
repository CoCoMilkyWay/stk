#pragma once

namespace factor::check {

// 对拍里的输入数: 定元 = 元数; N 元 = kNaryIn 个特征元 (+ 回归目标)
inline constexpr int kNaryIn = 3;

struct Diff {
  int mask_bad = 0, val_bad = 0, compared = 0;
  double worst = 0.0;
  int worst_at = -1;
  bool ok() const { return mask_bad == 0 && val_bad == 0; }
};

} // namespace factor::check
