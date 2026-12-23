// 特征计算的进度视图 (进度面 compute::Board / 轮次表 compute_rounds 的唯一展示口径; 计算弹窗与 Compute 页同一份):
//   用时分布条: 一轮 = 等待 + 各步, 段色一步一色 (实况 / 轮次表 / 图例同色), 段宽 = 用时 (轮次表各行同一时间尺度); 悬停段 = 名 / 用时 / 占比 / 说明
//   四段核表: 一核一格自底向上填忙碌占比 (青 → 琥珀 → 红; 已完成淡绿, 基本全在干等底线绿), 段汇总 均 / 峰 · 进度 · 已到日 · 速率 · 累计
#pragma once

#include "features/app/hub/FeaturesHub.hpp"
#include "features/engine/compute/batch/Layout.hpp" // compute::Layout

#include <vector>

namespace features::gui {

// 计算弹窗正文: 标题 (库 / 模式 / 日期段 / 自动续算第几轮) + 用时分布条 + 步骤图例 + 落盘进度 (停止) + 速度 / ETA / 接回 / 最忙段 + 四段核表 + 本会话已收尾的各轮
void render_compute_live(app::ComputeService &service, const app::ComputeState &state, const features::compute::Layout &layout);

// 本会话已收尾的各轮: 一轮一行 (库 / 模式 / 日 / 结果 / 等待 / 用时 / 用时分布条)
void render_compute_rounds(const std::vector<app::ComputeRound> &rounds);

// Compute 页顶部一行 (在算时): 进度条 (库 · 当前步 + 用时 · 落盘日 · ETA) + 停止
void render_compute_line(app::ComputeService &service, const app::ComputeState &state);

} // namespace features::gui
