#pragma once

#include "gui/task_features/services/Analysis.hpp"
#include "shared/Progress.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <vector>

class FeatureRead;

namespace GUI::Features {

// ============================================================================
// Preview (特征表内联预览: 每特征 账目 + 平均分布 + 平均单段频谱, 轮训抽样流式;
//                 公共骨架见 gui/task_features/services/Analysis.hpp)
// ============================================================================
// 目的: Table 页每行 Stat / Range / Dist / PSD 四列 + Cat2 探测, 全表一眼对比形态.
// 与 Distribution/Transform 维度反转 —— 那边单特征全数据, 这边全特征抽样数据:
//
//   每层一份 (网格 = 该层, 段 = 日内层 1 天 / L_1day 连续 255 天); 轮 = 一个抽样段 (plan_segs Shuffle 取前 kRounds 个);
//   每轮按洗牌资产序旋转取 kDraw 个资产 (各层同一份抽样); 层内按特征分块 (每块 ≤ kBlockCols 列 + 该层 ts_valid).
//   两相各一次 dispatch, 任务按轮优先 (首轮先铺满全表, 再逐轮收敛), 轮内各层交错:
//     笼相 (层, 轮): Bar 档 L_1day lim_dn / lim_up 逐日读 (as-of 即当日适用值, 与读端同一投影) → 抽样资产逐日笼;
//     块相 (层, 轮, 块): 锁外读块列 → 私有 TsPlane (只转置抽样资产); 块锁内扫描直写该块每列累积 (Acc) → 导出 Cell → 短锁发布.
//       同块跨轮只在块锁处互斥 (轮优先下几乎不撞); 发布在块锁内, 后扫的必后发, 快照不回退.
//   每 (资产, 段): 有效值 → sketch + 账目 + 整数位 + 笼判; 缺/门控 ffill → Hann PSD → Parseval 归一 (除当段总功率,
//     每 bin = 方差占比, 跨特征绝对可比) → 按 PsdAxis 分桶累加; 导出时取桶内均值 × N/2 (白噪声 = 1, 跨层同一参照).
//
// A 轴 = 池轴; 抽样资产 = 池轴下标 (UI 不需要资产身份).
// 成品: 每库跑完的 Snap 随服务留着 (kept_); run 起手命中即换回收工 (切档 / 切池 / 切出任务再回来都不重算);
//   库一变即进程内重启, 成品随服务一并重建; 取消的不留.
// 生命周期: 进 Features 任务且输入就绪 → 起 worker + 自动构建 (不依赖选中特征); 池 / 档变了 → 新请求取消在跑;
//   切出 Features 任务 → clear() 释放构建内存与当前快照 (成品保留).
// ============================================================================

struct Preview : Published {
  static constexpr const char *kName = "PreviewWorker";
  static constexpr size_t kRounds = 64;         // 每层抽样段上限 (轮): 精度逐轮收敛
  static constexpr size_t kDraw = 512;          // 每轮抽样资产数 (轮间旋转覆盖)
  static constexpr size_t kBlockCols = 8;       // 一块的特征列数 (+ ts_valid); 长段层按行数折减
  static constexpr size_t kKllCapacity = 128;   // 每列 sketch (迷你图, 精度换内存)
  static constexpr size_t kKllResolution = 256; // PDF 网格 (hover 放大图要吃分辨率)
  static constexpr size_t kMinSamples = 500;    // 样本不足不画 PDF
  static constexpr size_t kPsdBins = 32;        // 谱桶上限 (实际 = min(32, N/2))
  static constexpr float kPsdFloor = -20.0f;    // log10 地板 (全恒值)

  // 谱桶轴 (每层一份, 静态; worker 分桶 / UI 画轴同一张): k ∈ [1, N/2] (N = 段长的 FFT 长度) 按 k 几何分 n 桶
  // (每桶 ≥ 1 个 bin), 下标 j 周期升序 (k 降序)
  struct PsdAxis {
    uint32_t n = 0;
    std::array<uint16_t, kPsdBins> k0{}, k1{};          // 桶 j 覆盖 bin k ∈ [k0[j], k1[j]]
    std::array<float, kPsdBins> period{}, log_period{}; // 桶中心周期 (网格行, 几何均值) / 其 log10
    std::array<double, kPsdBins> lnw{};                 // 桶的 log 频率宽度 Σ_{k∈桶} 1/k (谱重心的面积权)
  };
  static const PsdAxis &psd_axis(size_t level);

  // 一格成品 (槽位 = (层, 该层 metadata 下标); 非预览列 (META 类) 恒空): worker 导出即可画, UI 零计算
  struct Cell {
    analysis::Integrity integrity; // 抽样格子账目 (门控 / NaN / ±inf / 零 / 极值)
    uint64_t n = 0;                // sketch 样本数
    float mean = 0.0f, sd = 0.0f;  // sketch 矩
    bool int_only = true;          // 有效值全整数 (flag 判据; 只在 f16 分得出小数的量级有意义, 界限在 cat2_of)
    bool caged = false;            // 受检样本全落当日 [lim_dn, lim_up] (price 判据; 带 f16 量化 + kPxEps 容差)
    uint32_t pdf_n = 0;            // PDF 折线点数 (0 = 样本不足): 分位截尾 [P0.5, P99.5] 且含住 0 (全表同口径)
    std::array<float, kKllResolution> pdf_x{}, pdf_y{};
    uint32_t psd_n = 0;                // 参与谱平均的 (资产, 段) 数 (含恒值段: 投占比全 0 的一票)
    float psd_mid = 0.0f;              // 谱重心 log10 周期 (log 周期轴下的面积中位); 0 = 无 (全恒值)
    std::array<float, kPsdBins> psd{}; // log10 桶内每 bin 能量占比均值 × N/2, 周期升序; 白噪声 = 0,
                                       // 恒值段拉低整条曲线 (高度 = 有动的段占比), 全部恒值 → 全 kPsdFloor
  };

  struct Spec {
    TierId tier = TierId::Lob;                    // 预览的档 (= 主库档; UI 按 (档, 层) 取格)
    std::array<ReadPlan, LEVEL_COUNT> plans;      // 每层预览列 (主库该层, metadata 下标升序, 不含 META 类); 空 = 该层不跑
    std::array<size_t, LEVEL_COUNT> n_features{}; // 每层特征总数 (cells 尺寸)
    std::array<size_t, 2> cage{};                 // price 笼 {lim_dn, lim_up}: all Bar 库 L_1day 字段表下标
  };
  // 发布快照 (进度/epoch/mutex 在 Published; done/total = 块任务数)
  struct Snap {
    std::array<std::vector<Cell>, LEVEL_COUNT> cells; // [层][该层特征总数]
  };
  using Req = reader::Request<Spec>;
  Spec spec;
  Snap snap;

  // (持锁) (档, 层, 列) 的格; 非预览档 / 越界 = 空格
  const Cell &cell(TierId t, size_t level, size_t col) const;
  const Cell &cell(const ColRef &c) const { return cell(c.tier(), c.level, c.col); }

  Preview();
  ~Preview();

  // GUI 线程: 当前档每层非 META 特征列 (+ ts_valid 门控列, 按 valid_type) + price 笼两列; 不看选中; 库集未建 → 空
  static std::optional<Req> request(const SharedData &data);
  // 起手换 spec 并发布 (主库有成品则换回收工, 否则 cells 清空逐块填回); 笼相 + 块相各一次 dispatch;
  // 被取消返回 false; 跑完存成品
  bool run(Req req, const PerLib<const FeatureRead *> &fr, const std::atomic<bool> &cancel);
  void clear();

private:
  struct Acc;     // 一列的跨轮累积 (块锁内写)
  struct Level;   // 一层: 段序 + 块 + 每列累积 + 各轮笼 + 每线程暂存
  struct Runtime; // worker 私有 (读取范围 / 各层 + 抽样 + 每线程暂存), 定义在 Preview.cpp
  std::unique_ptr<Runtime> rt_;
  std::map<LibId, Snap> kept_; // 主库 → 跑完的成品 (持锁)
};

} // namespace GUI::Features
