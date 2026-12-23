#pragma once

#include "lib/base/time/Date.hpp"

#include <atomic>
#include <cstddef>
#include <functional>
#include <string>

namespace data::asset {
struct Asset;
}

namespace data::encode {

// ============================================================================
// 编码流水线 (单 producer 列举 → N worker 并行解压解码)
// ============================================================================
//
// 解压必须并行: 单条 unrar 流单核只有几十 (资产, 日期)/s, 喂不满几十个解码核
// — 所以每个 worker 对自己的批各开一次 unrar (实测能跑满全部核心). 归档目录
// 落在 NVMe 上, 多路并发随机读没有寻道代价 (实测 O_DIRECT 下 64 路并发随机读
// 吞吐与单流顺序读同级, 甚至更高), 不需要为并发直读盘做额外的预读/串行化.
//
// 天与天自然流水: worker 解 day N 时, producer 在列举 day N+1.
//
// 批内内存不随批大小增长: 一次只持有一个文件的字节 (见 data/engine/archive/Archive.hpp 的
// stream_archive_files), 到达即解析成中间结构.

// 一天的产物就是一个日文件 orders/YYYY/MM/YYYYMMDD.bin (帧 + 齐备标记 + 处置
// 分类 + 目录), 定义见 data/engine/orders/Day.hpp.
//
// 它不老于当天归档且 complete ⇒ 这一天的全部 (资产, 日期) 都有了结局.
// 增量重跑靠它整天跳过, 省掉一次 unrar l (0.2~2.5s) —— 没有它,
// "确认无事可做"本身就要几秒一天.
//
// 不齐备的天增量补编: 旧日文件里已有结局的帧原样搬进新日文件 (免解压免重编),
// 只编缺的; 整天写完一次 rename 换掉旧文件. 取消则丢掉写了一半的 .tmp, 旧
// 文件原样不动.

// ============================================================================
// 编码管线入口: EncodeService 备好前置 (回测日历 / 帧目录撤下 / 日志) 后调用, 返回 = 未取消.
// 1 producer + workers 个 worker 跑回测日历 (asset.backtest_dates()); on_day(n) = 已定案天数
// (协调线程每 100ms 调, 进度面镜像). 取消 = cancel 置位: 关队列唤醒双方, 在编的天不 commit.
// ============================================================================
// L2 原始归档的形 (本机配置): 归档目录 + 包内三份 CSV 名 (下标即 data::orders::Member: 委托 / 成交 / 行情)
struct ArchiveSpec {
  std::string dir;
  std::string csv_order, csv_trade, csv_quote;
};

struct EncodeArgs {
  const asset::Asset &asset;
  const ArchiveSpec &archive;
  base::Ymd start_date; // 回测日历起点 (断言资产表的回测日历随之)
  int workers;
  bool skip_existing; // 增量: 新鲜日文件整天跳过, 不齐备的天只编缺的
  const std::atomic<bool> &cancel;
  std::function<void(size_t)> on_day;
};

bool pipeline(const EncodeArgs &args);

} // namespace data::encode
